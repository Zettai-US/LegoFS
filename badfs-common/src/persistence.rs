//! Append-only metadata WAL + periodic snapshot.
//!
//! Every metadata-mutating RPC appends a [`MetaOp`] record to `metadata.wal`
//! before returning success. On startup, the server loads `metadata.snap` (if
//! present) and replays any WAL tail to reconstruct the same view. The WAL is
//! truncated after a fresh snapshot succeeds.
//!
//! Each WAL record is framed as `[len: u32][crc32: u32][bincode bytes]`. A
//! partially-written final record is detected by length or CRC mismatch and
//! discarded.

use std::collections::HashMap;
use std::convert::TryFrom;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::file::FileType;
use crate::metadata::metadata::Metadata;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaOp {
    Create {
        path: String,
        metadata: Metadata,
    },
    DirentAdd {
        parent: String,
        name: String,
        file_type: FileType,
    },
    DirentRemove {
        parent: String,
        name: String,
    },
    UpdateSize {
        path: String,
        new_size: usize,
    },
    Chmod {
        path: String,
        mode: u32,
    },
    Chown {
        path: String,
        uid: u32,
        gid: u32,
    },
    Touch {
        path: String,
        atime: i64,
        mtime: i64,
        ctime: i64,
    },
    Remove {
        path: String,
    },
    Rename {
        from: String,
        to: String,
    },
    SetNlink {
        path: String,
        nlink: u32,
    },
    /// Logical truncate. Storage truncation is durable through msync of the
    /// data backend; this record just keeps metadata.size in lockstep.
    Truncate {
        path: String,
        new_size: usize,
    },
    /// Replace the complete inode state after a chmod/chown/size/time update.
    /// Recording the after-image makes replay independent of recovery time.
    SetMetadata {
        path: String,
        metadata: Metadata,
    },
    /// Add a second namespace name for an existing inode.
    Link {
        existing: String,
        new_path: String,
    },
    /// POSIX rename with the original renameat2 flags preserved in the WAL.
    RenameWithFlags {
        from: String,
        to: String,
        flags: u32,
    },
    /// Exact metadata after-image for truncate, kept distinct so layout/data
    /// recovery can apply the same destructive size transition.
    TruncateWithMetadata {
        path: String,
        metadata: Metadata,
    },
    /// Path-independent truncate after-image for an open file description.
    /// The namespace name may have moved or disappeared after open; recovery
    /// must still replay the destructive extent transition at the inode home.
    TruncateInodeWithMetadata {
        ino: u64,
        metadata: Metadata,
    },
    /// Remove one namespace name with the pre-remove inode state. Keeping the
    /// stable inode and link count in the WAL lets data-layout recovery decide
    /// whether this was the final name without reconstructing stale paths.
    RemoveWithMetadata {
        path: String,
        metadata: Metadata,
    },
    /// Rename with stable inode identities captured before namespace mutation.
    /// `replaced` is the old destination, or the exchange peer when
    /// `RENAME_EXCHANGE` is selected.
    RenameWithMetadata {
        from: String,
        to: String,
        flags: u32,
        source: Metadata,
        replaced: Option<Metadata>,
    },
    /// Remove only a namespace binding while retaining the local inode-home
    /// state at the supplied after-image. Cross-authority rename supplies an
    /// unchanged after-image; final unlink of an open inode supplies nlink=0.
    /// Keeping detach and its inode after-image in one framed record makes
    /// every accepted WAL prefix self-consistent.
    DetachNamespace {
        path: String,
        metadata: Metadata,
    },
    /// Path-independent inode-home after-image. This remains replayable after
    /// the last local name has moved to another namespace authority.
    SetInodeMetadata {
        ino: u64,
        metadata: Metadata,
    },
    /// Reclaim a path-independent zero-link inode after the final open file
    /// description closes. The pre-remove image lets lifecycle recovery finish
    /// payload reclamation if the authority crashes between the metadata and
    /// lifecycle durability steps.
    RemoveInode {
        ino: u64,
        metadata: Metadata,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MetadataSnapshot {
    /// Highest WAL LSN fully represented by `entries`.
    pub covered_lsn: u64,
    pub entries: Vec<SnapshotEntry>,
    pub inode_states: Vec<Metadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub path: String,
    pub metadata: Metadata,
    pub dirents: Vec<(String, FileType)>,
}

/// One durable logical operation. LSN orders records within a server WAL;
/// operation_id gives replay/retry code a stable identity for the operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalRecord {
    pub lsn: u64,
    pub operation_id: u64,
    pub op: MetaOp,
}

const WAL_MAGIC: [u8; 8] = *b"BDFSWAL2";
const WAL_VERSION: u16 = 3;
const SNAPSHOT_MAGIC: [u8; 8] = *b"BDFSSNP2";
const SNAPSHOT_VERSION: u16 = 3;

#[derive(Debug, Serialize, Deserialize)]
struct WalEnvelope {
    magic: [u8; 8],
    version: u16,
    record: WalRecord,
}

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotEnvelope {
    magic: [u8; 8],
    version: u16,
    snapshot: MetadataSnapshot,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum PersistenceFaultPoint {
    WalAppend,
    WalFsync,
}

/// Deterministic, one-shot persistence faults for contract tests. Each point
/// fails on the selected hit and automatically disarms after it fires.
#[derive(Debug, Default)]
pub struct PersistenceFaults {
    armed: Mutex<HashMap<PersistenceFaultPoint, usize>>,
}

impl PersistenceFaults {
    pub fn fail_next(&self, point: PersistenceFaultPoint) {
        self.fail_after(point, 0);
    }

    pub fn fail_after(&self, point: PersistenceFaultPoint, successful_hits: usize) {
        self.armed.lock().unwrap().insert(point, successful_hits);
    }

    fn check(&self, point: PersistenceFaultPoint) -> std::io::Result<()> {
        let mut armed = self.armed.lock().unwrap();
        match armed.get_mut(&point) {
            None => Ok(()),
            Some(remaining) if *remaining > 0 => {
                *remaining -= 1;
                Ok(())
            }
            Some(_) => {
                armed.remove(&point);
                Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("injected persistence failure at {point:?}"),
                ))
            }
        }
    }
}

#[derive(Debug)]
struct WalState {
    file: File,
    next_lsn: u64,
}

#[derive(Debug)]
pub struct WalWriter {
    state: Mutex<WalState>,
    path: PathBuf,
    faults: Option<Arc<PersistenceFaults>>,
    persist_barriers: AtomicU64,
    persist_records: AtomicU64,
    persist_bytes: AtomicU64,
    persist_ns: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct WalTimingSnapshot {
    pub persist_barriers: u64,
    pub persist_records: u64,
    pub persist_bytes: u64,
    pub persist_ns: u64,
}

impl WalWriter {
    pub fn open<P: AsRef<Path>>(path: P) -> std::io::Result<Self> {
        Self::open_after(path, 0)
    }

    pub fn open_after<P: AsRef<Path>>(path: P, minimum_lsn: u64) -> std::io::Result<Self> {
        Self::open_inner(path, minimum_lsn, None)
    }

    pub fn open_with_faults<P: AsRef<Path>>(
        path: P,
        faults: Arc<PersistenceFaults>,
    ) -> std::io::Result<Self> {
        Self::open_inner(path, 0, Some(faults))
    }

    pub fn open_after_with_faults<P: AsRef<Path>>(
        path: P,
        minimum_lsn: u64,
        faults: Arc<PersistenceFaults>,
    ) -> std::io::Result<Self> {
        Self::open_inner(path, minimum_lsn, Some(faults))
    }

    fn open_inner<P: AsRef<Path>>(
        path: P,
        minimum_lsn: u64,
        faults: Option<Arc<PersistenceFaults>>,
    ) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let (records, valid_len) = read_wal_internal(&path)?;
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(true)
            .open(&path)?;
        let actual_len = file.metadata()?.len();
        if actual_len > valid_len {
            file.set_len(valid_len)?;
            crate::backend::fsync_file(&file)?;
        }
        file.seek(SeekFrom::End(0))?;
        let max_lsn = records
            .iter()
            .map(|record| record.lsn)
            .max()
            .unwrap_or(0)
            .max(minimum_lsn);
        Ok(Self {
            state: Mutex::new(WalState {
                file,
                next_lsn: max_lsn.saturating_add(1).max(1),
            }),
            path,
            faults,
            persist_barriers: AtomicU64::new(0),
            persist_records: AtomicU64::new(0),
            persist_bytes: AtomicU64::new(0),
            persist_ns: AtomicU64::new(0),
        })
    }

    pub fn append(&self, op: &MetaOp) -> std::io::Result<WalRecord> {
        self.append_batch(std::slice::from_ref(op))?
            .pop()
            .ok_or_else(|| std::io::Error::other("empty WAL append"))
    }

    /// Append a durability group with one file barrier. Each operation keeps
    /// its own framed record and LSN, so replay remains prefix-safe after a
    /// torn, unacknowledged group. A successful fsync durably covers the
    /// complete returned group.
    pub fn append_batch(&self, ops: &[MetaOp]) -> std::io::Result<Vec<WalRecord>> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let mut state = self.state.lock().unwrap();
        let next_lsn = state
            .next_lsn
            .checked_add(ops.len() as u64)
            .ok_or_else(|| std::io::Error::other("WAL LSN overflow"))?;
        let mut records = Vec::with_capacity(ops.len());
        let mut frames = Vec::new();
        for (index, op) in ops.iter().enumerate() {
            if let Some(faults) = &self.faults {
                faults.check(PersistenceFaultPoint::WalAppend)?;
            }
            let lsn = state
                .next_lsn
                .checked_add(index as u64)
                .ok_or_else(|| std::io::Error::other("WAL LSN overflow"))?;
            let record = WalRecord {
                lsn,
                operation_id: lsn,
                op: op.clone(),
            };
            frames.extend_from_slice(&encode_record(&record)?);
            records.push(record);
        }
        let start = state.file.metadata()?.len();
        if let Err(error) = state.file.write_all(&frames) {
            let _ = state.file.set_len(start);
            return Err(error);
        }
        if let Some(faults) = &self.faults {
            if let Err(error) = faults.check(PersistenceFaultPoint::WalFsync) {
                let _ = state.file.set_len(start);
                let _ = crate::backend::fsync_file(&state.file);
                return Err(error);
            }
        }
        let persist_started = Instant::now();
        if let Err(error) = crate::backend::fsync_file(&state.file) {
            let _ = state.file.set_len(start);
            let _ = crate::backend::fsync_file(&state.file);
            return Err(error);
        }
        self.persist_barriers.fetch_add(1, Ordering::Relaxed);
        self.persist_records
            .fetch_add(ops.len() as u64, Ordering::Relaxed);
        self.persist_bytes
            .fetch_add(frames.len() as u64, Ordering::Relaxed);
        self.persist_ns.fetch_add(
            u64::try_from(persist_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        state.next_lsn = next_lsn;
        Ok(records)
    }

    pub fn timing_snapshot(&self) -> WalTimingSnapshot {
        WalTimingSnapshot {
            persist_barriers: self.persist_barriers.load(Ordering::Relaxed),
            persist_records: self.persist_records.load(Ordering::Relaxed),
            persist_bytes: self.persist_bytes.load(Ordering::Relaxed),
            persist_ns: self.persist_ns.load(Ordering::Relaxed),
        }
    }

    /// Remove records covered by a durable snapshot while retaining any later
    /// tail. The replacement is atomic and the writer is rebound to the new
    /// inode before concurrent appenders can proceed.
    pub fn trim_prefix(&self, covered_lsn: u64) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let (records, _) = read_wal_internal(&self.path)?;
        let mut bytes = Vec::new();
        for record in records
            .into_iter()
            .filter(|record| record.lsn > covered_lsn)
        {
            bytes.extend_from_slice(&encode_record(&record)?);
        }
        crate::backend::atomic_write(&self.path, &bytes)?;
        state.file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(true)
            .open(&self.path)?;
        state.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Read every well-formed record from a WAL. The final torn record (if any) is
/// silently discarded.
pub fn read_wal<P: AsRef<Path>>(path: P) -> std::io::Result<Vec<WalRecord>> {
    read_wal_internal(path.as_ref()).map(|(records, _)| records)
}

fn read_wal_internal(path: &Path) -> std::io::Result<(Vec<WalRecord>, u64)> {
    let mut out = Vec::new();
    if !path.exists() {
        return Ok((out, 0));
    }
    let mut f = OpenOptions::new().read(true).open(path)?;
    let mut header = [0u8; 8];
    let mut valid_len = 0u64;
    let mut legacy_lsn = 1u64;
    loop {
        match f.read_exact(&mut header) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let crc = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        let mut buf = vec![0u8; len];
        match f.read_exact(&mut buf) {
            Ok(()) => {}
            Err(_) => break,
        }
        if crc32(&buf) != crc {
            break;
        }
        let record = match decode_record(&buf, legacy_lsn) {
            Some(record) => record,
            None => break,
        };
        legacy_lsn = legacy_lsn.max(record.lsn.saturating_add(1));
        out.push(record);
        valid_len = valid_len.saturating_add(8 + len as u64);
    }
    Ok((out, valid_len))
}

pub fn write_snapshot<P: AsRef<Path>>(path: P, snap: &MetadataSnapshot) -> std::io::Result<()> {
    write_snapshot_with_failpoint(path, snap, None)
}

pub fn write_snapshot_with_failpoint<P: AsRef<Path>>(
    path: P,
    snap: &MetadataSnapshot,
    failpoint: Option<crate::backend::AtomicWriteFailPoint>,
) -> std::io::Result<()> {
    let envelope = SnapshotEnvelope {
        magic: SNAPSHOT_MAGIC,
        version: SNAPSHOT_VERSION,
        snapshot: snap.clone(),
    };
    let bytes = bincode::serialize(&envelope)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize"))?;
    crate::backend::atomic_write_with_failpoint(path, &bytes, failpoint)
}

pub fn read_snapshot<P: AsRef<Path>>(path: P) -> std::io::Result<Option<MetadataSnapshot>> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(None);
    }
    let mut f = OpenOptions::new().read(true).open(path)?;
    let mut bytes = Vec::new();
    f.read_to_end(&mut bytes)?;
    if bytes.is_empty() {
        return Ok(None);
    }
    if let Ok(envelope) = bincode::deserialize::<SnapshotEnvelope>(&bytes) {
        if envelope.magic == SNAPSHOT_MAGIC && envelope.version == SNAPSHOT_VERSION {
            return Ok(Some(envelope.snapshot));
        }
    }
    let legacy = bincode::deserialize::<LegacyMetadataSnapshot>(&bytes)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode deserialize"))?;
    Ok(Some(legacy.into_current()))
}

fn encode_record(record: &WalRecord) -> std::io::Result<Vec<u8>> {
    let envelope = WalEnvelope {
        magic: WAL_MAGIC,
        version: WAL_VERSION,
        record: record.clone(),
    };
    let bytes = bincode::serialize(&envelope)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize"))?;
    let len = u32::try_from(bytes.len()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL record too large")
    })?;
    let crc = crc32(&bytes);
    let mut frame = Vec::with_capacity(8 + bytes.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&bytes);
    Ok(frame)
}

fn decode_record(bytes: &[u8], legacy_lsn: u64) -> Option<WalRecord> {
    if let Ok(envelope) = bincode::deserialize::<WalEnvelope>(bytes) {
        if envelope.magic == WAL_MAGIC && envelope.version == WAL_VERSION {
            if envelope.record.lsn == 0 || envelope.record.operation_id == 0 {
                return None;
            }
            return Some(envelope.record);
        }
    }
    bincode::deserialize::<LegacyMetaOp>(bytes)
        .ok()
        .map(|op| WalRecord {
            lsn: legacy_lsn,
            operation_id: legacy_lsn,
            op: op.into_current(),
        })
}

/// Exact pre-v2 on-disk metadata shape. Keep this private compatibility type
/// rather than making the current RPC/on-disk struct depend on serde defaults.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LegacyMetadata {
    mode: u32,
    uid: u32,
    gid: u32,
    nlink: u32,
    size: usize,
    atime: i64,
    mtime: i64,
    ctime: i64,
}

impl LegacyMetadata {
    fn into_current(self, ino: u64) -> Metadata {
        Metadata {
            ino,
            home_authority: None,
            home_generation: 0,
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            nlink: self.nlink,
            size: self.size,
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            symlink_target: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum LegacyMetaOp {
    Create {
        path: String,
        metadata: LegacyMetadata,
    },
    DirentAdd {
        parent: String,
        name: String,
        file_type: FileType,
    },
    DirentRemove {
        parent: String,
        name: String,
    },
    UpdateSize {
        path: String,
        new_size: usize,
    },
    Chmod {
        path: String,
        mode: u32,
    },
    Chown {
        path: String,
        uid: u32,
        gid: u32,
    },
    Touch {
        path: String,
        atime: i64,
        mtime: i64,
        ctime: i64,
    },
    Remove {
        path: String,
    },
    Rename {
        from: String,
        to: String,
    },
    SetNlink {
        path: String,
        nlink: u32,
    },
    Truncate {
        path: String,
        new_size: usize,
    },
}

impl LegacyMetaOp {
    fn into_current(self) -> MetaOp {
        match self {
            LegacyMetaOp::Create { path, metadata } => MetaOp::Create {
                path,
                metadata: metadata.into_current(0),
            },
            LegacyMetaOp::DirentAdd {
                parent,
                name,
                file_type,
            } => MetaOp::DirentAdd {
                parent,
                name,
                file_type,
            },
            LegacyMetaOp::DirentRemove { parent, name } => MetaOp::DirentRemove { parent, name },
            LegacyMetaOp::UpdateSize { path, new_size } => MetaOp::UpdateSize { path, new_size },
            LegacyMetaOp::Chmod { path, mode } => MetaOp::Chmod { path, mode },
            LegacyMetaOp::Chown { path, uid, gid } => MetaOp::Chown { path, uid, gid },
            LegacyMetaOp::Touch {
                path,
                atime,
                mtime,
                ctime,
            } => MetaOp::Touch {
                path,
                atime,
                mtime,
                ctime,
            },
            LegacyMetaOp::Remove { path } => MetaOp::Remove { path },
            LegacyMetaOp::Rename { from, to } => MetaOp::Rename { from, to },
            LegacyMetaOp::SetNlink { path, nlink } => MetaOp::SetNlink { path, nlink },
            LegacyMetaOp::Truncate { path, new_size } => MetaOp::Truncate { path, new_size },
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct LegacyMetadataSnapshot {
    entries: Vec<LegacySnapshotEntry>,
}

#[derive(Debug, Serialize, Deserialize)]
struct LegacySnapshotEntry {
    path: String,
    metadata: LegacyMetadata,
    dirents: Vec<(String, FileType)>,
}

impl LegacyMetadataSnapshot {
    fn into_current(self) -> MetadataSnapshot {
        let mut next_ino = 2u64;
        let entries: Vec<SnapshotEntry> = self
            .entries
            .into_iter()
            .map(|entry| {
                let ino = if entry.path == "/" {
                    1
                } else {
                    let ino = next_ino;
                    next_ino = next_ino.saturating_add(1);
                    ino
                };
                SnapshotEntry {
                    path: entry.path,
                    metadata: entry.metadata.into_current(ino),
                    dirents: entry.dirents,
                }
            })
            .collect();
        MetadataSnapshot {
            covered_lsn: 0,
            inode_states: entries
                .iter()
                .filter(|entry| entry.metadata.home_authority.is_none())
                .map(|entry| entry.metadata.clone())
                .collect(),
            entries,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::metadata::Metadata;

    #[test]
    fn wal_roundtrip_and_torn_record() {
        let dir = tempdir();
        let path = dir.join("wal");
        let wal = WalWriter::open(&path).unwrap();
        wal.append(&MetaOp::Create {
            path: "/a".into(),
            metadata: Metadata::new_file(0o644, 0, 0, 1234),
        })
        .unwrap();
        wal.append(&MetaOp::UpdateSize {
            path: "/a".into(),
            new_size: 42,
        })
        .unwrap();
        drop(wal);

        // Truncate the file mid-record to simulate a crash.
        let mut bytes = std::fs::read(&path).unwrap();
        let original_len = bytes.len();
        bytes.truncate(original_len - 3);
        std::fs::write(&path, &bytes).unwrap();

        let recovered = read_wal(&path).unwrap();
        assert_eq!(recovered.len(), 1);
        match &recovered[0].op {
            MetaOp::Create { path, .. } => assert_eq!(path, "/a"),
            _ => panic!("wrong record"),
        }
    }

    #[test]
    fn wal_timing_counts_the_actual_batch_barrier_once() {
        let dir = tempdir();
        let wal = WalWriter::open(dir.join("timed-wal")).unwrap();
        wal.append_batch(&[
            MetaOp::Create {
                path: "/a".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            },
            MetaOp::Create {
                path: "/b".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 2),
            },
        ])
        .unwrap();
        let timing = wal.timing_snapshot();
        assert_eq!(timing.persist_barriers, 1);
        assert_eq!(timing.persist_records, 2);
        assert!(timing.persist_bytes > 0);
        assert!(timing.persist_ns > 0);
    }

    #[test]
    fn snapshot_roundtrip() {
        let dir = tempdir();
        let path = dir.join("snap.bin");
        let snap = MetadataSnapshot {
            covered_lsn: 7,
            inode_states: vec![],
            entries: vec![SnapshotEntry {
                path: "/".into(),
                metadata: Metadata::new_dir(0o755, 0, 0, 7),
                dirents: vec![],
            }],
        };
        write_snapshot(&path, &snap).unwrap();
        let back = read_snapshot(&path).unwrap().unwrap();
        assert_eq!(back.entries.len(), 1);
        assert_eq!(back.entries[0].path, "/");
    }

    #[test]
    fn wal_records_have_monotonic_lsn_and_operation_ids() {
        let dir = tempdir();
        let path = dir.join("wal-monotonic");
        let wal = WalWriter::open(&path).unwrap();
        let first = wal
            .append(&MetaOp::Create {
                path: "/a".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            })
            .unwrap();
        let second = wal
            .append(&MetaOp::UpdateSize {
                path: "/a".into(),
                new_size: 1,
            })
            .unwrap();
        assert!(first.lsn < second.lsn);
        assert_ne!(first.operation_id, second.operation_id);
        drop(wal);

        let reopened = WalWriter::open(&path).unwrap();
        let third = reopened
            .append(&MetaOp::UpdateSize {
                path: "/a".into(),
                new_size: 2,
            })
            .unwrap();
        assert!(second.lsn < third.lsn);
        assert_ne!(second.operation_id, third.operation_id);
    }

    #[test]
    fn wal_batch_keeps_individual_replay_records_and_one_lsn_interval() {
        let dir = tempdir();
        let path = dir.join("wal-batch");
        let wal = WalWriter::open(&path).unwrap();
        let records = wal
            .append_batch(&[
                MetaOp::Create {
                    path: "/a".into(),
                    metadata: Metadata::new_file(0o644, 0, 0, 1),
                },
                MetaOp::Create {
                    path: "/b".into(),
                    metadata: Metadata::new_file(0o644, 0, 0, 1),
                },
            ])
            .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].lsn, records[0].lsn + 1);
        drop(wal);

        let replayed = read_wal(&path).unwrap();
        assert_eq!(replayed.len(), records.len());
        assert_eq!(
            replayed.iter().map(|record| record.lsn).collect::<Vec<_>>(),
            records.iter().map(|record| record.lsn).collect::<Vec<_>>()
        );
        assert!(matches!(
            &replayed[0].op,
            MetaOp::Create { path, .. } if path == "/a"
        ));
        assert!(matches!(
            &replayed[1].op,
            MetaOp::Create { path, .. } if path == "/b"
        ));
        let reopened = WalWriter::open(&path).unwrap();
        assert_eq!(
            reopened
                .append(&MetaOp::UpdateSize {
                    path: "/a".into(),
                    new_size: 7,
                })
                .unwrap()
                .lsn,
            records[1].lsn + 1
        );
    }

    #[test]
    fn checkpoint_trim_preserves_post_cut_wal_tail() {
        let dir = tempdir();
        let path = dir.join("wal-cut");
        let wal = WalWriter::open(&path).unwrap();
        let before = wal
            .append(&MetaOp::Create {
                path: "/before".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            })
            .unwrap();
        let after = wal
            .append(&MetaOp::Create {
                path: "/after".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 2),
            })
            .unwrap();

        wal.trim_prefix(before.lsn).unwrap();
        let tail = read_wal(&path).unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].lsn, after.lsn);
        assert!(matches!(
            &tail[0].op,
            MetaOp::Create { path, .. } if path == "/after"
        ));
    }

    #[test]
    fn wal_lsn_continues_after_fully_trimmed_checkpoint() {
        let dir = tempdir();
        let path = dir.join("wal-trimmed");
        let wal = WalWriter::open(&path).unwrap();
        let covered = wal
            .append(&MetaOp::Create {
                path: "/before".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            })
            .unwrap();
        wal.trim_prefix(covered.lsn).unwrap();
        drop(wal);

        let reopened = WalWriter::open_after(&path, covered.lsn).unwrap();
        let next = reopened
            .append(&MetaOp::Create {
                path: "/after".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 2),
            })
            .unwrap();
        assert!(next.lsn > covered.lsn);
        assert!(next.operation_id > covered.operation_id);
    }

    fn tempdir() -> std::path::PathBuf {
        let pid = std::process::id();
        let mut path = std::env::temp_dir();
        path.push(format!(
            "badfs-test-{}-{}",
            pid,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }
}

/// Standard CRC-32 (IEEE 802.3) used to detect torn writes.
pub(crate) fn crc32(data: &[u8]) -> u32 {
    static TABLE: once_cell::sync::Lazy<[u32; 256]> = once_cell::sync::Lazy::new(|| {
        let mut t = [0u32; 256];
        for i in 0..256u32 {
            let mut c = i;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    0xEDB88320 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            t[i as usize] = c;
        }
        t
    });
    let mut c: u32 = 0xFFFF_FFFF;
    for &b in data {
        c = TABLE[((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8);
    }
    c ^ 0xFFFF_FFFF
}
