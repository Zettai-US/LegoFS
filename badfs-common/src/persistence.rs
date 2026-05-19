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

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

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
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MetadataSnapshot {
    pub entries: Vec<SnapshotEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub path: String,
    pub metadata: Metadata,
    pub dirents: Vec<(String, FileType)>,
}

#[derive(Debug)]
pub struct WalWriter {
    file: Mutex<File>,
    path: PathBuf,
}

impl WalWriter {
    pub fn open<P: AsRef<Path>>(path: P) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)?;
        Ok(Self {
            file: Mutex::new(file),
            path,
        })
    }

    pub fn append(&self, op: &MetaOp) -> std::io::Result<()> {
        let bytes = bincode::serialize(op).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize")
        })?;
        let len = bytes.len() as u32;
        let crc = crc32(&bytes);
        let mut frame = Vec::with_capacity(8 + bytes.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&bytes);
        let mut f = self.file.lock().unwrap();
        f.write_all(&frame)?;
        // fsync to make the record durable before we return success upstream.
        let rc = unsafe { libc::fsync(f.as_raw_fd()) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn truncate(&self) -> std::io::Result<()> {
        let mut f = self.file.lock().unwrap();
        f.set_len(0)?;
        f.seek(SeekFrom::Start(0))?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Read every well-formed record from a WAL. The final torn record (if any) is
/// silently discarded.
pub fn read_wal<P: AsRef<Path>>(path: P) -> std::io::Result<Vec<MetaOp>> {
    let mut out = Vec::new();
    let path = path.as_ref();
    if !path.exists() {
        return Ok(out);
    }
    let mut f = OpenOptions::new().read(true).open(path)?;
    let mut header = [0u8; 8];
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
        match bincode::deserialize::<MetaOp>(&buf) {
            Ok(op) => out.push(op),
            Err(_) => break,
        }
    }
    Ok(out)
}

pub fn write_snapshot<P: AsRef<Path>>(path: P, snap: &MetadataSnapshot) -> std::io::Result<()> {
    let bytes = bincode::serialize(snap)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize"))?;
    crate::backend::atomic_write(path, &bytes)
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
    let snap = bincode::deserialize(&bytes)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode deserialize"))?;
    Ok(Some(snap))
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
        match &recovered[0] {
            MetaOp::Create { path, .. } => assert_eq!(path, "/a"),
            _ => panic!("wrong record"),
        }
    }

    #[test]
    fn snapshot_roundtrip() {
        let dir = tempdir();
        let path = dir.join("snap.bin");
        let snap = MetadataSnapshot {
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
fn crc32(data: &[u8]) -> u32 {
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
