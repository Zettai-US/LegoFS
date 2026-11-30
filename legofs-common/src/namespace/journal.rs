//! New-format local namespace application journal. Cross-authority decisions
//! remain the authority transaction journal's responsibility. This log records
//! their local after-images and explicit authority-local file truncate decisions;
//! it never originates a second cross-authority commit decision.

use std::convert::TryInto;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::{Arc, Weak};

use bincode::Options;
use sha2::{Digest, Sha256};

use super::manifest::publish_new;
use super::{NamespaceBatch, NamespaceManifest, NamespaceShard};

// v2 makes target kind and mutation time mandatory in each dentry record.
// v1 is rejected before tail repair; it cannot reconstruct deletion timestamps.
// v4 adds explicit truncate decisions; old frames are never inferred as intents.
// v5 binds local control application to its namespace after-images atomically.
// v6 allows decided parent-only moves to retain permission epochs/handles.
const MAGIC: &[u8; 8] = b"LGNJ0006";
const HEADER_BYTES: usize = 44;
const FRAME_HEADER_BYTES: usize = 48;
const MAX_RECORD_BYTES: usize = 4 * 1024 * 1024;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn header(manifest: &NamespaceManifest, authority: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&authority.to_le_bytes());
    bytes.extend_from_slice(&manifest.fingerprint());
    bytes
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .with_limit(MAX_RECORD_BYTES as u64)
        .reject_trailing_bytes()
}

/// Exclusive local writer. An append/sync error poisons this instance: callers
/// must reopen and recover instead of treating uncertain publication as abort.
/// The OS lock prevents two cooperating processes writing the same shard file;
/// it is not a distributed fencing or power-loss persistence claim.
pub struct NamespaceJournal {
    file: File,
    state: NamespaceShard,
    failed: bool,
    recovered_tail_bytes: u64,
    accepted_hash: Sha256,
    writer_identity: Arc<()>,
    #[cfg(test)]
    prefix_scan_frames: std::sync::atomic::AtomicU64,
}

impl NamespaceJournal {
    pub fn create_new(
        path: &Path,
        manifest: NamespaceManifest,
        authority: u32,
    ) -> io::Result<Self> {
        NamespaceShard::new(manifest.clone(), authority)?;
        publish_new(path, &header(&manifest, authority))?;
        Self::open(path, manifest, authority)
    }

    /// Validate format and exact manifest identity before changing any bytes.
    /// A valid final incomplete frame is discarded under the exclusive lock;
    /// complete corrupt records, sequence gaps and semantic errors fail closed
    /// without modifying the file. Missing files are never created here.
    pub fn open(path: &Path, manifest: NamespaceManifest, authority: u32) -> io::Result<Self> {
        let mut state = NamespaceShard::new(manifest.clone(), authority)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Err(invalid("namespace journal is not a regular file"));
        }
        // SAFETY: file owns a live descriptor; flock stores no borrowed pointer.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut stored = [0u8; HEADER_BYTES];
        file.read_exact(&mut stored)?;
        if stored.as_slice() != header(&manifest, authority) {
            return Err(invalid(
                "namespace journal format, cluster, map or authority mismatch",
            ));
        }
        let mut accepted_hash = Sha256::new();
        accepted_hash.update(stored);
        let length = file.metadata()?.len();
        let mut accepted = HEADER_BYTES as u64;
        while accepted < length {
            if length - accepted < FRAME_HEADER_BYTES as u64 {
                break;
            }
            let mut frame = [0u8; FRAME_HEADER_BYTES];
            file.read_exact(&mut frame)?;
            let size = u32::from_le_bytes(frame[..4].try_into().unwrap());
            let complement = u32::from_le_bytes(frame[4..8].try_into().unwrap());
            let sequence = u64::from_le_bytes(frame[8..16].try_into().unwrap());
            if size == 0 || size as usize > MAX_RECORD_BYTES || complement != !size {
                return Err(invalid("invalid namespace journal record length"));
            }
            if state.sequence().checked_add(1) != Some(sequence) {
                return Err(invalid("namespace journal sequence discontinuity"));
            }
            let total = FRAME_HEADER_BYTES as u64 + u64::from(size);
            if length - accepted < total {
                break;
            }
            let mut payload = vec![0; size as usize];
            file.read_exact(&mut payload)?;
            let mut digest = Sha256::new();
            digest.update(&frame[..16]);
            digest.update(&payload);
            if digest.finalize().as_slice() != &frame[16..] {
                return Err(invalid("namespace journal checksum mismatch"));
            }
            let batch: NamespaceBatch = codec()
                .deserialize(&payload)
                .map_err(|_| invalid("invalid namespace journal batch encoding"))?;
            state.replay(sequence, &batch)?;
            accepted_hash.update(frame);
            accepted_hash.update(payload);
            accepted += total;
        }
        let recovered_tail_bytes = length - accepted;
        if recovered_tail_bytes != 0 {
            file.set_len(accepted)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(accepted))?;
        Ok(Self {
            file,
            state,
            failed: false,
            recovered_tail_bytes,
            accepted_hash,
            writer_identity: Arc::new(()),
            #[cfg(test)]
            prefix_scan_frames: std::sync::atomic::AtomicU64::new(0),
        })
    }

    pub fn state(&self) -> io::Result<&NamespaceShard> {
        if self.failed {
            return Err(invalid(
                "namespace journal requires recovery after I/O failure",
            ));
        }
        Ok(&self.state)
    }

    /// Digest the exact accepted header and frames through `sequence` for a
    /// recovery cut. Positional reads preserve the writer's append offset.
    /// This is a recovery-only scan, with bounded memory and no per-entry index.
    pub fn prefix_digest(&self, sequence: u64) -> io::Result<[u8; 32]> {
        Ok(self.prefix_digests(&[sequence])?[0])
    }

    /// Verify sorted historical cuts in a single forward scan. Memory grows
    /// with requested cuts, not journal history; duplicates are permitted.
    pub fn prefix_digests(&self, sequences: &[u64]) -> io::Result<Vec<[u8; 32]>> {
        let Some(&sequence) = sequences.last() else {
            return Ok(Vec::new());
        };
        if sequence > self.state()?.sequence() || sequences.windows(2).any(|pair| pair[0] > pair[1])
        {
            return Err(invalid("invalid namespace prefix cuts"));
        }
        let mut stored = [0u8; HEADER_BYTES];
        self.file.read_exact_at(&mut stored, 0)?;
        if stored.as_slice() != header(self.state.manifest(), self.state.authority()) {
            return Err(invalid("namespace prefix header changed"));
        }
        let mut digest = Sha256::new();
        digest.update(stored);
        let mut results = Vec::with_capacity(sequences.len());
        let mut wanted = sequences.iter().copied().peekable();
        while wanted.peek() == Some(&0) {
            results.push(digest.clone().finalize().into());
            wanted.next();
        }
        let mut offset = HEADER_BYTES as u64;
        for expected in 1..=sequence {
            #[cfg(test)]
            self.prefix_scan_frames
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut frame = [0u8; FRAME_HEADER_BYTES];
            self.file.read_exact_at(&mut frame, offset)?;
            let size = u32::from_le_bytes(frame[..4].try_into().unwrap());
            if size == 0
                || size as usize > MAX_RECORD_BYTES
                || u32::from_le_bytes(frame[4..8].try_into().unwrap()) != !size
                || u64::from_le_bytes(frame[8..16].try_into().unwrap()) != expected
            {
                return Err(invalid("namespace prefix frame changed"));
            }
            let mut payload = vec![0; size as usize];
            self.file
                .read_exact_at(&mut payload, offset + FRAME_HEADER_BYTES as u64)?;
            let mut checksum = Sha256::new();
            checksum.update(&frame[..16]);
            checksum.update(&payload);
            if checksum.finalize().as_slice() != &frame[16..] {
                return Err(invalid("namespace prefix checksum mismatch"));
            }
            digest.update(frame);
            digest.update(payload);
            offset += FRAME_HEADER_BYTES as u64 + u64::from(size);
            while wanted.peek() == Some(&expected) {
                results.push(digest.clone().finalize().into());
                wanted.next();
            }
        }
        Ok(results)
    }

    /// In-memory digest of this writer's durably accepted append-only stream.
    /// Recovery still validates historical prefixes from disk. No historical
    /// hash index is retained; update work is linear only in the new frame.
    pub fn accepted_cut(&self) -> io::Result<(u64, [u8; 32])> {
        Ok((
            self.state()?.sequence(),
            self.accepted_hash.clone().finalize().into(),
        ))
    }

    #[cfg(test)]
    pub(super) fn prefix_scan_frames(&self) -> u64 {
        self.prefix_scan_frames
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn writer_token(&self) -> Weak<()> {
        Arc::downgrade(&self.writer_identity)
    }

    pub fn recovered_tail_bytes(&self) -> u64 {
        self.recovered_tail_bytes
    }

    pub fn append(&mut self, batch: &NamespaceBatch) -> io::Result<u64> {
        self.state()?.check(batch)?;
        let sequence = self.state.sequence() + 1;
        // Bound serialization before allocating; serialize's limit alone does
        // not necessarily constrain the size of its returned Vec.
        let size = codec()
            .serialized_size(batch)
            .map_err(|_| invalid("namespace batch exceeds codec limit"))?;
        if size == 0 || size > MAX_RECORD_BYTES as u64 {
            return Err(invalid("namespace batch exceeds journal record limit"));
        }
        let payload = codec()
            .serialize(batch)
            .map_err(|_| invalid("cannot encode namespace batch"))?;
        let size = payload.len() as u32;
        let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
        frame.extend_from_slice(&size.to_le_bytes());
        frame.extend_from_slice(&(!size).to_le_bytes());
        frame.extend_from_slice(&sequence.to_le_bytes());
        let mut digest = Sha256::new();
        digest.update(&frame);
        digest.update(&payload);
        frame.extend_from_slice(&digest.finalize());
        frame.extend_from_slice(&payload);
        self.failed = true;
        self.file.write_all(&frame)?;
        self.file.sync_data()?;
        self.state.replay(sequence, batch)?;
        self.accepted_hash.update(&frame);
        self.failed = false;
        Ok(sequence)
    }
}
