//! New-format local namespace application journal. Cross-authority decisions
//! remain the authority transaction journal's responsibility; this log records
//! their local after-images, not a second independent commit decision.

use std::convert::TryInto;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;

use bincode::Options;
use sha2::{Digest, Sha256};

use super::manifest::publish_new;
use super::{NamespaceBatch, NamespaceManifest, NamespaceShard};

// v2 makes target kind and mutation time mandatory in each dentry record.
// v1 is rejected before tail repair; it cannot reconstruct deletion timestamps.
const MAGIC: &[u8; 8] = b"LGNJ0002";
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
        self.failed = false;
        Ok(sequence)
    }
}
