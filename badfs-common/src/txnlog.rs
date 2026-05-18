//! Client-side cross-server transaction log.
//!
//! Multi-server operations (most notably `unlink`, which has to touch every
//! server, and `rename`, which can touch two) execute in three phases:
//!
//! 1. Append a `Begin { txn_id, op }` record to a per-client log on disk,
//!    fsync.
//! 2. Issue the per-server RPCs.
//! 3. Append a `Commit { txn_id }` record, fsync. Periodically truncate the
//!    log when it grows large.
//!
//! On startup the client loads the log; for each `Begin` without a matching
//! `Commit`, the operation is retried (idempotently — `Remove` of a missing
//! path is fine, `Rename` of a still-present source is fine).
//!
//! This isn't full 2PC; it gives durable retry-on-restart for operations the
//! client is meant to drive to completion, which is what the README's
//! "cross-server transaction log" gap is about.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Operation kinds that we log. `Cred` is intentionally not serialized — on
/// recovery we use the recovering process's own credentials, which matches
/// "operation finished on behalf of the user that started it."
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum TxnOp {
    UnlinkAll { path: String },
    Rename { from: String, to: String },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
enum Record {
    Begin { txn_id: u64, op: TxnOp },
    Commit { txn_id: u64 },
}

pub struct TxnLog {
    file: Mutex<File>,
    path: PathBuf,
    next_id: AtomicU64,
}

impl TxnLog {
    /// Open or create a per-client log at `path`. Pending transactions are
    /// returned and should be replayed before the client starts serving
    /// syscalls.
    pub fn open(path: PathBuf) -> std::io::Result<(Self, Vec<(u64, TxnOp)>)> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let pending = Self::read_pending(&path).unwrap_or_default();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)?;
        let max_id = pending.iter().map(|(id, _)| *id).max().unwrap_or(0);
        Ok((
            Self {
                file: Mutex::new(file),
                path,
                next_id: AtomicU64::new(max_id + 1),
            },
            pending,
        ))
    }

    pub fn begin(&self, op: TxnOp) -> std::io::Result<u64> {
        let txn_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.append(&Record::Begin { txn_id, op })?;
        Ok(txn_id)
    }

    pub fn commit(&self, txn_id: u64) -> std::io::Result<()> {
        self.append(&Record::Commit { txn_id })
    }

    fn append(&self, record: &Record) -> std::io::Result<()> {
        let bytes = bincode::serialize(record).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize")
        })?;
        let len = bytes.len() as u32;
        let mut frame = Vec::with_capacity(4 + bytes.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&bytes);
        let mut f = self.file.lock().unwrap();
        f.write_all(&frame)?;
        let rc = unsafe { libc::fsync(f.as_raw_fd()) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn read_pending(path: &PathBuf) -> std::io::Result<Vec<(u64, TxnOp)>> {
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut f = OpenOptions::new().read(true).open(path)?;
        f.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        let mut cursor = 0usize;
        let mut begins: HashMap<u64, TxnOp> = HashMap::new();
        while cursor + 4 <= buf.len() {
            let len = u32::from_le_bytes([
                buf[cursor],
                buf[cursor + 1],
                buf[cursor + 2],
                buf[cursor + 3],
            ]) as usize;
            cursor += 4;
            if cursor + len > buf.len() {
                break;
            }
            let rec: Record = match bincode::deserialize(&buf[cursor..cursor + len]) {
                Ok(r) => r,
                Err(_) => break,
            };
            cursor += len;
            match rec {
                Record::Begin { txn_id, op } => {
                    begins.insert(txn_id, op);
                }
                Record::Commit { txn_id } => {
                    begins.remove(&txn_id);
                }
            }
        }
        let mut pending: Vec<(u64, TxnOp)> = begins.into_iter().collect();
        pending.sort_by_key(|(id, _)| *id);
        Ok(pending)
    }

    /// Rewrite the log keeping only Begin records that haven't yet committed.
    /// Run periodically to keep the file bounded.
    pub fn compact(&self) -> std::io::Result<()> {
        let mut f = self.file.lock().unwrap();
        let pending = Self::read_pending(&self.path)?;
        let tmp = self.path.with_extension("tmp");
        {
            let mut out = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            for (txn_id, op) in pending {
                let rec = Record::Begin { txn_id, op };
                let bytes = bincode::serialize(&rec).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode serialize")
                })?;
                let len = bytes.len() as u32;
                out.write_all(&len.to_le_bytes())?;
                out.write_all(&bytes)?;
            }
            let rc = unsafe { libc::fsync(out.as_raw_fd()) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        std::fs::rename(&tmp, &self.path)?;
        // Reopen for append; the old fd points at a swapped-out inode.
        *f = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir() -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "badfs-txn-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn commit_clears_pending() {
        let dir = tempdir();
        let path = dir.join("txn.log");
        let (log, pending) = TxnLog::open(path.clone()).unwrap();
        assert!(pending.is_empty());
        let id = log
            .begin(TxnOp::UnlinkAll {
                path: "/a".into(),
            })
            .unwrap();
        log.commit(id).unwrap();
        drop(log);
        let (_, pending) = TxnLog::open(path).unwrap();
        assert!(pending.is_empty());
    }

    #[test]
    fn uncommitted_is_returned_for_replay() {
        let dir = tempdir();
        let path = dir.join("txn.log");
        let (log, _) = TxnLog::open(path.clone()).unwrap();
        log.begin(TxnOp::UnlinkAll {
            path: "/x".into(),
        })
        .unwrap();
        log.begin(TxnOp::Rename {
            from: "/y".into(),
            to: "/z".into(),
        })
        .unwrap();
        drop(log);
        let (_, pending) = TxnLog::open(path).unwrap();
        assert_eq!(pending.len(), 2);
        match &pending[0].1 {
            TxnOp::UnlinkAll { path } => assert_eq!(path, "/x"),
            _ => panic!(),
        }
    }

    #[test]
    fn compaction_drops_committed_records() {
        let dir = tempdir();
        let path = dir.join("txn.log");
        let (log, _) = TxnLog::open(path.clone()).unwrap();
        let a = log
            .begin(TxnOp::UnlinkAll {
                path: "/a".into(),
            })
            .unwrap();
        log.commit(a).unwrap();
        log.begin(TxnOp::UnlinkAll {
            path: "/b".into(),
        })
        .unwrap();
        log.compact().unwrap();
        let len_after = std::fs::metadata(&path).unwrap().len();
        // Should contain only the /b record + frame header (4 bytes).
        assert!(len_after > 0 && len_after < 200);
        let (_, pending) = TxnLog::open(path).unwrap();
        assert_eq!(pending.len(), 1);
    }
}
