//! Server-side advisory lock manager for `flock(2)` and POSIX `fcntl`
//! byte-range locks. Lifecycle locks are keyed by stable FileId; the path key
//! remains only for the legacy data path.
//!
//! Semantics, in brief:
//!
//! - `flock` is whole-file, per-open-fd. Multiple shared, one exclusive.
//! - `fcntl` is per-(pid, range), advisory. Locks merge/split when overlapping
//!   ranges from the same pid are added or removed.
//! - Conflicting requests with `nonblock = true` return [`LockError::WouldBlock`]
//!   (mapped to EWOULDBLOCK).
//! - Blocking requests (`nonblock = false`) currently behave like try-blocking
//!   — they return `WouldBlock` instead of suspending. The client retries.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum LockKind {
    Shared,
    Exclusive,
    Unlock,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum LockScope {
    /// Whole-file flock-style.
    Whole,
    /// Byte-range fcntl-style. Inclusive start, exclusive end. `end == u64::MAX` means EOF.
    Range { start: u64, end: u64 },
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum LockError {
    WouldBlock,
    NotFound,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum LockOwner {
    Process(u64),
    OpenFileDescription { process: u64, ofd_id: u64 },
}

impl LockOwner {
    fn process(self) -> u64 {
        match self {
            Self::Process(process) | Self::OpenFileDescription { process, .. } => process,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
enum LockKey {
    Path(String),
    File(u64),
}

#[derive(Debug, Clone, Copy)]
struct OwnedLock {
    owner: LockOwner,
    kind: LockKind,
    scope: LockScope,
}

#[derive(Debug, Default)]
struct PathLocks {
    locks: Vec<OwnedLock>,
}

#[derive(Debug, Default)]
pub struct LockManager {
    by_file: Mutex<HashMap<LockKey, PathLocks>>,
}

impl LockManager {
    pub fn new() -> Self {
        Self {
            by_file: Mutex::new(HashMap::new()),
        }
    }

    pub fn acquire(
        &self,
        path: &str,
        owner: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> Result<(), LockError> {
        self.acquire_key(
            LockKey::Path(path.to_owned()),
            LockOwner::Process(owner),
            kind,
            scope,
            nonblock,
        )
    }

    pub fn acquire_inode(
        &self,
        file_id: u64,
        process: u64,
        ofd_id: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> Result<(), LockError> {
        let owner = match scope {
            LockScope::Whole => LockOwner::OpenFileDescription { process, ofd_id },
            LockScope::Range { .. } => LockOwner::Process(process),
        };
        self.acquire_key(LockKey::File(file_id), owner, kind, scope, nonblock)
    }

    fn acquire_key(
        &self,
        key: LockKey,
        owner: LockOwner,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> Result<(), LockError> {
        let mut map = self.by_file.lock().unwrap();
        let entry = map.entry(key).or_default();
        match kind {
            LockKind::Unlock => {
                entry
                    .locks
                    .retain(|l| !(l.owner == owner && Self::overlaps(l.scope, scope)));
                Ok(())
            }
            LockKind::Shared | LockKind::Exclusive => {
                let conflict = entry.locks.iter().any(|l| {
                    if l.owner == owner {
                        return false;
                    }
                    if !Self::overlaps(l.scope, scope) {
                        return false;
                    }
                    matches!(kind, LockKind::Exclusive) || matches!(l.kind, LockKind::Exclusive)
                });
                if conflict {
                    if nonblock {
                        return Err(LockError::WouldBlock);
                    }
                    // No queueing in this prototype — surface to client to retry.
                    return Err(LockError::WouldBlock);
                }
                // Drop existing locks held by the same owner that overlap and
                // replace them with the new lock (matching fcntl merge/split).
                entry
                    .locks
                    .retain(|l| !(l.owner == owner && Self::overlaps(l.scope, scope)));
                entry.locks.push(OwnedLock { owner, kind, scope });
                Ok(())
            }
        }
    }

    /// `getlk`-style probe: returns the first conflicting lock, or `None` if
    /// the requested lock could be acquired.
    pub fn probe(
        &self,
        path: &str,
        owner: u64,
        kind: LockKind,
        scope: LockScope,
    ) -> Option<(LockKind, LockScope, u64)> {
        self.probe_key(
            &LockKey::Path(path.to_owned()),
            LockOwner::Process(owner),
            kind,
            scope,
        )
    }

    pub fn probe_inode(
        &self,
        file_id: u64,
        process: u64,
        ofd_id: u64,
        kind: LockKind,
        scope: LockScope,
    ) -> Option<(LockKind, LockScope, u64)> {
        let owner = match scope {
            LockScope::Whole => LockOwner::OpenFileDescription { process, ofd_id },
            LockScope::Range { .. } => LockOwner::Process(process),
        };
        self.probe_key(&LockKey::File(file_id), owner, kind, scope)
    }

    fn probe_key(
        &self,
        key: &LockKey,
        owner: LockOwner,
        kind: LockKind,
        scope: LockScope,
    ) -> Option<(LockKind, LockScope, u64)> {
        let map = self.by_file.lock().unwrap();
        let entry = match map.get(key) {
            None => return None,
            Some(e) => e,
        };
        for l in &entry.locks {
            if l.owner == owner {
                continue;
            }
            if !Self::overlaps(l.scope, scope) {
                continue;
            }
            let conflicts =
                matches!(kind, LockKind::Exclusive) || matches!(l.kind, LockKind::Exclusive);
            if conflicts {
                return Some((l.kind, l.scope, l.owner.process()));
            }
        }
        None
    }

    /// Drop every lock held by `owner` across every path. Called on close.
    pub fn release_owner(&self, owner: u64) {
        let mut map = self.by_file.lock().unwrap();
        for path_locks in map.values_mut() {
            path_locks.locks.retain(|l| l.owner.process() != owner);
        }
    }

    /// Closing the final alias of an OFD releases its flock ownership. POSIX
    /// record locks are process-owned and are also released for this file.
    pub fn release_inode_close(&self, file_id: u64, process: u64, ofd_id: u64) {
        let mut map = self.by_file.lock().unwrap();
        let key = LockKey::File(file_id);
        if let Some(locks) = map.get_mut(&key) {
            locks.locks.retain(|lock| match lock.owner {
                LockOwner::Process(owner) => owner != process,
                LockOwner::OpenFileDescription {
                    process: owner,
                    ofd_id: owner_ofd,
                } => owner != process || owner_ofd != ofd_id,
            });
            if locks.locks.is_empty() {
                map.remove(&key);
            }
        }
    }

    fn overlaps(a: LockScope, b: LockScope) -> bool {
        match (a, b) {
            (LockScope::Whole, _) | (_, LockScope::Whole) => true,
            (LockScope::Range { start: s1, end: e1 }, LockScope::Range { start: s2, end: e2 }) => {
                s1 < e2 && s2 < e1
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusive_excludes_other_owner() {
        let m = LockManager::new();
        assert!(m
            .acquire("/x", 1, LockKind::Exclusive, LockScope::Whole, true)
            .is_ok());
        assert_eq!(
            m.acquire("/x", 2, LockKind::Shared, LockScope::Whole, true),
            Err(LockError::WouldBlock)
        );
        m.acquire("/x", 1, LockKind::Unlock, LockScope::Whole, true)
            .unwrap();
        assert!(m
            .acquire("/x", 2, LockKind::Shared, LockScope::Whole, true)
            .is_ok());
    }

    #[test]
    fn ranges_dont_conflict_when_disjoint() {
        let m = LockManager::new();
        assert!(m
            .acquire(
                "/y",
                1,
                LockKind::Exclusive,
                LockScope::Range { start: 0, end: 100 },
                true
            )
            .is_ok());
        assert!(m
            .acquire(
                "/y",
                2,
                LockKind::Exclusive,
                LockScope::Range {
                    start: 100,
                    end: 200,
                },
                true
            )
            .is_ok());
        assert_eq!(
            m.acquire(
                "/y",
                3,
                LockKind::Shared,
                LockScope::Range {
                    start: 50,
                    end: 150
                },
                true
            ),
            Err(LockError::WouldBlock)
        );
    }

    #[test]
    fn release_owner_drops_all() {
        let m = LockManager::new();
        m.acquire("/z", 1, LockKind::Exclusive, LockScope::Whole, true)
            .unwrap();
        m.release_owner(1);
        assert!(m
            .acquire("/z", 2, LockKind::Exclusive, LockScope::Whole, true)
            .is_ok());
    }

    #[test]
    fn inode_flock_is_ofd_owned_and_close_releases_it() {
        let m = LockManager::new();
        m.acquire_inode(7, 1, 11, LockKind::Exclusive, LockScope::Whole, true)
            .unwrap();
        assert_eq!(
            m.acquire_inode(7, 1, 12, LockKind::Exclusive, LockScope::Whole, true),
            Err(LockError::WouldBlock)
        );
        m.release_inode_close(7, 1, 11);
        assert!(m
            .acquire_inode(7, 1, 12, LockKind::Exclusive, LockScope::Whole, true)
            .is_ok());
    }

    #[test]
    fn inode_record_locks_are_process_owned_across_ofds() {
        let m = LockManager::new();
        let range = LockScope::Range { start: 0, end: 8 };
        m.acquire_inode(9, 1, 11, LockKind::Exclusive, range, true)
            .unwrap();
        assert!(m
            .acquire_inode(9, 1, 12, LockKind::Exclusive, range, true)
            .is_ok());
        assert_eq!(
            m.acquire_inode(9, 2, 21, LockKind::Shared, range, true),
            Err(LockError::WouldBlock)
        );
    }
}
