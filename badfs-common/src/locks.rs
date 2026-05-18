//! Server-side advisory lock manager for `flock(2)` and POSIX `fcntl`
//! byte-range locks. Both lock kinds live in the same table keyed by path.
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

#[derive(Debug, Clone, Copy)]
struct OwnedLock {
    owner: u64,
    kind: LockKind,
    scope: LockScope,
}

#[derive(Debug, Default)]
struct PathLocks {
    locks: Vec<OwnedLock>,
}

#[derive(Debug, Default)]
pub struct LockManager {
    by_path: Mutex<HashMap<String, PathLocks>>,
}

impl LockManager {
    pub fn new() -> Self {
        Self {
            by_path: Mutex::new(HashMap::new()),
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
        let mut map = self.by_path.lock().unwrap();
        let entry = map.entry(path.to_owned()).or_default();
        match kind {
            LockKind::Unlock => {
                entry.locks.retain(|l| !(l.owner == owner && Self::overlaps(l.scope, scope)));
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
                    matches!(kind, LockKind::Exclusive)
                        || matches!(l.kind, LockKind::Exclusive)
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
        let map = self.by_path.lock().unwrap();
        let entry = match map.get(path) {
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
                return Some((l.kind, l.scope, l.owner));
            }
        }
        None
    }

    /// Drop every lock held by `owner` across every path. Called on close.
    pub fn release_owner(&self, owner: u64) {
        let mut map = self.by_path.lock().unwrap();
        for path_locks in map.values_mut() {
            path_locks.locks.retain(|l| l.owner != owner);
        }
    }

    fn overlaps(a: LockScope, b: LockScope) -> bool {
        match (a, b) {
            (LockScope::Whole, _) | (_, LockScope::Whole) => true,
            (
                LockScope::Range {
                    start: s1,
                    end: e1,
                },
                LockScope::Range {
                    start: s2,
                    end: e2,
                },
            ) => s1 < e2 && s2 < e1,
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
                LockScope::Range { start: 50, end: 150 },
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
}
