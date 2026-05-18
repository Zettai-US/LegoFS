//! Open-fd tracker on the server, used to honour unlink-while-open semantics.
//!
//! Linux keeps an unlinked file's data alive until the last `close(2)`. We
//! achieve the same by counting how many client opens reference each path.
//! `unlink` removes the path from the directory namespace immediately, but
//! actual data eviction is deferred until the open count drops to zero.
//!
//! Each open is identified by a `(owner, fd)` pair so a misbehaving client can't
//! decrement another client's count.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Debug, Default)]
struct PathState {
    /// (owner, client_fd) of every active opener.
    holders: HashSet<(u64, i64)>,
    /// True once unlink has detached the path from the namespace; the storage
    /// hangs around until `holders` empties.
    unlinked: bool,
}

#[derive(Debug, Default)]
pub struct OpenSet {
    by_path: Mutex<HashMap<String, PathState>>,
}

impl OpenSet {
    pub fn new() -> Self {
        Self {
            by_path: Mutex::new(HashMap::new()),
        }
    }

    pub fn open(&self, path: &str, owner: u64, fd: i64) {
        let mut map = self.by_path.lock().unwrap();
        map.entry(path.to_owned())
            .or_default()
            .holders
            .insert((owner, fd));
    }

    /// Returns true if this close was the last reference and the file was
    /// previously unlinked (caller must now free data).
    pub fn close(&self, path: &str, owner: u64, fd: i64) -> bool {
        let mut map = self.by_path.lock().unwrap();
        let mut should_free = false;
        let drop_path = if let Some(state) = map.get_mut(path) {
            state.holders.remove(&(owner, fd));
            if state.holders.is_empty() {
                should_free = state.unlinked;
                true
            } else {
                false
            }
        } else {
            false
        };
        if drop_path {
            map.remove(path);
        }
        should_free
    }

    /// Mark a path as unlinked. Returns true if the path has no open
    /// references and the caller should free data immediately.
    pub fn unlink(&self, path: &str) -> bool {
        let mut map = self.by_path.lock().unwrap();
        match map.get_mut(path) {
            None => true,
            Some(state) => {
                if state.holders.is_empty() {
                    map.remove(path);
                    true
                } else {
                    state.unlinked = true;
                    false
                }
            }
        }
    }

    pub fn open_count(&self, path: &str) -> usize {
        let map = self.by_path.lock().unwrap();
        map.get(path).map(|s| s.holders.len()).unwrap_or(0)
    }

    pub fn is_unlinked(&self, path: &str) -> bool {
        let map = self.by_path.lock().unwrap();
        map.get(path).map(|s| s.unlinked).unwrap_or(false)
    }

    /// Drop all opens belonging to `owner`, returning paths whose data should
    /// now be freed because they were unlinked and this was the last opener.
    pub fn release_owner(&self, owner: u64) -> Vec<String> {
        let mut map = self.by_path.lock().unwrap();
        let mut freeable = Vec::new();
        let mut drop_paths = Vec::new();
        for (path, state) in map.iter_mut() {
            state.holders.retain(|(o, _)| *o != owner);
            if state.holders.is_empty() {
                if state.unlinked {
                    freeable.push(path.clone());
                }
                drop_paths.push(path.clone());
            }
        }
        for p in drop_paths {
            map.remove(&p);
        }
        freeable
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlink_after_open_defers_free() {
        let s = OpenSet::new();
        s.open("/a", 1, 100);
        s.open("/a", 1, 101);
        assert_eq!(s.unlink("/a"), false);
        assert!(s.is_unlinked("/a"));
        assert_eq!(s.close("/a", 1, 100), false);
        assert_eq!(s.close("/a", 1, 101), true);
    }

    #[test]
    fn unlink_with_no_opens_frees_immediately() {
        let s = OpenSet::new();
        assert_eq!(s.unlink("/b"), true);
    }

    #[test]
    fn release_owner_evicts_unlinked() {
        let s = OpenSet::new();
        s.open("/c", 1, 1);
        assert_eq!(s.unlink("/c"), false);
        let freed = s.release_owner(1);
        assert_eq!(freed, vec!["/c".to_string()]);
    }
}
