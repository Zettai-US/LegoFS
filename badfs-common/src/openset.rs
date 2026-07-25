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
    /// Stable inode identity, when this server owns the namespace metadata for
    /// the opened path. Data-striping peers can still track only by path.
    file_id: Option<u64>,
    /// True once unlink has detached the path from the namespace; the storage
    /// hangs around until `holders` empties.
    unlinked: bool,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OpenRelease {
    pub path: String,
    pub file_id: Option<u64>,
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

    pub fn open(&self, path: &str, owner: u64, fd: i64, file_id: Option<u64>) {
        let mut map = self.by_path.lock().unwrap();
        let state = map.entry(path.to_owned()).or_default();
        if file_id.is_some() {
            state.file_id = file_id;
        }
        state.holders.insert((owner, fd));
    }

    /// Returns true if this close was the last reference and the file was
    /// previously unlinked (caller must now free data).
    pub fn close(&self, path: &str, owner: u64, fd: i64) -> Option<OpenRelease> {
        let mut map = self.by_path.lock().unwrap();
        let mut release = None;
        let mut path_file_id = None;
        let drop_path = if let Some(state) = map.get_mut(path) {
            state.holders.remove(&(owner, fd));
            path_file_id = state.file_id;
            if state.holders.is_empty() {
                if state.unlinked {
                    release = Some(OpenRelease {
                        path: path.to_owned(),
                        file_id: state.file_id,
                    });
                }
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
        if let Some(file_id) = path_file_id {
            let still_open = map
                .values()
                .any(|state| state.file_id == Some(file_id) && !state.holders.is_empty());
            if still_open {
                return None;
            }
        }
        release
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

    /// Mark every open path for the same stable file identity as unlinked.
    /// This handles rename-then-unlink: the opener may still close the old path
    /// while the namespace unlink arrives on the new path.
    pub fn unlink_file(&self, path: &str, file_id: u64) -> bool {
        let mut map = self.by_path.lock().unwrap();
        let mut matched = false;
        let mut has_open = false;
        let mut drop_paths = Vec::new();
        for (stored_path, state) in map.iter_mut() {
            if stored_path == path || state.file_id == Some(file_id) {
                matched = true;
                state.file_id = Some(file_id);
                if state.holders.is_empty() {
                    drop_paths.push(stored_path.clone());
                } else {
                    state.unlinked = true;
                    has_open = true;
                }
            }
        }
        for stored_path in drop_paths {
            map.remove(&stored_path);
        }
        if !matched {
            return true;
        }
        !has_open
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
    pub fn release_owner(&self, owner: u64) -> Vec<OpenRelease> {
        let mut map = self.by_path.lock().unwrap();
        let mut freeable = Vec::new();
        let mut drop_paths = Vec::new();
        for (path, state) in map.iter_mut() {
            state.holders.retain(|(o, _)| *o != owner);
            if state.holders.is_empty() {
                if state.unlinked {
                    freeable.push(OpenRelease {
                        path: path.clone(),
                        file_id: state.file_id,
                    });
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
        s.open("/a", 1, 100, Some(10));
        s.open("/a", 1, 101, Some(10));
        assert_eq!(s.unlink("/a"), false);
        assert!(s.is_unlinked("/a"));
        assert_eq!(s.close("/a", 1, 100), None);
        assert_eq!(
            s.close("/a", 1, 101),
            Some(OpenRelease {
                path: "/a".to_string(),
                file_id: Some(10)
            })
        );
    }

    #[test]
    fn unlink_with_no_opens_frees_immediately() {
        let s = OpenSet::new();
        assert_eq!(s.unlink("/b"), true);
    }

    #[test]
    fn release_owner_evicts_unlinked() {
        let s = OpenSet::new();
        s.open("/c", 1, 1, Some(12));
        assert_eq!(s.unlink("/c"), false);
        let freed = s.release_owner(1);
        assert_eq!(
            freed,
            vec![OpenRelease {
                path: "/c".to_string(),
                file_id: Some(12)
            }]
        );
    }

    #[test]
    fn unlink_after_rename_uses_stable_file_id() {
        let s = OpenSet::new();
        s.open("/old", 1, 7, Some(99));
        assert_eq!(s.unlink_file("/new", 99), false);
        assert_eq!(
            s.close("/old", 1, 7),
            Some(OpenRelease {
                path: "/old".to_string(),
                file_id: Some(99)
            })
        );
    }
}
