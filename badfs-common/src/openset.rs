//! Open-fd tracker on the server, used to honour unlink-while-open semantics.
//!
//! Linux keeps an unlinked file's data alive until the last `close(2)`. We
//! achieve the same by counting how many client OFDs reference each stable
//! FileId. Legacy data paths retain path indexing, but lifecycle operations
//! never scan all open paths to find an inode.
//! `unlink` removes the path from the directory namespace immediately, but
//! actual data eviction is deferred until the open count drops to zero.
//!
//! Each open is identified by a `(owner, fd)` pair so a misbehaving client can't
//! decrement another client's count.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Debug, Default)]
struct PathState {
    /// (owner, OFD id) of every active opener.
    holders: HashSet<(u64, u64)>,
    /// True once unlink has detached the path from the namespace; the storage
    /// hangs around until `holders` empties.
    unlinked: bool,
}

#[derive(Debug, Default)]
struct FileState {
    holders: HashSet<(u64, u64)>,
    release_path: String,
    unlinked: bool,
}

#[derive(Debug, Default)]
struct OpenState {
    by_path: HashMap<String, PathState>,
    by_file: HashMap<u64, FileState>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct OpenRelease {
    pub path: String,
    pub file_id: Option<u64>,
}

#[derive(Debug, Default)]
pub struct OpenSet {
    state: Mutex<OpenState>,
}

impl OpenSet {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(OpenState::default()),
        }
    }

    pub fn open(&self, path: &str, owner: u64, ofd_id: u64, file_id: Option<u64>) {
        let mut open = self.state.lock().unwrap();
        if let Some(file_id) = file_id {
            let state = open.by_file.entry(file_id).or_default();
            if state.release_path.is_empty() {
                state.release_path = path.to_owned();
            }
            state.holders.insert((owner, ofd_id));
        } else {
            open.by_path
                .entry(path.to_owned())
                .or_default()
                .holders
                .insert((owner, ofd_id));
        }
    }

    /// Returns true if this close was the last reference and the file was
    /// previously unlinked (caller must now free data).
    pub fn close(
        &self,
        path: &str,
        owner: u64,
        ofd_id: u64,
        file_id: Option<u64>,
    ) -> Option<OpenRelease> {
        let mut open = self.state.lock().unwrap();
        if let Some(file_id) = file_id {
            let state = open.by_file.get_mut(&file_id)?;
            state.holders.remove(&(owner, ofd_id));
            if !state.holders.is_empty() {
                return None;
            }
            let release = state.unlinked.then(|| OpenRelease {
                path: state.release_path.clone(),
                file_id: Some(file_id),
            });
            open.by_file.remove(&file_id);
            return release;
        }

        let mut release = None;
        let drop_path = if let Some(state) = open.by_path.get_mut(path) {
            state.holders.remove(&(owner, ofd_id));
            if state.holders.is_empty() {
                if state.unlinked {
                    release = Some(OpenRelease {
                        path: path.to_owned(),
                        file_id: None,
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
            open.by_path.remove(path);
        }
        release
    }

    /// Mark a path as unlinked. Returns true if the path has no open
    /// references and the caller should free data immediately.
    pub fn unlink(&self, path: &str) -> bool {
        let mut open = self.state.lock().unwrap();
        match open.by_path.get_mut(path) {
            None => true,
            Some(state) => {
                if state.holders.is_empty() {
                    open.by_path.remove(path);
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
        let mut open = self.state.lock().unwrap();
        let Some(state) = open.by_file.get_mut(&file_id) else {
            return true;
        };
        state.release_path = path.to_owned();
        if state.holders.is_empty() {
            open.by_file.remove(&file_id);
            true
        } else {
            state.unlinked = true;
            false
        }
    }

    pub fn has_open_file(&self, file_id: u64) -> bool {
        self.state
            .lock()
            .unwrap()
            .by_file
            .get(&file_id)
            .is_some_and(|state| !state.holders.is_empty())
    }

    /// Validate an fd-scoped operation without scanning paths or other files.
    /// The holder tuple is the capability established by `open_path` and is
    /// shared by every dup alias of the same open file description.
    pub fn has_holder(&self, file_id: u64, owner: u64, ofd_id: u64) -> bool {
        self.state
            .lock()
            .unwrap()
            .by_file
            .get(&file_id)
            .is_some_and(|state| state.holders.contains(&(owner, ofd_id)))
    }

    pub fn open_count(&self, path: &str) -> usize {
        let open = self.state.lock().unwrap();
        open.by_path.get(path).map(|s| s.holders.len()).unwrap_or(0)
    }

    pub fn is_unlinked(&self, path: &str) -> bool {
        let open = self.state.lock().unwrap();
        open.by_path.get(path).is_some_and(|state| state.unlinked)
            || open
                .by_file
                .values()
                .any(|state| state.release_path == path && state.unlinked)
    }

    /// Drop all opens belonging to `owner`, returning paths whose data should
    /// now be freed because they were unlinked and this was the last opener.
    pub fn release_owner(&self, owner: u64) -> Vec<OpenRelease> {
        let mut open = self.state.lock().unwrap();
        let mut freeable = Vec::new();
        let mut drop_paths = Vec::new();
        for (path, state) in open.by_path.iter_mut() {
            state.holders.retain(|(o, _)| *o != owner);
            if state.holders.is_empty() {
                if state.unlinked {
                    freeable.push(OpenRelease {
                        path: path.clone(),
                        file_id: None,
                    });
                }
                drop_paths.push(path.clone());
            }
        }
        for p in drop_paths {
            open.by_path.remove(&p);
        }
        let mut drop_files = Vec::new();
        for (file_id, state) in open.by_file.iter_mut() {
            state.holders.retain(|(o, _)| *o != owner);
            if state.holders.is_empty() {
                if state.unlinked {
                    freeable.push(OpenRelease {
                        path: state.release_path.clone(),
                        file_id: Some(*file_id),
                    });
                }
                drop_files.push(*file_id);
            }
        }
        for file_id in drop_files {
            open.by_file.remove(&file_id);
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
        assert_eq!(s.unlink_file("/a", 10), false);
        assert!(s.is_unlinked("/a"));
        assert_eq!(s.close("/a", 1, 100, Some(10)), None);
        assert_eq!(
            s.close("/a", 1, 101, Some(10)),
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
        assert_eq!(s.unlink_file("/c", 12), false);
        let freed = s.release_owner(1);
        assert_eq!(
            freed,
            vec![OpenRelease {
                path: "/c".to_string(),
                file_id: Some(12),
            }]
        );
    }

    #[test]
    fn unlink_after_rename_uses_stable_file_id() {
        let s = OpenSet::new();
        s.open("/old", 1, 7, Some(99));
        assert_eq!(s.unlink_file("/new", 99), false);
        assert!(s.has_open_file(99));
        assert_eq!(
            s.close("/old", 1, 7, Some(99)),
            Some(OpenRelease {
                path: "/new".to_string(),
                file_id: Some(99)
            })
        );
        assert!(!s.has_open_file(99));
    }

    #[test]
    fn stable_file_index_does_not_confuse_same_path_or_ofd_across_files() {
        let s = OpenSet::new();
        s.open("/alias", 1, 7, Some(99));
        s.open("/alias", 1, 7, Some(100));
        assert!(!s.unlink_file("/renamed", 99));
        assert_eq!(s.close("/alias", 1, 7, Some(100)), None);
        assert_eq!(
            s.close("/alias", 1, 7, Some(99)),
            Some(OpenRelease {
                path: "/renamed".to_owned(),
                file_id: Some(99),
            })
        );
    }
}
