use super::metadata::Metadata;
use super::metadata_wrapper::MetadataWrapper as MetadataWrapperTrait;
use crate::file::FileType;
use crate::metadata::metadata_wrapper::RWLockMetadataWrapper;
use crate::persistence::{MetaOp, MetadataSnapshot, SnapshotEntry, WalWriter};

use bytes::BufMut;
use std::sync::Arc;

pub trait MetadataStorage
where
    Self: Debug,
{
    type MetadataWrapper: MetadataWrapperTrait;
    fn new() -> Self;
    fn get_parent_path(self_path: &str) -> Option<(&str, &str)> {
        let path = self_path.trim_end_matches('/');
        if path.is_empty() || path == "/" {
            return None;
        }
        match path.rfind('/') {
            Some(0) => Some(("/", &path[1..])),
            Some(value) => Some((&path[..value], &path[value + 1..])),
            None => None,
        }
    }

    fn inner_create(&self, key: &str, value: Metadata) -> ();
    fn inner_read(&self, key: &str) -> Option<Self::MetadataWrapper>;
    fn inner_remove(&self, key: &str) -> ();
    fn inner_dirent_create(&self, parent_path: &str, dirent_filename: &str, filetype: FileType);
    fn inner_dirent_read(&self, parent_path: &str) -> Vec<(String, FileType)>;
    fn inner_dirent_remove(&self, parent_path: &str, dirent_filename: &str);

    fn update_size(&self, key: &str, new_size: usize);

    fn create(&self, path: &str, metadata: Metadata) -> () {
        let file_type = metadata.get_file_type();
        self.inner_create(path, metadata);
        let parent_path = Self::get_parent_path(path);
        if let Some((parent_path, dirent_filename)) = parent_path {
            self.inner_dirent_create(parent_path, dirent_filename, file_type)
        }
    }

    fn read(&self, path: &str) -> Option<Metadata> {
        let data = self.inner_read(path)?;
        Some(data.access_ref(|metadata| metadata.clone()))
    }

    fn fetch_file_type(&self, path: &str) -> Option<FileType> {
        let data = self.inner_read(path)?;
        Some(data.access_ref(|metadata| metadata.get_file_type()))
    }

    fn remove(&self, path: &str) {
        if let Some((parent_path, dirent_filename)) = Self::get_parent_path(path) {
            self.inner_dirent_remove(parent_path, dirent_filename)
        }
        self.inner_remove(path);
    }

    fn read_dirents(&self, path: &str) -> Vec<u8> {
        let result = self.inner_dirent_read(path);
        let mut bytes_result: Vec<u8> = Vec::with_capacity(result.len() * 16);

        for (name, file_type) in result {
            debug_assert!(name.len() <= 255);
            bytes_result.put_u8(file_type as u8);
            bytes_result.put_u8(name.len() as u8);
            bytes_result.put_slice(name.as_bytes());
        }
        bytes_result
    }
}

use dashmap::DashMap;
use std::fmt::Debug;
use std::time::SystemTime;

#[derive(Debug)]
pub struct DashMapMetadataStorage<MetadataWrapper> {
    metadata_storage: DashMap<String, MetadataWrapper>,
    wal: Option<Arc<WalWriter>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::{read_snapshot, read_wal, write_snapshot, WalWriter};

    fn tempdir() -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "badfs-meta-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn metadata_recovery_via_wal() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");

        // Stage 1: simulate a running server.
        let mut s1 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        s1.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        s1.create_logged("/x", Metadata::new_file(0o644, 100, 200, 42));
        s1.update_size_logged("/x", 17);
        s1.chmod_logged("/x", 0o755);
        drop(s1);

        // Stage 2: a new instance replays the WAL.
        let s2 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for op in read_wal(&wal_path).unwrap() {
            s2.replay_op(&op);
        }
        let m = s2.read("/x").expect("path should reappear after replay");
        assert_eq!(m.uid, 100);
        assert_eq!(m.size, 17);
        assert_eq!(m.mode & 0o777, 0o755);
    }

    #[test]
    fn snapshot_then_wal_replay() {
        let dir = tempdir();
        let snap_path = dir.join("metadata.snap");
        let wal_path = dir.join("metadata.wal");

        let mut s1 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        s1.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        s1.create_logged("/a", Metadata::new_file(0o644, 0, 0, 1));
        // Promote everything so far to a snapshot, then keep writing.
        let snap = s1.snapshot();
        write_snapshot(&snap_path, &snap).unwrap();
        s1.wal().unwrap().truncate().unwrap();
        s1.create_logged("/b", Metadata::new_file(0o600, 0, 0, 2));
        s1.update_size_logged("/b", 99);
        drop(s1);

        // Recover.
        let s2 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        if let Some(snap) = read_snapshot(&snap_path).unwrap() {
            s2.restore_snapshot(&snap);
        }
        for op in read_wal(&wal_path).unwrap() {
            s2.replay_op(&op);
        }
        assert!(s2.read("/a").is_some());
        let b = s2.read("/b").expect("/b should be present after replay");
        assert_eq!(b.size, 99);
    }

    #[test]
    fn root_children_are_listed_without_leading_slash() {
        let s = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        s.create("/io500", Metadata::new_dir(0o755, 0, 0, 1));
        let entries = s.inner_dirent_read("/");
        assert!(entries
            .iter()
            .any(|(name, file_type)| name == "io500" && *file_type == FileType::Directory));
    }
}

impl MetadataStorage for DashMapMetadataStorage<RWLockMetadataWrapper> {
    type MetadataWrapper = RWLockMetadataWrapper;

    fn new() -> Self {
        let result: Self = DashMapMetadataStorage {
            metadata_storage: DashMap::new(),
            wal: None,
        };
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        result.create("/", Metadata::new_dir(0o755, 0, 0, time));
        result
    }

    fn inner_create(&self, key: &str, value: Metadata) -> () {
        self.metadata_storage
            .insert(key.into(), RWLockMetadataWrapper::new(value));
    }

    fn inner_read(&self, key: &str) -> Option<Self::MetadataWrapper> {
        let result = self.metadata_storage.get(key);
        match result {
            None => None,
            Some(wrapper) => Some(wrapper.value().clone()),
        }
    }

    fn inner_remove(&self, key: &str) -> () {
        self.metadata_storage.remove(key);
    }

    fn inner_dirent_create(&self, parent_path: &str, dirent_filename: &str, filetype: FileType) {
        let result = self.metadata_storage.get(parent_path);
        if let Some(result) = result {
            let result = result.value();
            result.access_dirent_mut(|set| {
                set.insert(dirent_filename.into(), filetype);
            })
        }
    }

    fn inner_dirent_read(&self, parent_path: &str) -> Vec<(String, FileType)> {
        let result = self.metadata_storage.get(parent_path);
        if let Some(result) = result {
            let result = result.value();
            return result.access_dirent_ref(|map| {
                map.iter()
                    .map(|(k, v)| (k.to_owned(), v.clone()))
                    .collect::<Vec<_>>()
            });
        }
        return Vec::new();
    }

    fn inner_dirent_remove(&self, parent_path: &str, dirent_filename: &str) {
        let result = self.metadata_storage.get(parent_path);
        if let Some(result) = result {
            let result = result.value();
            result.access_dirent_mut(|set| {
                set.remove(dirent_filename);
            })
        }
    }

    fn update_size(&self, key: &str, new_size: usize) {
        let result = self.metadata_storage.get(key);
        if let Some(result) = result {
            result.access_mut(|metadata| {
                if metadata.size < new_size {
                    metadata.size = new_size
                }
            })
        }
    }
}

impl DashMapMetadataStorage<RWLockMetadataWrapper> {
    pub fn attach_wal(&mut self, wal: Arc<WalWriter>) {
        self.wal = Some(wal);
    }

    pub fn wal(&self) -> Option<&Arc<WalWriter>> {
        self.wal.as_ref()
    }

    fn log(&self, op: MetaOp) {
        if let Some(wal) = &self.wal {
            if let Err(e) = wal.append(&op) {
                log::error!("WAL append failed: {}", e);
            }
        }
    }

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64
    }

    /// Create + log. The caller is responsible for setting nlink correctly.
    pub fn create_logged(&self, path: &str, metadata: Metadata) {
        self.create(path, metadata.clone());
        self.log(MetaOp::Create {
            path: path.to_owned(),
            metadata,
        });
        if let Some((parent, name)) = Self::get_parent_path(path) {
            let ft = self.fetch_file_type(path).unwrap_or(FileType::Regular);
            self.log(MetaOp::DirentAdd {
                parent: parent.to_owned(),
                name: name.trim_start_matches('/').to_owned(),
                file_type: ft,
            });
        }
    }

    pub fn remove_logged(&self, path: &str) {
        self.remove(path);
        if let Some((parent, name)) = Self::get_parent_path(path) {
            self.log(MetaOp::DirentRemove {
                parent: parent.to_owned(),
                name: name.trim_start_matches('/').to_owned(),
            });
        }
        self.log(MetaOp::Remove {
            path: path.to_owned(),
        });
    }

    pub fn update_size_logged(&self, path: &str, new_size: usize) {
        self.update_size(path, new_size);
        let now = Self::now();
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|m| {
                m.mtime = now;
                m.ctime = now;
            });
        }
        self.log(MetaOp::UpdateSize {
            path: path.to_owned(),
            new_size,
        });
    }

    pub fn truncate_logged(&self, path: &str, new_size: usize) {
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|m| {
                m.size = new_size;
                let now = Self::now();
                m.mtime = now;
                m.ctime = now;
            });
        }
        self.log(MetaOp::Truncate {
            path: path.to_owned(),
            new_size,
        });
    }

    pub fn chmod_logged(&self, path: &str, mode: u32) {
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|m| {
                m.mode = (m.mode & !0o7777) | (mode & 0o7777);
                m.ctime = Self::now();
            });
        }
        self.log(MetaOp::Chmod {
            path: path.to_owned(),
            mode,
        });
    }

    pub fn chown_logged(&self, path: &str, uid: u32, gid: u32) {
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|m| {
                if uid != u32::MAX {
                    m.uid = uid;
                }
                if gid != u32::MAX {
                    m.gid = gid;
                }
                m.ctime = Self::now();
            });
        }
        self.log(MetaOp::Chown {
            path: path.to_owned(),
            uid,
            gid,
        });
    }

    pub fn touch_logged(&self, path: &str, atime: i64, mtime: i64) {
        let now = Self::now();
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|m| {
                m.atime = atime;
                m.mtime = mtime;
                m.ctime = now;
            });
        }
        self.log(MetaOp::Touch {
            path: path.to_owned(),
            atime,
            mtime,
            ctime: now,
        });
    }

    pub fn rename_logged(&self, from: &str, to: &str) {
        let entry = match self.metadata_storage.remove(from) {
            Some((_, v)) => v,
            None => return,
        };
        // Carry over dirents (it might be a directory).
        self.metadata_storage.insert(to.to_owned(), entry);
        if let Some((parent_from, name_from)) = Self::get_parent_path(from) {
            self.inner_dirent_remove(parent_from, name_from.trim_start_matches('/'));
        }
        if let Some((parent_to, name_to)) = Self::get_parent_path(to) {
            let ft = self.fetch_file_type(to).unwrap_or(FileType::Regular);
            self.inner_dirent_create(parent_to, name_to.trim_start_matches('/'), ft);
        }
        self.log(MetaOp::Rename {
            from: from.to_owned(),
            to: to.to_owned(),
        });
    }

    pub fn snapshot(&self) -> MetadataSnapshot {
        let mut entries = Vec::with_capacity(self.metadata_storage.len());
        for kv in self.metadata_storage.iter() {
            let (path, wrapper) = (kv.key().clone(), kv.value());
            let metadata = wrapper.access_ref(|m| m.clone());
            let dirents = wrapper.access_dirent_ref(|map| {
                map.iter().map(|(k, v)| (k.clone(), *v)).collect::<Vec<_>>()
            });
            entries.push(SnapshotEntry {
                path,
                metadata,
                dirents,
            });
        }
        MetadataSnapshot { entries }
    }

    pub fn restore_snapshot(&self, snap: &MetadataSnapshot) {
        self.metadata_storage.clear();
        for e in &snap.entries {
            let wrapper = RWLockMetadataWrapper::new(e.metadata.clone());
            wrapper.access_dirent_mut(|map| {
                for (n, t) in &e.dirents {
                    map.insert(n.clone(), *t);
                }
            });
            self.metadata_storage.insert(e.path.clone(), wrapper);
        }
    }

    pub fn replay_op(&self, op: &MetaOp) {
        match op {
            MetaOp::Create { path, metadata } => self.inner_create(path, metadata.clone()),
            MetaOp::DirentAdd {
                parent,
                name,
                file_type,
            } => self.inner_dirent_create(parent, name, *file_type),
            MetaOp::DirentRemove { parent, name } => self.inner_dirent_remove(parent, name),
            MetaOp::UpdateSize { path, new_size } => self.update_size(path, *new_size),
            MetaOp::Chmod { path, mode } => {
                if let Some(w) = self.inner_read(path) {
                    w.access_mut(|m| m.mode = (m.mode & !0o7777) | (mode & 0o7777));
                }
            }
            MetaOp::Chown { path, uid, gid } => {
                if let Some(w) = self.inner_read(path) {
                    w.access_mut(|m| {
                        if *uid != u32::MAX {
                            m.uid = *uid;
                        }
                        if *gid != u32::MAX {
                            m.gid = *gid;
                        }
                    });
                }
            }
            MetaOp::Touch {
                path,
                atime,
                mtime,
                ctime,
            } => {
                if let Some(w) = self.inner_read(path) {
                    w.access_mut(|m| {
                        m.atime = *atime;
                        m.mtime = *mtime;
                        m.ctime = *ctime;
                    });
                }
            }
            MetaOp::Remove { path } => self.inner_remove(path),
            MetaOp::Rename { from, to } => {
                if let Some((_, v)) = self.metadata_storage.remove(from) {
                    self.metadata_storage.insert(to.clone(), v);
                }
            }
            MetaOp::SetNlink { path, nlink } => {
                if let Some(w) = self.inner_read(path) {
                    w.access_mut(|m| m.nlink = *nlink);
                }
            }
            MetaOp::Truncate { path, new_size } => {
                if let Some(w) = self.inner_read(path) {
                    w.access_mut(|m| m.size = *new_size);
                }
            }
        }
    }
}
