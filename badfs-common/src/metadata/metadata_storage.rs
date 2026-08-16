use super::metadata::Metadata;
use super::metadata_wrapper::MetadataWrapper as MetadataWrapperTrait;
use crate::file::FileType;
use crate::metadata::metadata_wrapper::RWLockMetadataWrapper;
use crate::persistence::{MetaOp, MetadataSnapshot, SnapshotEntry, WalRecord, WalWriter};

use bytes::BufMut;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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
    mutation: Mutex<()>,
    last_applied_lsn: AtomicU64,
    next_inode: AtomicU64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::persistence::{
        read_snapshot, read_wal, PersistenceFaultPoint, PersistenceFaults, WalWriter,
    };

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
        s1.create_logged("/x", Metadata::new_file(0o644, 100, 200, 42))
            .unwrap();
        s1.update_size_logged("/x", 17).unwrap();
        s1.chmod_logged("/x", 0o755).unwrap();
        drop(s1);

        // Stage 2: a new instance replays the WAL.
        let s2 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            s2.replay_record(&record);
        }
        let m = s2.read("/x").expect("path should reappear after replay");
        assert_eq!(m.uid, 100);
        assert_eq!(m.size, 17);
        assert_eq!(m.mode & 0o777, 0o755);
    }

    #[test]
    fn inode_size_batch_deduplicates_high_watermarks_and_replays() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/a", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage
            .create_logged("/b", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        let a = storage.read("/a").unwrap().ino;
        let b = storage.read("/b").unwrap().ino;
        let records = storage
            .update_sizes_by_inode_logged_batch(&[(a, 7), (b, 11), (a, 9)])
            .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].lsn, records[0].lsn + 1);
        assert_eq!(storage.read("/a").unwrap().size, 9);
        assert_eq!(storage.read("/b").unwrap().size, 11);
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert_eq!(recovered.read("/a").unwrap().size, 9);
        assert_eq!(recovered.read("/b").unwrap().size, 11);
    }

    #[test]
    fn create_batch_assigns_distinct_inodes_and_replays_one_durable_group() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));

        let created = storage
            .create_logged_batch(&[
                ("/batch-a".to_owned(), Metadata::new_file(0o644, 10, 20, 1)),
                ("/batch-b".to_owned(), Metadata::new_file(0o600, 30, 40, 2)),
            ])
            .unwrap();
        assert_eq!(created.len(), 2);
        assert_ne!(created[0].0.ino, created[1].0.ino);
        assert_eq!(
            created[1].1.as_ref().unwrap().lsn,
            created[0].1.as_ref().unwrap().lsn + 1
        );
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert_eq!(recovered.read("/batch-a").unwrap().uid, 10);
        assert_eq!(recovered.read("/batch-b").unwrap().gid, 40);
    }

    #[test]
    fn snapshot_then_wal_replay() {
        let dir = tempdir();
        let snap_path = dir.join("metadata.snap");
        let wal_path = dir.join("metadata.wal");

        let mut s1 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        s1.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        s1.create_logged("/a", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        // Promote everything so far to a snapshot, then keep writing.
        s1.checkpoint(&snap_path).unwrap();
        s1.create_logged("/b", Metadata::new_file(0o600, 0, 0, 2))
            .unwrap();
        s1.update_size_logged("/b", 99).unwrap();
        drop(s1);

        // Recover.
        let s2 = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        if let Some(snap) = read_snapshot(&snap_path).unwrap() {
            s2.restore_snapshot(&snap);
        }
        for record in read_wal(&wal_path).unwrap() {
            s2.replay_record(&record);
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

    #[test]
    fn wal_append_eio_prevents_metadata_mutation() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let faults = Arc::new(PersistenceFaults::default());
        faults.fail_next(PersistenceFaultPoint::WalAppend);
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(
            WalWriter::open_with_faults(&wal_path, faults).unwrap(),
        ));

        assert!(matches!(
            storage.create_logged("/must-not-exist", Metadata::new_file(0o644, 0, 0, 1)),
            Err(Error::Io)
        ));
        assert!(storage.read("/must-not-exist").is_none());
        assert!(!storage
            .inner_dirent_read("/")
            .iter()
            .any(|(name, _)| name == "must-not-exist"));
    }

    #[test]
    fn wal_fsync_eio_prevents_metadata_mutation() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let faults = Arc::new(PersistenceFaults::default());
        faults.fail_next(PersistenceFaultPoint::WalFsync);
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(
            WalWriter::open_with_faults(&wal_path, faults).unwrap(),
        ));

        assert!(matches!(
            storage.create_logged("/must-not-exist", Metadata::new_file(0o644, 0, 0, 1)),
            Err(Error::Io)
        ));
        assert!(storage.read("/must-not-exist").is_none());
        assert!(read_wal(&wal_path).unwrap().is_empty());
    }

    #[test]
    fn duplicate_wal_record_is_applied_once() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let wal = WalWriter::open(&wal_path).unwrap();
        let record = wal
            .append(&MetaOp::Create {
                path: "/once".into(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            })
            .unwrap();
        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.replay_record(&record);
        recovered.replay_record(&record);

        assert!(recovered.read("/once").is_some());
        assert_eq!(recovered.last_applied_lsn(), record.lsn);
        assert_eq!(
            recovered
                .inner_dirent_read("/")
                .iter()
                .filter(|(name, _)| name == "once")
                .count(),
            1
        );
    }

    #[test]
    fn create_is_one_replayable_logical_record() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/one", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        let records = read_wal(&wal_path).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(
            &records[0].op,
            MetaOp::Create { path, .. } if path == "/one"
        ));

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.replay_record(&records[0]);
        assert!(recovered.read("/one").is_some());
        assert!(recovered
            .inner_dirent_read("/")
            .iter()
            .any(|(name, _)| name == "one"));
    }

    #[test]
    fn remove_is_one_replayable_logical_record() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/one", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage.remove_logged("/one").unwrap();
        let records = read_wal(&wal_path).unwrap();
        assert_eq!(records.len(), 2);
        assert!(matches!(
            &records[1].op,
            MetaOp::RemoveWithMetadata { path, metadata }
                if path == "/one" && metadata.ino != 0 && metadata.nlink == 1
        ));

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in &records {
            recovered.replay_record(record);
        }
        assert!(recovered.read("/one").is_none());
        assert!(!recovered
            .inner_dirent_read("/")
            .iter()
            .any(|(name, _)| name == "one"));
    }

    #[test]
    fn remove_batch_preserves_individual_records_and_link_counts() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/a", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage
            .create_logged("/b", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage.link_logged("/a", "/alias").unwrap();
        let records = storage
            .remove_logged_batch(&["/a".to_owned(), "/b".to_owned()])
            .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].lsn, records[0].lsn + 1);
        assert!(storage.read("/a").is_none());
        assert!(storage.read("/b").is_none());
        assert_eq!(storage.read("/alias").unwrap().nlink, 1);
        storage.remove_logged_batch(&["/alias".to_owned()]).unwrap();
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert!(recovered.read("/a").is_none());
        assert!(recovered.read("/b").is_none());
        assert!(recovered.read("/alias").is_none());
    }

    #[test]
    fn snapshot_cut_plus_wal_tail_recovers_acknowledged_updates() {
        let dir = tempdir();
        let snap_path = dir.join("metadata.snap");
        let wal_path = dir.join("metadata.wal");
        let mut running = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        running.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        running
            .create_logged("/before", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        let checkpoint = running.checkpoint(&snap_path).unwrap();
        running
            .create_logged("/after", Metadata::new_file(0o644, 0, 0, 2))
            .unwrap();
        drop(running);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let snapshot = read_snapshot(&snap_path).unwrap().unwrap();
        assert_eq!(snapshot.covered_lsn, checkpoint.covered_lsn);
        recovered.restore_snapshot(&snapshot);
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert!(recovered.read("/before").is_some());
        assert!(recovered.read("/after").is_some());
        assert!(recovered.last_applied_lsn() > checkpoint.covered_lsn);
    }

    #[test]
    fn snapshot_failpoints_recover_to_a_valid_cut() {
        for failpoint in [
            crate::backend::AtomicWriteFailPoint::BeforeRename,
            crate::backend::AtomicWriteFailPoint::BeforeParentFsync,
        ] {
            let dir = tempdir();
            let snap_path = dir.join("metadata.snap");
            let wal_path = dir.join("metadata.wal");
            let mut running = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
            running.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
            running
                .create_logged("/before", Metadata::new_file(0o644, 0, 0, 1))
                .unwrap();
            running.checkpoint(&snap_path).unwrap();
            running
                .create_logged("/after", Metadata::new_file(0o644, 0, 0, 2))
                .unwrap();
            assert!(running
                .checkpoint_with_failpoint(&snap_path, Some(failpoint))
                .is_err());
            drop(running);

            let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
            recovered.restore_snapshot(&read_snapshot(&snap_path).unwrap().unwrap());
            for record in read_wal(&wal_path).unwrap() {
                recovered.replay_record(&record);
            }
            assert!(recovered.read("/before").is_some());
            assert!(recovered.read("/after").is_some());
        }
    }

    #[test]
    fn hard_link_shares_inode_and_survives_checkpoint() {
        let dir = tempdir();
        let snap_path = dir.join("metadata.snap");
        let wal_path = dir.join("metadata.wal");
        let mut running = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        running.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        running
            .create_logged("/original", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        running.link_logged("/original", "/alias").unwrap();
        let original = running.read("/original").unwrap();
        let alias = running.read("/alias").unwrap();
        assert_eq!(original.ino, alias.ino);
        assert_eq!(original.nlink, 2);
        running.checkpoint(&snap_path).unwrap();

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.restore_snapshot(&read_snapshot(&snap_path).unwrap().unwrap());
        recovered.chmod_logged("/alias", 0o600).unwrap();
        let original = recovered.read("/original").unwrap();
        let alias = recovered.read("/alias").unwrap();
        assert_eq!(original.ino, alias.ino);
        assert_eq!(original.mode & 0o777, 0o600);
    }

    #[test]
    fn symlink_target_and_type_survive_checkpoint() {
        let dir = tempdir();
        let snap_path = dir.join("metadata.snap");
        let wal_path = dir.join("metadata.wal");
        let mut running = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        running.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        running
            .symlink_logged("../target", "/link", 1, 2, 3)
            .unwrap();
        running.checkpoint(&snap_path).unwrap();

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.restore_snapshot(&read_snapshot(&snap_path).unwrap().unwrap());
        let metadata = recovered.read("/link").unwrap();
        assert_eq!(metadata.get_file_type(), FileType::Symlink);
        assert_eq!(recovered.readlink("/link").unwrap(), "../target");
    }

    #[test]
    fn rename_noreplace_rejects_existing_destination() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/from", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage
            .create_logged("/to", Metadata::new_file(0o644, 0, 0, 2))
            .unwrap();
        assert!(matches!(
            storage.rename_logged("/from", "/to", 1),
            Err(Error::Exists)
        ));
        assert!(storage.read("/from").is_some());
        assert!(storage.read("/to").is_some());
    }

    #[test]
    fn rename_exchange_swaps_names_and_layouts() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/left", Metadata::new_file(0o644, 10, 0, 1))
            .unwrap();
        storage
            .create_logged("/right", Metadata::new_file(0o644, 20, 0, 2))
            .unwrap();
        storage.rename_logged("/left", "/right", 2).unwrap();
        assert_eq!(storage.read("/left").unwrap().uid, 20);
        assert_eq!(storage.read("/right").unwrap().uid, 10);
    }

    #[test]
    fn rename_rejects_unknown_and_whiteout_flags() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/from", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        assert!(matches!(
            storage.rename_logged("/from", "/to", 1 << 31),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            storage.rename_logged("/from", "/to", 4),
            Err(Error::NotSupported)
        ));
        assert!(storage.read("/from").is_some());
    }
}

impl MetadataStorage for DashMapMetadataStorage<RWLockMetadataWrapper> {
    type MetadataWrapper = RWLockMetadataWrapper;

    fn new() -> Self {
        let result: Self = DashMapMetadataStorage {
            metadata_storage: DashMap::new(),
            wal: None,
            mutation: Mutex::new(()),
            last_applied_lsn: AtomicU64::new(0),
            next_inode: AtomicU64::new(2),
        };
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        let mut root = Metadata::new_dir(0o755, 0, 0, time);
        root.ino = 1;
        result.create("/", root);
        result
    }

    fn inner_create(&self, key: &str, mut value: Metadata) -> () {
        if value.ino == 0 {
            value.ino = self.next_inode.fetch_add(1, Ordering::SeqCst);
        } else {
            self.next_inode
                .fetch_max(value.ino.saturating_add(1), Ordering::SeqCst);
        }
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

    fn log(&self, op: &MetaOp) -> Result<Option<WalRecord>, crate::error::Error> {
        self.wal
            .as_ref()
            .map(|wal| wal.append(op).map(Some))
            .unwrap_or(Ok(None))
            .map_err(|error| {
                log::error!("WAL append failed: {}", error);
                crate::error::Error::Io
            })
    }

    fn finish_record(&self, record: Option<&WalRecord>) {
        if let Some(record) = record {
            self.last_applied_lsn.store(record.lsn, Ordering::SeqCst);
        }
    }

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64
    }

    pub fn read_by_inode(&self, ino: u64) -> Option<(String, Metadata)> {
        let mut matches = self
            .metadata_storage
            .iter()
            .filter_map(|entry| {
                let metadata = entry.value().access_ref(|metadata| metadata.clone());
                (metadata.ino == ino).then(|| (entry.key().clone(), metadata))
            })
            .collect::<Vec<_>>();
        matches.sort_by(|left, right| left.0.cmp(&right.0));
        matches.into_iter().next()
    }

    /// Append one logical Create record before publishing either the inode or
    /// its parent dirent.
    pub fn create_logged(
        &self,
        path: &str,
        mut metadata: Metadata,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        if self.metadata_storage.contains_key(path) {
            return Err(crate::error::Error::Exists);
        }
        if let Some((parent, _)) = Self::get_parent_path(path) {
            if !self.metadata_storage.contains_key(parent) {
                return Err(crate::error::Error::NotFound);
            }
        }
        if metadata.ino == 0 {
            metadata.ino = self.next_inode.fetch_add(1, Ordering::SeqCst);
        }
        let op = MetaOp::Create {
            path: path.to_owned(),
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        self.create(path, metadata);
        self.finish_record(record.as_ref());
        Ok(record)
    }

    /// Persist independent creates with one WAL barrier.  The batch changes
    /// only the durability cut: every namespace operation retains its own LSN
    /// and replay record, and nothing is published in memory until the full
    /// batch is durable.
    pub fn create_logged_batch(
        &self,
        entries: &[(String, Metadata)],
    ) -> Result<Vec<(Metadata, Option<WalRecord>)>, crate::error::Error> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut unique = BTreeSet::<&str>::new();
        let mut prepared = Vec::with_capacity(entries.len());
        for (path, metadata) in entries {
            if !unique.insert(path.as_str()) || self.metadata_storage.contains_key(path) {
                return Err(crate::error::Error::Exists);
            }
            if let Some((parent, _)) = Self::get_parent_path(path) {
                if !self.metadata_storage.contains_key(parent) {
                    return Err(crate::error::Error::NotFound);
                }
            }
            let mut metadata = metadata.clone();
            if metadata.ino == 0 {
                metadata.ino = self.next_inode.fetch_add(1, Ordering::SeqCst);
            }
            prepared.push((path.clone(), metadata));
        }
        let operations = prepared
            .iter()
            .map(|(path, metadata)| MetaOp::Create {
                path: path.clone(),
                metadata: metadata.clone(),
            })
            .collect::<Vec<_>>();
        let records = match self.wal.as_ref() {
            Some(wal) => wal.append_batch(&operations).map_err(|error| {
                log::error!("WAL create batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for (path, metadata) in &prepared {
            self.create(path, metadata.clone());
        }
        if let Some(record) = records.last() {
            self.finish_record(Some(record));
        }
        Ok(prepared
            .into_iter()
            .enumerate()
            .map(|(index, (_, metadata))| (metadata, records.get(index).cloned()))
            .collect())
    }

    pub fn remove_logged(&self, path: &str) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        if path == "/" {
            return Err(crate::error::Error::Invalid);
        }
        if !self.metadata_storage.contains_key(path) {
            return Err(crate::error::Error::NotFound);
        }
        let metadata = self
            .inner_read(path)
            .ok_or(crate::error::Error::NotFound)?
            .access_ref(|metadata| metadata.clone());
        let op = MetaOp::RemoveWithMetadata {
            path: path.to_owned(),
            metadata,
        };
        let record = self.log(&op)?;
        self.apply_remove(path);
        self.finish_record(record.as_ref());
        Ok(record)
    }

    /// Persist independent namespace removals with one WAL barrier. Each path
    /// remains a standalone replay record, so a torn unacknowledged group is
    /// prefix-safe. Callers must validate permissions and directory emptiness
    /// before entering this mutation.
    pub fn remove_logged_batch(
        &self,
        paths: &[String],
    ) -> Result<Vec<WalRecord>, crate::error::Error> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut unique = BTreeSet::<&str>::new();
        let mut operations = Vec::with_capacity(paths.len());
        for path in paths {
            if path == "/" || !unique.insert(path.as_str()) {
                return Err(crate::error::Error::Invalid);
            }
            let metadata = self
                .inner_read(path)
                .ok_or(crate::error::Error::NotFound)?
                .access_ref(|metadata| metadata.clone());
            operations.push(MetaOp::RemoveWithMetadata {
                path: path.clone(),
                metadata,
            });
        }
        let records = match self.wal.as_ref() {
            Some(wal) => wal.append_batch(&operations).map_err(|error| {
                log::error!("WAL remove batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for path in paths {
            self.apply_remove(path);
        }
        if let Some(record) = records.last() {
            self.finish_record(Some(record));
        }
        Ok(records)
    }

    pub fn update_size_logged(
        &self,
        path: &str,
        new_size: usize,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let now = Self::now();
        self.update_metadata_logged(path, |metadata| {
            metadata.size = metadata.size.max(new_size);
            metadata.mtime = now;
            metadata.ctime = now;
        })
    }

    pub fn update_size_by_inode_logged(
        &self,
        ino: u64,
        new_size: usize,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut matches = self
            .metadata_storage
            .iter()
            .filter_map(|entry| {
                let metadata = entry.value().access_ref(|metadata| metadata.clone());
                (metadata.ino == ino)
                    .then(|| (entry.key().clone(), entry.value().clone(), metadata))
            })
            .collect::<Vec<_>>();
        matches.sort_by(|left, right| left.0.cmp(&right.0));
        let (path, wrapper, mut metadata) = matches
            .into_iter()
            .next()
            .ok_or(crate::error::Error::NotFound)?;
        if metadata.size >= new_size {
            return Ok(None);
        }
        let now = Self::now();
        metadata.size = new_size;
        metadata.mtime = now;
        metadata.ctime = now;
        let op = MetaOp::SetMetadata {
            path,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_record(record.as_ref());
        Ok(record)
    }

    /// Persist independent inode high-watermarks as one WAL durability group.
    /// The caller has already made each file's data/layout durable. Records
    /// remain individually replayable, while the shared fsync removes the
    /// per-file metadata barrier from concurrent close/fsync operations.
    pub fn update_sizes_by_inode_logged_batch(
        &self,
        updates: &[(u64, usize)],
    ) -> Result<Vec<WalRecord>, crate::error::Error> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut desired = BTreeMap::<u64, usize>::new();
        for (ino, size) in updates {
            if *ino == 0 || *size == 0 {
                return Err(crate::error::Error::Invalid);
            }
            desired
                .entry(*ino)
                .and_modify(|current| *current = (*current).max(*size))
                .or_insert(*size);
        }

        let mut selected = BTreeMap::<u64, (String, RWLockMetadataWrapper, Metadata)>::new();
        for entry in self.metadata_storage.iter() {
            let metadata = entry.value().access_ref(|metadata| metadata.clone());
            if !desired.contains_key(&metadata.ino) {
                continue;
            }
            let path = entry.key().clone();
            match selected.entry(metadata.ino) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert((path, entry.value().clone(), metadata));
                }
                std::collections::btree_map::Entry::Occupied(mut slot) if path < slot.get().0 => {
                    slot.insert((path, entry.value().clone(), metadata));
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
        }

        let now = Self::now();
        let mut changes = Vec::new();
        let mut operations = Vec::new();
        for (ino, new_size) in desired {
            let (path, wrapper, mut metadata) =
                selected.remove(&ino).ok_or(crate::error::Error::NotFound)?;
            if metadata.size >= new_size {
                continue;
            }
            metadata.size = new_size;
            metadata.mtime = now;
            metadata.ctime = now;
            operations.push(MetaOp::SetMetadata {
                path,
                metadata: metadata.clone(),
            });
            changes.push((wrapper, metadata));
        }
        if changes.is_empty() {
            return Ok(Vec::new());
        }
        let records = match self.wal.as_ref() {
            Some(wal) => wal.append_batch(&operations).map_err(|error| {
                log::error!("WAL batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for (wrapper, metadata) in changes {
            wrapper.access_mut(|current| *current = metadata.clone());
        }
        if let Some(record) = records.last() {
            self.finish_record(Some(record));
        }
        Ok(records)
    }

    /// Rebuild/update the volatile inode view from attributes whose recovery
    /// authority is the lifecycle state log. No metadata WAL record is
    /// emitted: duplicating the same EOF commit in two durable logs creates a
    /// second fsync and an avoidable cross-log recovery protocol.
    pub fn project_file_attributes_by_inode(
        &self,
        attributes: &[(u64, usize, i64, i64)],
    ) -> Result<(), crate::error::Error> {
        if attributes.is_empty() {
            return Ok(());
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let desired = attributes
            .iter()
            .copied()
            .map(|(ino, size, mtime, ctime)| (ino, (size, mtime, ctime)))
            .collect::<BTreeMap<u64, (usize, i64, i64)>>();
        if desired.len() != attributes.len() || desired.keys().any(|ino| *ino == 0) {
            return Err(crate::error::Error::Invalid);
        }
        let mut wrappers = BTreeMap::<u64, Vec<RWLockMetadataWrapper>>::new();
        for entry in self.metadata_storage.iter() {
            let ino = entry.value().access_ref(|metadata| metadata.ino);
            if desired.contains_key(&ino) {
                wrappers.entry(ino).or_default().push(entry.value().clone());
            }
        }
        if desired.keys().any(|ino| !wrappers.contains_key(ino)) {
            return Err(crate::error::Error::NotFound);
        }
        for (ino, (size, mtime, ctime)) in desired {
            for wrapper in wrappers.remove(&ino).unwrap_or_default() {
                wrapper.access_mut(|metadata| {
                    metadata.size = size;
                    metadata.mtime = mtime;
                    metadata.ctime = ctime;
                });
            }
        }
        Ok(())
    }

    pub fn truncate_logged(
        &self,
        path: &str,
        new_size: usize,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self.inner_read(path).ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|current| current.clone());
        let now = Self::now();
        metadata.size = new_size;
        metadata.mtime = now;
        metadata.ctime = now;
        let op = MetaOp::TruncateWithMetadata {
            path: path.to_owned(),
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_record(record.as_ref());
        Ok(record)
    }

    pub fn chmod_logged(
        &self,
        path: &str,
        mode: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let now = Self::now();
        self.update_metadata_logged(path, |metadata| {
            metadata.mode = (metadata.mode & !0o7777) | (mode & 0o7777);
            metadata.ctime = now;
        })
    }

    pub fn chown_logged(
        &self,
        path: &str,
        uid: u32,
        gid: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let now = Self::now();
        self.update_metadata_logged(path, |metadata| {
            if uid != u32::MAX {
                metadata.uid = uid;
            }
            if gid != u32::MAX {
                metadata.gid = gid;
            }
            metadata.ctime = now;
        })
    }

    pub fn touch_logged(
        &self,
        path: &str,
        atime: i64,
        mtime: i64,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let now = Self::now();
        self.update_metadata_logged(path, |metadata| {
            metadata.atime = atime;
            metadata.mtime = mtime;
            metadata.ctime = now;
        })
    }

    fn update_metadata_logged(
        &self,
        path: &str,
        update: impl FnOnce(&mut Metadata),
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self.inner_read(path).ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|current| current.clone());
        update(&mut metadata);
        let op = MetaOp::SetMetadata {
            path: path.to_owned(),
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_record(record.as_ref());
        Ok(record)
    }

    pub fn link_logged(
        &self,
        existing: &str,
        new_path: &str,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let source = self
            .inner_read(existing)
            .ok_or(crate::error::Error::NotFound)?;
        if source.access_ref(|metadata| metadata.is_dir()) {
            return Err(crate::error::Error::PermissionDenied);
        }
        if self.metadata_storage.contains_key(new_path) {
            return Err(crate::error::Error::Exists);
        }
        if let Some((parent, _)) = Self::get_parent_path(new_path) {
            if !self.metadata_storage.contains_key(parent) {
                return Err(crate::error::Error::NotFound);
            }
        }
        let op = MetaOp::Link {
            existing: existing.to_owned(),
            new_path: new_path.to_owned(),
        };
        let record = self.log(&op)?;
        self.apply_link(existing, new_path);
        self.finish_record(record.as_ref());
        Ok(record)
    }

    pub fn symlink_logged(
        &self,
        target: &str,
        path: &str,
        uid: u32,
        gid: u32,
        now: i64,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        self.create_logged(
            path,
            Metadata::new_symlink(target.to_owned(), uid, gid, now),
        )
    }

    pub fn readlink(&self, path: &str) -> Result<String, crate::error::Error> {
        let metadata = self.read(path).ok_or(crate::error::Error::NotFound)?;
        if !metadata.is_symlink() {
            return Err(crate::error::Error::Invalid);
        }
        metadata.symlink_target.ok_or(crate::error::Error::Io)
    }

    pub fn rename_logged(
        &self,
        from: &str,
        to: &str,
        flags: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        const RENAME_NOREPLACE: u32 = 1;
        const RENAME_EXCHANGE: u32 = 2;
        const RENAME_WHITEOUT: u32 = 4;
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE | RENAME_WHITEOUT) != 0
            || flags & RENAME_NOREPLACE != 0 && flags & RENAME_EXCHANGE != 0
        {
            return Err(crate::error::Error::Invalid);
        }
        if flags & RENAME_WHITEOUT != 0 {
            return Err(crate::error::Error::NotSupported);
        }
        if from == "/" || to == "/" {
            return Err(crate::error::Error::Invalid);
        }
        let source = self.read(from).ok_or(crate::error::Error::NotFound)?;
        let destination = self.read(to);
        if flags & RENAME_EXCHANGE != 0 && destination.is_none() {
            return Err(crate::error::Error::NotFound);
        }
        if flags & RENAME_NOREPLACE != 0 && destination.is_some() {
            return Err(crate::error::Error::Exists);
        }
        if let Some(destination) = &destination {
            if source.ino == destination.ino && flags == 0 {
                return Ok(None);
            }
            if source.is_dir() && !destination.is_dir() {
                return Err(crate::error::Error::NotDir);
            }
            if !source.is_dir() && destination.is_dir() {
                return Err(crate::error::Error::IsDir);
            }
            if flags & RENAME_EXCHANGE == 0
                && destination.is_dir()
                && !self.inner_dirent_read(to).is_empty()
            {
                return Err(crate::error::Error::NotEmpty);
            }
        }
        if let Some((parent, _)) = Self::get_parent_path(to) {
            if !self.metadata_storage.contains_key(parent) {
                return Err(crate::error::Error::NotFound);
            }
        }
        let op = MetaOp::RenameWithMetadata {
            from: from.to_owned(),
            to: to.to_owned(),
            flags,
            source,
            replaced: destination,
        };
        let record = self.log(&op)?;
        self.apply_rename(from, to, flags);
        self.finish_record(record.as_ref());
        Ok(record)
    }

    pub fn snapshot(&self) -> MetadataSnapshot {
        let _mutation = self.mutation.lock().unwrap();
        self.snapshot_locked()
    }

    fn snapshot_locked(&self) -> MetadataSnapshot {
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
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        MetadataSnapshot {
            covered_lsn: self.last_applied_lsn(),
            entries,
        }
    }

    /// Capture a consistent namespace cut, durably replace the snapshot, then
    /// trim only WAL records represented by that cut. Mutations are blocked
    /// until the writer is rebound to the retained tail.
    pub fn checkpoint<P: AsRef<Path>>(&self, path: P) -> std::io::Result<MetadataSnapshot> {
        self.checkpoint_with_failpoint(path, None)
    }

    pub fn checkpoint_with_failpoint<P: AsRef<Path>>(
        &self,
        path: P,
        failpoint: Option<crate::backend::AtomicWriteFailPoint>,
    ) -> std::io::Result<MetadataSnapshot> {
        let _mutation = self
            .mutation
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "mutation lock"))?;
        let snapshot = self.snapshot_locked();
        crate::persistence::write_snapshot_with_failpoint(path, &snapshot, failpoint)?;
        if let Some(wal) = &self.wal {
            wal.trim_prefix(snapshot.covered_lsn)?;
        }
        Ok(snapshot)
    }

    pub fn restore_snapshot(&self, snap: &MetadataSnapshot) {
        let _mutation = self.mutation.lock().unwrap();
        self.metadata_storage.clear();
        let mut by_inode = HashMap::<u64, RWLockMetadataWrapper>::new();
        let mut max_inode = 1u64;
        for e in &snap.entries {
            let wrapper = if let Some(wrapper) = by_inode.get(&e.metadata.ino) {
                wrapper.clone()
            } else {
                let wrapper = RWLockMetadataWrapper::new(e.metadata.clone());
                wrapper.access_dirent_mut(|map| {
                    for (name, file_type) in &e.dirents {
                        map.insert(name.clone(), *file_type);
                    }
                });
                by_inode.insert(e.metadata.ino, wrapper.clone());
                wrapper
            };
            max_inode = max_inode.max(e.metadata.ino);
            self.metadata_storage.insert(e.path.clone(), wrapper);
        }
        self.next_inode
            .store(max_inode.saturating_add(1).max(2), Ordering::SeqCst);
        self.last_applied_lsn
            .store(snap.covered_lsn, Ordering::SeqCst);
    }

    pub fn last_applied_lsn(&self) -> u64 {
        self.last_applied_lsn.load(Ordering::SeqCst)
    }

    pub fn replay_record(&self, record: &WalRecord) {
        let _mutation = self.mutation.lock().unwrap();
        if record.lsn <= self.last_applied_lsn() {
            return;
        }
        self.apply_op(&record.op);
        self.last_applied_lsn.store(record.lsn, Ordering::SeqCst);
    }

    /// Legacy helper for tests/tools that hold an unframed operation.
    pub fn replay_op(&self, op: &MetaOp) {
        let _mutation = self.mutation.lock().unwrap();
        self.apply_op(op);
    }

    fn apply_op(&self, op: &MetaOp) {
        match op {
            MetaOp::Create { path, metadata } => {
                if !self.metadata_storage.contains_key(path) {
                    self.create(path, metadata.clone());
                }
            }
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
            MetaOp::Remove { path } => self.apply_remove(path),
            MetaOp::RemoveWithMetadata { path, .. } => self.apply_remove(path),
            MetaOp::Rename { from, to } => {
                self.apply_rename(from, to, 0);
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
            MetaOp::SetMetadata { path, metadata } => {
                if let Some(wrapper) = self.inner_read(path) {
                    wrapper.access_mut(|current| *current = metadata.clone());
                }
            }
            MetaOp::Link { existing, new_path } => self.apply_link(existing, new_path),
            MetaOp::RenameWithFlags { from, to, flags } => self.apply_rename(from, to, *flags),
            MetaOp::RenameWithMetadata {
                from, to, flags, ..
            } => self.apply_rename(from, to, *flags),
            MetaOp::TruncateWithMetadata { path, metadata } => {
                if let Some(wrapper) = self.inner_read(path) {
                    wrapper.access_mut(|current| *current = metadata.clone());
                }
            }
        }
    }

    fn apply_remove(&self, path: &str) {
        if let Some((_, wrapper)) = self.metadata_storage.remove(path) {
            if let Some((parent, name)) = Self::get_parent_path(path) {
                self.inner_dirent_remove(parent, name);
            }
            wrapper.access_mut(|metadata| {
                if !metadata.is_dir() {
                    metadata.nlink = metadata.nlink.saturating_sub(1);
                }
            });
        }
    }

    fn apply_link(&self, existing: &str, new_path: &str) {
        if self.metadata_storage.contains_key(new_path) {
            return;
        }
        let source = match self.inner_read(existing) {
            Some(source) => source,
            None => return,
        };
        source.access_mut(|metadata| metadata.nlink = metadata.nlink.saturating_add(1));
        let file_type = source.access_ref(|metadata| metadata.get_file_type());
        self.metadata_storage.insert(new_path.to_owned(), source);
        if let Some((parent, name)) = Self::get_parent_path(new_path) {
            self.inner_dirent_create(parent, name, file_type);
        }
    }

    fn apply_rename(&self, from: &str, to: &str, flags: u32) {
        const RENAME_EXCHANGE: u32 = 2;
        if from == to {
            return;
        }
        if flags & RENAME_EXCHANGE != 0 {
            let left = self.metadata_storage.remove(from).map(|(_, value)| value);
            let right = self.metadata_storage.remove(to).map(|(_, value)| value);
            match (left, right) {
                (Some(left), Some(right)) => {
                    self.remove_dirent_for_path(from);
                    self.remove_dirent_for_path(to);
                    let left_type = left.access_ref(|metadata| metadata.get_file_type());
                    let right_type = right.access_ref(|metadata| metadata.get_file_type());
                    self.metadata_storage.insert(from.to_owned(), right);
                    self.metadata_storage.insert(to.to_owned(), left);
                    self.add_dirent_for_path(from, right_type);
                    self.add_dirent_for_path(to, left_type);
                }
                (left, right) => {
                    if let Some(left) = left {
                        self.metadata_storage.insert(from.to_owned(), left);
                    }
                    if let Some(right) = right {
                        self.metadata_storage.insert(to.to_owned(), right);
                    }
                }
            }
            return;
        }

        let source = match self.metadata_storage.remove(from) {
            Some((_, source)) => source,
            None => return,
        };
        self.remove_dirent_for_path(from);
        if let Some((_, replaced)) = self.metadata_storage.remove(to) {
            self.remove_dirent_for_path(to);
            replaced.access_mut(|metadata| {
                if !metadata.is_dir() {
                    metadata.nlink = metadata.nlink.saturating_sub(1);
                }
            });
        }
        let file_type = source.access_ref(|metadata| metadata.get_file_type());
        self.metadata_storage.insert(to.to_owned(), source);
        self.add_dirent_for_path(to, file_type);
    }

    fn remove_dirent_for_path(&self, path: &str) {
        if let Some((parent, name)) = Self::get_parent_path(path) {
            self.inner_dirent_remove(parent, name);
        }
    }

    fn add_dirent_for_path(&self, path: &str, file_type: FileType) {
        if let Some((parent, name)) = Self::get_parent_path(path) {
            self.inner_dirent_create(parent, name, file_type);
        }
    }
}
