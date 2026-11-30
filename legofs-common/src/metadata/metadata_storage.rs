use super::metadata::Metadata;
use super::metadata_wrapper::MetadataWrapper as MetadataWrapperTrait;
use crate::file::FileType;
use crate::metadata::metadata_wrapper::RWLockMetadataWrapper;
use crate::persistence::{
    MetaOp, MetadataSnapshot, SnapshotEntry, WalRecord, WalTimingSnapshot, WalWriter,
};
use crate::serving_transport::internal::FileId;

use bytes::BufMut;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

const MAX_METADATA_PATH_COMPONENTS: usize = 64;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MetadataDentryAfterImage {
    pub path: String,
    pub parent: Metadata,
    pub name: Vec<u8>,
    pub child: Option<Metadata>,
}

fn join_metadata_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", parent.trim_end_matches('/'))
    }
}

fn record_local_inode(inodes: &mut BTreeSet<u64>, metadata: &Metadata) {
    if metadata.home_authority.is_none() && metadata.ino != 0 {
        inodes.insert(metadata.ino);
    }
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct MetadataPublicationBatch {
    /// Metadata WAL prefix represented by these after-images. A direct layout
    /// may be resolved only after the lifecycle durable prefix reaches it.
    pub metadata_lsn: u64,
    pub dentries: Vec<MetadataDentryAfterImage>,
    pub inodes: Vec<Metadata>,
}

/// Optional runtime visibility sink.  It is never recovery authority: a
/// failure must make the direct view unavailable, while the already-applied
/// durable/in-memory filesystem mutation remains authoritative.
pub trait MetadataPublicationSink: Debug + Send + Sync {
    fn publish_after_images(&self, batch: &MetadataPublicationBatch) -> std::io::Result<()>;
    fn fail_closed(&self);
}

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
    inode_storage: DashMap<u64, MetadataWrapper>,
    wal: Option<Arc<WalWriter>>,
    mutation: Mutex<()>,
    publication_sink: RwLock<Option<Arc<dyn MetadataPublicationSink>>>,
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
            "legofs-meta-test-{}-{}",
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
    fn durable_inode_grant_survives_replay_and_checkpoint_without_reuse() {
        let dir = tempdir();
        let wal_path = dir.join("inode-grant.wal");
        let snapshot_path = dir.join("inode-grant.snap");
        let mut running = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        running.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        let (start, record) = running.reserve_inode_block_logged(64).unwrap();
        assert_eq!(start, 2);
        assert!(record.is_some());
        let snapshot = running.checkpoint(&snapshot_path).unwrap();
        assert_eq!(snapshot.next_inode, 66);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.restore_snapshot(&read_snapshot(&snapshot_path).unwrap().unwrap());
        let (next, _) = recovered.reserve_inode_block_logged(1).unwrap();
        assert_eq!(next, 66);

        let replayed = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            replayed.replay_record(&record);
        }
        // Checkpoint trimmed the grant WAL, so the snapshot is the allocator
        // authority for the consumed prefix.
        replayed.restore_snapshot(&snapshot);
        let (after_checkpoint, _) = replayed.reserve_inode_block_logged(1).unwrap();
        assert_eq!(after_checkpoint, 66);
    }

    #[test]
    fn authority_local_inode_lookup_ignores_colliding_remote_alias() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/local", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        let local = storage.read("/local").unwrap();

        let mut remote = Metadata::new_file(0o600, 1, 1, 2);
        remote.ino = local.ino;
        assert!(remote.bind_remote_home(7, 3));
        storage.create_logged("/remote", remote.clone()).unwrap();

        assert_eq!(storage.read_by_inode(local.ino).unwrap().0, "/local");
        assert_eq!(storage.read_inode(local.ino).unwrap(), local);
        storage
            .update_size_by_inode_logged(local.ino, 4096)
            .unwrap();
        assert_eq!(storage.read("/local").unwrap().size, 4096);
        assert_eq!(storage.read("/remote").unwrap().size, 0);

        let snapshot = storage.snapshot();
        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.restore_snapshot(&snapshot);
        recovered
            .update_metadata_logged("/local", |metadata| metadata.nlink = 3)
            .unwrap();
        assert_eq!(recovered.read("/local").unwrap().nlink, 3);
        assert_eq!(recovered.read("/remote").unwrap().nlink, 1);
    }

    #[test]
    fn remote_home_identity_is_forward_only_and_survives_wal_replay() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/alias", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();

        assert!(storage
            .bind_home_identity_logged("/alias", 7, 11)
            .unwrap()
            .is_some());
        assert!(storage
            .bind_home_identity_logged("/alias", 7, 11)
            .unwrap()
            .is_none());
        assert!(matches!(
            storage.bind_home_identity_logged("/alias", 8, 11),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            storage.bind_home_identity_logged("/alias", 7, 12),
            Err(Error::Invalid)
        ));
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        let alias = recovered.read("/alias").unwrap();
        assert_eq!(alias.home_authority, Some(7));
        assert_eq!(alias.home_generation, 11);
        assert!(alias.has_complete_remote_home());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn detached_namespace_keeps_path_independent_inode_state_across_recovery() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let snap_path = dir.join("metadata.snap");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/old", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();
        let ino = storage.read("/old").unwrap().ino;
        storage.detach_namespace_logged("/old").unwrap();
        assert!(storage.read("/old").is_none());
        assert_eq!(storage.read_by_inode(ino).unwrap().0, "");
        storage.update_size_by_inode_logged(ino, 3901).unwrap();
        storage.set_nlink_by_inode_logged(ino, 2).unwrap();
        storage.checkpoint(&snap_path).unwrap();
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        recovered.restore_snapshot(&read_snapshot(&snap_path).unwrap().unwrap());
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        let (path, metadata) = recovered.read_by_inode(ino).unwrap();
        assert_eq!(path, "");
        assert_eq!(metadata.size, 3901);
        assert_eq!(metadata.nlink, 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn zero_link_inode_state_remains_addressable_until_open_reclaim() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/old", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();
        let ino = storage.read("/old").unwrap().ino;
        let mut detached = storage.read("/old").unwrap();
        detached.nlink = 0;
        storage
            .detach_namespace_with_metadata_logged("/old", detached)
            .unwrap();
        assert_eq!(storage.read_by_inode(ino).unwrap().1.nlink, 0);
        drop(storage);

        let mut recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        let (path, metadata) = recovered.read_by_inode(ino).unwrap();
        assert_eq!(path, "");
        assert_eq!(metadata.nlink, 0);

        recovered.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        recovered.remove_inode_logged(ino).unwrap();
        assert!(recovered.read_by_inode(ino).is_none());
        drop(recovered);
        let reclaimed = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            reclaimed.replay_record(&record);
        }
        assert!(reclaimed.read_by_inode(ino).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn detached_inode_batch_uses_one_wal_barrier_and_replays_as_a_prefix() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let wal = Arc::new(WalWriter::open(&wal_path).unwrap());
        storage.attach_wal(wal.clone());
        storage
            .create_logged("/a", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();
        storage
            .create_logged("/b", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();
        let a = storage.read("/a").unwrap().ino;
        let b = storage.read("/b").unwrap().ino;
        storage
            .remove_logged_batch_retaining(
                &["/a".to_owned(), "/b".to_owned()],
                &BTreeMap::from([(a, "/a".to_owned()), (b, "/b".to_owned())]),
            )
            .unwrap();

        let before = wal.timing_snapshot();
        let records = storage
            .remove_inodes_logged_batch_with_durability(&[a, b], true)
            .unwrap();
        let after = wal.timing_snapshot();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].lsn, records[0].lsn + 1);
        assert_eq!(after.persist_barriers, before.persist_barriers + 1);
        assert_eq!(after.persist_records, before.persist_records + 2);
        assert!(storage.read_by_inode(a).is_none());
        assert!(storage.read_by_inode(b).is_none());
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert!(recovered.read_by_inode(a).is_none());
        assert!(recovered.read_by_inode(b).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_final_link_batch_is_prefix_safe_and_keeps_inode() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/first", Metadata::new_file(0o644, 1, 2, 3))
            .unwrap();
        storage.link_logged("/first", "/last").unwrap();
        let ino = storage.read("/first").unwrap().ino;
        let retained = BTreeMap::from([(ino, "/last".to_owned())]);
        storage
            .remove_logged_batch_retaining(&["/first".to_owned(), "/last".to_owned()], &retained)
            .unwrap();
        assert!(storage.read("/first").is_none());
        assert!(storage.read("/last").is_none());
        assert_eq!(storage.read_by_inode(ino).unwrap().1.nlink, 0);

        let records = read_wal(&wal_path).unwrap();
        let prefix = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in records.iter().take(records.len() - 1) {
            prefix.replay_record(record);
        }
        let remaining = prefix.read("/last").unwrap();
        assert_eq!(remaining.nlink, 1);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in &records {
            recovered.replay_record(record);
        }
        assert_eq!(recovered.read_by_inode(ino).unwrap().1.nlink, 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn detached_inode_attributes_and_truncate_replay_without_a_path() {
        let dir = tempdir();
        let wal_path = dir.join("metadata.wal");
        let mut storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage.attach_wal(Arc::new(WalWriter::open(&wal_path).unwrap()));
        storage
            .create_logged("/open", Metadata::new_file(0o644, 11, 12, 1))
            .unwrap();
        let ino = storage.read("/open").unwrap().ino;
        let mut detached = storage.read("/open").unwrap();
        detached.nlink = 0;
        storage
            .detach_namespace_with_metadata_logged("/open", detached)
            .unwrap();

        storage.chmod_by_inode_logged(ino, 0o600).unwrap();
        storage.chown_by_inode_logged(ino, 21, 22).unwrap();
        storage.truncate_by_inode_logged(ino, 3901).unwrap();
        let (_, live) = storage.read_by_inode(ino).unwrap();
        assert_eq!(live.mode & 0o7777, 0o600);
        assert_eq!(
            (live.uid, live.gid, live.size, live.nlink),
            (21, 22, 3901, 0)
        );
        drop(storage);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&wal_path).unwrap() {
            recovered.replay_record(&record);
        }
        let (path, recovered) = recovered.read_by_inode(ino).unwrap();
        assert_eq!(path, "");
        assert_eq!(recovered.mode & 0o7777, 0o600);
        assert_eq!(
            (
                recovered.uid,
                recovered.gid,
                recovered.size,
                recovered.nlink
            ),
            (21, 22, 3901, 0)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn size_publication_does_not_regress_inode_time_under_clock_skew() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let future = DashMapMetadataStorage::<RWLockMetadataWrapper>::now() + 10_000;
        storage
            .create_logged("/single", Metadata::new_file(0o644, 0, 0, future))
            .unwrap();
        storage
            .create_logged("/batch", Metadata::new_file(0o644, 0, 0, future + 1))
            .unwrap();
        let single = storage.read("/single").unwrap().ino;
        let batch = storage.read("/batch").unwrap().ino;

        storage.update_size_by_inode_logged(single, 3901).unwrap();
        storage
            .update_sizes_by_inode_logged_batch(&[(batch, 3901)])
            .unwrap();
        storage
            .project_file_attributes_by_inode(&[(single, 3901, future - 5, future - 5)])
            .unwrap();

        let single = storage.read("/single").unwrap();
        assert_eq!((single.mtime, single.ctime), (future, future));
        let batch = storage.read("/batch").unwrap();
        assert_eq!((batch.mtime, batch.ctime), (future + 1, future + 1));
    }

    #[test]
    fn projected_inode_attributes_update_all_local_links_but_not_remote_aliases() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/local", Metadata::new_file(0o644, 0, 0, 1))
            .unwrap();
        storage.link_logged("/local", "/linked").unwrap();
        let local = storage.read("/local").unwrap();

        let mut remote = Metadata::new_file(0o600, 1, 1, 2);
        remote.ino = local.ino;
        assert!(remote.bind_remote_home(7, 3));
        storage.create_logged("/remote", remote).unwrap();

        storage
            .project_file_attributes_by_inode(&[(local.ino, 3901, 11, 12)])
            .unwrap();

        for path in ["/local", "/linked"] {
            let projected = storage.read(path).unwrap();
            assert_eq!(projected.size, 3901);
            assert_eq!((projected.mtime, projected.ctime), (11, 12));
        }
        assert_eq!(storage.read("/remote").unwrap().size, 0);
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
    fn deferred_create_is_runtime_visible_but_requires_a_wal_prefix_cut_for_recovery() {
        let dir = tempdir();
        let volatile_path = dir.join("volatile.wal");
        let mut volatile = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        volatile.attach_wal(Arc::new(WalWriter::open(&volatile_path).unwrap()));
        volatile
            .create_logged_batch_with_durability(
                &[("/volatile".to_owned(), Metadata::new_file(0o644, 1, 2, 3))],
                false,
            )
            .unwrap();
        assert!(volatile.read("/volatile").is_some());
        assert!(read_wal(&volatile_path).unwrap().is_empty());
        drop(volatile);
        assert!(read_wal(&volatile_path).unwrap().is_empty());

        let durable_path = dir.join("durable.wal");
        let wal = Arc::new(WalWriter::open(&durable_path).unwrap());
        let mut durable = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        durable.attach_wal(wal.clone());
        durable
            .create_logged_batch_with_durability(
                &[("/durable".to_owned(), Metadata::new_file(0o600, 4, 5, 6))],
                false,
            )
            .unwrap();
        wal.persist_deferred().unwrap();
        drop(durable);

        let recovered = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        for record in read_wal(&durable_path).unwrap() {
            recovered.replay_record(&record);
        }
        assert!(recovered.read("/durable").is_some());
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

    #[derive(Debug, Default)]
    struct RecordingPublicationSink {
        batches: Mutex<Vec<MetadataPublicationBatch>>,
        reject: std::sync::atomic::AtomicBool,
        failed_closed: std::sync::atomic::AtomicBool,
    }

    impl MetadataPublicationSink for RecordingPublicationSink {
        fn publish_after_images(&self, batch: &MetadataPublicationBatch) -> std::io::Result<()> {
            if self.reject.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("injected publication failure"));
            }
            self.batches.lock().unwrap().push(batch.clone());
            Ok(())
        }

        fn fail_closed(&self) {
            self.failed_closed.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn metadata_publication_groups_batch_after_images_at_the_mutation_boundary() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let sink = Arc::new(RecordingPublicationSink::default());
        let installed: Arc<dyn MetadataPublicationSink> = sink.clone();
        storage.install_publication_sink(installed).unwrap();

        storage
            .create_logged_batch(&[
                ("/a".to_owned(), Metadata::new_file(0o644, 1, 2, 3)),
                ("/b".to_owned(), Metadata::new_file(0o600, 4, 5, 6)),
            ])
            .unwrap();
        let batches = sink.batches.lock().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].dentries.len(), 2);
        assert_eq!(batches[0].inodes.len(), 2);
        assert!(batches[0]
            .dentries
            .iter()
            .all(|dentry| dentry.parent.ino == 1 && dentry.child.is_some()));
        drop(batches);

        storage
            .remove_logged_batch(&["/a".to_owned(), "/b".to_owned()])
            .unwrap();
        let batches = sink.batches.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[1].dentries.len(), 2);
        assert!(batches[1]
            .dentries
            .iter()
            .all(|dentry| dentry.child.is_none()));
    }

    #[test]
    fn metadata_publication_failure_is_fail_closed_without_rewriting_posix_result() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let sink = Arc::new(RecordingPublicationSink::default());
        sink.reject.store(true, Ordering::Relaxed);
        let installed: Arc<dyn MetadataPublicationSink> = sink.clone();
        storage.install_publication_sink(installed).unwrap();

        storage
            .create_logged("/committed", Metadata::new_file(0o640, 7, 8, 9))
            .unwrap();
        assert!(storage.read("/committed").is_some());
        assert!(sink.failed_closed.load(Ordering::Relaxed));
    }

    #[test]
    fn publication_sink_rebuilds_recovered_namespace_before_incremental_updates() {
        let storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        storage
            .create_logged("/dir", Metadata::new_dir(0o755, 1, 2, 3))
            .unwrap();
        storage
            .create_logged("/dir/file", Metadata::new_file(0o640, 4, 5, 6))
            .unwrap();

        let sink = Arc::new(RecordingPublicationSink::default());
        let installed: Arc<dyn MetadataPublicationSink> = sink.clone();
        storage
            .install_publication_sink_with_rebuild(installed)
            .unwrap();

        let batches = sink.batches.lock().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .dentries
                .iter()
                .map(|dentry| dentry.path.as_str())
                .collect::<Vec<_>>(),
            vec!["/dir", "/dir/file"]
        );
        assert_eq!(batches[0].inodes.len(), 3);
        drop(batches);

        storage
            .create_logged("/after", Metadata::new_file(0o600, 7, 8, 9))
            .unwrap();
        assert_eq!(sink.batches.lock().unwrap().len(), 2);
    }
}

impl MetadataStorage for DashMapMetadataStorage<RWLockMetadataWrapper> {
    type MetadataWrapper = RWLockMetadataWrapper;

    fn new() -> Self {
        let result: Self = DashMapMetadataStorage {
            metadata_storage: DashMap::new(),
            inode_storage: DashMap::new(),
            wal: None,
            mutation: Mutex::new(()),
            publication_sink: RwLock::new(None),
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
        let wrapper = if value.home_authority.is_none() {
            self.inode_storage
                .get(&value.ino)
                .map(|existing| existing.value().clone())
                .unwrap_or_else(|| {
                    let wrapper = RWLockMetadataWrapper::new(value.clone());
                    self.inode_storage.insert(value.ino, wrapper.clone());
                    wrapper
                })
        } else {
            RWLockMetadataWrapper::new(value)
        };
        self.metadata_storage.insert(key.into(), wrapper);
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

    pub fn wal_timing_snapshot(&self) -> WalTimingSnapshot {
        self.wal
            .as_ref()
            .map(|wal| wal.timing_snapshot())
            .unwrap_or_default()
    }

    pub fn install_publication_sink(
        &self,
        sink: Arc<dyn MetadataPublicationSink>,
    ) -> Result<(), crate::error::Error> {
        let mut current = self
            .publication_sink
            .write()
            .map_err(|_| crate::error::Error::Io)?;
        if current.is_some() {
            return Err(crate::error::Error::Exists);
        }
        *current = Some(sink);
        Ok(())
    }

    /// Rebuild a complete runtime publication from the recovered namespace
    /// and install the incremental sink without opening a mutation gap. This
    /// must finish before the corresponding ServingGate enters SERVING so an
    /// empty deterministic dentry slot can safely prove NotFound.
    pub fn install_publication_sink_with_rebuild(
        &self,
        sink: Arc<dyn MetadataPublicationSink>,
    ) -> Result<(), crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut current = self
            .publication_sink
            .write()
            .map_err(|_| crate::error::Error::Io)?;
        if current.is_some() {
            return Err(crate::error::Error::Exists);
        }
        let batch = self
            .namespace_publication_batch_locked()
            .map_err(|_| crate::error::Error::Io)?;
        if sink.publish_after_images(&batch).is_err() {
            sink.fail_closed();
            return Err(crate::error::Error::Io);
        }
        *current = Some(sink);
        Ok(())
    }

    fn namespace_publication_batch_locked(&self) -> std::io::Result<MetadataPublicationBatch> {
        let mut paths = self
            .metadata_storage
            .iter()
            .filter_map(|entry| (entry.key().as_str() != "/").then(|| entry.key().clone()))
            .collect::<Vec<_>>();
        paths.sort();

        let mut batch = MetadataPublicationBatch::default();
        batch.dentries.reserve(paths.len());
        for path in paths {
            let (parent_path, name) = Self::get_parent_path(&path).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "recovered metadata path has no parent",
                )
            })?;
            let parent = self.read(parent_path).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "recovered metadata parent is missing",
                )
            })?;
            let child = self.read(&path).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "recovered metadata child is missing",
                )
            })?;
            let name = name.as_bytes().to_vec();
            batch.dentries.push(MetadataDentryAfterImage {
                path,
                parent,
                name,
                child: Some(child),
            });
        }

        batch.inodes = self
            .inode_storage
            .iter()
            .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
            .collect();
        batch.inodes.sort_by_key(|metadata| metadata.ino);
        batch.metadata_lsn = self.last_applied_lsn();
        Ok(batch)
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

    fn finish_mutation(&self, record: Option<&WalRecord>, operation: &MetaOp) {
        if let Some(record) = record {
            self.last_applied_lsn.store(record.lsn, Ordering::SeqCst);
        }
        self.publish_runtime_after_images(std::slice::from_ref(operation));
    }

    fn finish_mutations(&self, records: &[WalRecord], operations: &[MetaOp]) {
        if let Some(record) = records.last() {
            self.last_applied_lsn.store(record.lsn, Ordering::SeqCst);
        }
        self.publish_runtime_after_images(operations);
    }

    fn publish_runtime_after_images(&self, operations: &[MetaOp]) {
        if operations.is_empty() {
            return;
        }
        let sink = match self.publication_sink.read() {
            Ok(sink) => sink.clone(),
            Err(_) => None,
        };
        let Some(sink) = sink else {
            return;
        };
        let result = self
            .publication_batch_for_operations(operations)
            .and_then(|batch| sink.publish_after_images(&batch));
        if let Err(error) = result {
            log::error!("runtime metadata publication failed closed: {}", error);
            sink.fail_closed();
        }
    }

    fn publication_batch_for_operations(
        &self,
        operations: &[MetaOp],
    ) -> std::io::Result<MetadataPublicationBatch> {
        let mut paths = BTreeSet::<String>::new();
        let mut inodes = BTreeSet::<u64>::new();
        for operation in operations {
            match operation {
                MetaOp::Create { path, metadata } => {
                    paths.insert(path.clone());
                    record_local_inode(&mut inodes, metadata);
                }
                MetaOp::DirentAdd { parent, name, .. } | MetaOp::DirentRemove { parent, name } => {
                    paths.insert(join_metadata_path(parent, name));
                }
                MetaOp::UpdateSize { path, .. }
                | MetaOp::Chmod { path, .. }
                | MetaOp::Chown { path, .. }
                | MetaOp::Touch { path, .. }
                | MetaOp::Remove { path }
                | MetaOp::SetNlink { path, .. }
                | MetaOp::Truncate { path, .. }
                | MetaOp::SetMetadata { path, .. }
                | MetaOp::TruncateWithMetadata { path, .. } => {
                    paths.insert(path.clone());
                }
                MetaOp::Rename { from, to } | MetaOp::RenameWithFlags { from, to, .. } => {
                    paths.insert(from.clone());
                    paths.insert(to.clone());
                }
                MetaOp::Link { existing, new_path } => {
                    paths.insert(existing.clone());
                    paths.insert(new_path.clone());
                }
                MetaOp::TruncateInodeWithMetadata { ino, metadata }
                | MetaOp::SetInodeMetadata { ino, metadata }
                | MetaOp::RemoveInode { ino, metadata } => {
                    inodes.insert(*ino);
                    record_local_inode(&mut inodes, metadata);
                }
                MetaOp::RemoveWithMetadata { path, metadata }
                | MetaOp::DetachNamespace { path, metadata } => {
                    paths.insert(path.clone());
                    record_local_inode(&mut inodes, metadata);
                }
                MetaOp::RenameWithMetadata {
                    from,
                    to,
                    source,
                    replaced,
                    ..
                } => {
                    paths.insert(from.clone());
                    paths.insert(to.clone());
                    record_local_inode(&mut inodes, source);
                    if let Some(replaced) = replaced {
                        record_local_inode(&mut inodes, replaced);
                    }
                }
                MetaOp::ReserveInodes { .. } => {}
            }
        }

        let affected_paths = paths.clone();
        let mut batch = MetadataPublicationBatch::default();
        for path in paths {
            if path == "/" {
                if let Some(metadata) = self.read(&path) {
                    record_local_inode(&mut inodes, &metadata);
                }
                continue;
            }
            let (parent_path, name) = Self::get_parent_path(&path).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "runtime metadata path has no parent",
                )
            })?;
            let Some(parent) = self.read(parent_path) else {
                if affected_paths.contains(parent_path) {
                    continue;
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "runtime metadata parent disappeared",
                ));
            };
            let child = self.read(&path);
            if let Some(child) = &child {
                record_local_inode(&mut inodes, child);
            }
            let name = name.as_bytes().to_vec();
            batch.dentries.push(MetadataDentryAfterImage {
                path,
                parent,
                name,
                child,
            });
        }
        for ino in inodes {
            if let Some(metadata) = self
                .inode_storage
                .get(&ino)
                .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
            {
                batch.inodes.push(metadata);
            }
        }
        batch.metadata_lsn = self.last_applied_lsn();
        Ok(batch)
    }

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64
    }

    /// Resolve one complete committed path while holding the namespace
    /// mutation lock.  This is cold-path material for a CXL location hint, not
    /// a client metadata cache and not recovery state.
    pub fn metadata_path_after_images(
        &self,
        path: &str,
    ) -> Result<Vec<MetadataDentryAfterImage>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        self.metadata_path_after_images_locked(path)
    }

    /// Resolve and consume a path after-image without releasing the namespace
    /// serialization boundary in between.  A direct-location hint must be
    /// registered here; otherwise a concurrent rename/unlink could publish a
    /// newer state before a stale cold-lookup image is installed.
    pub fn with_metadata_path_after_images<T>(
        &self,
        path: &str,
        consume: impl FnOnce(&[MetadataDentryAfterImage]) -> Result<T, crate::error::Error>,
    ) -> Result<T, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let path = self.metadata_path_after_images_locked(path)?;
        consume(&path)
    }

    fn metadata_path_after_images_locked(
        &self,
        path: &str,
    ) -> Result<Vec<MetadataDentryAfterImage>, crate::error::Error> {
        if !path.starts_with('/') || path == "/" {
            return if path == "/" {
                Ok(Vec::new())
            } else {
                Err(crate::error::Error::Invalid)
            };
        }
        let mut parent_path = "/".to_owned();
        let mut parent = self.read("/").ok_or(crate::error::Error::NotFound)?;
        let mut result = Vec::new();
        for name in path.split('/').filter(|component| !component.is_empty()) {
            if name == "." || name == ".." || name.len() > 255 || name.as_bytes().contains(&0) {
                return Err(crate::error::Error::Invalid);
            }
            let child_path = join_metadata_path(&parent_path, name);
            let child = self
                .read(&child_path)
                .ok_or(crate::error::Error::NotFound)?;
            result.push(MetadataDentryAfterImage {
                path: child_path.clone(),
                parent,
                name: name.as_bytes().to_vec(),
                child: Some(child.clone()),
            });
            parent_path = child_path;
            parent = child;
            if result.len() > MAX_METADATA_PATH_COMPONENTS {
                return Err(crate::error::Error::Invalid);
            }
        }
        Ok(result)
    }

    pub fn read_by_inode(&self, ino: u64) -> Option<(String, Metadata)> {
        let metadata = self
            .inode_storage
            .get(&ino)?
            .value()
            .access_ref(|metadata| metadata.clone());
        let mut matches = self
            .metadata_storage
            .iter()
            .filter_map(|entry| {
                let matches = entry.value().access_ref(|metadata| {
                    metadata.ino == ino && metadata.home_authority.is_none()
                });
                matches.then(|| entry.key().clone())
            })
            .collect::<Vec<_>>();
        matches.sort();
        Some((matches.into_iter().next().unwrap_or_default(), metadata))
    }

    /// Read authority-local inode state without resolving a namespace alias.
    ///
    /// Callers which only need the inode attributes must not pay the O(N)
    /// path-table scan in `read_by_inode`.  Local hard links share this exact
    /// wrapper, while remote aliases are deliberately absent from the local
    /// inode index even when their numeric inode collides.
    pub fn read_inode(&self, ino: u64) -> Option<Metadata> {
        self.inode_storage
            .get(&ino)
            .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
    }

    /// Recovery-only enumeration. Live unlink uses the O(1) FileId index;
    /// scanning all inode states is reserved for authority startup, when no
    /// pre-restart OFD pin remains valid.
    pub fn zero_link_inode_ids(&self) -> Vec<u64> {
        let mut ids = self
            .inode_storage
            .iter()
            .filter_map(|entry| {
                entry
                    .value()
                    .access_ref(|metadata| (metadata.nlink == 0).then_some(metadata.ino))
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    pub fn read_by_file_id(
        &self,
        file: FileId,
        local_authority: u32,
        local_generation: u32,
    ) -> Option<(String, Metadata)> {
        let mut matches = self
            .metadata_storage
            .iter()
            .filter_map(|entry| {
                let metadata = entry.value().access_ref(|metadata| metadata.clone());
                let candidate = FileId {
                    home_authority: metadata.home_authority.unwrap_or(local_authority),
                    home_generation: metadata
                        .home_authority
                        .map(|_| metadata.home_generation)
                        .unwrap_or(local_generation),
                    local_ino: metadata.ino,
                };
                (candidate == file).then(|| (entry.key().clone(), metadata))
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
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    /// Durably advance the allocator before issuing a direct-mutation grant.
    /// The grant is intentionally coarse: one WAL barrier protects the whole
    /// interval, never one barrier per subsequent file create.
    pub fn reserve_inode_block_logged(
        &self,
        count: u32,
    ) -> Result<(u64, Option<WalRecord>), crate::error::Error> {
        if count == 0 {
            return Err(crate::error::Error::Invalid);
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let start = self.next_inode.load(Ordering::SeqCst).max(2);
        let end = start
            .checked_add(u64::from(count))
            .ok_or(crate::error::Error::Invalid)?;
        let op = MetaOp::ReserveInodes { start, count };
        let record = self.log(&op)?;
        self.next_inode.store(end, Ordering::SeqCst);
        self.finish_mutation(record.as_ref(), &op);
        Ok((start, record))
    }

    /// Persist independent creates with one WAL barrier.  The batch changes
    /// only the durability cut: every namespace operation retains its own LSN
    /// and replay record, and nothing is published in memory until the full
    /// batch is durable.
    pub fn create_logged_batch(
        &self,
        entries: &[(String, Metadata)],
    ) -> Result<Vec<(Metadata, Option<WalRecord>)>, crate::error::Error> {
        self.create_logged_batch_with_durability(entries, true)
    }

    /// Append one namespace batch either as a durable WAL cut or as the
    /// volatile suffix owned by the authority persistence coordinator. In the
    /// deferred form the exact framed records and LSNs remain process-local
    /// until the coordinator closes the continuous WAL prefix.
    pub fn create_logged_batch_with_durability(
        &self,
        entries: &[(String, Metadata)],
        durable: bool,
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
            Some(wal) => (if durable {
                wal.append_batch(&operations)
            } else {
                wal.append_batch_deferred(&operations)
            })
            .map_err(|error| {
                log::error!("WAL create batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for (path, metadata) in &prepared {
            self.create(path, metadata.clone());
        }
        self.finish_mutations(&records, &operations);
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
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    pub fn detach_namespace_logged(
        &self,
        path: &str,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let metadata = self
            .inner_read(path)
            .ok_or(crate::error::Error::NotFound)?
            .access_ref(|metadata| metadata.clone());
        self.detach_namespace_with_metadata_logged(path, metadata)
    }

    pub fn detach_namespace_with_metadata_logged(
        &self,
        path: &str,
        metadata: Metadata,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        if path == "/" {
            return Err(crate::error::Error::Invalid);
        }
        let current = self
            .inner_read(path)
            .ok_or(crate::error::Error::NotFound)?
            .access_ref(|metadata| metadata.clone());
        if current.ino != metadata.ino
            || current.home_authority != metadata.home_authority
            || current.home_generation != metadata.home_generation
            || current.get_file_type() != metadata.get_file_type()
        {
            return Err(crate::error::Error::Invalid);
        }
        let op = MetaOp::DetachNamespace {
            path: path.to_owned(),
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        self.apply_detach(path, &metadata);
        self.finish_mutation(record.as_ref(), &op);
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
        self.remove_logged_batch_retaining(paths, &BTreeMap::new())
    }

    /// Persist independent namespace removals with one WAL barrier while
    /// retaining selected final-link local inodes for open OFDs. The retained
    /// path is encoded as one DetachNamespace after-image with nlink=0; all
    /// earlier aliases remain ordinary prefix-safe RemoveWithMetadata records.
    pub fn remove_logged_batch_retaining(
        &self,
        paths: &[String],
        retained_final_paths: &BTreeMap<u64, String>,
    ) -> Result<Vec<WalRecord>, crate::error::Error> {
        self.remove_logged_batch_retaining_with_durability(paths, retained_final_paths, true)
    }

    pub fn remove_logged_batch_retaining_with_durability(
        &self,
        paths: &[String],
        retained_final_paths: &BTreeMap<u64, String>,
        durable: bool,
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
            if retained_final_paths.get(&metadata.ino) == Some(path) {
                if metadata.home_authority.is_some() || metadata.is_dir() || metadata.is_symlink() {
                    return Err(crate::error::Error::Invalid);
                }
                let mut after = metadata;
                after.nlink = 0;
                operations.push(MetaOp::DetachNamespace {
                    path: path.clone(),
                    metadata: after,
                });
            } else {
                operations.push(MetaOp::RemoveWithMetadata {
                    path: path.clone(),
                    metadata,
                });
            }
        }
        let records = match self.wal.as_ref() {
            Some(wal) => (if durable {
                wal.append_batch(&operations)
            } else {
                wal.append_batch_deferred(&operations)
            })
            .map_err(|error| {
                log::error!("WAL remove batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for operation in &operations {
            match operation {
                MetaOp::RemoveWithMetadata { path, .. } => self.apply_remove(path),
                MetaOp::DetachNamespace { path, metadata } => self.apply_detach(path, metadata),
                _ => unreachable!("remove batch emitted unexpected metadata operation"),
            }
        }
        self.finish_mutations(&records, &operations);
        Ok(records)
    }

    pub fn remove_inode_logged(&self, ino: u64) -> Result<Option<WalRecord>, crate::error::Error> {
        if ino == 0 {
            return Err(crate::error::Error::Invalid);
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let metadata = self
            .inode_storage
            .get(&ino)
            .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
            .ok_or(crate::error::Error::NotFound)?;
        if metadata.home_authority.is_some() || metadata.nlink != 0 {
            return Err(crate::error::Error::Invalid);
        }
        let op = MetaOp::RemoveInode {
            ino,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        self.apply_remove_inode(ino);
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    /// Remove several already-detached local inodes with one WAL durability
    /// cut. Validation is completed for the whole group before either the WAL
    /// or the live inode table is changed, so a rejected member cannot leave a
    /// partially applied group. Each inode retains its own framed record and
    /// LSN for prefix-safe recovery.
    pub fn remove_inodes_logged_batch_with_durability(
        &self,
        inos: &[u64],
        durable: bool,
    ) -> Result<Vec<WalRecord>, crate::error::Error> {
        if inos.is_empty() {
            return Ok(Vec::new());
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let mut unique = BTreeSet::new();
        let mut operations = Vec::with_capacity(inos.len());
        for ino in inos {
            if *ino == 0 || !unique.insert(*ino) {
                return Err(crate::error::Error::Invalid);
            }
            let metadata = self
                .inode_storage
                .get(ino)
                .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
                .ok_or(crate::error::Error::NotFound)?;
            if metadata.home_authority.is_some() || metadata.nlink != 0 {
                return Err(crate::error::Error::Invalid);
            }
            operations.push(MetaOp::RemoveInode {
                ino: *ino,
                metadata,
            });
        }
        let records = match self.wal.as_ref() {
            Some(wal) => (if durable {
                wal.append_batch(&operations)
            } else {
                wal.append_batch_deferred(&operations)
            })
            .map_err(|error| {
                log::error!("WAL remove-inode batch append failed: {}", error);
                crate::error::Error::Io
            })?,
            None => Vec::new(),
        };
        for operation in &operations {
            let MetaOp::RemoveInode { ino, .. } = operation else {
                unreachable!("remove-inode batch emitted unexpected metadata operation")
            };
            self.apply_remove_inode(*ino);
        }
        self.finish_mutations(&records, &operations);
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
            // An inode can be created with a client-observed realtime that is
            // slightly ahead of this authority's clock.  A later write must
            // not make the inode timeline run backwards merely because the
            // distributed clocks have bounded skew.
            let write_time = now.max(metadata.mtime).max(metadata.ctime);
            metadata.mtime = write_time;
            metadata.ctime = write_time;
        })
    }

    pub fn update_size_by_inode_logged(
        &self,
        ino: u64,
        new_size: usize,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self
            .inode_storage
            .get(&ino)
            .map(|entry| entry.value().clone())
            .ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|metadata| metadata.clone());
        if metadata.size >= new_size {
            return Ok(None);
        }
        let now = Self::now().max(metadata.mtime).max(metadata.ctime);
        metadata.size = new_size;
        metadata.mtime = now;
        metadata.ctime = now;
        let op = MetaOp::SetInodeMetadata {
            ino,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_mutation(record.as_ref(), &op);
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

        let now = Self::now();
        let mut changes = Vec::new();
        let mut operations = Vec::new();
        for (ino, new_size) in desired {
            let wrapper = self
                .inode_storage
                .get(&ino)
                .map(|entry| entry.value().clone())
                .ok_or(crate::error::Error::NotFound)?;
            let mut metadata = wrapper.access_ref(|metadata| metadata.clone());
            if metadata.size >= new_size {
                continue;
            }
            let write_time = now.max(metadata.mtime).max(metadata.ctime);
            metadata.size = new_size;
            metadata.mtime = write_time;
            metadata.ctime = write_time;
            operations.push(MetaOp::SetInodeMetadata {
                ino,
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
        self.finish_mutations(&records, &operations);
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
        let wrappers = desired
            .keys()
            .map(|ino| {
                let wrapper = self
                    .inode_storage
                    .get(ino)
                    .map(|entry| entry.value().clone())
                    .ok_or(crate::error::Error::NotFound)?;
                if wrapper.access_ref(|metadata| {
                    metadata.ino != *ino || metadata.home_authority.is_some()
                }) {
                    return Err(crate::error::Error::Invalid);
                }
                Ok((*ino, wrapper))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        for (ino, (size, mtime, ctime)) in desired {
            let wrapper = wrappers.get(&ino).ok_or(crate::error::Error::Io)?;
            wrapper.access_mut(|metadata| {
                metadata.size = size;
                metadata.mtime = metadata.mtime.max(mtime);
                metadata.ctime = metadata.ctime.max(ctime);
            });
        }
        let operations = attributes
            .iter()
            .filter_map(|(ino, _, _, _)| {
                self.inode_storage
                    .get(ino)
                    .map(|entry| MetaOp::SetInodeMetadata {
                        ino: *ino,
                        metadata: entry.value().access_ref(|metadata| metadata.clone()),
                    })
            })
            .collect::<Vec<_>>();
        self.publish_runtime_after_images(&operations);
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
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    pub fn truncate_by_inode_logged(
        &self,
        ino: u64,
        new_size: usize,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self
            .inode_storage
            .get(&ino)
            .map(|entry| entry.value().clone())
            .ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|current| current.clone());
        if metadata.home_authority.is_some() || metadata.ino != ino {
            return Err(crate::error::Error::Invalid);
        }
        let now = Self::now().max(metadata.mtime).max(metadata.ctime);
        metadata.size = new_size;
        metadata.mtime = now;
        metadata.ctime = now;
        let op = MetaOp::TruncateInodeWithMetadata {
            ino,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_mutation(record.as_ref(), &op);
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

    pub fn chmod_by_inode_logged(
        &self,
        ino: u64,
        mode: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        self.update_inode_metadata_logged(ino, |metadata| {
            metadata.mode = (metadata.mode & !0o7777) | (mode & 0o7777);
            metadata.ctime = Self::now().max(metadata.ctime);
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

    pub fn chown_by_inode_logged(
        &self,
        ino: u64,
        uid: u32,
        gid: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        self.update_inode_metadata_logged(ino, |metadata| {
            if uid != u32::MAX {
                metadata.uid = uid;
            }
            if gid != u32::MAX {
                metadata.gid = gid;
            }
            metadata.ctime = Self::now().max(metadata.ctime);
        })
    }

    fn update_inode_metadata_logged(
        &self,
        ino: u64,
        update: impl FnOnce(&mut Metadata),
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self
            .inode_storage
            .get(&ino)
            .map(|entry| entry.value().clone())
            .ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|current| current.clone());
        if metadata.home_authority.is_some() || metadata.ino != ino {
            return Err(crate::error::Error::Invalid);
        }
        update(&mut metadata);
        let op = MetaOp::SetInodeMetadata {
            ino,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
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
        self.finish_mutation(record.as_ref(), &op);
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
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    pub fn set_nlink_by_inode_logged(
        &self,
        ino: u64,
        nlink: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        if ino == 0 {
            return Err(crate::error::Error::Invalid);
        }
        let _mutation = self.mutation.lock().map_err(|_| crate::error::Error::Io)?;
        let wrapper = self
            .inode_storage
            .get(&ino)
            .map(|entry| entry.value().clone())
            .ok_or(crate::error::Error::NotFound)?;
        let mut metadata = wrapper.access_ref(|metadata| metadata.clone());
        metadata.nlink = nlink;
        let op = MetaOp::SetInodeMetadata {
            ino,
            metadata: metadata.clone(),
        };
        let record = self.log(&op)?;
        wrapper.access_mut(|current| *current = metadata.clone());
        self.finish_mutation(record.as_ref(), &op);
        Ok(record)
    }

    pub fn set_nlink_logged(
        &self,
        path: &str,
        nlink: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        if nlink == 0 {
            return Err(crate::error::Error::Invalid);
        }
        self.update_metadata_logged(path, |metadata| metadata.nlink = nlink)
    }

    pub fn bind_home_identity_logged(
        &self,
        path: &str,
        authority: u32,
        generation: u32,
    ) -> Result<Option<WalRecord>, crate::error::Error> {
        if generation == 0 {
            return Err(crate::error::Error::Invalid);
        }
        let current = self.read(path).ok_or(crate::error::Error::NotFound)?;
        if let Some(existing) = current.home_authority {
            return if existing == authority && current.home_generation == generation {
                Ok(None)
            } else {
                Err(crate::error::Error::Invalid)
            };
        }
        self.update_metadata_logged(path, |metadata| {
            let bound = metadata.bind_remote_home(authority, generation);
            debug_assert!(bound);
        })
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
        self.finish_mutation(record.as_ref(), &op);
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
        let mut inode_states = self
            .inode_storage
            .iter()
            .map(|entry| entry.value().access_ref(|metadata| metadata.clone()))
            .collect::<Vec<_>>();
        inode_states.sort_by_key(|metadata| metadata.ino);
        MetadataSnapshot {
            covered_lsn: self.last_applied_lsn(),
            entries,
            inode_states,
            next_inode: self.next_inode.load(Ordering::SeqCst).max(2),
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
        self.inode_storage.clear();
        let mut by_inode = HashMap::<(Option<u32>, u64), RWLockMetadataWrapper>::new();
        let mut max_inode = 1u64;
        for metadata in &snap.inode_states {
            if metadata.home_authority.is_some() || metadata.ino == 0 {
                continue;
            }
            let wrapper = RWLockMetadataWrapper::new(metadata.clone());
            self.inode_storage.insert(metadata.ino, wrapper.clone());
            by_inode.insert((None, metadata.ino), wrapper);
            max_inode = max_inode.max(metadata.ino);
        }
        for e in &snap.entries {
            let identity = (e.metadata.home_authority, e.metadata.ino);
            let wrapper = if let Some(wrapper) = by_inode.get(&identity) {
                wrapper.clone()
            } else {
                let wrapper = RWLockMetadataWrapper::new(e.metadata.clone());
                by_inode.insert(identity, wrapper.clone());
                if e.metadata.home_authority.is_none() {
                    self.inode_storage.insert(e.metadata.ino, wrapper.clone());
                }
                wrapper
            };
            wrapper.access_dirent_mut(|map| {
                for (name, file_type) in &e.dirents {
                    map.insert(name.clone(), *file_type);
                }
            });
            if e.metadata.home_authority.is_none() {
                max_inode = max_inode.max(e.metadata.ino);
            }
            self.metadata_storage.insert(e.path.clone(), wrapper);
        }
        self.next_inode.store(
            snap.next_inode.max(max_inode.saturating_add(1)).max(2),
            Ordering::SeqCst,
        );
        self.last_applied_lsn
            .store(snap.covered_lsn, Ordering::SeqCst);
    }

    pub fn last_applied_lsn(&self) -> u64 {
        self.last_applied_lsn.load(Ordering::SeqCst)
    }

    /// Return an in-process continuous WAL tail through an already-applied
    /// metadata watermark. This includes deferred records that intentionally
    /// have not reached the durable WAL file yet.
    pub fn recent_wal_records_after(
        &self,
        after_lsn: u64,
        through_lsn: u64,
    ) -> Option<Vec<WalRecord>> {
        self.wal
            .as_ref()?
            .recent_records_after(after_lsn, through_lsn)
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
            MetaOp::TruncateInodeWithMetadata { ino, metadata } => {
                if let Some(wrapper) = self.inode_storage.get(ino) {
                    wrapper.access_mut(|current| *current = metadata.clone());
                } else if metadata.home_authority.is_none() && metadata.ino == *ino {
                    self.inode_storage
                        .insert(*ino, RWLockMetadataWrapper::new(metadata.clone()));
                }
            }
            MetaOp::DetachNamespace { path, metadata } => self.apply_detach(path, metadata),
            MetaOp::SetInodeMetadata { ino, metadata } => {
                if let Some(wrapper) = self.inode_storage.get(ino) {
                    wrapper.access_mut(|current| *current = metadata.clone());
                } else if metadata.home_authority.is_none() && metadata.ino == *ino {
                    self.inode_storage
                        .insert(*ino, RWLockMetadataWrapper::new(metadata.clone()));
                }
            }
            MetaOp::RemoveInode { ino, .. } => self.apply_remove_inode(*ino),
            MetaOp::ReserveInodes { start, count } => {
                if let Some(end) = start.checked_add(u64::from(*count)) {
                    self.next_inode.fetch_max(end.max(2), Ordering::SeqCst);
                }
            }
        }
    }

    fn apply_remove(&self, path: &str) {
        if let Some((_, wrapper)) = self.metadata_storage.remove(path) {
            if let Some((parent, name)) = Self::get_parent_path(path) {
                self.inner_dirent_remove(parent, name);
            }
            let (ino, remaining) = wrapper.access_mut(|metadata| {
                if !metadata.is_dir() {
                    metadata.nlink = metadata.nlink.saturating_sub(1);
                }
                (metadata.ino, metadata.nlink)
            });
            if remaining == 0 {
                self.inode_storage.remove(&ino);
            }
        }
    }

    fn apply_detach(&self, path: &str, metadata: &Metadata) {
        if let Some(wrapper) = self.inner_read(path) {
            wrapper.access_mut(|current| *current = metadata.clone());
            if metadata.home_authority.is_none() && metadata.ino != 0 {
                self.inode_storage.insert(metadata.ino, wrapper);
            }
        } else if let Some(wrapper) = self.inode_storage.get(&metadata.ino) {
            wrapper.access_mut(|current| *current = metadata.clone());
        }
        if self.metadata_storage.remove(path).is_some() {
            if let Some((parent, name)) = Self::get_parent_path(path) {
                self.inner_dirent_remove(parent, name);
            }
        }
    }

    fn apply_remove_inode(&self, ino: u64) {
        let removable = self
            .inode_storage
            .get(&ino)
            .is_some_and(|wrapper| wrapper.access_ref(|metadata| metadata.nlink == 0));
        if removable {
            self.inode_storage.remove(&ino);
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
