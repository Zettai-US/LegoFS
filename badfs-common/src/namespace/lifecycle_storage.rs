//! Local lifecycle recovery boundary for the identity namespace. This does not
//! authorize serving/recovery or verify a physical backend: runtime must check
//! its gate and pool binding before using the backend factory.
use super::{NamespaceJournal, NamespaceManifest};
use crate::{
    backend::BlockBackend,
    error::Error,
    lifecycle::{LifecycleFileInfo, LifecycleStore},
    serving_transport::internal::FileId,
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

mod recovery_cut;

const MAGIC: &[u8; 8] = b"LGNL0002";
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn identity(
    manifest: &NamespaceManifest,
    authority: u32,
    pool_binding: [u8; 32],
) -> io::Result<Vec<u8>> {
    if !manifest.authorities().contains(&authority) {
        return Err(invalid(
            "lifecycle authority is outside namespace membership",
        ));
    }
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&manifest.fingerprint());
    bytes.extend_from_slice(&authority.to_le_bytes());
    bytes.extend_from_slice(&pool_binding);
    Ok(bytes)
}
fn lock_directory(path: &Path) -> io::Result<(File, PathBuf)> {
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    // SAFETY: directory owns the live descriptor. Keep it until after store drop.
    if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // Pin relative state access to the locked directory even if renamed. This
    // is a Linux runtime, like the shared-region backend it will accompany.
    let pinned = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));
    Ok((directory, pinned))
}

pub struct NamespaceLifecycleStorage {
    // Drop the store before releasing the directory lock.
    store: LifecycleStore,
    manifest: NamespaceManifest,
    authority: u32,
    pinned: PathBuf,
    truncate_application: Mutex<bool>,
    cut_binding: Mutex<Option<recovery_cut::Binding>>,
    _directory: File,
}
/// Owns one accepted decision and the global application guard independently
/// of the journal lock. Dropping it without successful apply stays failed.
pub struct PreparedNamespaceTruncate<'a> {
    storage: &'a NamespaceLifecycleStorage,
    failed: std::sync::MutexGuard<'a, bool>,
    file: u64,
    sequence: u64,
    attributes: crate::lifecycle::LifecycleFileAttributes,
}
impl PreparedNamespaceTruncate<'_> {
    pub fn apply(mut self) -> Result<u64, Error> {
        self.storage.store.truncate_file_at_metadata_lsn_deferred(
            self.file,
            self.attributes,
            self.sequence,
        )?;
        *self.failed = false;
        Ok(self.sequence)
    }
}

/// Read-only identity validation plus exclusive ownership, held across serving
/// gate admission. Dropping this object never starts lifecycle recovery.
pub struct NamespaceLifecyclePrepared {
    manifest: NamespaceManifest,
    authority: u32,
    max_extents: usize,
    directory: File,
    pinned: PathBuf,
}
impl NamespaceLifecyclePrepared {
    pub fn open(
        self,
        backend: impl FnOnce() -> io::Result<Arc<dyn BlockBackend>>,
    ) -> io::Result<NamespaceLifecycleStorage> {
        let store = LifecycleStore::open_bounded(
            backend()?,
            self.pinned.join("state"),
            self.pinned.join("trace.jsonl"),
            "namespace",
            false,
            self.max_extents,
        )
        .map_err(|error| io::Error::other(format!("namespace lifecycle recovery: {error:?}")))?;
        Ok(NamespaceLifecycleStorage {
            store,
            manifest: self.manifest,
            authority: self.authority,
            pinned: self.pinned,
            truncate_application: Mutex::new(false),
            cut_binding: Mutex::new(None),
            _directory: self.directory,
        })
    }
}
impl NamespaceLifecycleStorage {
    pub fn data_space_usage(&self) -> (u64, u64) {
        self.store.data_space_usage()
    }

    /// Offline formatting only. Never adopt an existing directory, even empty.
    /// An interrupted format is rejected by open; it is not recovery authority.
    pub fn format_new(
        path: &Path,
        manifest: &NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
    ) -> io::Result<()> {
        let bytes = identity(manifest, authority, pool_binding)?;
        std::fs::create_dir(path)?;
        let (directory, pinned) = lock_directory(path)?;
        let mut marker = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(pinned.join("identity"))?;
        marker.write_all(&bytes)?;
        marker.sync_all()?;
        directory.sync_all()?;
        File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?
        .sync_all()
    }

    /// Verify identity and ownership before invoking a possibly mutating backend
    /// factory, then recover the existing lifecycle protocol inside that domain.
    pub fn open(
        path: &Path,
        manifest: NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
        max_extents: usize,
        backend: impl FnOnce() -> io::Result<Arc<dyn BlockBackend>>,
    ) -> io::Result<Self> {
        Self::prepare(path, manifest, authority, pool_binding, max_extents)?.open(backend)
    }

    pub fn prepare(
        path: &Path,
        manifest: NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
        max_extents: usize,
    ) -> io::Result<NamespaceLifecyclePrepared> {
        let expected = identity(&manifest, authority, pool_binding)?;
        if max_extents == 0 {
            return Err(invalid("zero lifecycle extent limit"));
        }
        let (directory, pinned) = lock_directory(path)?;
        let mut marker = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(pinned.join("identity"))?;
        if !marker.metadata()?.is_file() || marker.metadata()?.len() != expected.len() as u64 {
            return Err(invalid("invalid lifecycle identity file"));
        }
        let mut stored = vec![0; expected.len()];
        marker.read_exact(&mut stored)?;
        if stored != expected {
            return Err(invalid("lifecycle namespace identity mismatch"));
        }
        // The underlying lifecycle opener predates identity namespaces. Do not
        // let pre-existing links redirect its snapshot, WAL or diagnostic trace.
        for name in [
            "state",
            "state.wal",
            "trace.jsonl",
            "namespace-cut",
            "namespace-cut.pending",
        ] {
            match std::fs::symlink_metadata(pinned.join(name)) {
                Ok(metadata) if !metadata.is_file() || metadata.nlink() != 1 => {
                    return Err(invalid(
                        "lifecycle state entry is not an exclusive regular file",
                    ));
                }
                Ok(_) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        Ok(NamespaceLifecyclePrepared {
            manifest,
            authority,
            max_extents,
            directory,
            pinned,
        })
    }

    pub fn matches_namespace(&self, manifest: &NamespaceManifest, authority: u32) -> bool {
        &self.manifest == manifest && self.authority == authority
    }

    fn local_id(&self, file: FileId) -> Result<u64, Error> {
        // Lifecycle reserves the high half for remote shards and its arena.
        if file.validate().is_err()
            || file.local_ino >= (1u64 << 63)
            || file.home_authority != self.authority
            || file.home_generation != self.manifest.format_generation()
        {
            return Err(Error::Invalid);
        }
        Ok(file.local_ino)
    }

    /// Call after namespace admission. Only the accepted home inode authorizes
    /// materialization, never a local name scan. The namespace WAL already owns
    /// empty-file recovery, so this adds no second synchronous durability cut.
    pub fn materialize(&self, journal: &NamespaceJournal, file: FileId) -> Result<(), Error> {
        let local = self.local_id(file)?;
        let shard = journal.state().map_err(|_| Error::Io)?;
        if shard.manifest() != &self.manifest || shard.authority() != self.authority {
            return Err(Error::Invalid);
        }
        let inode = shard
            .inode(file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        if inode.value.metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32
            || inode.value.symlink_target.is_some()
        {
            return Err(Error::Invalid);
        }
        self.store.ensure_files_deferred(&[(
            local,
            format!(
                "inode:{}:{}:{}",
                file.home_authority, file.home_generation, local
            ),
        )])
    }

    /// Read-only preflight before accepting a successor's RootAnchor rebuild
    /// intent. A mismatched data prefix must not poison that recovery intent.
    pub fn validate_replay_journal(&self, journal: &NamespaceJournal) -> Result<(), Error> {
        let shard = journal.state().map_err(|_| Error::Io)?;
        if !self.matches_namespace(shard.manifest(), shard.authority()) {
            return Err(Error::Invalid);
        }
        recovery_cut::validate(&self.pinned, journal, self.store.checked_metadata_lsn()?)
            .map_err(|_| Error::Invalid)
    }

    /// Apply exactly the next durable truncate decision. All files share the
    /// replay cursor, so this serializes truncate application only. The caller
    /// owns journal admission and must fail its authority on an application I/O
    /// error. It must not run closed-startup replay concurrently with this API.
    /// This does not seal a durability cut or wait for unrelated writer receipts.
    /// First use/reopen validates the accepted prefix; subsequent appends on
    /// the same locked journal use its incremental digest and bounded cut I/O.
    pub fn apply_next_truncate(
        &self,
        journal: &NamespaceJournal,
        sequence: u64,
    ) -> Result<u64, Error> {
        self.prepare_next_truncate(journal, sequence)?.apply()
    }

    /// Accept under journal admission, then release that admission before the
    /// owned data transition. Later namespace appends cannot alter this decision.
    pub fn prepare_next_truncate(
        &self,
        journal: &NamespaceJournal,
        sequence: u64,
    ) -> Result<PreparedNamespaceTruncate<'_>, Error> {
        let mut failed = self.truncate_application.lock().map_err(|_| Error::Io)?;
        if *failed {
            return Err(Error::Io);
        }
        let shard = journal.state().map_err(|_| Error::Io)?;
        if !self.matches_namespace(shard.manifest(), shard.authority()) {
            return Err(Error::Invalid);
        }
        let cursor = self.store.checked_metadata_lsn()?;
        let intent = journal
            .state()
            .map_err(|_| Error::Io)?
            .next_truncate_after(cursor)
            .ok_or(Error::Invalid)?;
        if intent.version != sequence {
            return Err(Error::Invalid);
        }
        recovery_cut::bind_incremental(
            &self.pinned,
            &self._directory,
            journal,
            cursor,
            &mut *self.cut_binding.lock().map_err(|_| Error::Io)?,
        )
        .map_err(|_| Error::Invalid)?;
        self.materialize(journal, intent.value.file)?;
        // An uncertain partial tail must not allow a later decision to advance
        // the global cursor. Only reopening/replay can resolve that failure.
        *failed = true;
        Ok(PreparedNamespaceTruncate {
            storage: self,
            failed,
            file: self.local_id(intent.value.file)?,
            sequence,
            attributes: intent.value.attributes,
        })
    }

    /// Recover accepted truncate decisions while serving admission is closed.
    /// The runtime owns the journal lock and must exclude publication throughout
    /// this call. A live receipt/read/arena obligation is rejected before work;
    /// recovery must never block behind a future command on its own SPSC lane.
    pub fn replay_truncates_before_serving(
        &self,
        journal: &NamespaceJournal,
    ) -> Result<u64, Error> {
        let application = self
            .truncate_application
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => Error::Errno(libc::EBUSY),
                std::sync::TryLockError::Poisoned(_) => Error::Io,
            })?;
        if *application {
            return Err(Error::Io);
        }
        let shard = journal.state().map_err(|_| Error::Io)?;
        if !self.matches_namespace(shard.manifest(), shard.authority()) {
            return Err(Error::Invalid);
        }
        let cursor = self.store.checked_metadata_lsn()?;
        if cursor > shard.sequence() {
            return Err(Error::Invalid);
        }
        let intents = shard.truncate_intents_after(cursor);
        let audit = self.store.audit()?;
        if audit.pending_payload_dependencies != 0
            || audit.active_read_leases != 0
            || audit.pending_operations != 0
            || audit.pending_arena_slots != 0
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        // Persist exact WAL acceptance before any destructive replay or cursor
        // publication. An already advanced cursor cannot create its own proof.
        recovery_cut::bind(&self.pinned, &self._directory, journal, cursor)
            .map_err(|_| Error::Invalid)?;
        // Empty inode materialization may intentionally be deferred: the
        // namespace WAL already owns its identity. Recreate all accepted local
        // regular files before the shared-index rebuild queries data attributes,
        // including files with no truncate decisions or durable payload yet.
        for (file, inode) in shard.inodes() {
            if inode.value.metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32 {
                self.materialize(journal, file)?;
            }
        }
        if intents.is_empty() {
            return self.store.persist_metadata_tail();
        }
        for intent in intents {
            self.materialize(journal, intent.value.file)?;
            self.store.truncate_file_at_metadata_lsn_deferred(
                self.local_id(intent.value.file)?,
                intent.value.attributes,
                intent.version,
            )?;
        }
        // All copied tails precede this state/cursor barrier. Only the sealed
        // result can authorize Serving or subsequent journal compaction.
        self.store.persist_metadata_tail()
    }

    /// Serving must bind the owner to an admitted OFD. These operations reuse
    /// the existing batched arena engine; they do not create a path namespace.
    pub fn grant_operation_ids(
        &self,
        owner: u64,
        count: u32,
    ) -> Result<crate::lifecycle::LifecycleOperationIdGrant, Error> {
        self.store.grant_operation_ids_independent(owner, count)
    }
    pub fn acquire_write_arena(
        &self,
        owner: u64,
        count: u32,
        slot_length: u32,
        region: crate::fabric::FabricRegionId,
    ) -> Result<Vec<crate::lifecycle::LifecycleDirectGrant>, Error> {
        self.store
            .acquire_direct_write_arena_independent(owner, count, slot_length, region)
    }
    pub fn release_write_arena(
        &self,
        owner: u64,
        leases: &[crate::lifecycle::LifecycleLease],
    ) -> Result<usize, Error> {
        self.store
            .release_direct_write_arena_independent(owner, leases)
    }
    pub fn commit_write_batch(
        &self,
        file: FileId,
        owner: u64,
        items: &[crate::lifecycle::LifecycleDirectWriteBatchItem],
        attributes: crate::lifecycle::LifecycleFileAttributes,
    ) -> Result<Vec<crate::lifecycle::LifecycleDirectWriteOutcome>, Error> {
        self.commit_write_batch_with_mode(
            file,
            owner,
            items,
            attributes,
            crate::lifecycle::LifecyclePublicationMode::Durable,
        )
    }

    /// Authority-selected ordering; never deserialize this policy from a write request.
    pub fn commit_write_batch_with_mode(
        &self,
        file: FileId,
        owner: u64,
        items: &[crate::lifecycle::LifecycleDirectWriteBatchItem],
        attributes: crate::lifecycle::LifecycleFileAttributes,
        mode: crate::lifecycle::LifecyclePublicationMode,
    ) -> Result<Vec<crate::lifecycle::LifecycleDirectWriteOutcome>, Error> {
        let local = self.local_id(file)?;
        if items.iter().any(|item| {
            item.request.file_id != local
                || item.request.owner != owner
                || item.arena_lease.owner != owner
                || item.request.failpoint.is_some()
        }) {
            return Err(Error::Invalid);
        }
        self.store.commit_direct_write_arena_batch_outcomes(
            items,
            &[(local, attributes)],
            mode,
            &[],
        )
    }

    /// The serving caller must first match this operation to its OFD table.
    pub fn pending_write_ticket(
        &self,
        file: FileId,
        session_generation: u64,
        publication: crate::lifecycle::PayloadPublicationIdentity,
        operation_id: u64,
    ) -> Result<crate::lifecycle::PayloadPersistTicket, Error> {
        self.store.pending_host_persist_ticket(
            self.authority,
            session_generation,
            session_generation,
            self.local_id(file)?,
            publication,
            operation_id,
        )
    }

    /// Nonblocking dependency readiness. The runtime coordinator owns the
    /// monotonic visibility sequence and schedules progress on proof arrival.
    pub fn visible_data_epoch(&self) -> Result<u64, Error> {
        self.store.checked_layout_epoch()
    }

    pub fn persist_ready_writes(&self, visible_sequence: u64) -> Result<Option<u64>, Error> {
        self.store.persist_ready_deferred_state(visible_sequence)
    }

    pub fn record_write_receipts(
        &self,
        file: FileId,
        session_generation: u64,
        receipts: &[crate::lifecycle::HostPersistReceipt],
    ) -> Result<usize, Error> {
        let local = self.local_id(file)?;
        if receipts
            .iter()
            .any(|receipt| receipt.ticket.file_id != local)
        {
            return Err(Error::Invalid);
        }
        self.store.record_pending_host_persist_receipts(
            self.authority,
            session_generation,
            session_generation,
            receipts,
        )
    }

    pub fn select_write_geometry(&self, file: FileId, preferred: u32) -> Result<u32, Error> {
        self.store
            .select_file_range_length(self.local_id(file)?, preferred)
    }

    pub fn acquire_byte_read(
        &self,
        file: FileId,
        owner: u64,
        offset: u64,
        length: u64,
        max_ranges: usize,
        region: crate::fabric::FabricRegionId,
    ) -> Result<crate::lifecycle::LifecycleByteReadPlan, Error> {
        self.store.acquire_byte_read(
            owner,
            self.local_id(file)?,
            offset,
            length,
            max_ranges,
            region,
        )
    }

    pub fn acquire_reads(
        &self,
        file: FileId,
        owner: u64,
        ranges: &[crate::lifecycle::LogicalRange],
        region: crate::fabric::FabricRegionId,
    ) -> Result<Vec<Option<crate::lifecycle::LifecycleReadGrant>>, Error> {
        self.store
            .acquire_reads(owner, self.local_id(file)?, ranges, region)
    }

    /// Caller excludes this file's data publication until EOF/index capture
    /// finishes. The physical snapshot guard survives namespace OFD close.
    pub fn acquire_file_read_snapshot(
        &self,
        file: FileId,
        owner: u64,
        region: crate::fabric::FabricRegionId,
    ) -> Result<crate::lifecycle::LifecycleReadSnapshotGrant, Error> {
        self.store.acquire_read_snapshot_bounded(
            owner,
            self.local_id(file)?,
            region,
            super::NAMESPACE_FILE_READ_MAX_RANGES,
        )
    }

    pub fn release_file_read_snapshot(
        &self,
        snapshot: &crate::lifecycle::LifecycleReadSnapshotGrant,
        completed: bool,
    ) -> Result<(), Error> {
        // Conservatively attest every captured range. This is not a count of
        // application reads; it closes one shared generation guard after all
        // exact OFD capabilities have revoked their local views.
        let ranges = snapshot
            .entries
            .iter()
            .map(|entry| entry.range)
            .collect::<Vec<_>>();
        self.store.release_read_snapshot_bounded(
            snapshot.lease,
            &ranges,
            completed,
            super::NAMESPACE_FILE_READ_MAX_RANGES,
        )?;
        Ok(())
    }
    pub fn release_reads(
        &self,
        file: FileId,
        owner: u64,
        leases: &[crate::lifecycle::LifecycleReadLease],
        completed: bool,
    ) -> Result<Vec<crate::lifecycle::LifecycleReadRelease>, Error> {
        let local = self.local_id(file)?;
        if leases
            .iter()
            .any(|lease| lease.file_id != local || lease.owner != owner)
        {
            return Err(Error::Invalid);
        }
        self.store.release_reads(leases, completed)
    }

    pub fn file_info(&self, file: FileId) -> Result<LifecycleFileInfo, Error> {
        self.store.file_info(self.local_id(file)?)
    }

    pub fn try_file_info(&self, file: FileId) -> Result<Option<LifecycleFileInfo>, Error> {
        self.store.try_file_info(self.local_id(file)?)
    }
}

#[cfg(test)]
mod truncate_tests {
    use super::*;
    use crate::{
        backend::MmapFileBackend,
        lifecycle::{
            LifecycleFileAttributes, LifecycleReserveRequest, LifecycleWritePrecondition,
            LogicalRange,
        },
        metadata::metadata::Metadata,
        namespace::{InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceTruncate},
    };

    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn ordered_shrink_extend_replay_seals_cursor_and_never_resurrects_bytes() {
        let temp = Temp(std::env::temp_dir().join(format!(
            "namespace-truncate-replay-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        )));
        std::fs::create_dir(&temp.0).unwrap();
        let manifest = NamespaceManifest::new([8; 16], 3, &[0]).unwrap();
        let file = FileId {
            home_authority: 0,
            home_generation: 3,
            local_ino: 7,
        };
        let path = temp.0.join("data");
        NamespaceLifecycleStorage::format_new(&path, &manifest, 0, [7; 32]).unwrap();
        let payload = temp.0.join("blocks");
        let open = || {
            NamespaceLifecycleStorage::open(&path, manifest.clone(), 0, [7; 32], 32, || {
                Ok(Arc::new(MmapFileBackend::new(&payload)?))
            })
            .unwrap()
        };
        let mut journal =
            NamespaceJournal::create_new(&temp.0.join("namespace.wal"), manifest.clone(), 0)
                .unwrap();
        let mut metadata = Metadata::new_file(0o600, 0, 0, 1);
        metadata.ino = 7;
        metadata.home_authority = Some(0);
        metadata.home_generation = 3;
        let create = NamespaceBatch {
            inodes: vec![InodeUpdate {
                file,
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    parent: None,
                    control_epoch: 1,
                    symlink_target: None,
                }),
            }],
            ..Default::default()
        };
        journal.append(&create).unwrap();
        let store = open();
        assert_eq!(store.replay_truncates_before_serving(&journal).unwrap(), 0);
        store.materialize(&journal, file).unwrap();
        let range = LogicalRange::new(0, 4096).unwrap();
        let op = store.store.grant_operation_ids(11, 1).unwrap().first;
        store
            .store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: op,
                    owner: 11,
                    file_id: 7,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                &[0x5a; 4096],
            )
            .unwrap();
        store
            .store
            .update_file_attributes_at_metadata_lsn(
                7,
                LifecycleFileAttributes {
                    size: 4096,
                    mtime: 1,
                    ctime: 1,
                },
                1,
            )
            .unwrap();
        for (previous, size) in [(None, 17), (Some(2), 512)] {
            journal
                .append(&NamespaceBatch {
                    control: None,
                    truncate: Some(NamespaceTruncate {
                        file,
                        expected_inode_version: 1,
                        previous,
                        attributes: LifecycleFileAttributes {
                            size,
                            mtime: 31,
                            ctime: 32,
                        },
                    }),
                    ..Default::default()
                })
                .unwrap();
        }
        let before = std::fs::read(path.join("state.wal")).unwrap();
        assert_eq!(store.apply_next_truncate(&journal, 3), Err(Error::Invalid));
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        assert_eq!(
            store.file_info(file).unwrap().attributes.unwrap().size,
            4096
        );
        let abandoned = store.prepare_next_truncate(&journal, 2).unwrap();
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Errno(libc::EBUSY))
        );
        drop(abandoned);
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Io)
        );
        assert_eq!(store.apply_next_truncate(&journal, 2), Err(Error::Io));
        assert_eq!(
            store.file_info(file).unwrap().attributes.unwrap().size,
            4096
        );
        drop(store);
        let store = open();
        store
            .store
            .fail_truncate_after_layout
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(store.apply_next_truncate(&journal, 2), Err(Error::Io));
        // Data/layout changed, but the metadata cursor must still require the
        // durable decision to replay. No later decision can cover that gap.
        assert_eq!(store.store.checked_metadata_lsn().unwrap(), 1);
        let partial = store.store.read(7, range).unwrap();
        assert_eq!(&partial.data[..17], &[0x5a; 17]);
        assert!(partial.data[17..].iter().all(|byte| *byte == 0));
        assert_eq!(store.apply_next_truncate(&journal, 3), Err(Error::Io));
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Io)
        );
        drop(store);
        let store = open();
        assert_eq!(store.apply_next_truncate(&journal, 2).unwrap(), 2);
        assert_eq!(store.file_info(file).unwrap().attributes.unwrap().size, 17);
        // Interrupt after applying the first truncate without sealing its
        // cursor. Restart must finish the accepted suffix in order.
        assert_eq!(store.store.checked_metadata_lsn().unwrap(), 2);
        // Reopen both the file-backed payload backend and lifecycle WAL before
        // applying either decision; no in-memory backend instance is retained.
        drop(store);
        let store = open();
        assert_eq!(store.replay_truncates_before_serving(&journal).unwrap(), 3);
        assert_eq!(store.file_info(file).unwrap().attributes.unwrap().size, 512);
        let read = store.store.read(7, range).unwrap();
        assert_eq!(&read.data[..17], &[0x5a; 17]);
        assert!(read.data[17..].iter().all(|byte| *byte == 0));
        // A later durable publication must not be erased by replaying an
        // already-applied older shrink on the next startup.
        let op = store.store.grant_operation_ids(11, 1).unwrap().first;
        store
            .store
            .write_blob_atomic(
                LifecycleReserveRequest {
                    op_id: op,
                    owner: 11,
                    file_id: 7,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                31,
                &[0x63; 17],
            )
            .unwrap();
        drop(store);
        let store = open();
        let before = std::fs::read(path.join("state.wal")).unwrap();
        assert_eq!(store.replay_truncates_before_serving(&journal).unwrap(), 3);
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        let read = store.store.read(7, range).unwrap();
        assert_eq!(&read.data[..17], &[0x5a; 17]);
        assert!(read.data[17..31].iter().all(|byte| *byte == 0));
        assert_eq!(&read.data[31..48], &[0x63; 17]);
        assert!(read.data[48..].iter().all(|byte| *byte == 0));
        let mut stale =
            NamespaceJournal::create_new(&temp.0.join("stale.wal"), manifest.clone(), 0).unwrap();
        stale.append(&create).unwrap();
        assert_eq!(
            store.replay_truncates_before_serving(&stale),
            Err(Error::Invalid)
        );
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        let accepted_cut = std::fs::read(path.join("namespace-cut")).unwrap();
        let mut divergent =
            NamespaceJournal::create_new(&temp.0.join("divergent.wal"), manifest.clone(), 0)
                .unwrap();
        divergent.append(&create).unwrap();
        for (previous, size) in [(None, 0), (Some(2), 512)] {
            divergent
                .append(&NamespaceBatch {
                    control: None,
                    truncate: Some(NamespaceTruncate {
                        file,
                        expected_inode_version: 1,
                        previous,
                        attributes: LifecycleFileAttributes {
                            size,
                            mtime: 31,
                            ctime: 32,
                        },
                    }),
                    ..Default::default()
                })
                .unwrap();
        }
        assert_eq!(divergent.state().unwrap().sequence(), 3);
        assert_eq!(
            store.replay_truncates_before_serving(&divergent),
            Err(Error::Invalid)
        );
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        assert_eq!(
            std::fs::read(path.join("namespace-cut")).unwrap(),
            accepted_cut
        );
        // An advanced data cursor must never manufacture its missing proof.
        std::fs::rename(path.join("namespace-cut"), path.join("saved-cut")).unwrap();
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Invalid)
        );
        assert!(!path.join("namespace-cut").exists());
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        std::fs::rename(path.join("saved-cut"), path.join("namespace-cut")).unwrap();
        // A corrupt accepted record is not repaired from the supplied WAL.
        let mut corrupt = accepted_cut.clone();
        corrupt[16] ^= 1;
        std::fs::write(path.join("namespace-cut"), &corrupt).unwrap();
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Invalid)
        );
        assert_eq!(std::fs::read(path.join("namespace-cut")).unwrap(), corrupt);
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        std::fs::write(path.join("namespace-cut"), &accepted_cut).unwrap();
        let pending_op = store.store.grant_operation_ids(22, 1).unwrap().first;
        store
            .store
            .reserve(LifecycleReserveRequest {
                op_id: pending_op,
                owner: 22,
                file_id: 7,
                range: LogicalRange::new(4096, 4096).unwrap(),
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            })
            .unwrap();
        journal
            .append(&NamespaceBatch {
                control: None,
                truncate: Some(NamespaceTruncate {
                    file,
                    expected_inode_version: 1,
                    previous: Some(3),
                    attributes: LifecycleFileAttributes {
                        size: 0,
                        mtime: 41,
                        ctime: 42,
                    },
                }),
                ..Default::default()
            })
            .unwrap();
        let before = std::fs::read(path.join("state.wal")).unwrap();
        assert_eq!(
            store.replay_truncates_before_serving(&journal),
            Err(Error::Errno(libc::EBUSY))
        );
        assert_eq!(std::fs::read(path.join("state.wal")).unwrap(), before);
        assert_eq!(store.file_info(file).unwrap().attributes.unwrap().size, 512);
    }
}
