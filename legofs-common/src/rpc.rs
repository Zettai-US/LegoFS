use crate::cred::Cred;
use crate::error::Error;
use crate::fabric::{
    CxlBufferRef, FabricBlockHandle, FabricEndpoint, FabricPathStats, FabricSession,
};
use crate::lifecycle::{
    LifecycleAudit, LifecycleDirectGrant, LifecycleDirectPrepareResult,
    LifecycleDirectWriteBatchItem, LifecycleFailpointSpec, LifecycleFileInfo, LifecycleLease,
    LifecycleOperationIdGrant, LifecycleOperationResult, LifecycleReadGrant, LifecycleReadLease,
    LifecycleReadRelease, LifecycleReadResult, LifecycleReadSnapshotGrant,
    LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease, LifecycleReadValidation,
    LifecycleReserveRequest, LogicalRange,
};
use crate::locks::{LockKind, LockScope};
use crate::metadata::metadata::Metadata;
use crate::serving_transport::direct_metadata::DirectMetadataHint;
use serde::{Deserialize, Serialize};

pub type RPCResult<T> = std::result::Result<T, Error>;

/// CXL-only response envelope.  The semantic result is unchanged; the
/// optional hint is merely a location capability for a later validated read.
/// Legacy tarpc methods deliberately keep their original wire types.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct CxlMetadataResponse<T> {
    pub result: T,
    pub direct_metadata_hint: Option<DirectMetadataHint>,
    /// Optional fixed-ABI direct-mutation lease returned by an existing CXL
    /// command. The bytes must decode as exactly one 256-byte lease; this is
    /// never a pathname locator or a second transport exchange.
    #[serde(default)]
    pub direct_mutation_lease: Option<Vec<u8>>,
    /// The authority granted the parent lease instead of creating the target;
    /// the client must execute the same create through the shared-memory ABI.
    #[serde(default)]
    pub direct_mutation_retry: bool,
}

/// Namespace metadata plus the fixed lifecycle data-range granularity, fetched
/// in the same control RPC used by open/read/write setup.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LifecycleMetadataView {
    pub metadata: Metadata,
    pub range_length: u32,
    /// Present only when a read-only open requested and atomically received
    /// the file's immutable layout lifetime in this same control reply.
    #[serde(default)]
    pub read_snapshot: Option<LifecycleReadSnapshotGrant>,
}

/// Result of the CXL-only provisional open fast path. `open_pinned` is an
/// explicit authority proof; clients must never infer a pin from metadata
/// presence alone.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LifecycleOpenView {
    pub view: LifecycleMetadataView,
    pub open_pinned: bool,
}

/// Optional read-snapshot retirement carried by the single-authority close
/// command. The client must remove every local mapping before submitting it.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LifecycleReadSnapshotClose {
    pub lease: LifecycleReadSnapshotLease,
    pub mapped_ranges: Vec<LogicalRange>,
    pub completed: bool,
}

/// Result of the CXL-only close fast path. A present release proves that the
/// authority consumed the snapshot retirement in the same command.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LifecycleCloseResult {
    pub read_snapshot_release: Option<LifecycleReadSnapshotRelease>,
}

/// One path-independent close in a bounded CXL batch. Lifecycle descriptors
/// are bound to stable FileId/OFD identities, so the authority does not need
/// to carry repeated path strings through the hot request cell. Every item in
/// this batch owns a read snapshot; writes, directories and lock-sensitive
/// descriptors retain their immediate close path.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LifecycleCloseBatchItem {
    pub ofd_id: u64,
    pub file_id: u64,
    pub read_snapshot: LifecycleReadSnapshotClose,
}

#[derive(Debug, Deserialize, Serialize, Clone, Eq, PartialEq)]
pub struct StagedWriteRequest {
    pub path: String,
    pub offset: usize,
    pub reference: CxlBufferRef,
}

#[derive(Debug, Deserialize, Serialize, Clone, Eq, PartialEq)]
pub struct StagedReadRequest {
    pub path: String,
    pub offset: usize,
    pub length: u32,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Blob {
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

impl Blob {
    pub fn new(vec: Vec<u8>) -> Self {
        Blob { data: vec }
    }

    pub fn compare(self: &Self, other: &Self) -> bool {
        self.data.iter().zip(other.data.iter()).all(|(l, r)| l == r)
    }

    pub fn empty() -> Self {
        Self { data: Vec::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.data.len() == 0
    }
}

impl Into<Vec<u8>> for Blob {
    fn into(self) -> Vec<u8> {
        self.data
    }
}

impl From<Vec<u8>> for Blob {
    fn from(data: Vec<u8>) -> Self {
        Blob { data }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct StatFs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub block_size: u64,
    pub max_name_len: u64,
}

#[tarpc::service]
pub trait LegofsService {
    /* ----- metadata ----- */
    async fn create_metadata(cred: Cred, path: String, metadata: Metadata) -> RPCResult<Metadata>;
    async fn read_metadata(path: String) -> Option<Metadata>;
    async fn read_lifecycle_metadata(
        path: String,
        acquire_read_snapshot: bool,
    ) -> RPCResult<Option<LifecycleMetadataView>>;
    async fn read_metadata_by_inode(file_id: u64) -> Option<Metadata>;
    async fn update_file_metadata_size(
        cred: Cred,
        path: String,
        new_file_size: usize,
    ) -> RPCResult<()>;
    async fn update_file_metadata_size_by_inode(
        cred: Cred,
        file_id: u64,
        new_file_size: usize,
    ) -> RPCResult<()>;
    async fn remove_metadata(cred: Cred, path: String) -> RPCResult<()>;
    async fn rename(cred: Cred, from: String, to: String, flags: u32) -> RPCResult<()>;
    async fn link(cred: Cred, existing: String, new_path: String) -> RPCResult<()>;
    async fn symlink(cred: Cred, target: String, path: String) -> RPCResult<()>;
    async fn readlink(path: String) -> RPCResult<String>;
    async fn chmod(cred: Cred, path: String, mode: u32) -> RPCResult<()>;
    async fn chmod_by_inode(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        mode: u32,
    ) -> RPCResult<()>;
    async fn chown(cred: Cred, path: String, uid: u32, gid: u32) -> RPCResult<()>;
    async fn chown_by_inode(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        uid: u32,
        gid: u32,
    ) -> RPCResult<()>;
    async fn utimens(cred: Cred, path: String, atime: i64, mtime: i64) -> RPCResult<()>;
    async fn truncate(cred: Cred, path: String, new_size: usize) -> RPCResult<()>;
    async fn truncate_by_inode(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        new_size: usize,
    ) -> RPCResult<()>;
    async fn fsync(cred: Cred, path: String) -> RPCResult<()>;
    async fn access_check(cred: Cred, path: String, want: u32) -> RPCResult<()>;
    async fn statfs() -> StatFs;

    /* ----- fabric / data ----- */
    async fn connect_fabric(endpoint: FabricEndpoint) -> FabricSession;
    async fn reserve_staged_write(session_id: u64, length: u32) -> RPCResult<CxlBufferRef>;
    async fn reserve_staged_write_batch(
        session_id: u64,
        lengths: Vec<u32>,
    ) -> RPCResult<Vec<CxlBufferRef>>;
    async fn commit_staged_write(
        session_id: u64,
        cred: Cred,
        path: String,
        offset: usize,
        reference: CxlBufferRef,
    ) -> RPCResult<usize>;
    async fn commit_staged_write_batch(
        session_id: u64,
        cred: Cred,
        requests: Vec<StagedWriteRequest>,
    ) -> RPCResult<Vec<RPCResult<usize>>>;
    async fn read_to_staging(
        session_id: u64,
        path: String,
        offset: usize,
        length: u32,
    ) -> RPCResult<Option<CxlBufferRef>>;
    async fn read_to_staging_batch(
        session_id: u64,
        requests: Vec<StagedReadRequest>,
    ) -> RPCResult<Vec<RPCResult<Option<CxlBufferRef>>>>;
    async fn release_staged_read(session_id: u64, reference: CxlBufferRef) -> RPCResult<()>;
    async fn release_staged_read_batch(
        session_id: u64,
        references: Vec<CxlBufferRef>,
    ) -> RPCResult<Vec<RPCResult<()>>>;
    async fn quarantine_staged(session_id: u64, reference: CxlBufferRef) -> RPCResult<()>;
    async fn quarantine_staged_batch(
        session_id: u64,
        references: Vec<CxlBufferRef>,
    ) -> RPCResult<Vec<RPCResult<()>>>;
    async fn abort_staged_session(session_id: u64) -> RPCResult<()>;
    async fn fabric_stats() -> FabricPathStats;
    /// Returns (bytes_readable, handles).
    async fn read_file_block(
        path: String,
        offset: usize,
        length: usize,
    ) -> RPCResult<(usize, Vec<FabricBlockHandle>)>;
    async fn write_file_block(
        cred: Cred,
        path: String,
        offset: usize,
        length: usize,
    ) -> RPCResult<Vec<FabricBlockHandle>>;
    async fn read_fabric_block(handle: FabricBlockHandle, offset: usize, length: usize) -> Blob;
    async fn write_fabric_block(handle: FabricBlockHandle, offset: usize, data: Blob) -> usize;
    async fn remove_file_block(cred: Cred, path: String) -> RPCResult<()>;
    async fn ensure_file_layout(path: String) -> RPCResult<()>;
    async fn link_file_layout(existing: String, new_path: String) -> RPCResult<()>;
    async fn rename_file_layout(from: String, to: String, flags: u32) -> RPCResult<()>;
    async fn truncate_file_layout(path: String, new_size: usize) -> RPCResult<()>;

    /* ----- Crash-recoverable candidate lifecycle ----- */
    async fn lifecycle_ensure_file(file_id: u64, name: String) -> RPCResult<()>;
    /// Retire a non-namespace data shard after its home namespace entry has
    /// been durably removed. Replays are idempotent.
    async fn lifecycle_unlink_data_shard(file_id: u64) -> RPCResult<()>;
    async fn lifecycle_file_info(file_id: u64) -> RPCResult<LifecycleFileInfo>;
    async fn lifecycle_grant_operation_ids(count: u32) -> RPCResult<LifecycleOperationIdGrant>;
    async fn lifecycle_range_generation(file_id: u64, range: LogicalRange) -> RPCResult<u64>;
    async fn lifecycle_reserve(
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_prepare_direct_write(
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleDirectPrepareResult>;
    /// Reserve owner-private, same-sized DAX slots in one control operation.
    /// The payload never traverses this RPC channel.
    async fn lifecycle_acquire_direct_write_arena(
        count: u32,
        slot_length: u32,
    ) -> RPCResult<Vec<LifecycleDirectGrant>>;
    /// Rebind and publish one fully overwritten arena slot as an unused file
    /// range. Only mapping metadata is carried on the wire.
    async fn lifecycle_commit_direct_write_arena_slot(
        arena_lease: LifecycleLease,
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleOperationResult>;
    /// Publish one fd-scoped owner-private DAX window and its final visible
    /// size with one control round trip. Payload bytes never enter this RPC.
    async fn lifecycle_commit_direct_write_arena_batch(
        cred: Cred,
        file_id: u64,
        new_file_size: Option<usize>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    ) -> RPCResult<Vec<LifecycleOperationResult>>;
    async fn lifecycle_release_direct_write_arena(leases: Vec<LifecycleLease>) -> RPCResult<usize>;
    async fn lifecycle_prepare(
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_store_blob(
        lease: LifecycleLease,
        dirty_offset: u32,
        data: Blob,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    /// Production small-range path: perform the complete server-owned Blob
    /// candidate transaction in one RPC and publish only after persistence.
    async fn lifecycle_write_blob_atomic(
        request: LifecycleReserveRequest,
        dirty_offset: u32,
        data: Blob,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_direct_grant(lease: LifecycleLease) -> RPCResult<LifecycleDirectGrant>;
    async fn lifecycle_store_direct(
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_finish_direct_write(
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_persist(
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_commit(
        lease: LifecycleLease,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_publish(
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_status(op_id: u64) -> RPCResult<LifecycleOperationResult>;
    async fn lifecycle_read(file_id: u64, range: LogicalRange) -> RPCResult<LifecycleReadResult>;
    async fn lifecycle_rename(file_id: u64, new_name: String) -> RPCResult<()>;
    async fn lifecycle_truncate(file_id: u64, range: LogicalRange) -> RPCResult<()>;
    async fn lifecycle_unlink(file_id: u64) -> RPCResult<()>;
    async fn lifecycle_fence(
        extent_id: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<()>;
    async fn lifecycle_reclaim(extent_id: u64) -> RPCResult<()>;
    /// Wait for the authority-local durable prefix captured at admission.
    /// `Some(FileId)` waits that file's latest visible dependency; `None`
    /// captures the complete authority prefix for sync(2)/clean shutdown.
    async fn lifecycle_wait_durable(file_id: Option<u64>) -> RPCResult<()>;
    async fn lifecycle_audit() -> RPCResult<LifecycleAudit>;
    async fn read_dirents(father_path: String) -> Blob;

    /* ----- open-set tracking ----- */
    async fn open_path(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()>;
    async fn close_path(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()>;
    /// Drop everything (locks + opens) for an owner. Called when a client
    /// process disappears.
    async fn release_owner(
        owner: u64,
        never_mapped_arena_leases: Vec<LifecycleLease>,
    ) -> RPCResult<()>;

    /* ----- advisory locks ----- */
    async fn lock_acquire(
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> RPCResult<()>;
    async fn lock_probe(
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
    ) -> RPCResult<Option<(LockKind, LockScope, u64)>>;
    async fn lock_acquire_by_inode(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> RPCResult<()>;
    async fn lock_probe_by_inode(
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
    ) -> RPCResult<Option<(LockKind, LockScope, u64)>>;

    /* ----- Append-only lifecycle direct-read RPC extension ----- */
    async fn lifecycle_acquire_read(
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<LifecycleReadGrant>;
    async fn lifecycle_acquire_reads(
        file_id: u64,
        ranges: Vec<LogicalRange>,
    ) -> RPCResult<Vec<Option<LifecycleReadGrant>>>;
    async fn lifecycle_acquire_read_snapshot(file_id: u64)
        -> RPCResult<LifecycleReadSnapshotGrant>;
    async fn lifecycle_validate_read(
        lease: LifecycleReadLease,
    ) -> RPCResult<LifecycleReadValidation>;
    async fn lifecycle_release_read(
        lease: LifecycleReadLease,
        completed: bool,
    ) -> RPCResult<LifecycleReadRelease>;
    async fn lifecycle_release_reads(
        leases: Vec<LifecycleReadLease>,
        completed: bool,
    ) -> RPCResult<Vec<LifecycleReadRelease>>;
    async fn lifecycle_release_read_snapshot(
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    ) -> RPCResult<LifecycleReadSnapshotRelease>;
}
