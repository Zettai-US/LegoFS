use bincode::Options;
use serde::{Deserialize, Serialize};

use crate::cred::Cred;
use crate::error::Error;
use crate::fabric::FabricPathStats;
#[cfg(test)]
use crate::lifecycle::LifecyclePhysicalRef;
use crate::lifecycle::{
    HostPersistReceipt, LifecycleAudit, LifecycleAuditExtentStatesPage, LifecycleDirectGrant,
    LifecycleDirectPrepareResult, LifecycleDirectWriteBatchItem, LifecycleDirectWriteOutcome,
    LifecycleFileInfo, LifecycleLease, LifecycleOperationIdGrant, LifecycleOperationResult,
    LifecycleReadGrant, LifecycleReadLease, LifecycleReadRelease, LifecycleReadResult,
    LifecycleReadSnapshotGrant, LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease,
    LifecycleReadValidation, LifecycleReserveRequest, LogicalRange,
};
use crate::locks::{LockKind, LockScope};
use crate::metadata::metadata::Metadata;
use crate::observation::SemanticOperationFamily;
use crate::rpc::{
    Blob, CxlMetadataResponse, LifecycleCloseBatchItem, LifecycleCloseResult,
    LifecycleMetadataView, LifecycleOpenView, LifecycleReadSnapshotClose, RPCResult, StatFs,
};
use crate::serving_transport::internal::FileId;
use crate::serving_transport::layout::{REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES};

pub const FS_OP_CODEC_VERSION: u16 = 51;
/// Leave space for the enum/result envelope and snapshot identity.
pub const DIRECTORY_PAGE_BYTES: usize = RESPONSE_CELL_BYTES - 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryPage {
    pub snapshot_id: u64,
    pub offset: u64,
    pub total_bytes: u64,
    pub bytes: Vec<u8>,
}
/// Conservative fixed-cell bound for direct-read control vectors. It covers
/// both the full grant response (including an optional publication descriptor)
/// and the lease-release request/response pair.
pub const FIXED_READ_CONTROL_MAX_ITEMS: usize = 64;
/// Semantic cap for one clean read-close batch. The encoder remains the final
/// fixed-cell authority and rejects any vector that exceeds 8 KiB.
pub const LIFECYCLE_CLOSE_BATCH_MAX_ITEMS: usize = 32;

/// Exact runtime lease whose finite inode/record budget was exhausted by a
/// command-free mutation writer.  This is a progress signal, never ownership
/// or failure evidence: the authority still validates the requester session,
/// parent, catalog membership, dependency closure, and grace period before
/// the lane can be reused.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMutationCapacitySignal {
    pub lane_id: u32,
    pub lease_generation: u64,
}

pub mod opcode {
    pub const CREATE_METADATA: u16 = 1;
    pub const READ_METADATA: u16 = 2;
    pub const READ_LIFECYCLE_METADATA: u16 = 3;
    pub const READ_METADATA_BY_INODE: u16 = 4;
    pub const UPDATE_METADATA_SIZE: u16 = 5;
    pub const UPDATE_METADATA_SIZE_BY_INODE: u16 = 6;
    pub const REMOVE_METADATA: u16 = 7;
    pub const RENAME: u16 = 8;
    pub const TRUNCATE: u16 = 9;
    pub const FSYNC: u16 = 10;
    pub const ACCESS_CHECK: u16 = 11;
    pub const STATFS: u16 = 12;
    pub const READ_DIRENTS: u16 = 13;
    pub const LIFECYCLE_ENSURE_FILE: u16 = 14;
    pub const LIFECYCLE_UNLINK_DATA_SHARD: u16 = 15;
    pub const LIFECYCLE_FILE_INFO: u16 = 16;
    pub const LIFECYCLE_GRANT_OPERATION_IDS: u16 = 17;
    pub const LIFECYCLE_RANGE_GENERATION: u16 = 18;
    pub const LIFECYCLE_PREPARE_DIRECT_WRITE: u16 = 19;
    pub const LIFECYCLE_ACQUIRE_DIRECT_WRITE_ARENA: u16 = 20;
    pub const LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH: u16 = 21;
    pub const LIFECYCLE_RELEASE_DIRECT_WRITE_ARENA: u16 = 22;
    pub const LIFECYCLE_STATUS: u16 = 23;
    pub const LIFECYCLE_READ: u16 = 24;
    pub const LIFECYCLE_ACQUIRE_READ: u16 = 25;
    pub const LIFECYCLE_ACQUIRE_READS: u16 = 26;
    pub const LIFECYCLE_ACQUIRE_READ_SNAPSHOT: u16 = 27;
    pub const LIFECYCLE_RELEASE_READ: u16 = 28;
    pub const LIFECYCLE_RELEASE_READS: u16 = 29;
    pub const LIFECYCLE_RELEASE_READ_SNAPSHOT: u16 = 30;
    pub const LIFECYCLE_AUDIT: u16 = 31;
    pub const FABRIC_STATS: u16 = 32;
    pub const OPEN_PATH: u16 = 33;
    pub const CLOSE_PATH: u16 = 34;
    pub const RELEASE_OWNER: u16 = 35;
    pub const READLINK: u16 = 36;
    pub const CHMOD: u16 = 37;
    pub const CHOWN: u16 = 38;
    pub const UTIMENS: u16 = 39;
    pub const LINK: u16 = 40;
    pub const SYMLINK: u16 = 41;
    pub const LOCK_ACQUIRE: u16 = 42;
    pub const LOCK_PROBE: u16 = 43;
    pub const LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_SLOT: u16 = 44;
    pub const LIFECYCLE_VALIDATE_READ: u16 = 45;
    pub const LIFECYCLE_RESERVE: u16 = 46;
    pub const LIFECYCLE_PREPARE: u16 = 47;
    pub const LIFECYCLE_DIRECT_GRANT: u16 = 48;
    pub const LIFECYCLE_STORE_DIRECT: u16 = 49;
    pub const LIFECYCLE_FINISH_DIRECT_WRITE: u16 = 50;
    pub const LIFECYCLE_PERSIST: u16 = 51;
    pub const LIFECYCLE_COMMIT: u16 = 52;
    pub const LIFECYCLE_PUBLISH: u16 = 53;
    pub const TRUNCATE_BY_INODE: u16 = 54;
    pub const CHMOD_BY_INODE: u16 = 55;
    pub const CHOWN_BY_INODE: u16 = 56;
    pub const LOCK_ACQUIRE_BY_INODE: u16 = 57;
    pub const LOCK_PROBE_BY_INODE: u16 = 58;
    pub const OPEN_LIFECYCLE_PATH: u16 = 59;
    pub const CLOSE_LIFECYCLE_PATH: u16 = 60;
    pub const OPEN_OR_CREATE_LIFECYCLE_PATH: u16 = 61;
    pub const LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH_AND_CLOSE: u16 = 62;
    pub const CLOSE_LIFECYCLE_PATHS: u16 = 63;
    pub const LIFECYCLE_WAIT_DURABLE: u16 = 64;
    pub const LIFECYCLE_PAYLOAD_PERSIST_RECEIPT: u16 = 65;
    pub const MATERIALIZE_DIRECT_OFD_PIN: u16 = 66;
    pub const LIFECYCLE_AUDIT_SUMMARY: u16 = 67;
    pub const LIFECYCLE_AUDIT_EXTENT_STATES_PAGE: u16 = 68;
    pub const READ_DIRENTS_PAGE: u16 = 69;
    pub const NAMESPACE_LOOKUP: u16 = 70;
    pub const NAMESPACE_CREATE_FILE: u16 = 71;
    pub const NAMESPACE_UNLINK_FILE: u16 = 72;
    pub const NAMESPACE_READ_INODE: u16 = 73;
    pub const NAMESPACE_DIRECTORY_ATTRIBUTES: u16 = 74;
    pub const NAMESPACE_DIRECTORY_PAGE: u16 = 75;
    pub const NAMESPACE_CREATE_DIRECTORY: u16 = 76;
    pub const NAMESPACE_TRAVERSE_DIRECTORY: u16 = 77;
    pub const NAMESPACE_CREATE_SYMLINK: u16 = 78;
    pub const NAMESPACE_OPEN_FILE: u16 = 79;
    pub const NAMESPACE_CLOSE_FILE: u16 = 80;
    pub const NAMESPACE_ACQUIRE_READS: u16 = 81;
    pub const NAMESPACE_RELEASE_READS: u16 = 82;
    pub const NAMESPACE_ACQUIRE_WRITE_ARENA: u16 = 83;
    pub const NAMESPACE_COMMIT_WRITES: u16 = 84;
    pub const NAMESPACE_RELEASE_WRITE_ARENA: u16 = 85;
    pub const NAMESPACE_FILE_INFO: u16 = 86;
    pub const NAMESPACE_WRITE_RECEIPTS: u16 = 87;
    pub const NAMESPACE_SYNC_FILE: u16 = 88;
    pub const NAMESPACE_SELECT_WRITE_GEOMETRY: u16 = 89;
    pub const NAMESPACE_TRUNCATE_FILE: u16 = 90;
    pub const NAMESPACE_CREATE_OPEN_FILE: u16 = 91;
    pub const NAMESPACE_REMOVE_DIRECTORY: u16 = 92;
    pub const NAMESPACE_LINK_FILE: u16 = 93;
    pub const NAMESPACE_RENAME_FILE: u16 = 94;
    pub const NAMESPACE_SYNC_FILESYSTEM: u16 = 95;
    pub const NAMESPACE_ACQUIRE_BYTE_READ: u16 = 96;
    pub const NAMESPACE_ACQUIRE_FILE_READ: u16 = 97;
    pub const NAMESPACE_RELEASE_FILE_READ: u16 = 98;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FsOp {
    CreateMetadata {
        cred: Cred,
        path: String,
        metadata: Metadata,
    },
    ReadMetadata {
        path: String,
    },
    ReadLifecycleMetadata {
        path: String,
        acquire_read_snapshot: bool,
    },
    ReadMetadataByInode {
        file_id: u64,
    },
    UpdateMetadataSize {
        cred: Cred,
        path: String,
        new_file_size: u64,
    },
    UpdateMetadataSizeByInode {
        cred: Cred,
        file_id: u64,
        new_file_size: u64,
    },
    RemoveMetadata {
        cred: Cred,
        path: String,
        exhausted_direct_mutation: Option<DirectMutationCapacitySignal>,
    },
    Rename {
        cred: Cred,
        from: String,
        to: String,
        flags: u32,
        source_authority: u32,
        destination_authority: u32,
    },
    Truncate {
        cred: Cred,
        path: String,
        new_size: u64,
    },
    TruncateByInode {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        new_size: u64,
    },
    Fsync {
        cred: Cred,
        path: String,
    },
    AccessCheck {
        cred: Cred,
        path: String,
        want: u32,
    },
    StatFs,
    ReadDirents {
        father_path: String,
    },
    LifecycleEnsureFile {
        file_id: u64,
        name: String,
    },
    LifecycleUnlinkDataShard {
        file_id: u64,
    },
    LifecycleFileInfo {
        file_id: u64,
    },
    LifecycleGrantOperationIds {
        count: u32,
    },
    LifecycleRangeGeneration {
        file_id: u64,
        range: LogicalRange,
    },
    LifecyclePrepareDirectWrite {
        request: LifecycleReserveRequest,
    },
    LifecycleAcquireDirectWriteArena {
        count: u32,
        slot_length: u32,
    },
    LifecycleCommitDirectWriteArenaBatch {
        cred: Cred,
        file_id: u64,
        new_file_size: Option<u64>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    },
    /// Single-authority final-write fast path. Publication keeps the exact
    /// semantics of `LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH`; the OFD pin
    /// is released only after every item reaches terminal success.
    LifecycleCommitDirectWriteArenaBatchAndClose {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: u64,
        new_file_size: Option<u64>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    },
    LifecycleReleaseDirectWriteArena {
        leases: Vec<LifecycleLease>,
    },
    LifecycleStatus {
        op_id: u64,
    },
    LifecycleRead {
        file_id: u64,
        range: LogicalRange,
    },
    LifecycleAcquireRead {
        file_id: u64,
        range: LogicalRange,
    },
    LifecycleAcquireReads {
        file_id: u64,
        ranges: Vec<LogicalRange>,
    },
    LifecycleAcquireReadSnapshot {
        file_id: u64,
    },
    LifecycleReleaseRead {
        lease: LifecycleReadLease,
        completed: bool,
    },
    LifecycleReleaseReads {
        leases: Vec<LifecycleReadLease>,
        completed: bool,
    },
    LifecycleReleaseReadSnapshot {
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    },
    LifecycleAudit,
    FabricStats,
    OpenPath {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    },
    OpenLifecyclePath {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        acquire_read_snapshot: bool,
    },
    /// CXL-only single-authority fast path for `open(O_CREAT)`. The authority
    /// performs lookup-or-create and installs the OFD pin before returning the
    /// published namespace result. Payload preparation/publication remains a
    /// separate operation so create batching is not coupled to data writes.
    OpenOrCreateLifecyclePath {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        metadata: Metadata,
        exclusive: bool,
        acquire_read_snapshot: bool,
        exhausted_direct_mutation: Option<DirectMutationCapacitySignal>,
    },
    ClosePath {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    },
    CloseLifecyclePath {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
        read_snapshot: Option<LifecycleReadSnapshotClose>,
    },
    /// Batch clean, already-unmapped read descriptors without changing close
    /// semantics. Every item is replay-safe and path-independent by FileId.
    CloseLifecyclePaths {
        cred: Cred,
        owner: u64,
        items: Vec<LifecycleCloseBatchItem>,
    },
    ReleaseOwner {
        owner: u64,
        never_mapped_arena_op_ids: Vec<u64>,
    },
    Readlink {
        path: String,
    },
    Chmod {
        cred: Cred,
        path: String,
        mode: u32,
    },
    ChmodByInode {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        mode: u32,
    },
    Chown {
        cred: Cred,
        path: String,
        uid: u32,
        gid: u32,
    },
    ChownByInode {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        uid: u32,
        gid: u32,
    },
    Utimens {
        cred: Cred,
        path: String,
        atime: i64,
        mtime: i64,
    },
    Link {
        cred: Cred,
        existing: String,
        new_path: String,
        source_authority: u32,
        destination_authority: u32,
    },
    Symlink {
        cred: Cred,
        target: String,
        path: String,
    },
    LockAcquire {
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    },
    LockProbe {
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
    },
    LockAcquireByInode {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    },
    LockProbeByInode {
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
    },
    LifecycleCommitDirectWriteArenaSlot {
        arena_lease: LifecycleLease,
        request: LifecycleReserveRequest,
    },
    LifecycleValidateRead {
        lease: LifecycleReadLease,
    },
    LifecycleReserve {
        request: LifecycleReserveRequest,
    },
    LifecyclePrepare {
        lease: LifecycleLease,
        failpoint: Option<crate::lifecycle::LifecycleFailpointSpec>,
    },
    LifecycleDirectGrant {
        lease: LifecycleLease,
    },
    LifecycleStoreDirect {
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
        failpoint: Option<crate::lifecycle::LifecycleFailpointSpec>,
    },
    LifecycleFinishDirectWrite {
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
    },
    LifecyclePersist {
        lease: LifecycleLease,
        failpoint: Option<crate::lifecycle::LifecycleFailpointSpec>,
    },
    LifecycleCommit {
        lease: LifecycleLease,
        checksum: u64,
        failpoint: Option<crate::lifecycle::LifecycleFailpointSpec>,
    },
    LifecyclePublish {
        lease: LifecycleLease,
        failpoint: Option<crate::lifecycle::LifecycleFailpointSpec>,
    },
    /// Appended in codec v14. `None` captures the authority-wide visible
    /// prefix; `Some(file_id)` captures only that file's latest dependency.
    LifecycleWaitDurable {
        file_id: Option<u64>,
    },
    /// CXL-only runtime completion evidence from the writer host. This
    /// software receipt does not add or claim a new hardware primitive.
    LifecyclePayloadPersistReceipts {
        receipts: Vec<HostPersistReceipt>,
    },
    /// Materialize one client-owned CXL OFD pin into authority OpenSet state.
    /// This variant is append-only so every pre-v21 FsOp discriminant remains
    /// unchanged. The authority validates the complete runtime pin identity
    /// directly from the serving lane before accepting the handoff.
    MaterializeDirectOfdPin {
        owner: u64,
        ofd_id: u64,
        file: FileId,
        lane_id: u32,
        slot_index: u32,
        slot_generation: u64,
    },
    /// CXL-safe audit header. The extent-state map is intentionally empty and
    /// is reconstructed from bounded page requests against the snapshot token
    /// returned by the summary.
    LifecycleAuditSummary,
    LifecycleAuditExtentStatesPage {
        audit_snapshot_id: u64,
        after_extent_id: Option<u64>,
        limit: u32,
    },
    /// (0, 0) captures a new base snapshot; later chunks must carry its exact
    /// identity and next byte offset. State belongs to this serving lane.
    ReadDirentsPage {
        father_path: String,
        snapshot_id: u64,
        offset: u64,
    },
    Namespace(crate::namespace::NamespaceOp),
}

impl FsOp {
    pub fn opcode(&self) -> u16 {
        match self {
            Self::CreateMetadata { .. } => opcode::CREATE_METADATA,
            Self::ReadMetadata { .. } => opcode::READ_METADATA,
            Self::ReadLifecycleMetadata { .. } => opcode::READ_LIFECYCLE_METADATA,
            Self::ReadMetadataByInode { .. } => opcode::READ_METADATA_BY_INODE,
            Self::UpdateMetadataSize { .. } => opcode::UPDATE_METADATA_SIZE,
            Self::UpdateMetadataSizeByInode { .. } => opcode::UPDATE_METADATA_SIZE_BY_INODE,
            Self::RemoveMetadata { .. } => opcode::REMOVE_METADATA,
            Self::Rename { .. } => opcode::RENAME,
            Self::Truncate { .. } => opcode::TRUNCATE,
            Self::TruncateByInode { .. } => opcode::TRUNCATE_BY_INODE,
            Self::Fsync { .. } => opcode::FSYNC,
            Self::AccessCheck { .. } => opcode::ACCESS_CHECK,
            Self::StatFs => opcode::STATFS,
            Self::ReadDirents { .. } => opcode::READ_DIRENTS,
            Self::LifecycleEnsureFile { .. } => opcode::LIFECYCLE_ENSURE_FILE,
            Self::LifecycleUnlinkDataShard { .. } => opcode::LIFECYCLE_UNLINK_DATA_SHARD,
            Self::LifecycleFileInfo { .. } => opcode::LIFECYCLE_FILE_INFO,
            Self::LifecycleGrantOperationIds { .. } => opcode::LIFECYCLE_GRANT_OPERATION_IDS,
            Self::LifecycleRangeGeneration { .. } => opcode::LIFECYCLE_RANGE_GENERATION,
            Self::LifecyclePrepareDirectWrite { .. } => opcode::LIFECYCLE_PREPARE_DIRECT_WRITE,
            Self::LifecycleAcquireDirectWriteArena { .. } => {
                opcode::LIFECYCLE_ACQUIRE_DIRECT_WRITE_ARENA
            }
            Self::LifecycleCommitDirectWriteArenaBatch { .. } => {
                opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH
            }
            Self::LifecycleCommitDirectWriteArenaBatchAndClose { .. } => {
                opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH_AND_CLOSE
            }
            Self::LifecycleReleaseDirectWriteArena { .. } => {
                opcode::LIFECYCLE_RELEASE_DIRECT_WRITE_ARENA
            }
            Self::LifecycleStatus { .. } => opcode::LIFECYCLE_STATUS,
            Self::LifecycleRead { .. } => opcode::LIFECYCLE_READ,
            Self::LifecycleAcquireRead { .. } => opcode::LIFECYCLE_ACQUIRE_READ,
            Self::LifecycleAcquireReads { .. } => opcode::LIFECYCLE_ACQUIRE_READS,
            Self::LifecycleAcquireReadSnapshot { .. } => opcode::LIFECYCLE_ACQUIRE_READ_SNAPSHOT,
            Self::LifecycleReleaseRead { .. } => opcode::LIFECYCLE_RELEASE_READ,
            Self::LifecycleReleaseReads { .. } => opcode::LIFECYCLE_RELEASE_READS,
            Self::LifecycleReleaseReadSnapshot { .. } => opcode::LIFECYCLE_RELEASE_READ_SNAPSHOT,
            Self::LifecycleAudit => opcode::LIFECYCLE_AUDIT,
            Self::FabricStats => opcode::FABRIC_STATS,
            Self::OpenPath { .. } => opcode::OPEN_PATH,
            Self::OpenLifecyclePath { .. } => opcode::OPEN_LIFECYCLE_PATH,
            Self::OpenOrCreateLifecyclePath { .. } => opcode::OPEN_OR_CREATE_LIFECYCLE_PATH,
            Self::ClosePath { .. } => opcode::CLOSE_PATH,
            Self::CloseLifecyclePath { .. } => opcode::CLOSE_LIFECYCLE_PATH,
            Self::CloseLifecyclePaths { .. } => opcode::CLOSE_LIFECYCLE_PATHS,
            Self::ReleaseOwner { .. } => opcode::RELEASE_OWNER,
            Self::Readlink { .. } => opcode::READLINK,
            Self::Chmod { .. } => opcode::CHMOD,
            Self::ChmodByInode { .. } => opcode::CHMOD_BY_INODE,
            Self::Chown { .. } => opcode::CHOWN,
            Self::ChownByInode { .. } => opcode::CHOWN_BY_INODE,
            Self::Utimens { .. } => opcode::UTIMENS,
            Self::Link { .. } => opcode::LINK,
            Self::Symlink { .. } => opcode::SYMLINK,
            Self::LockAcquire { .. } => opcode::LOCK_ACQUIRE,
            Self::LockProbe { .. } => opcode::LOCK_PROBE,
            Self::LockAcquireByInode { .. } => opcode::LOCK_ACQUIRE_BY_INODE,
            Self::LockProbeByInode { .. } => opcode::LOCK_PROBE_BY_INODE,
            Self::LifecycleCommitDirectWriteArenaSlot { .. } => {
                opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_SLOT
            }
            Self::LifecycleValidateRead { .. } => opcode::LIFECYCLE_VALIDATE_READ,
            Self::LifecycleReserve { .. } => opcode::LIFECYCLE_RESERVE,
            Self::LifecyclePrepare { .. } => opcode::LIFECYCLE_PREPARE,
            Self::LifecycleDirectGrant { .. } => opcode::LIFECYCLE_DIRECT_GRANT,
            Self::LifecycleStoreDirect { .. } => opcode::LIFECYCLE_STORE_DIRECT,
            Self::LifecycleFinishDirectWrite { .. } => opcode::LIFECYCLE_FINISH_DIRECT_WRITE,
            Self::LifecyclePersist { .. } => opcode::LIFECYCLE_PERSIST,
            Self::LifecycleCommit { .. } => opcode::LIFECYCLE_COMMIT,
            Self::LifecyclePublish { .. } => opcode::LIFECYCLE_PUBLISH,
            Self::LifecycleWaitDurable { .. } => opcode::LIFECYCLE_WAIT_DURABLE,
            Self::LifecyclePayloadPersistReceipts { .. } => {
                opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT
            }
            Self::MaterializeDirectOfdPin { .. } => opcode::MATERIALIZE_DIRECT_OFD_PIN,
            Self::LifecycleAuditSummary => opcode::LIFECYCLE_AUDIT_SUMMARY,
            Self::LifecycleAuditExtentStatesPage { .. } => {
                opcode::LIFECYCLE_AUDIT_EXTENT_STATES_PAGE
            }
            Self::ReadDirentsPage { .. } => opcode::READ_DIRENTS_PAGE,
            Self::Namespace(op) => match op {
                crate::namespace::NamespaceOp::AcquireFileRead { .. } => {
                    opcode::NAMESPACE_ACQUIRE_FILE_READ
                }
                crate::namespace::NamespaceOp::ReleaseFileRead { .. } => {
                    opcode::NAMESPACE_RELEASE_FILE_READ
                }
                crate::namespace::NamespaceOp::AcquireByteRead { .. } => {
                    opcode::NAMESPACE_ACQUIRE_BYTE_READ
                }
                crate::namespace::NamespaceOp::SyncFilesystem => opcode::NAMESPACE_SYNC_FILESYSTEM,
                crate::namespace::NamespaceOp::AcquireWriteArena { .. } => {
                    opcode::NAMESPACE_ACQUIRE_WRITE_ARENA
                }
                crate::namespace::NamespaceOp::CommitWrites { .. } => {
                    opcode::NAMESPACE_COMMIT_WRITES
                }
                crate::namespace::NamespaceOp::ReleaseWriteArena { .. } => {
                    opcode::NAMESPACE_RELEASE_WRITE_ARENA
                }
                crate::namespace::NamespaceOp::TruncateFile { .. } => {
                    opcode::NAMESPACE_TRUNCATE_FILE
                }
                crate::namespace::NamespaceOp::SyncFile { .. } => opcode::NAMESPACE_SYNC_FILE,
                crate::namespace::NamespaceOp::SelectWriteGeometry { .. } => {
                    opcode::NAMESPACE_SELECT_WRITE_GEOMETRY
                }
                crate::namespace::NamespaceOp::ReadFileInfo { .. } => opcode::NAMESPACE_FILE_INFO,
                crate::namespace::NamespaceOp::SubmitWriteReceipts { .. } => {
                    opcode::NAMESPACE_WRITE_RECEIPTS
                }
                crate::namespace::NamespaceOp::AcquireReads { .. } => {
                    opcode::NAMESPACE_ACQUIRE_READS
                }
                crate::namespace::NamespaceOp::ReleaseReads { .. } => {
                    opcode::NAMESPACE_RELEASE_READS
                }
                crate::namespace::NamespaceOp::OpenFile { .. } => opcode::NAMESPACE_OPEN_FILE,
                crate::namespace::NamespaceOp::CreateOpenFile { .. } => {
                    opcode::NAMESPACE_CREATE_OPEN_FILE
                }
                crate::namespace::NamespaceOp::CloseFile { .. } => opcode::NAMESPACE_CLOSE_FILE,
                crate::namespace::NamespaceOp::Lookup { .. } => opcode::NAMESPACE_LOOKUP,
                crate::namespace::NamespaceOp::TraverseDirectory { .. } => {
                    opcode::NAMESPACE_TRAVERSE_DIRECTORY
                }
                crate::namespace::NamespaceOp::CreateSymlink { .. } => {
                    opcode::NAMESPACE_CREATE_SYMLINK
                }
                crate::namespace::NamespaceOp::CreateDirectory { .. } => {
                    opcode::NAMESPACE_CREATE_DIRECTORY
                }
                crate::namespace::NamespaceOp::CreateFile { .. } => opcode::NAMESPACE_CREATE_FILE,
                crate::namespace::NamespaceOp::LinkFile { .. } => opcode::NAMESPACE_LINK_FILE,
                crate::namespace::NamespaceOp::RenameFile { .. } => opcode::NAMESPACE_RENAME_FILE,
                crate::namespace::NamespaceOp::UnlinkFile { .. } => opcode::NAMESPACE_UNLINK_FILE,
                crate::namespace::NamespaceOp::RemoveDirectory { .. } => {
                    opcode::NAMESPACE_REMOVE_DIRECTORY
                }
                crate::namespace::NamespaceOp::ReadInode { .. } => opcode::NAMESPACE_READ_INODE,
                crate::namespace::NamespaceOp::ReadDirectoryPage { .. } => {
                    opcode::NAMESPACE_DIRECTORY_PAGE
                }
                crate::namespace::NamespaceOp::ReadDirectoryAttributes { .. } => {
                    opcode::NAMESPACE_DIRECTORY_ATTRIBUTES
                }
            },
        }
    }

    /// Stable, allocation-free classification shared by the client and the
    /// authority observer. The serving wire remains unchanged: the server can
    /// classify a request from the opcode already present in the SQE.
    pub fn semantic_family(&self) -> SemanticOperationFamily {
        semantic_family_for_opcode(self.opcode())
            .expect("every FsOp opcode must have an observation semantic family")
    }
}

pub const fn semantic_family_for_opcode(opcode: u16) -> Option<SemanticOperationFamily> {
    use SemanticOperationFamily as Family;

    Some(match opcode {
        opcode::NAMESPACE_LINK_FILE
        | opcode::NAMESPACE_CREATE_FILE
        | opcode::NAMESPACE_CREATE_DIRECTORY
        | opcode::NAMESPACE_CREATE_SYMLINK
        | opcode::CREATE_METADATA
        | opcode::LINK
        | opcode::SYMLINK
        | opcode::OPEN_OR_CREATE_LIFECYCLE_PATH => Family::Create,
        opcode::NAMESPACE_FILE_INFO
        | opcode::NAMESPACE_LOOKUP
        | opcode::NAMESPACE_TRAVERSE_DIRECTORY
        | opcode::NAMESPACE_READ_INODE
        | opcode::NAMESPACE_DIRECTORY_ATTRIBUTES
        | opcode::READ_METADATA
        | opcode::READ_LIFECYCLE_METADATA
        | opcode::READ_METADATA_BY_INODE
        | opcode::ACCESS_CHECK
        | opcode::STATFS
        | opcode::LIFECYCLE_FILE_INFO
        | opcode::LIFECYCLE_RANGE_GENERATION
        | opcode::LIFECYCLE_STATUS
        | opcode::LIFECYCLE_AUDIT
        | opcode::LIFECYCLE_AUDIT_SUMMARY
        | opcode::LIFECYCLE_AUDIT_EXTENT_STATES_PAGE
        | opcode::FABRIC_STATS
        | opcode::LOCK_PROBE
        | opcode::LIFECYCLE_VALIDATE_READ
        | opcode::LOCK_PROBE_BY_INODE => Family::Stat,
        opcode::NAMESPACE_WRITE_RECEIPTS
        | opcode::NAMESPACE_ACQUIRE_WRITE_ARENA
        | opcode::NAMESPACE_COMMIT_WRITES
        | opcode::NAMESPACE_RELEASE_WRITE_ARENA
        | opcode::UPDATE_METADATA_SIZE
        | opcode::UPDATE_METADATA_SIZE_BY_INODE
        | opcode::TRUNCATE
        | opcode::NAMESPACE_TRUNCATE_FILE
        | opcode::TRUNCATE_BY_INODE
        | opcode::LIFECYCLE_ENSURE_FILE
        | opcode::LIFECYCLE_GRANT_OPERATION_IDS
        | opcode::LIFECYCLE_PREPARE_DIRECT_WRITE
        | opcode::LIFECYCLE_ACQUIRE_DIRECT_WRITE_ARENA
        | opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH
        | opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH_AND_CLOSE
        | opcode::LIFECYCLE_RELEASE_DIRECT_WRITE_ARENA
        | opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_SLOT
        | opcode::LIFECYCLE_RESERVE
        | opcode::LIFECYCLE_PREPARE
        | opcode::LIFECYCLE_DIRECT_GRANT
        | opcode::LIFECYCLE_STORE_DIRECT
        | opcode::LIFECYCLE_FINISH_DIRECT_WRITE
        | opcode::LIFECYCLE_COMMIT
        | opcode::LIFECYCLE_PUBLISH => Family::Write,
        opcode::NAMESPACE_REMOVE_DIRECTORY
        | opcode::NAMESPACE_UNLINK_FILE
        | opcode::REMOVE_METADATA
        | opcode::LIFECYCLE_UNLINK_DATA_SHARD => Family::Unlink,
        opcode::RENAME | opcode::NAMESPACE_RENAME_FILE => Family::Rename,
        opcode::NAMESPACE_SELECT_WRITE_GEOMETRY
        | opcode::NAMESPACE_SYNC_FILE
        | opcode::NAMESPACE_SYNC_FILESYSTEM
        | opcode::FSYNC
        | opcode::LIFECYCLE_PERSIST
        | opcode::LIFECYCLE_WAIT_DURABLE
        | opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT => Family::Fsync,
        opcode::READ_DIRENTS | opcode::READ_DIRENTS_PAGE | opcode::NAMESPACE_DIRECTORY_PAGE => {
            Family::Readdir
        }
        opcode::NAMESPACE_ACQUIRE_FILE_READ
        | opcode::NAMESPACE_RELEASE_FILE_READ
        | opcode::NAMESPACE_ACQUIRE_BYTE_READ
        | opcode::NAMESPACE_ACQUIRE_READS
        | opcode::NAMESPACE_RELEASE_READS
        | opcode::LIFECYCLE_READ
        | opcode::LIFECYCLE_ACQUIRE_READ
        | opcode::LIFECYCLE_ACQUIRE_READS
        | opcode::LIFECYCLE_ACQUIRE_READ_SNAPSHOT
        | opcode::LIFECYCLE_RELEASE_READ
        | opcode::LIFECYCLE_RELEASE_READS
        | opcode::LIFECYCLE_RELEASE_READ_SNAPSHOT
        | opcode::READLINK => Family::Read,
        opcode::NAMESPACE_CREATE_OPEN_FILE
        | opcode::NAMESPACE_OPEN_FILE
        | opcode::OPEN_PATH
        | opcode::OPEN_LIFECYCLE_PATH
        | opcode::MATERIALIZE_DIRECT_OFD_PIN => Family::Open,
        opcode::NAMESPACE_CLOSE_FILE
        | opcode::CLOSE_PATH
        | opcode::CLOSE_LIFECYCLE_PATH
        | opcode::CLOSE_LIFECYCLE_PATHS
        | opcode::RELEASE_OWNER => Family::Close,
        opcode::CHMOD
        | opcode::CHMOD_BY_INODE
        | opcode::CHOWN
        | opcode::CHOWN_BY_INODE
        | opcode::UTIMENS
        | opcode::LOCK_ACQUIRE
        | opcode::LOCK_ACQUIRE_BY_INODE => Family::Other,
        _ => return None,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FsResponse {
    Unit(RPCResult<()>),
    MetadataResult(RPCResult<Metadata>),
    MetadataOption(Option<Metadata>),
    LifecycleMetadataResult(RPCResult<Option<LifecycleMetadataView>>),
    LifecycleOpenResult(RPCResult<Option<LifecycleOpenView>>),
    LifecycleCloseResult(RPCResult<LifecycleCloseResult>),
    StatFs(StatFs),
    Blob(Blob),
    FileInfoResult(RPCResult<LifecycleFileInfo>),
    OperationIdGrantResult(RPCResult<LifecycleOperationIdGrant>),
    U64Result(RPCResult<u64>),
    DirectPrepareResult(RPCResult<LifecycleDirectPrepareResult>),
    DirectGrantsResult(RPCResult<Vec<LifecycleDirectGrant>>),
    DirectGrantResult(RPCResult<LifecycleDirectGrant>),
    OperationResultsResult(RPCResult<Vec<LifecycleOperationResult>>),
    UsizeResult(RPCResult<usize>),
    OperationResult(RPCResult<LifecycleOperationResult>),
    ReadResult(RPCResult<LifecycleReadResult>),
    ReadGrantResult(RPCResult<LifecycleReadGrant>),
    ReadGrantsResult(RPCResult<Vec<Option<LifecycleReadGrant>>>),
    ReadSnapshotGrantResult(RPCResult<LifecycleReadSnapshotGrant>),
    ReadReleaseResult(RPCResult<LifecycleReadRelease>),
    ReadReleasesResult(RPCResult<Vec<LifecycleReadRelease>>),
    ReadSnapshotReleaseResult(RPCResult<LifecycleReadSnapshotRelease>),
    LifecycleAuditResult(RPCResult<LifecycleAudit>),
    FabricStats(FabricPathStats),
    StringResult(RPCResult<String>),
    LockProbeResult(RPCResult<Option<(LockKind, LockScope, u64)>>),
    ReadValidationResult(RPCResult<LifecycleReadValidation>),
    /// Appended variants preserve every pre-v10 enum discriminant.  They are
    /// emitted only for a connection that negotiated DIRECT_METADATA_READ.
    MetadataResultWithHint(CxlMetadataResponse<RPCResult<Metadata>>),
    MetadataOptionWithHint(CxlMetadataResponse<Option<Metadata>>),
    LifecycleMetadataResultWithHint(CxlMetadataResponse<RPCResult<Option<LifecycleMetadataView>>>),
    LifecycleOpenResultWithHint(CxlMetadataResponse<RPCResult<Option<LifecycleOpenView>>>),
    /// Appended in codec v13 so all earlier response discriminants remain
    /// stable for explicit version negotiation failures.
    LifecycleCloseBatchResult(RPCResult<Vec<LifecycleCloseResult>>),
    /// Appended after v13. A completed CXL namespace mutation may use its
    /// existing CQ response to provision the next directory-writer lease;
    /// this is not a second request or transport exchange.
    UnitWithDirectMutationLease(CxlMetadataResponse<RPCResult<()>>),
    /// v23: per-result payload evidence; older operation-only replies cannot
    /// authorize skipping a writer-host persistence job.
    DirectWriteOutcomesResult(RPCResult<Vec<LifecycleDirectWriteOutcome>>),
    LifecycleAuditExtentStatesPageResult(RPCResult<LifecycleAuditExtentStatesPage>),
    DirectoryPageResult(RPCResult<DirectoryPage>),
    NamespaceResult(RPCResult<crate::namespace::NamespaceReply>),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CodecError {
    Malformed,
    TooLarge,
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .reject_trailing_bytes()
}

pub fn encode_op(op: &FsOp) -> Result<Vec<u8>, CodecError> {
    let encoded = codec().serialize(op).map_err(|_| CodecError::Malformed)?;
    if encoded.len() > REQUEST_CELL_BYTES {
        return Err(CodecError::TooLarge);
    }
    Ok(encoded)
}

/// Largest prefix of a direct-write group that fits one fixed CXL request
/// cell. The lifecycle limit remains a semantic authority bound; this helper
/// applies the smaller, payload-dependent transport bound without guessing a
/// constant item count (dirty-span vectors are variable length).
pub fn fixed_request_commit_prefix_len(
    cred: &Cred,
    file_id: u64,
    new_file_size: Option<u64>,
    items: &[LifecycleDirectWriteBatchItem],
) -> usize {
    let mut fits = 0usize;
    let mut does_not_fit = items.len().saturating_add(1);
    while fits.saturating_add(1) < does_not_fit {
        let candidate = fits + (does_not_fit - fits) / 2;
        let op = FsOp::LifecycleCommitDirectWriteArenaBatch {
            cred: cred.clone(),
            file_id,
            new_file_size,
            items: items[..candidate].to_vec(),
        };
        if encode_op(&op).is_ok() {
            fits = candidate;
        } else {
            does_not_fit = candidate;
        }
    }
    fits
}

/// Namespace source tickets and dirty vectors share the same fixed request
/// cell as other serving commands. The semantic128-item bound is not a byte
/// budget; split at the largest encodable prefix, just like direct writes.
pub fn fixed_namespace_commit_prefix_len(
    handle: crate::namespace::NamespaceOpenFile,
    writes: &[crate::namespace::NamespaceWrite],
) -> usize {
    let mut fits = 0usize;
    let mut does_not_fit = writes.len().min(128) + 1;
    while fits + 1 < does_not_fit {
        let count = fits + (does_not_fit - fits) / 2;
        let op = FsOp::Namespace(crate::namespace::NamespaceOp::CommitWrites {
            handle,
            writes: writes[..count].to_vec(),
        });
        if encode_op(&op).is_ok() {
            fits = count;
        } else {
            does_not_fit = count;
        }
    }
    fits
}

/// Largest clean-close prefix that fits one fixed CXL request cell. The
/// semantic batch cap bounds authority work; this helper also accounts for a
/// snapshot's variable mapped-range vector.
pub fn fixed_request_close_prefix_len(
    cred: &Cred,
    owner: u64,
    items: &[LifecycleCloseBatchItem],
) -> usize {
    let upper = items.len().min(LIFECYCLE_CLOSE_BATCH_MAX_ITEMS);
    let mut fits = 0usize;
    let mut does_not_fit = upper.saturating_add(1);
    while fits.saturating_add(1) < does_not_fit {
        let candidate = fits + (does_not_fit - fits) / 2;
        let op = FsOp::CloseLifecyclePaths {
            cred: cred.clone(),
            owner,
            items: items[..candidate].to_vec(),
        };
        if encode_op(&op).is_ok() {
            fits = candidate;
        } else {
            does_not_fit = candidate;
        }
    }
    fits
}

pub fn decode_op(input: &[u8]) -> Result<FsOp, CodecError> {
    if input.len() > REQUEST_CELL_BYTES {
        return Err(CodecError::TooLarge);
    }
    codec()
        .deserialize(input)
        .map_err(|_| CodecError::Malformed)
}

pub fn encode_response(response: &FsResponse) -> Result<Vec<u8>, CodecError> {
    let encoded = codec()
        .serialize(response)
        .map_err(|_| CodecError::Malformed)?;
    if encoded.len() > RESPONSE_CELL_BYTES {
        return Err(CodecError::TooLarge);
    }
    Ok(encoded)
}

pub fn decode_response(input: &[u8]) -> Result<FsResponse, CodecError> {
    if input.len() > RESPONSE_CELL_BYTES {
        return Err(CodecError::TooLarge);
    }
    codec()
        .deserialize(input)
        .map_err(|_| CodecError::Malformed)
}

pub fn transport_failure_response(error: Error) -> FsResponse {
    FsResponse::Unit(Err(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fabric::FabricRegionId;
    use crate::lifecycle::{
        LifecycleDirtySpan, LifecyclePublicationGrant, LifecycleReadSnapshotEntry,
        LifecycleWritePrecondition, PayloadPersistTicket, LIFECYCLE_READ_SNAPSHOT_MAX_RANGES,
    };
    use crate::serving_transport::direct_metadata::{
        DirectDentryRef, DirectMetadataHint, DIRECT_METADATA_MAX_COMPONENTS,
    };

    #[test]
    fn every_serving_opcode_has_one_observation_semantic_family() {
        for value in opcode::CREATE_METADATA..=opcode::NAMESPACE_RELEASE_FILE_READ {
            assert!(
                semantic_family_for_opcode(value).is_some(),
                "opcode {} lacks an observation semantic family",
                value
            );
        }
        assert_eq!(semantic_family_for_opcode(0), None);
        assert_eq!(semantic_family_for_opcode(u16::MAX), None);
    }

    #[test]
    fn product_serving_extensions_roundtrip_in_fixed_cells() {
        let cred = Cred::root();
        let range = LogicalRange::new(0, 47_008).unwrap();
        let read_lease = LifecycleReadLease {
            read_lease_id: 1,
            owner: 2,
            server_epoch: 3,
            file_id: 4,
            range,
            extent_id: 5,
            extent_generation: 6,
            layout_epoch: 7,
        };
        let arena_lease = LifecycleLease {
            op_id: 8,
            owner: 2,
            file_id: u64::MAX,
            range: LogicalRange::new(0, 65_536).unwrap(),
            extent_id: 9,
            extent_generation: 1,
            lease_epoch: 1,
            prepared_layout_epoch: 1,
        };
        let request = LifecycleReserveRequest {
            op_id: arena_lease.op_id,
            owner: arena_lease.owner,
            file_id: 4,
            range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        let persist_receipt = HostPersistReceipt::new(
            PayloadPersistTicket {
                authority_id: 0,
                region_id: FabricRegionId::from_u128(1),
                allocation_generation: 1,
                writer_domain_id: 2,
                writer_session_generation: 3,
                file_id: 4,
                publication_identity: crate::lifecycle::PayloadPublicationIdentity::LayoutEpoch(7),
                op_id: 8,
                extent_id: 9,
                extent_generation: 1,
                mapping_offset: 4096,
                mapping_length: 65_536,
                data_offset: 0,
                data_length: 47_008,
                range_count: 1,
                range_bytes: 47_008,
                range_set_digest: [0x5a; 32],
            },
            1,
            1,
        )
        .unwrap();
        let operations = vec![
            FsOp::Readlink {
                path: "/link".into(),
            },
            FsOp::OpenLifecyclePath {
                cred: cred.clone(),
                owner: 14,
                ofd_id: 15,
                path: "/file".into(),
                acquire_read_snapshot: true,
            },
            FsOp::OpenOrCreateLifecyclePath {
                cred: cred.clone(),
                owner: 14,
                ofd_id: 16,
                path: "/new-file".into(),
                metadata: Metadata::new_file(0o640, 0, 0, 1),
                exclusive: true,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            },
            FsOp::CloseLifecyclePath {
                cred: cred.clone(),
                owner: 14,
                ofd_id: 15,
                path: "/file".into(),
                file_id: Some(4),
                read_snapshot: Some(LifecycleReadSnapshotClose {
                    lease: LifecycleReadSnapshotLease {
                        read_snapshot_id: 20,
                        owner: 14,
                        server_epoch: 3,
                        file_id: 4,
                        layout_epoch: 7,
                    },
                    mapped_ranges: vec![range],
                    completed: true,
                }),
            },
            FsOp::CloseLifecyclePaths {
                cred: cred.clone(),
                owner: 14,
                items: vec![LifecycleCloseBatchItem {
                    ofd_id: 17,
                    file_id: 4,
                    read_snapshot: LifecycleReadSnapshotClose {
                        lease: LifecycleReadSnapshotLease {
                            read_snapshot_id: 21,
                            owner: 14,
                            server_epoch: 3,
                            file_id: 4,
                            layout_epoch: 7,
                        },
                        mapped_ranges: vec![range],
                        completed: true,
                    },
                }],
            },
            FsOp::Chmod {
                cred: cred.clone(),
                path: "/file".into(),
                mode: 0o640,
            },
            FsOp::ChmodByInode {
                cred: cred.clone(),
                owner: 15,
                ofd_id: 16,
                file_id: 17,
                mode: 0o600,
            },
            FsOp::Chown {
                cred: cred.clone(),
                path: "/file".into(),
                uid: 11,
                gid: 12,
            },
            FsOp::ChownByInode {
                cred: cred.clone(),
                owner: 15,
                ofd_id: 16,
                file_id: 17,
                uid: 18,
                gid: 19,
            },
            FsOp::TruncateByInode {
                cred: cred.clone(),
                owner: 15,
                ofd_id: 16,
                file_id: 17,
                new_size: 3901,
            },
            FsOp::Utimens {
                cred: cred.clone(),
                path: "/file".into(),
                atime: 13,
                mtime: 14,
            },
            FsOp::Link {
                cred: cred.clone(),
                existing: "/file".into(),
                new_path: "/hard".into(),
                source_authority: 0,
                destination_authority: 0,
            },
            FsOp::Symlink {
                cred: cred.clone(),
                target: "/file".into(),
                path: "/link".into(),
            },
            FsOp::LockAcquire {
                cred: cred.clone(),
                owner: 15,
                path: "/file".into(),
                kind: LockKind::Exclusive,
                scope: LockScope::Range { start: 1, end: 9 },
                nonblock: true,
            },
            FsOp::LockProbe {
                cred,
                owner: 16,
                path: "/file".into(),
                kind: LockKind::Shared,
                scope: LockScope::Whole,
            },
            FsOp::LockAcquireByInode {
                cred: Cred::root(),
                owner: 15,
                ofd_id: 16,
                file_id: 17,
                kind: LockKind::Exclusive,
                scope: LockScope::Whole,
                nonblock: true,
            },
            FsOp::LockProbeByInode {
                cred: Cred::root(),
                owner: 18,
                ofd_id: 19,
                file_id: 17,
                kind: LockKind::Shared,
                scope: LockScope::Range { start: 1, end: 9 },
            },
            FsOp::LifecycleCommitDirectWriteArenaSlot {
                arena_lease,
                request: request.clone(),
            },
            FsOp::LifecycleValidateRead { lease: read_lease },
            FsOp::LifecycleReserve {
                request: request.clone(),
            },
            FsOp::LifecyclePrepare {
                lease: arena_lease,
                failpoint: None,
            },
            FsOp::LifecycleDirectGrant { lease: arena_lease },
            FsOp::LifecycleStoreDirect {
                lease: arena_lease,
                dirty_offset: 0,
                dirty_length: 47_008,
                checksum: 17,
                failpoint: None,
            },
            FsOp::LifecycleFinishDirectWrite {
                lease: arena_lease,
                dirty_offset: 0,
                dirty_length: 47_008,
                checksum: 17,
            },
            FsOp::LifecyclePersist {
                lease: arena_lease,
                failpoint: None,
            },
            FsOp::LifecycleCommit {
                lease: arena_lease,
                checksum: 17,
                failpoint: None,
            },
            FsOp::LifecyclePublish {
                lease: arena_lease,
                failpoint: None,
            },
            FsOp::LifecycleWaitDurable { file_id: Some(9) },
            FsOp::LifecyclePayloadPersistReceipts {
                receipts: vec![persist_receipt],
            },
            FsOp::MaterializeDirectOfdPin {
                owner: 14,
                ofd_id: 15,
                file: FileId {
                    home_authority: 1,
                    home_generation: 3,
                    local_ino: 4,
                },
                lane_id: 7,
                slot_index: 11,
                slot_generation: 13,
            },
        ];
        for operation in operations {
            let expected_opcode = operation.opcode();
            let encoded = encode_op(&operation).unwrap();
            assert!(encoded.len() <= REQUEST_CELL_BYTES);
            assert_eq!(decode_op(&encoded).unwrap().opcode(), expected_opcode);
        }
    }

    #[test]
    fn materialize_direct_ofd_pin_is_append_only_fixed_width_little_endian() {
        let operation = FsOp::MaterializeDirectOfdPin {
            owner: 0x1112_1314_1516_1718,
            ofd_id: 0x2122_2324_2526_2728,
            file: FileId {
                home_authority: 0x3132_3334,
                home_generation: 0x4142_4344,
                local_ino: 0x5152_5354_5556_5758,
            },
            lane_id: 0x6162_6364,
            slot_index: 0x7172_7374,
            slot_generation: 0x8182_8384_8586_8788,
        };
        assert_eq!(operation.opcode(), opcode::MATERIALIZE_DIRECT_OFD_PIN);
        assert_eq!(operation.semantic_family(), SemanticOperationFamily::Open);

        let encoded = encode_op(&operation).unwrap();
        // Fixed-int bincode uses a 32-bit little-endian enum discriminant.
        // This is the 66th FsOp variant (index 65), appended after every v20
        // variant, followed by exactly 48 bytes of fixed-width identity.
        assert_eq!(encoded.len(), 52);
        assert_eq!(&encoded[0..4], &65u32.to_le_bytes());
        assert_eq!(&encoded[4..12], &0x1112_1314_1516_1718u64.to_le_bytes());
        assert_eq!(&encoded[12..20], &0x2122_2324_2526_2728u64.to_le_bytes());
        assert_eq!(&encoded[20..24], &0x3132_3334u32.to_le_bytes());
        assert_eq!(&encoded[24..28], &0x4142_4344u32.to_le_bytes());
        assert_eq!(&encoded[28..36], &0x5152_5354_5556_5758u64.to_le_bytes());
        assert_eq!(&encoded[36..40], &0x6162_6364u32.to_le_bytes());
        assert_eq!(&encoded[40..44], &0x7172_7374u32.to_le_bytes());
        assert_eq!(&encoded[44..52], &0x8182_8384_8586_8788u64.to_le_bytes());

        match decode_op(&encoded).unwrap() {
            FsOp::MaterializeDirectOfdPin {
                owner,
                ofd_id,
                file,
                lane_id,
                slot_index,
                slot_generation,
            } => {
                assert_eq!(owner, 0x1112_1314_1516_1718);
                assert_eq!(ofd_id, 0x2122_2324_2526_2728);
                assert_eq!(
                    file,
                    FileId {
                        home_authority: 0x3132_3334,
                        home_generation: 0x4142_4344,
                        local_ino: 0x5152_5354_5556_5758,
                    }
                );
                assert_eq!(lane_id, 0x6162_6364);
                assert_eq!(slot_index, 0x7172_7374);
                assert_eq!(slot_generation, 0x8182_8384_8586_8788);
            }
            other => panic!("unexpected operation: {:?}", other),
        }
    }

    #[test]
    fn compact_owner_release_fits_io500_arena_in_fixed_request_cell() {
        let op = FsOp::ReleaseOwner {
            owner: 7,
            never_mapped_arena_op_ids: (1..=277).collect(),
        };
        let encoded = encode_op(&op).unwrap();
        assert!(encoded.len() <= REQUEST_CELL_BYTES);
        match decode_op(&encoded).unwrap() {
            FsOp::ReleaseOwner {
                owner,
                never_mapped_arena_op_ids,
            } => {
                assert_eq!(owner, 7);
                assert_eq!(never_mapped_arena_op_ids.len(), 277);
            }
            other => panic!("unexpected operation: {:?}", other),
        }
    }

    #[test]
    fn maximum_writer_receipt_cohort_fits_one_fixed_request_cell() {
        let ranges = [(0u32, 4096u32)];
        let (range_set_digest, range_bytes) =
            crate::lifecycle::payload_persist_range_set_digest(4096, &ranges).unwrap();
        let receipts = (1..=crate::lifecycle::HOST_PERSIST_RECEIPT_BATCH_MAX as u64)
            .map(|sequence| {
                HostPersistReceipt::new(
                    PayloadPersistTicket {
                        authority_id: 0,
                        region_id: FabricRegionId::from_u128(1),
                        allocation_generation: 1,
                        writer_domain_id: 2,
                        writer_session_generation: 3,
                        file_id: sequence,
                        publication_identity:
                            crate::lifecycle::PayloadPublicationIdentity::DirectMutation {
                                lane_id: 0,
                                lane_generation: 4,
                                record_sequence: sequence,
                            },
                        op_id: sequence,
                        extent_id: sequence,
                        extent_generation: 1,
                        mapping_offset: 4096 * sequence,
                        mapping_length: 4096,
                        data_offset: 0,
                        data_length: 4096,
                        range_count: 1,
                        range_bytes,
                        range_set_digest,
                    },
                    1,
                    sequence,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let encoded = encode_op(&FsOp::LifecyclePayloadPersistReceipts { receipts }).unwrap();
        assert!(encoded.len() <= REQUEST_CELL_BYTES);
    }

    #[test]
    fn direct_write_batch_is_split_at_the_encoded_request_boundary() {
        let items = (1..=256)
            .map(|op_id| {
                let range = LogicalRange::new((op_id - 1) * 47_008, 47_008).unwrap();
                LifecycleDirectWriteBatchItem {
                    arena_lease: LifecycleLease {
                        op_id,
                        owner: 7,
                        file_id: u64::MAX,
                        range,
                        extent_id: op_id,
                        extent_generation: 1,
                        lease_epoch: 1,
                        prepared_layout_epoch: 1,
                    },
                    request: LifecycleReserveRequest {
                        op_id,
                        owner: 7,
                        file_id: 9,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 47_008,
                    }],
                    writer_persisted: true,
                    zero_initialized: true,
                }
            })
            .collect::<Vec<_>>();
        let cred = Cred::root();
        let prefix = fixed_request_commit_prefix_len(&cred, 9, Some(12_034_048), &items);
        assert!(prefix > 0);
        assert!(prefix < items.len());
        assert!(encode_op(&FsOp::LifecycleCommitDirectWriteArenaBatch {
            cred: cred.clone(),
            file_id: 9,
            new_file_size: Some(12_034_048),
            items: items[..prefix].to_vec(),
        })
        .is_ok());
        assert!(
            encode_op(&FsOp::LifecycleCommitDirectWriteArenaBatchAndClose {
                cred: cred.clone(),
                owner: 7,
                ofd_id: 11,
                path: "/short-final-path".into(),
                file_id: 9,
                new_file_size: Some(47_008),
                items: items[..1].to_vec(),
            })
            .is_ok()
        );
        assert_eq!(
            encode_op(&FsOp::LifecycleCommitDirectWriteArenaBatch {
                cred,
                file_id: 9,
                new_file_size: Some(12_034_048),
                items: items[..=prefix].to_vec(),
            }),
            Err(CodecError::TooLarge)
        );
    }

    #[test]
    fn bounded_read_vectors_fit_the_fixed_response_cell() {
        let range = LogicalRange::new(0, 16 * 1024).unwrap();
        let publication = Some(LifecyclePublicationGrant {
            mapping_offset: 1,
            mapping_length: 2,
            descriptor_offset: 3,
        });
        let lease = LifecycleReadLease {
            read_lease_id: 1,
            owner: 2,
            server_epoch: 3,
            file_id: 4,
            range,
            extent_id: 5,
            extent_generation: 6,
            layout_epoch: 7,
        };
        let grant = LifecycleReadGrant {
            lease,
            region_id: FabricRegionId::from_u128(8),
            mapping_offset: 9,
            mapping_length: 2 * 1024 * 1024,
            data_offset: 0,
            data_length: range.length,
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: lease.extent_id,
                block_index: 0,
            },
            checksum: 10,
            publication,
        };
        assert!(encode_response(&FsResponse::ReadGrantsResult(Ok(vec![
            Some(grant);
            FIXED_READ_CONTROL_MAX_ITEMS
        ])))
        .is_ok());

        let byte_plan = crate::lifecycle::LifecycleByteReadPlan {
            offset: 0,
            length: crate::namespace::NAMESPACE_READ_BATCH_MAX as u64 * u64::from(range.length),
            range_length: range.length,
            grants: vec![Some(grant); crate::namespace::NAMESPACE_READ_BATCH_MAX],
        };
        let encoded = encode_response(&FsResponse::NamespaceResult(Ok(
            crate::namespace::NamespaceReply::ByteReadPlan(byte_plan.clone()),
        )))
        .unwrap();
        match decode_response(&encoded).unwrap() {
            FsResponse::NamespaceResult(Ok(crate::namespace::NamespaceReply::ByteReadPlan(
                decoded,
            ))) => assert_eq!(decoded, byte_plan),
            _ => panic!("wrong byte-read response"),
        }
        let handle = crate::namespace::NamespaceOpenFile {
            file: crate::serving_transport::internal::FileId {
                home_authority: 0,
                local_ino: 4,
                home_generation: 1,
            },
            serving_incarnation: 1,
            session: crate::namespace::NamespaceSession {
                lane_id: 0,
                session_generation: 1,
                lane_generation: 1,
            },
            ofd_id: 2,
            access: crate::namespace::NamespaceOpenAccess::Read,
        };
        assert!(encode_op(&FsOp::Namespace(
            crate::namespace::NamespaceOp::ReleaseReads {
                handle,
                leases: vec![lease; crate::namespace::NAMESPACE_READ_BATCH_MAX],
                completed: true,
            }
        ))
        .is_ok());
        assert_eq!(
            encode_op(&FsOp::Namespace(
                crate::namespace::NamespaceOp::ReleaseReads {
                    handle,
                    leases: vec![lease; 128],
                    completed: true,
                }
            )),
            Err(CodecError::TooLarge)
        );

        let release = LifecycleReadRelease {
            lease,
            first_release: true,
            completed: true,
            data_length: range.length,
        };
        assert!(encode_op(&FsOp::LifecycleReleaseReads {
            leases: vec![lease; FIXED_READ_CONTROL_MAX_ITEMS],
            completed: true,
        })
        .is_ok());
        assert!(encode_response(&FsResponse::ReadReleasesResult(Ok(vec![
            release;
            FIXED_READ_CONTROL_MAX_ITEMS
        ])))
        .is_ok());

        let snapshot_entry = LifecycleReadSnapshotEntry {
            range,
            extent_id: 5,
            extent_generation: 6,
            layout_epoch: 7,
            mapping_offset: 9,
            mapping_length: 2 * 1024 * 1024,
            data_offset: 0,
            data_length: range.length,
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: 5,
                block_index: 0,
            },
            checksum: 10,
            publication,
        };
        let snapshot = LifecycleReadSnapshotGrant {
            lease: LifecycleReadSnapshotLease {
                read_snapshot_id: 1,
                owner: 2,
                server_epoch: 3,
                file_id: 4,
                layout_epoch: 7,
            },
            region_id: FabricRegionId::from_u128(8),
            entries: vec![snapshot_entry; LIFECYCLE_READ_SNAPSHOT_MAX_RANGES],
        };
        assert!(
            encode_response(&FsResponse::ReadSnapshotGrantResult(Ok(snapshot.clone()))).is_ok()
        );
        assert!(
            encode_response(&FsResponse::LifecycleMetadataResult(Ok(Some(
                LifecycleMetadataView {
                    metadata: Metadata::new_file(0o644, 0, 0, 1),
                    range_length: range.length,
                    read_snapshot: Some(snapshot.clone()),
                }
            ))))
            .is_ok()
        );
        assert!(encode_response(&FsResponse::LifecycleOpenResult(Ok(Some(
            LifecycleOpenView {
                view: LifecycleMetadataView {
                    metadata: Metadata::new_file(0o644, 0, 0, 1),
                    range_length: range.length,
                    read_snapshot: Some(snapshot.clone()),
                },
                open_pinned: true,
            }
        ))))
        .is_ok());
        assert!(encode_op(&FsOp::CloseLifecyclePath {
            cred: Cred::root(),
            owner: snapshot.lease.owner,
            ofd_id: 11,
            path: "/file".into(),
            file_id: Some(snapshot.lease.file_id),
            read_snapshot: Some(LifecycleReadSnapshotClose {
                lease: snapshot.lease,
                mapped_ranges: vec![range; LIFECYCLE_READ_SNAPSHOT_MAX_RANGES],
                completed: true,
            }),
        })
        .is_ok());
        assert!(encode_response(&FsResponse::LifecycleCloseResult(Ok(
            LifecycleCloseResult {
                read_snapshot_release: Some(LifecycleReadSnapshotRelease {
                    lease: snapshot.lease,
                    first_release: true,
                    completed: true,
                    range_count: LIFECYCLE_READ_SNAPSHOT_MAX_RANGES as u32,
                    mapped_range_count: LIFECYCLE_READ_SNAPSHOT_MAX_RANGES as u32,
                    mapped_bytes: u64::from(range.length)
                        * LIFECYCLE_READ_SNAPSHOT_MAX_RANGES as u64,
                }),
            }
        )))
        .is_ok());

        let close_item = LifecycleCloseBatchItem {
            ofd_id: 11,
            file_id: snapshot.lease.file_id,
            read_snapshot: LifecycleReadSnapshotClose {
                lease: snapshot.lease,
                mapped_ranges: vec![range; LIFECYCLE_READ_SNAPSHOT_MAX_RANGES],
                completed: true,
            },
        };
        let close_items = vec![close_item; LIFECYCLE_CLOSE_BATCH_MAX_ITEMS];
        let prefix =
            fixed_request_close_prefix_len(&Cred::root(), snapshot.lease.owner, &close_items);
        assert!(prefix > 0 && prefix <= LIFECYCLE_CLOSE_BATCH_MAX_ITEMS);
        assert!(encode_op(&FsOp::CloseLifecyclePaths {
            cred: Cred::root(),
            owner: snapshot.lease.owner,
            items: close_items[..prefix].to_vec(),
        })
        .is_ok());
        if prefix < close_items.len() {
            assert_eq!(
                encode_op(&FsOp::CloseLifecyclePaths {
                    cred: Cred::root(),
                    owner: snapshot.lease.owner,
                    items: close_items[..=prefix].to_vec(),
                }),
                Err(CodecError::TooLarge)
            );
        }
    }

    #[test]
    fn bounded_direct_metadata_hint_roundtrips_in_the_fixed_response_cell() {
        let hint = DirectMetadataHint {
            authority_id: 3,
            format_generation: 10,
            segment_generation: 17,
            components: (0..DIRECT_METADATA_MAX_COMPONENTS)
                .map(|index| DirectDentryRef {
                    offset: 4096 + index as u64 * 128,
                })
                .collect(),
        };
        let encoded = encode_response(&FsResponse::MetadataOptionWithHint(CxlMetadataResponse {
            result: Some(Metadata::new_file(0o644, 1, 2, 9)),
            direct_metadata_hint: Some(hint),
            direct_mutation_lease: None,
            direct_mutation_retry: false,
        }))
        .unwrap();
        assert!(encoded.len() <= RESPONSE_CELL_BYTES);
        assert!(matches!(
            decode_response(&encoded).unwrap(),
            FsResponse::MetadataOptionWithHint(CxlMetadataResponse {
                result: Some(_),
                direct_metadata_hint: Some(_),
                direct_mutation_lease: None,
                direct_mutation_retry: false,
            })
        ));

        let encoded = encode_response(&FsResponse::UnitWithDirectMutationLease(
            CxlMetadataResponse {
                result: Ok(()),
                direct_metadata_hint: None,
                direct_mutation_lease: Some(vec![0x5a; 256]),
                direct_mutation_retry: false,
            },
        ))
        .unwrap();
        assert!(encoded.len() <= RESPONSE_CELL_BYTES);
        assert!(matches!(
            decode_response(&encoded).unwrap(),
            FsResponse::UnitWithDirectMutationLease(CxlMetadataResponse {
                result: Ok(()),
                direct_metadata_hint: None,
                direct_mutation_lease: Some(lease),
                direct_mutation_retry: false,
            }) if lease == vec![0x5a; 256]
        ));
    }

    #[test]
    fn maximum_lifecycle_audit_page_fits_the_fixed_response_cell() {
        use crate::lifecycle::{
            ExtentLifecycleState, LifecycleAuditExtentStatesPage, LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
        };

        let extent_states = (1..=u64::from(LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS))
            .map(|extent_id| (extent_id, ExtentLifecycleState::Free))
            .collect();
        let encoded = encode_response(&FsResponse::LifecycleAuditExtentStatesPageResult(Ok(
            LifecycleAuditExtentStatesPage {
                audit_snapshot_id: 1,
                server_epoch: 1,
                layout_epoch: 2,
                namespace_epoch: 3,
                metadata_lsn: 4,
                total_extent_states: LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS as usize + 1,
                extent_states,
                next_after_extent_id: Some(u64::from(LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS)),
            },
        )))
        .unwrap();
        assert!(encoded.len() <= RESPONSE_CELL_BYTES);
        assert!(matches!(
            decode_response(&encoded).unwrap(),
            FsResponse::LifecycleAuditExtentStatesPageResult(Ok(_))
        ));
    }
}
