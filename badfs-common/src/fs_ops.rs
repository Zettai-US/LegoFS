use bincode::Options;
use serde::{Deserialize, Serialize};

use crate::cred::Cred;
use crate::error::Error;
use crate::fabric::FabricPathStats;
use crate::lifecycle::{
    LifecycleAudit, LifecycleDirectGrant, LifecycleDirectPrepareResult,
    LifecycleDirectWriteBatchItem, LifecycleFileInfo, LifecycleLease, LifecycleOperationIdGrant,
    LifecycleOperationResult, LifecycleReadGrant, LifecycleReadLease, LifecycleReadRelease,
    LifecycleReadResult, LifecycleReadSnapshotGrant, LifecycleReadSnapshotLease,
    LifecycleReadSnapshotRelease, LifecycleReadValidation, LifecycleReserveRequest, LogicalRange,
};
use crate::locks::{LockKind, LockScope};
use crate::metadata::metadata::Metadata;
use crate::rpc::{
    Blob, CxlMetadataResponse, LifecycleCloseResult, LifecycleMetadataView, LifecycleOpenView,
    LifecycleReadSnapshotClose, RPCResult, StatFs,
};
use crate::serving_transport::layout::{REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES};

pub const FS_OP_CODEC_VERSION: u16 = 9;
/// Conservative fixed-cell bound for direct-read control vectors. It covers
/// both the full grant response (including an optional publication descriptor)
/// and the lease-release request/response pair.
pub const FIXED_READ_CONTROL_MAX_ITEMS: usize = 64;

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
            Self::ClosePath { .. } => opcode::CLOSE_PATH,
            Self::CloseLifecyclePath { .. } => opcode::CLOSE_LIFECYCLE_PATH,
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
        }
    }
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
        LifecycleWritePrecondition, LIFECYCLE_READ_SNAPSHOT_MAX_RANGES,
    };
    use crate::serving_transport::direct_metadata::{
        DirectDentryRef, DirectMetadataHint, DIRECT_METADATA_MAX_COMPONENTS,
    };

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
        ];
        for operation in operations {
            let expected_opcode = operation.opcode();
            let encoded = encode_op(&operation).unwrap();
            assert!(encoded.len() <= REQUEST_CELL_BYTES);
            assert_eq!(decode_op(&encoded).unwrap().opcode(), expected_opcode);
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
            data_length: range.length,
            checksum: 10,
            publication,
        };
        assert!(encode_response(&FsResponse::ReadGrantsResult(Ok(vec![
            Some(grant);
            FIXED_READ_CONTROL_MAX_ITEMS
        ])))
        .is_ok());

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
            data_length: range.length,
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
        }))
        .unwrap();
        assert!(encoded.len() <= RESPONSE_CELL_BYTES);
        assert!(matches!(
            decode_response(&encoded).unwrap(),
            FsResponse::MetadataOptionWithHint(CxlMetadataResponse {
                result: Some(_),
                direct_metadata_hint: Some(_),
            })
        ));
    }
}
