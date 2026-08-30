use std::collections::BTreeMap;
use std::convert::TryFrom;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use badfs_common::fabric::{CxlBufferRef, FabricBlockHandle, FabricSession};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::fs_ops::{
    decode_response, encode_op, fixed_request_commit_prefix_len, CodecError, FsOp, FsResponse,
    FIXED_READ_CONTROL_MAX_ITEMS,
};
use badfs_common::serving_transport::abi::{CompletionDisposition, ServingSqe};
use badfs_common::serving_transport::bootstrap::{
    decode_bootstrap_response, encode_bootstrap_request, ServingBootstrapRequest, ServingLaneRole,
    MAX_BOOTSTRAP_BYTES,
};
use badfs_common::serving_transport::lane::{
    ClientLane, LaneAuthorityTimingSnapshot, LaneSequenceSnapshot, ServingTransportError,
};
use badfs_common::serving_transport::layout::RESPONSE_CELL_BYTES;
use badfs_common::serving_transport::recovery::{
    decode_recovery_response, encode_recovery_control, RecoveryControlCodecError,
    RecoveryControlOp, RecoveryControlResponse,
};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use badfs_common::cred::Cred;
use badfs_common::fabric::FabricPathStats;
use badfs_common::lifecycle::{
    LifecycleAudit, LifecycleDirectGrant, LifecycleDirectPrepareResult,
    LifecycleDirectWriteBatchItem, LifecycleFailpointSpec, LifecycleFileInfo, LifecycleLease,
    LifecycleOperationIdGrant, LifecycleOperationResult, LifecycleReadGrant, LifecycleReadLease,
    LifecycleReadRelease, LifecycleReadResult, LifecycleReadSnapshotGrant,
    LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease, LifecycleReadValidation,
    LifecycleReserveRequest, LogicalRange,
};
use badfs_common::locks::{LockKind, LockScope};
use badfs_common::metadata::metadata::Metadata;
use badfs_common::rpc::{
    BadfsServiceClient, Blob, LifecycleMetadataView, RPCResult, StagedReadRequest,
    StagedWriteRequest, StatFs,
};

const FIRST_REQUEST_ID: u64 = 1;
const OP_ID_NAMESPACE: u64 = 1 << 63;

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct CxlServingCounters {
    pub sqe_submitted: u64,
    pub cqe_consumed: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct CxlServingEvidence {
    pub authority_id: u32,
    pub lane_id: u32,
    pub lane_role: &'static str,
    pub format_generation: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub bootstrap_tcp_connections: u64,
    pub bootstrap_tcp_exchanges: u64,
    pub bootstrap_tcp_bytes: u64,
    pub sqe_submitted: u64,
    pub cqe_consumed: u64,
    pub shared_sequences: LaneSequenceSnapshot,
    pub authority_timing: LaneAuthorityTimingSnapshot,
    pub client_timing: CxlClientTimingSnapshot,
    pub dispatches_by_opcode: BTreeMap<u16, u64>,
    pub unsupported_serving_calls_after_cxl_ready: u64,
    pub filesystem_tcp_requests_after_cxl_ready: u64,
    pub legacy_tarpc_calls_after_cxl_ready: u64,
    pub blob_tcp_bytes_after_cxl_ready: u64,
    pub transport_fallbacks_after_cxl_ready: u64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize)]
pub struct CxlClientTimingSnapshot {
    pub calls: u64,
    pub call_gate_wait_ns: u64,
    pub syscall_prepare_ns: u64,
    pub sq_credit_wait_ns: u64,
    pub sq_publish_ns: u64,
    pub cq_wait_ns: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CxlServingClientError {
    Codec(CodecError),
    RecoveryCodec(RecoveryControlCodecError),
    Transport(ServingTransportError),
    Rejected(i32),
    NotDurableUnknown,
    LaneRetired,
    RequestIdentityExhausted,
    CompletionSequence,
    Bootstrap,
    BootstrapRejected(i32),
    UnsupportedOpcode,
    LaneRole,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ServingCallError {
    Legacy,
    Cxl,
    UnexpectedResponse,
    Unsupported,
}

#[derive(Clone)]
pub enum ServingClient {
    Legacy(BadfsServiceClient),
    Cxl(Arc<CxlServingClient>),
}

macro_rules! legacy_only_call {
    ($name:ident ( $( $argument:ident : $argument_type:ty ),* $(,)? ) -> $return_type:ty) => {
        pub async fn $name(
            &self,
            context: tarpc::context::Context,
            $( $argument: $argument_type ),*
        ) -> Result<$return_type, ServingCallError> {
            match self {
                Self::Legacy(client) => client
                    .$name(context, $( $argument ),*)
                    .await
                    .map_err(|_| ServingCallError::Legacy),
                Self::Cxl(client) => {
                    client.record_unsupported_call();
                    Err(ServingCallError::Unsupported)
                }
            }
        }
    };
}

impl ServingClient {
    async fn cxl_call(&self, op: FsOp) -> Result<FsResponse, ServingCallError> {
        match self {
            Self::Cxl(client) => client.call(op).await.map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Err(ServingCallError::UnexpectedResponse),
        }
    }

    pub async fn create_metadata(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        metadata: Metadata,
    ) -> Result<RPCResult<Metadata>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .create_metadata(context, cred, path, metadata)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::CreateMetadata {
                    cred,
                    path,
                    metadata,
                })
                .await?
            {
                FsResponse::MetadataResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn read_metadata(
        &self,
        context: tarpc::context::Context,
        path: String,
    ) -> Result<Option<Metadata>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .read_metadata(context, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::ReadMetadata { path }).await? {
                FsResponse::MetadataOption(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn read_lifecycle_metadata(
        &self,
        context: tarpc::context::Context,
        path: String,
        acquire_read_snapshot: bool,
    ) -> Result<RPCResult<Option<LifecycleMetadataView>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .read_lifecycle_metadata(context, path, acquire_read_snapshot)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::ReadLifecycleMetadata {
                    path,
                    acquire_read_snapshot,
                })
                .await?
            {
                FsResponse::LifecycleMetadataResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn read_metadata_by_inode(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
    ) -> Result<Option<Metadata>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .read_metadata_by_inode(context, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::ReadMetadataByInode { file_id }).await? {
                FsResponse::MetadataOption(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn update_file_metadata_size(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        new_file_size: usize,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .update_file_metadata_size(context, cred, path, new_file_size)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::UpdateMetadataSize {
                    cred,
                    path,
                    new_file_size: new_file_size as u64,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn update_file_metadata_size_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        file_id: u64,
        new_file_size: usize,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .update_file_metadata_size_by_inode(context, cred, file_id, new_file_size)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::UpdateMetadataSizeByInode {
                    cred,
                    file_id,
                    new_file_size: new_file_size as u64,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn remove_metadata(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .remove_metadata(context, cred, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::RemoveMetadata { cred, path }).await? {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn rename(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        from: String,
        to: String,
        flags: u32,
        source_authority: u32,
        destination_authority: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .rename(context, cred, from, to, flags)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::Rename {
                    cred,
                    from,
                    to,
                    flags,
                    source_authority,
                    destination_authority,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn truncate(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        new_size: usize,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .truncate(context, cred, path, new_size)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::Truncate {
                    cred,
                    path,
                    new_size: new_size as u64,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn truncate_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        new_size: usize,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .truncate_by_inode(context, cred, owner, ofd_id, file_id, new_size)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::TruncateByInode {
                    cred,
                    owner,
                    ofd_id,
                    file_id,
                    new_size: new_size as u64,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn fsync(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .fsync(context, cred, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::Fsync { cred, path }).await? {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn access_check(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        want: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .access_check(context, cred, path, want)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::AccessCheck { cred, path, want })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn statfs(
        &self,
        context: tarpc::context::Context,
    ) -> Result<StatFs, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .statfs(context)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::StatFs).await? {
                FsResponse::StatFs(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn read_dirents(
        &self,
        context: tarpc::context::Context,
        father_path: String,
    ) -> Result<Blob, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .read_dirents(context, father_path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::ReadDirents { father_path }).await? {
                FsResponse::Blob(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_ensure_file(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
        name: String,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_ensure_file(context, file_id, name)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleEnsureFile { file_id, name })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_unlink_data_shard(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_unlink_data_shard(context, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleUnlinkDataShard { file_id })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_file_info(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
    ) -> Result<RPCResult<LifecycleFileInfo>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_file_info(context, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleFileInfo { file_id }).await? {
                FsResponse::FileInfoResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_grant_operation_ids(
        &self,
        context: tarpc::context::Context,
        count: u32,
    ) -> Result<RPCResult<LifecycleOperationIdGrant>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_grant_operation_ids(context, count)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleGrantOperationIds { count })
                .await?
            {
                FsResponse::OperationIdGrantResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_range_generation(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<RPCResult<u64>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_range_generation(context, file_id, range)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleRangeGeneration { file_id, range })
                .await?
            {
                FsResponse::U64Result(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_prepare_direct_write(
        &self,
        context: tarpc::context::Context,
        request: LifecycleReserveRequest,
    ) -> Result<RPCResult<LifecycleDirectPrepareResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_prepare_direct_write(context, request)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecyclePrepareDirectWrite { request })
                .await?
            {
                FsResponse::DirectPrepareResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_acquire_direct_write_arena(
        &self,
        context: tarpc::context::Context,
        count: u32,
        slot_length: u32,
    ) -> Result<RPCResult<Vec<LifecycleDirectGrant>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_acquire_direct_write_arena(context, count, slot_length)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleAcquireDirectWriteArena { count, slot_length })
                .await?
            {
                FsResponse::DirectGrantsResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_commit_direct_write_arena_batch(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        file_id: u64,
        new_file_size: Option<usize>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    ) -> Result<RPCResult<Vec<LifecycleOperationResult>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_commit_direct_write_arena_batch(
                    context,
                    cred,
                    file_id,
                    new_file_size,
                    items,
                )
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleCommitDirectWriteArenaBatch {
                    cred,
                    file_id,
                    new_file_size: new_file_size.map(|value| value as u64),
                    items,
                })
                .await?
            {
                FsResponse::OperationResultsResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub fn lifecycle_commit_direct_write_arena_batch_prefix_len(
        &self,
        cred: &Cred,
        file_id: u64,
        new_file_size: Option<usize>,
        items: &[LifecycleDirectWriteBatchItem],
    ) -> usize {
        match self {
            Self::Legacy(_) => items.len(),
            Self::Cxl(_) => match new_file_size.map(u64::try_from).transpose() {
                Ok(new_file_size) => {
                    fixed_request_commit_prefix_len(cred, file_id, new_file_size, items)
                }
                Err(_) => 0,
            },
        }
    }

    pub async fn lifecycle_release_direct_write_arena(
        &self,
        context: tarpc::context::Context,
        leases: Vec<LifecycleLease>,
    ) -> Result<RPCResult<usize>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_release_direct_write_arena(context, leases)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleReleaseDirectWriteArena { leases })
                .await?
            {
                FsResponse::UsizeResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_status(
        &self,
        context: tarpc::context::Context,
        op_id: u64,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_status(context, op_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleStatus { op_id }).await? {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_read(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<RPCResult<LifecycleReadResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_read(context, file_id, range)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleRead { file_id, range })
                .await?
            {
                FsResponse::ReadResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_acquire_read(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<RPCResult<LifecycleReadGrant>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_acquire_read(context, file_id, range)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleAcquireRead { file_id, range })
                .await?
            {
                FsResponse::ReadGrantResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_acquire_reads(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
        ranges: Vec<LogicalRange>,
    ) -> Result<RPCResult<Vec<Option<LifecycleReadGrant>>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_acquire_reads(context, file_id, ranges)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => {
                if ranges.is_empty() {
                    return match self
                        .cxl_call(FsOp::LifecycleAcquireReads { file_id, ranges })
                        .await?
                    {
                        FsResponse::ReadGrantsResult(result) => Ok(result),
                        _ => Err(ServingCallError::UnexpectedResponse),
                    };
                }
                let mut combined = Vec::with_capacity(ranges.len());
                for batch in ranges.chunks(FIXED_READ_CONTROL_MAX_ITEMS) {
                    match self
                        .cxl_call(FsOp::LifecycleAcquireReads {
                            file_id,
                            ranges: batch.to_vec(),
                        })
                        .await?
                    {
                        FsResponse::ReadGrantsResult(Ok(mut grants)) => {
                            combined.append(&mut grants);
                        }
                        FsResponse::ReadGrantsResult(Err(error)) => return Ok(Err(error)),
                        _ => return Err(ServingCallError::UnexpectedResponse),
                    }
                }
                Ok(Ok(combined))
            }
        }
    }

    pub async fn lifecycle_acquire_read_snapshot(
        &self,
        context: tarpc::context::Context,
        file_id: u64,
    ) -> Result<RPCResult<LifecycleReadSnapshotGrant>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_acquire_read_snapshot(context, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleAcquireReadSnapshot { file_id })
                .await?
            {
                FsResponse::ReadSnapshotGrantResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_release_read(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleReadLease,
        completed: bool,
    ) -> Result<RPCResult<LifecycleReadRelease>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_release_read(context, lease, completed)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleReleaseRead { lease, completed })
                .await?
            {
                FsResponse::ReadReleaseResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_release_reads(
        &self,
        context: tarpc::context::Context,
        leases: Vec<LifecycleReadLease>,
        completed: bool,
    ) -> Result<RPCResult<Vec<LifecycleReadRelease>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_release_reads(context, leases, completed)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => {
                if leases.is_empty() {
                    return match self
                        .cxl_call(FsOp::LifecycleReleaseReads { leases, completed })
                        .await?
                    {
                        FsResponse::ReadReleasesResult(result) => Ok(result),
                        _ => Err(ServingCallError::UnexpectedResponse),
                    };
                }
                let mut combined = Vec::with_capacity(leases.len());
                for batch in leases.chunks(FIXED_READ_CONTROL_MAX_ITEMS) {
                    match self
                        .cxl_call(FsOp::LifecycleReleaseReads {
                            leases: batch.to_vec(),
                            completed,
                        })
                        .await?
                    {
                        FsResponse::ReadReleasesResult(Ok(mut releases)) => {
                            combined.append(&mut releases);
                        }
                        FsResponse::ReadReleasesResult(Err(error)) => return Ok(Err(error)),
                        _ => return Err(ServingCallError::UnexpectedResponse),
                    }
                }
                Ok(Ok(combined))
            }
        }
    }

    pub async fn lifecycle_release_read_snapshot(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    ) -> Result<RPCResult<LifecycleReadSnapshotRelease>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_release_read_snapshot(context, lease, mapped_ranges, completed)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleReleaseReadSnapshot {
                    lease,
                    mapped_ranges,
                    completed,
                })
                .await?
            {
                FsResponse::ReadSnapshotReleaseResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_audit(
        &self,
        context: tarpc::context::Context,
    ) -> Result<RPCResult<LifecycleAudit>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_audit(context)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleAudit).await? {
                FsResponse::LifecycleAuditResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn fabric_stats(
        &self,
        context: tarpc::context::Context,
    ) -> Result<FabricPathStats, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .fabric_stats(context)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::FabricStats).await? {
                FsResponse::FabricStats(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn open_path(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .open_path(context, cred, owner, ofd_id, path, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::OpenPath {
                    cred,
                    owner,
                    ofd_id,
                    path,
                    file_id,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn close_path(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .close_path(context, cred, owner, ofd_id, path, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::ClosePath {
                    cred,
                    owner,
                    ofd_id,
                    path,
                    file_id,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn release_owner(
        &self,
        context: tarpc::context::Context,
        owner: u64,
        never_mapped_arena_leases: Vec<LifecycleLease>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .release_owner(context, owner, never_mapped_arena_leases)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => {
                let never_mapped_arena_op_ids = never_mapped_arena_leases
                    .iter()
                    .map(|lease| lease.op_id)
                    .collect::<Vec<_>>();
                let preferred = FsOp::ReleaseOwner {
                    owner,
                    never_mapped_arena_op_ids,
                };
                let op = if encode_op(&preferred).is_ok() {
                    preferred
                } else {
                    // The fixed request cell remains bounded even for an
                    // unusually fragmented arena. An empty attestation makes
                    // the authority conservatively revoke every candidate;
                    // it changes only shutdown cost, never safety.
                    log::warn!(
                        "badfs: compact owner-release attestation exceeds CXL request cell; \
                         falling back to conservative revoke owner={}",
                        owner
                    );
                    FsOp::ReleaseOwner {
                        owner,
                        never_mapped_arena_op_ids: Vec::new(),
                    }
                };
                match self.cxl_call(op).await? {
                    FsResponse::Unit(result) => Ok(result),
                    _ => Err(ServingCallError::UnexpectedResponse),
                }
            }
        }
    }

    pub async fn readlink(
        &self,
        context: tarpc::context::Context,
        path: String,
    ) -> Result<RPCResult<String>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .readlink(context, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::Readlink { path }).await? {
                FsResponse::StringResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn chmod(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        mode: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .chmod(context, cred, path, mode)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::Chmod { cred, path, mode }).await? {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn chmod_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        mode: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .chmod_by_inode(context, cred, owner, ofd_id, file_id, mode)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::ChmodByInode {
                    cred,
                    owner,
                    ofd_id,
                    file_id,
                    mode,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn chown(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        uid: u32,
        gid: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .chown(context, cred, path, uid, gid)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::Chown {
                    cred,
                    path,
                    uid,
                    gid,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn chown_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        uid: u32,
        gid: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .chown_by_inode(context, cred, owner, ofd_id, file_id, uid, gid)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::ChownByInode {
                    cred,
                    owner,
                    ofd_id,
                    file_id,
                    uid,
                    gid,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn utimens(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        path: String,
        atime: i64,
        mtime: i64,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .utimens(context, cred, path, atime, mtime)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::Utimens {
                    cred,
                    path,
                    atime,
                    mtime,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn link(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        existing: String,
        new_path: String,
        source_authority: u32,
        destination_authority: u32,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .link(context, cred, existing, new_path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::Link {
                    cred,
                    existing,
                    new_path,
                    source_authority,
                    destination_authority,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn symlink(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        target: String,
        path: String,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .symlink(context, cred, target, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::Symlink { cred, target, path }).await? {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn lock_acquire(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lock_acquire(context, cred, owner, path, kind, scope, nonblock)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LockAcquire {
                    cred,
                    owner,
                    path,
                    kind,
                    scope,
                    nonblock,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lock_probe(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
    ) -> Result<RPCResult<Option<(LockKind, LockScope, u64)>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lock_probe(context, cred, owner, path, kind, scope)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LockProbe {
                    cred,
                    owner,
                    path,
                    kind,
                    scope,
                })
                .await?
            {
                FsResponse::LockProbeResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn lock_acquire_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lock_acquire_by_inode(context, cred, owner, ofd_id, file_id, kind, scope, nonblock)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LockAcquireByInode {
                    cred,
                    owner,
                    ofd_id,
                    file_id,
                    kind,
                    scope,
                    nonblock,
                })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn lock_probe_by_inode(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
    ) -> Result<RPCResult<Option<(LockKind, LockScope, u64)>>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lock_probe_by_inode(context, cred, owner, ofd_id, file_id, kind, scope)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LockProbeByInode {
                    cred,
                    owner,
                    ofd_id,
                    file_id,
                    kind,
                    scope,
                })
                .await?
            {
                FsResponse::LockProbeResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }
    legacy_only_call!(ensure_file_layout(path: String) -> RPCResult<()>);
    legacy_only_call!(link_file_layout(existing: String, new_path: String) -> RPCResult<()>);
    legacy_only_call!(rename_file_layout(from: String, to: String, flags: u32) -> RPCResult<()>);
    legacy_only_call!(truncate_file_layout(path: String, new_size: usize) -> RPCResult<()>);
    legacy_only_call!(remove_file_block(cred: Cred, path: String) -> RPCResult<()>);
    legacy_only_call!(read_file_block(path: String, offset: usize, length: usize) -> RPCResult<(usize, Vec<FabricBlockHandle>)>);
    legacy_only_call!(write_file_block(cred: Cred, path: String, offset: usize, length: usize) -> RPCResult<Vec<FabricBlockHandle>>);
    legacy_only_call!(read_fabric_block(handle: FabricBlockHandle, offset: usize, length: usize) -> Blob);
    legacy_only_call!(write_fabric_block(handle: FabricBlockHandle, offset: usize, data: Blob) -> usize);
    legacy_only_call!(reserve_staged_write(session_id: u64, length: u32) -> RPCResult<CxlBufferRef>);
    legacy_only_call!(reserve_staged_write_batch(session_id: u64, lengths: Vec<u32>) -> RPCResult<Vec<CxlBufferRef>>);
    legacy_only_call!(commit_staged_write(session_id: u64, cred: Cred, path: String, offset: usize, reference: CxlBufferRef) -> RPCResult<usize>);
    legacy_only_call!(commit_staged_write_batch(session_id: u64, cred: Cred, requests: Vec<StagedWriteRequest>) -> RPCResult<Vec<RPCResult<usize>>>);
    legacy_only_call!(read_to_staging(session_id: u64, path: String, offset: usize, length: u32) -> RPCResult<Option<CxlBufferRef>>);
    legacy_only_call!(read_to_staging_batch(session_id: u64, requests: Vec<StagedReadRequest>) -> RPCResult<Vec<RPCResult<Option<CxlBufferRef>>>>);
    legacy_only_call!(release_staged_read(session_id: u64, reference: CxlBufferRef) -> RPCResult<()>);
    legacy_only_call!(release_staged_read_batch(session_id: u64, references: Vec<CxlBufferRef>) -> RPCResult<Vec<RPCResult<()>>>);
    legacy_only_call!(quarantine_staged(session_id: u64, reference: CxlBufferRef) -> RPCResult<()>);
    legacy_only_call!(quarantine_staged_batch(session_id: u64, references: Vec<CxlBufferRef>) -> RPCResult<Vec<RPCResult<()>>>);
    legacy_only_call!(abort_staged_session(session_id: u64) -> RPCResult<()>);
    pub async fn lifecycle_reserve(
        &self,
        context: tarpc::context::Context,
        request: LifecycleReserveRequest,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_reserve(context, request)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleReserve { request }).await? {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_prepare(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_prepare(context, lease, failpoint)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecyclePrepare { lease, failpoint })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }
    legacy_only_call!(lifecycle_store_blob(lease: LifecycleLease, dirty_offset: u32, data: Blob, failpoint: Option<LifecycleFailpointSpec>) -> RPCResult<LifecycleOperationResult>);
    legacy_only_call!(lifecycle_write_blob_atomic(request: LifecycleReserveRequest, dirty_offset: u32, data: Blob) -> RPCResult<LifecycleOperationResult>);
    pub async fn lifecycle_direct_grant(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
    ) -> Result<RPCResult<LifecycleDirectGrant>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_direct_grant(context, lease)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleDirectGrant { lease }).await? {
                FsResponse::DirectGrantResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_store_direct(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_store_direct(
                    context,
                    lease,
                    dirty_offset,
                    dirty_length,
                    checksum,
                    failpoint,
                )
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleStoreDirect {
                    lease,
                    dirty_offset,
                    dirty_length,
                    checksum,
                    failpoint,
                })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_finish_direct_write(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_finish_direct_write(context, lease, dirty_offset, dirty_length, checksum)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleFinishDirectWrite {
                    lease,
                    dirty_offset,
                    dirty_length,
                    checksum,
                })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_persist(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_persist(context, lease, failpoint)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecyclePersist { lease, failpoint })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_commit(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_commit(context, lease, checksum, failpoint)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleCommit {
                    lease,
                    checksum,
                    failpoint,
                })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_publish(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_publish(context, lease, failpoint)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecyclePublish { lease, failpoint })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }
    pub async fn lifecycle_commit_direct_write_arena_slot(
        &self,
        context: tarpc::context::Context,
        arena_lease: LifecycleLease,
        request: LifecycleReserveRequest,
    ) -> Result<RPCResult<LifecycleOperationResult>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_commit_direct_write_arena_slot(context, arena_lease, request)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleCommitDirectWriteArenaSlot {
                    arena_lease,
                    request,
                })
                .await?
            {
                FsResponse::OperationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_validate_read(
        &self,
        context: tarpc::context::Context,
        lease: LifecycleReadLease,
    ) -> Result<RPCResult<LifecycleReadValidation>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_validate_read(context, lease)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleValidateRead { lease }).await? {
                FsResponse::ReadValidationResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }
}

impl fmt::Display for ServingCallError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "serving call failed: {:?}", self)
    }
}

impl std::error::Error for ServingCallError {}

impl fmt::Display for CxlServingClientError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "CXL serving call failed: {:?}", self)
    }
}

impl std::error::Error for CxlServingClientError {}

impl From<CodecError> for CxlServingClientError {
    fn from(error: CodecError) -> Self {
        Self::Codec(error)
    }
}

impl From<RecoveryControlCodecError> for CxlServingClientError {
    fn from(error: RecoveryControlCodecError) -> Self {
        Self::RecoveryCodec(error)
    }
}

impl From<ServingTransportError> for CxlServingClientError {
    fn from(error: ServingTransportError) -> Self {
        Self::Transport(error)
    }
}

/// One logical SPSC lane. Calls are serialized until the process-wide progress
/// worker owns submission and completion demultiplexing.
#[derive(Debug)]
pub struct CxlServingClient {
    lane: ClientLane,
    lane_role: ServingLaneRole,
    call_gate: tokio::sync::Mutex<()>,
    next_request_id: AtomicU64,
    sqe_submitted: AtomicU64,
    cqe_consumed: AtomicU64,
    opcode_submitted: [AtomicU64; 256],
    unsupported_serving_calls: AtomicU64,
    bootstrap_tcp_connections: u64,
    bootstrap_tcp_exchanges: u64,
    bootstrap_tcp_bytes: u64,
    call_gate_wait_ns: AtomicU64,
    syscall_prepare_ns: AtomicU64,
    sq_credit_wait_ns: AtomicU64,
    sq_publish_ns: AtomicU64,
    cq_wait_ns: AtomicU64,
}

impl CxlServingClient {
    pub fn from_lane(lane: ClientLane) -> Self {
        Self::from_lane_with_bootstrap(lane, ServingLaneRole::CLIENT_FS, 0, 0, 0)
    }

    fn from_lane_with_bootstrap(
        lane: ClientLane,
        lane_role: ServingLaneRole,
        bootstrap_tcp_connections: u64,
        bootstrap_tcp_exchanges: u64,
        bootstrap_tcp_bytes: u64,
    ) -> Self {
        Self {
            lane,
            lane_role,
            call_gate: tokio::sync::Mutex::new(()),
            next_request_id: AtomicU64::new(FIRST_REQUEST_ID),
            sqe_submitted: AtomicU64::new(0),
            cqe_consumed: AtomicU64::new(0),
            opcode_submitted: std::array::from_fn(|_| AtomicU64::new(0)),
            unsupported_serving_calls: AtomicU64::new(0),
            bootstrap_tcp_connections,
            bootstrap_tcp_exchanges,
            bootstrap_tcp_bytes,
            call_gate_wait_ns: AtomicU64::new(0),
            syscall_prepare_ns: AtomicU64::new(0),
            sq_credit_wait_ns: AtomicU64::new(0),
            sq_publish_ns: AtomicU64::new(0),
            cq_wait_ns: AtomicU64::new(0),
        }
    }

    pub async fn bootstrap(
        address: &str,
        device: &str,
        request: ServingBootstrapRequest,
        required_alignment: u64,
    ) -> Result<(Self, FabricSession), CxlServingClientError> {
        let frame =
            encode_bootstrap_request(&request).map_err(|_| CxlServingClientError::Bootstrap)?;
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .set_nodelay(true)
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .write_u32_le(frame.len() as u32)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .write_all(&frame)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .flush()
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let response_length = stream
            .read_u32_le()
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)? as usize;
        if response_length == 0 || response_length > MAX_BOOTSTRAP_BYTES {
            return Err(CxlServingClientError::Bootstrap);
        }
        let mut response_frame = vec![0; response_length];
        stream
            .read_exact(&mut response_frame)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let response = decode_bootstrap_response(&response_frame)
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        if !response.accepted {
            return Err(CxlServingClientError::BootstrapRejected(response.errno));
        }
        let layout = response.layout.ok_or(CxlServingClientError::Bootstrap)?;
        let session = response.session.ok_or(CxlServingClientError::Bootstrap)?;
        if response.lane_id != request.endpoint_id
            || response.lane_role != request.lane_role
            || response.format_generation != request.format_generation
            || layout.layout_digest() != request.layout_digest
            || session.selected_region != Some(request.region_id)
        {
            return Err(CxlServingClientError::Bootstrap);
        }
        // Bootstrap is the only network exchange. Close it before opening the
        // SPSC lane so every subsequent serving operation is CXL-only.
        stream
            .shutdown()
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        drop(stream);
        let mapping = Arc::new(
            FabricRegionMapping::open_aligned(
                device,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
                required_alignment,
            )
            .map_err(|_| CxlServingClientError::Bootstrap)?,
        );
        let lane = ClientLane::open(
            mapping,
            layout,
            response.lane_id,
            request.lane_role,
            response.format_generation,
            request.layout_digest,
            response.session_generation,
            response.lane_generation,
        )?;
        let bootstrap_tcp_bytes = 8u64
            .saturating_add(frame.len() as u64)
            .saturating_add(response_frame.len() as u64);
        Ok((
            Self::from_lane_with_bootstrap(lane, request.lane_role, 1, 1, bootstrap_tcp_bytes),
            session,
        ))
    }

    pub async fn call(&self, op: FsOp) -> Result<FsResponse, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        let opcode = op.opcode();
        let body = encode_op(&op)?;
        let response = self.call_encoded(opcode, body).await?;
        Ok(decode_response(&response)?)
    }

    pub async fn call_recovery(
        &self,
        operation: RecoveryControlOp,
    ) -> Result<RecoveryControlResponse, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::RECOVERY_CONTROL {
            return Err(CxlServingClientError::LaneRole);
        }
        let opcode = operation.opcode();
        let body = encode_recovery_control(&operation)?;
        let response = self.call_encoded(opcode, body).await?;
        Ok(decode_recovery_response(&response)?)
    }

    async fn call_encoded(
        &self,
        opcode: u16,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, CxlServingClientError> {
        let gate_started = Instant::now();
        let _call = self.call_gate.lock().await;
        self.call_gate_wait_ns
            .fetch_add(elapsed_ns(gate_started), Ordering::Relaxed);
        let prepare_started = Instant::now();
        let opcode_counter = self
            .opcode_submitted
            .get(usize::from(opcode))
            .ok_or(CxlServingClientError::UnsupportedOpcode)?;
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        if request_id == 0 || request_id >= OP_ID_NAMESPACE {
            return Err(CxlServingClientError::RequestIdentityExhausted);
        }
        let op_id = OP_ID_NAMESPACE | request_id;
        let sqe = ServingSqe {
            opcode,
            flags: 0,
            format_generation: self.lane.format_generation(),
            session_generation: self.lane.session_generation(),
            lane_generation: self.lane.lane_generation(),
            request_id,
            op_id,
            body_len: body.len() as u32,
            response_capacity: RESPONSE_CELL_BYTES as u32,
        };
        self.syscall_prepare_ns
            .fetch_add(elapsed_ns(prepare_started), Ordering::Relaxed);
        let publish_started = Instant::now();
        let sequence = self.lane.submit(sqe, &body)?;
        self.sq_publish_ns
            .fetch_add(elapsed_ns(publish_started), Ordering::Relaxed);
        self.sqe_submitted.fetch_add(1, Ordering::Relaxed);
        opcode_counter.fetch_add(1, Ordering::Relaxed);

        // A scheduling yield is not a timeout. The SQ slot and lane remain
        // owned until a matching CQE arrives or generation validation fails.
        let cq_wait_started = Instant::now();
        let mut empty_polls = 0u32;
        let completion = loop {
            if let Some(completion) = self.lane.poll_completion()? {
                break completion;
            }
            empty_polls = empty_polls.saturating_add(1);
            if empty_polls < 64 {
                std::hint::spin_loop();
            } else {
                tokio::time::sleep(Duration::from_micros(10)).await;
            }
        };
        self.cq_wait_ns
            .fetch_add(elapsed_ns(cq_wait_started), Ordering::Relaxed);
        if completion.absolute_sequence != sequence {
            return Err(CxlServingClientError::CompletionSequence);
        }
        self.cqe_consumed.fetch_add(1, Ordering::Relaxed);
        match completion.cqe.disposition {
            CompletionDisposition::Completed => Ok(completion.response),
            CompletionDisposition::Rejected => {
                Err(CxlServingClientError::Rejected(completion.cqe.errno))
            }
            CompletionDisposition::NotDurableUnknown => {
                Err(CxlServingClientError::NotDurableUnknown)
            }
            CompletionDisposition::LaneRetired => Err(CxlServingClientError::LaneRetired),
        }
    }

    pub fn counters(&self) -> CxlServingCounters {
        CxlServingCounters {
            sqe_submitted: self.sqe_submitted.load(Ordering::Relaxed),
            cqe_consumed: self.cqe_consumed.load(Ordering::Relaxed),
        }
    }

    fn record_unsupported_call(&self) {
        self.unsupported_serving_calls
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn evidence(&self, authority_id: u32) -> Result<CxlServingEvidence, ServingTransportError> {
        let dispatches_by_opcode = self
            .opcode_submitted
            .iter()
            .enumerate()
            .filter_map(|(opcode, count)| {
                let count = count.load(Ordering::Relaxed);
                (count != 0).then_some((opcode as u16, count))
            })
            .collect();
        Ok(CxlServingEvidence {
            authority_id,
            lane_id: self.lane.lane_id(),
            lane_role: self.lane_role.as_str(),
            format_generation: self.lane.format_generation(),
            session_generation: self.lane.session_generation(),
            lane_generation: self.lane.lane_generation(),
            bootstrap_tcp_connections: self.bootstrap_tcp_connections,
            bootstrap_tcp_exchanges: self.bootstrap_tcp_exchanges,
            bootstrap_tcp_bytes: self.bootstrap_tcp_bytes,
            sqe_submitted: self.sqe_submitted.load(Ordering::Relaxed),
            cqe_consumed: self.cqe_consumed.load(Ordering::Relaxed),
            shared_sequences: self.lane.sequence_snapshot()?,
            authority_timing: self.lane.authority_timing_snapshot()?,
            client_timing: CxlClientTimingSnapshot {
                calls: self.sqe_submitted.load(Ordering::Relaxed),
                call_gate_wait_ns: self.call_gate_wait_ns.load(Ordering::Relaxed),
                syscall_prepare_ns: self.syscall_prepare_ns.load(Ordering::Relaxed),
                sq_credit_wait_ns: self.sq_credit_wait_ns.load(Ordering::Relaxed),
                sq_publish_ns: self.sq_publish_ns.load(Ordering::Relaxed),
                cq_wait_ns: self.cq_wait_ns.load(Ordering::Relaxed),
            },
            dispatches_by_opcode,
            unsupported_serving_calls_after_cxl_ready: self
                .unsupported_serving_calls
                .load(Ordering::Relaxed),
            // The CXL variant owns no tarpc client or fallback transport.
            // Blob payloads are encoded in the fixed CQ response cell or use
            // direct CXL mappings; after bootstrap there is no socket object.
            filesystem_tcp_requests_after_cxl_ready: 0,
            legacy_tarpc_calls_after_cxl_ready: 0,
            blob_tcp_bytes_after_cxl_ready: 0,
            transport_fallbacks_after_cxl_ready: 0,
        })
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
