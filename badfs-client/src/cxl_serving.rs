use std::collections::{BTreeMap, HashMap};
use std::convert::TryFrom;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use badfs_common::fabric::{CxlBufferRef, FabricBlockHandle, FabricCapabilities, FabricSession};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::fs_ops::{
    decode_response, encode_op, fixed_request_commit_prefix_len, opcode, CodecError, FsOp,
    FsResponse, FIXED_READ_CONTROL_MAX_ITEMS,
};
use badfs_common::serving_transport::abi::{CompletionDisposition, ServingSqe};
use badfs_common::serving_transport::bootstrap::{
    decode_bootstrap_response, encode_bootstrap_request, ServingBootstrapRequest, ServingLaneRole,
    MAX_BOOTSTRAP_BYTES,
};
use badfs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataReader, DirectMetadataHint, DirectMetadataReadOutcome,
};
use badfs_common::serving_transport::lane::{
    ClientLane, LaneAuthorityTimingSnapshot, LaneLocalAccessSnapshot, LaneSequenceSnapshot,
    ServingTransportError,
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
    BadfsServiceClient, Blob, LifecycleCloseResult, LifecycleMetadataView, LifecycleOpenView,
    LifecycleReadSnapshotClose, RPCResult, StagedReadRequest, StagedWriteRequest, StatFs,
};

const FIRST_REQUEST_ID: u64 = 1;
const OP_ID_NAMESPACE: u64 = 1 << 63;
const CQ_SPIN_POLLS: u32 = 64;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CqWaitMode {
    TimerSleep,
    CooperativeYield,
}

impl CqWaitMode {
    fn from_env() -> Result<Self, CxlServingClientError> {
        match std::env::var("BADFS_SERVING_CQ_WAIT_MODE") {
            Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
                "timer_sleep" | "sleep" => Ok(Self::TimerSleep),
                "cooperative_yield" | "yield" => Ok(Self::CooperativeYield),
                _ => Err(CxlServingClientError::Configuration),
            },
            Err(std::env::VarError::NotPresent) => Ok(Self::TimerSleep),
            Err(std::env::VarError::NotUnicode(_)) => Err(CxlServingClientError::Configuration),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TimerSleep => "timer_sleep",
            Self::CooperativeYield => "cooperative_yield",
        }
    }
}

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
    pub cursor_mode: &'static str,
    pub cq_wait_mode: &'static str,
    pub open_mode: &'static str,
    pub fused_open_attempts: u64,
    pub fused_open_pins: u64,
    pub fused_open_fallbacks: u64,
    pub fused_close_attempts: u64,
    pub fused_close_snapshot_releases: u64,
    pub direct_metadata_capability: bool,
    pub direct_metadata_attempts: u64,
    pub direct_metadata_hits: u64,
    pub direct_metadata_not_found_hits: u64,
    pub direct_metadata_no_hint: u64,
    pub direct_metadata_stale: u64,
    pub direct_metadata_cold_attempts: u64,
    pub direct_metadata_cold_hits: u64,
    pub direct_metadata_cold_not_found_hits: u64,
    pub direct_metadata_cold_fallbacks: u64,
    pub direct_metadata_fallback_commands: u64,
    pub direct_metadata_commands_elided: u64,
    pub direct_metadata_read_ns: u64,
    pub direct_metadata_gate_loads: u64,
    pub direct_metadata_root_loads: u64,
    pub direct_metadata_dentry_cell_loads: u64,
    pub direct_metadata_inode_record_loads: u64,
    pub client_lane_access: LaneLocalAccessSnapshot,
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
    pub cq_empty_polls: u64,
    pub cq_spin_polls: u64,
    pub cq_cooperative_yields: u64,
    pub cq_timer_sleeps: u64,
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
    Configuration,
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
            Self::Cxl(client) => match client
                .call(FsOp::CreateMetadata {
                    cred,
                    path: path.clone(),
                    metadata,
                })
                .await
                .map_err(|_| ServingCallError::Cxl)?
            {
                FsResponse::MetadataResult(result) => Ok(result),
                FsResponse::MetadataResultWithHint(response) => {
                    if response.result.is_ok() {
                        client.install_direct_metadata_hint(&path, response.direct_metadata_hint);
                    }
                    Ok(response.result)
                }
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
            Self::Cxl(client) => client
                .read_metadata(path)
                .await
                .map_err(|_| ServingCallError::Cxl),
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
            Self::Cxl(client) => match client
                .call(FsOp::ReadLifecycleMetadata {
                    path: path.clone(),
                    acquire_read_snapshot,
                })
                .await
                .map_err(|_| ServingCallError::Cxl)?
            {
                FsResponse::LifecycleMetadataResult(result) => Ok(result),
                FsResponse::LifecycleMetadataResultWithHint(response) => {
                    if matches!(&response.result, Ok(Some(_))) {
                        client.install_direct_metadata_hint(&path, response.direct_metadata_hint);
                    }
                    Ok(response.result)
                }
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub fn fused_open_enabled(&self) -> bool {
        matches!(self, Self::Cxl(_))
    }

    pub async fn open_lifecycle_path(
        &self,
        _context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        acquire_read_snapshot: bool,
    ) -> Result<RPCResult<Option<LifecycleOpenView>>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        client.fused_open_attempts.fetch_add(1, Ordering::Relaxed);
        let response = match client
            .call(FsOp::OpenLifecyclePath {
                cred,
                owner,
                ofd_id,
                path: path.clone(),
                acquire_read_snapshot,
            })
            .await
            .map_err(|_| ServingCallError::Cxl)?
        {
            FsResponse::LifecycleOpenResult(result) => result,
            FsResponse::LifecycleOpenResultWithHint(response) => {
                if matches!(&response.result, Ok(Some(_))) {
                    client.install_direct_metadata_hint(&path, response.direct_metadata_hint);
                }
                response.result
            }
            _ => return Err(ServingCallError::UnexpectedResponse),
        };
        match &response {
            Ok(Some(view)) if view.open_pinned => {
                client.fused_open_pins.fetch_add(1, Ordering::Relaxed);
            }
            Ok(_) => {
                client.fused_open_fallbacks.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {}
        }
        Ok(response)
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

    pub async fn close_lifecycle_path(
        &self,
        _context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
        read_snapshot: Option<LifecycleReadSnapshotClose>,
    ) -> Result<RPCResult<LifecycleCloseResult>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        client.fused_close_attempts.fetch_add(1, Ordering::Relaxed);
        let response = match client
            .call(FsOp::CloseLifecyclePath {
                cred,
                owner,
                ofd_id,
                path,
                file_id,
                read_snapshot,
            })
            .await
            .map_err(|_| ServingCallError::Cxl)?
        {
            FsResponse::LifecycleCloseResult(result) => result,
            _ => return Err(ServingCallError::UnexpectedResponse),
        };
        if matches!(
            &response,
            Ok(LifecycleCloseResult {
                read_snapshot_release: Some(_)
            })
        ) {
            client
                .fused_close_snapshot_releases
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(response)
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
    direct_metadata_reader: Option<CxlDirectMetadataReader>,
    direct_metadata_hints: Mutex<HashMap<String, DirectMetadataHint>>,
    direct_metadata_hint_capacity: usize,
    lane_role: ServingLaneRole,
    cq_wait_mode: CqWaitMode,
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
    cq_empty_polls: AtomicU64,
    cq_spin_polls: AtomicU64,
    cq_cooperative_yields: AtomicU64,
    cq_timer_sleeps: AtomicU64,
    fused_open_attempts: AtomicU64,
    fused_open_pins: AtomicU64,
    fused_open_fallbacks: AtomicU64,
    fused_close_attempts: AtomicU64,
    fused_close_snapshot_releases: AtomicU64,
    direct_metadata_attempts: AtomicU64,
    direct_metadata_hits: AtomicU64,
    direct_metadata_not_found_hits: AtomicU64,
    direct_metadata_no_hint: AtomicU64,
    direct_metadata_stale: AtomicU64,
    direct_metadata_cold_attempts: AtomicU64,
    direct_metadata_cold_hits: AtomicU64,
    direct_metadata_cold_not_found_hits: AtomicU64,
    direct_metadata_cold_fallbacks: AtomicU64,
    direct_metadata_fallback_commands: AtomicU64,
    direct_metadata_commands_elided: AtomicU64,
    direct_metadata_read_ns: AtomicU64,
}

impl CxlServingClient {
    pub fn from_lane(lane: ClientLane) -> Self {
        Self::from_lane_with_bootstrap(
            lane,
            ServingLaneRole::CLIENT_FS,
            CqWaitMode::TimerSleep,
            0,
            0,
            0,
            None,
            0,
        )
    }

    /// Contract-test constructor for a pre-mapped direct metadata reader.
    /// Production clients obtain the same pair only from bootstrap capability
    /// negotiation; keeping this constructor explicit prevents tests from
    /// silently bypassing the feature gate.
    #[doc(hidden)]
    pub fn from_lane_with_direct_metadata_for_test(
        lane: ClientLane,
        reader: CxlDirectMetadataReader,
        hint_capacity: usize,
    ) -> Self {
        Self::from_lane_with_bootstrap(
            lane,
            ServingLaneRole::CLIENT_FS,
            CqWaitMode::TimerSleep,
            0,
            0,
            0,
            Some(reader),
            hint_capacity,
        )
    }

    fn from_lane_with_bootstrap(
        lane: ClientLane,
        lane_role: ServingLaneRole,
        cq_wait_mode: CqWaitMode,
        bootstrap_tcp_connections: u64,
        bootstrap_tcp_exchanges: u64,
        bootstrap_tcp_bytes: u64,
        direct_metadata_reader: Option<CxlDirectMetadataReader>,
        direct_metadata_hint_capacity: usize,
    ) -> Self {
        Self {
            lane,
            direct_metadata_reader,
            direct_metadata_hints: Mutex::new(HashMap::new()),
            direct_metadata_hint_capacity,
            lane_role,
            cq_wait_mode,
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
            cq_empty_polls: AtomicU64::new(0),
            cq_spin_polls: AtomicU64::new(0),
            cq_cooperative_yields: AtomicU64::new(0),
            cq_timer_sleeps: AtomicU64::new(0),
            fused_open_attempts: AtomicU64::new(0),
            fused_open_pins: AtomicU64::new(0),
            fused_open_fallbacks: AtomicU64::new(0),
            fused_close_attempts: AtomicU64::new(0),
            fused_close_snapshot_releases: AtomicU64::new(0),
            direct_metadata_attempts: AtomicU64::new(0),
            direct_metadata_hits: AtomicU64::new(0),
            direct_metadata_not_found_hits: AtomicU64::new(0),
            direct_metadata_no_hint: AtomicU64::new(0),
            direct_metadata_stale: AtomicU64::new(0),
            direct_metadata_cold_attempts: AtomicU64::new(0),
            direct_metadata_cold_hits: AtomicU64::new(0),
            direct_metadata_cold_not_found_hits: AtomicU64::new(0),
            direct_metadata_cold_fallbacks: AtomicU64::new(0),
            direct_metadata_fallback_commands: AtomicU64::new(0),
            direct_metadata_commands_elided: AtomicU64::new(0),
            direct_metadata_read_ns: AtomicU64::new(0),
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
        let response_format_generation = response.format_generation;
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
        let direct_metadata_reader = session
            .capabilities
            .contains(FabricCapabilities::DIRECT_METADATA_READ)
            .then(|| {
                CxlDirectMetadataReader::open(
                    Arc::clone(&mapping),
                    layout,
                    request.requested_authority,
                    response_format_generation,
                )
            })
            .transpose()
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let direct_metadata_hint_capacity = direct_metadata_reader
            .as_ref()
            .map(|_| {
                usize::try_from(
                    layout.metadata_dentry_length
                        / badfs_common::serving_transport::direct_metadata::DIRECT_METADATA_DENTRY_BYTES,
                )
                .unwrap_or(usize::MAX)
            })
            .unwrap_or(0);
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
        let cq_wait_mode = CqWaitMode::from_env()?;
        Ok((
            Self::from_lane_with_bootstrap(
                lane,
                request.lane_role,
                cq_wait_mode,
                1,
                1,
                bootstrap_tcp_bytes,
                direct_metadata_reader,
                direct_metadata_hint_capacity,
            ),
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

    /// Transparent stat/read-metadata fast path. The same per-lane call gate
    /// serializes admission with SQ/CQ operations; a validated direct hit does
    /// not allocate a request id and does not publish an SQE.
    pub async fn read_metadata(
        &self,
        path: String,
    ) -> Result<Option<Metadata>, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        let gate_started = Instant::now();
        let call = self.call_gate.lock().await;
        self.call_gate_wait_ns
            .fetch_add(elapsed_ns(gate_started), Ordering::Relaxed);

        if let Some(reader) = &self.direct_metadata_reader {
            self.direct_metadata_attempts
                .fetch_add(1, Ordering::Relaxed);
            let direct_started = Instant::now();
            let hint = self.cached_direct_metadata_hint(&path);
            let hinted_outcome = match hint.as_ref() {
                Some(hint) => reader
                    .read(&self.lane, &path, hint)
                    .unwrap_or(DirectMetadataReadOutcome::Fallback),
                None => {
                    self.direct_metadata_no_hint.fetch_add(1, Ordering::Relaxed);
                    DirectMetadataReadOutcome::Fallback
                }
            };
            let outcome = match hinted_outcome {
                DirectMetadataReadOutcome::Fallback => {
                    if hint.is_some() {
                        self.direct_metadata_stale.fetch_add(1, Ordering::Relaxed);
                    }
                    self.direct_metadata_cold_attempts
                        .fetch_add(1, Ordering::Relaxed);
                    match reader
                        .read_cold(&self.lane, &path)
                        .unwrap_or(DirectMetadataReadOutcome::Fallback)
                    {
                        DirectMetadataReadOutcome::Hit(metadata) => {
                            self.direct_metadata_cold_hits
                                .fetch_add(1, Ordering::Relaxed);
                            DirectMetadataReadOutcome::Hit(metadata)
                        }
                        DirectMetadataReadOutcome::NotFound => {
                            self.direct_metadata_cold_not_found_hits
                                .fetch_add(1, Ordering::Relaxed);
                            DirectMetadataReadOutcome::NotFound
                        }
                        DirectMetadataReadOutcome::Fallback => {
                            self.direct_metadata_cold_fallbacks
                                .fetch_add(1, Ordering::Relaxed);
                            DirectMetadataReadOutcome::Fallback
                        }
                    }
                }
                outcome => outcome,
            };
            self.direct_metadata_read_ns
                .fetch_add(elapsed_ns(direct_started), Ordering::Relaxed);
            match outcome {
                DirectMetadataReadOutcome::Hit(metadata) => {
                    self.direct_metadata_hits.fetch_add(1, Ordering::Relaxed);
                    self.direct_metadata_commands_elided
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(metadata));
                }
                DirectMetadataReadOutcome::NotFound => {
                    self.direct_metadata_not_found_hits
                        .fetch_add(1, Ordering::Relaxed);
                    self.direct_metadata_commands_elided
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(None);
                }
                DirectMetadataReadOutcome::Fallback => {
                    self.direct_metadata_fallback_commands
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let body = encode_op(&FsOp::ReadMetadata { path: path.clone() })?;
        let encoded = self
            .call_encoded_while_locked(opcode::READ_METADATA, body, &call)
            .await?;
        match decode_response(&encoded)? {
            FsResponse::MetadataOption(result) => Ok(result),
            FsResponse::MetadataOptionWithHint(response) => {
                self.install_direct_metadata_hint(&path, response.direct_metadata_hint);
                Ok(response.result)
            }
            _ => Err(CxlServingClientError::UnsupportedOpcode),
        }
    }

    fn cached_direct_metadata_hint(&self, path: &str) -> Option<DirectMetadataHint> {
        if !direct_metadata_cache_key(path) {
            return None;
        }
        self.direct_metadata_hints
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(path)
            .cloned()
    }

    fn install_direct_metadata_hint(&self, path: &str, hint: Option<DirectMetadataHint>) {
        if self.direct_metadata_reader.is_none()
            || self.direct_metadata_hint_capacity == 0
            || !direct_metadata_cache_key(path)
        {
            return;
        }
        let mut hints = self
            .direct_metadata_hints
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match hint {
            Some(hint)
                if hints.contains_key(path) || hints.len() < self.direct_metadata_hint_capacity =>
            {
                hints.insert(path.to_owned(), hint);
            }
            Some(_) => {}
            None => {
                hints.remove(path);
            }
        }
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
        self.call_encoded_while_locked(opcode, body, &_call).await
    }

    async fn call_encoded_while_locked(
        &self,
        opcode: u16,
        body: Vec<u8>,
        _call: &tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<Vec<u8>, CxlServingClientError> {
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
            self.cq_empty_polls.fetch_add(1, Ordering::Relaxed);
            if empty_polls < CQ_SPIN_POLLS {
                self.cq_spin_polls.fetch_add(1, Ordering::Relaxed);
                std::hint::spin_loop();
            } else {
                match self.cq_wait_mode {
                    CqWaitMode::TimerSleep => {
                        self.cq_timer_sleeps.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_micros(10)).await;
                    }
                    CqWaitMode::CooperativeYield => {
                        self.cq_cooperative_yields.fetch_add(1, Ordering::Relaxed);
                        tokio::task::yield_now().await;
                    }
                }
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
        let direct_read_audit = self
            .direct_metadata_reader
            .as_ref()
            .map(CxlDirectMetadataReader::audit)
            .unwrap_or_default();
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
                cq_empty_polls: self.cq_empty_polls.load(Ordering::Relaxed),
                cq_spin_polls: self.cq_spin_polls.load(Ordering::Relaxed),
                cq_cooperative_yields: self.cq_cooperative_yields.load(Ordering::Relaxed),
                cq_timer_sleeps: self.cq_timer_sleeps.load(Ordering::Relaxed),
            },
            cursor_mode: self.lane.cursor_mode().as_str(),
            cq_wait_mode: self.cq_wait_mode.as_str(),
            // The A/B selector was removed after the fused path passed its
            // fixed-work gate. Keep the evidence field as a fixed contract so
            // old result readers fail closed if a split path reappears.
            open_mode: "fused_pin",
            fused_open_attempts: self.fused_open_attempts.load(Ordering::Relaxed),
            fused_open_pins: self.fused_open_pins.load(Ordering::Relaxed),
            fused_open_fallbacks: self.fused_open_fallbacks.load(Ordering::Relaxed),
            fused_close_attempts: self.fused_close_attempts.load(Ordering::Relaxed),
            fused_close_snapshot_releases: self
                .fused_close_snapshot_releases
                .load(Ordering::Relaxed),
            direct_metadata_capability: self.direct_metadata_reader.is_some(),
            direct_metadata_attempts: self.direct_metadata_attempts.load(Ordering::Relaxed),
            direct_metadata_hits: self.direct_metadata_hits.load(Ordering::Relaxed),
            direct_metadata_not_found_hits: self
                .direct_metadata_not_found_hits
                .load(Ordering::Relaxed),
            direct_metadata_no_hint: self.direct_metadata_no_hint.load(Ordering::Relaxed),
            direct_metadata_stale: self.direct_metadata_stale.load(Ordering::Relaxed),
            direct_metadata_cold_attempts: self
                .direct_metadata_cold_attempts
                .load(Ordering::Relaxed),
            direct_metadata_cold_hits: self.direct_metadata_cold_hits.load(Ordering::Relaxed),
            direct_metadata_cold_not_found_hits: self
                .direct_metadata_cold_not_found_hits
                .load(Ordering::Relaxed),
            direct_metadata_cold_fallbacks: self
                .direct_metadata_cold_fallbacks
                .load(Ordering::Relaxed),
            direct_metadata_fallback_commands: self
                .direct_metadata_fallback_commands
                .load(Ordering::Relaxed),
            direct_metadata_commands_elided: self
                .direct_metadata_commands_elided
                .load(Ordering::Relaxed),
            direct_metadata_read_ns: self.direct_metadata_read_ns.load(Ordering::Relaxed),
            direct_metadata_gate_loads: direct_read_audit.gate_loads,
            direct_metadata_root_loads: direct_read_audit.root_loads,
            direct_metadata_dentry_cell_loads: direct_read_audit.dentry_cell_loads,
            direct_metadata_inode_record_loads: direct_read_audit.inode_record_loads,
            client_lane_access: self.lane.local_access_snapshot(),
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

fn direct_metadata_cache_key(path: &str) -> bool {
    if !path.starts_with('/') || path == "/" || path.as_bytes().contains(&0) {
        return false;
    }
    let mut count = 0usize;
    for component in path.split('/').filter(|component| !component.is_empty()) {
        if component == "." || component == ".." || component.len() > 255 {
            return false;
        }
        count += 1;
        if count > badfs_common::serving_transport::direct_metadata::DIRECT_METADATA_MAX_COMPONENTS
        {
            return false;
        }
    }
    count != 0
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
