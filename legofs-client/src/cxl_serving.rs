mod namespace_bootstrap;
mod namespace_io;

use std::collections::{BTreeMap, HashMap};
use std::convert::TryFrom;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use legofs_common::fabric::{CxlBufferRef, FabricBlockHandle, FabricCapabilities, FabricSession};
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::file::FileType;
use legofs_common::fs_ops::{
    decode_response, encode_op, fixed_request_commit_prefix_len, opcode, CodecError,
    DirectMutationCapacitySignal, FsOp, FsResponse, FIXED_READ_CONTROL_MAX_ITEMS,
};
use legofs_common::serving_transport::abi::{CompletionDisposition, ServingSqe};
use legofs_common::serving_transport::bootstrap::{
    decode_bootstrap_response, encode_bootstrap_request, ServingBootstrapRequest, ServingLaneRole,
    MAX_BOOTSTRAP_BYTES,
};
use legofs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataReader, DirectFileOpenProofOutcome, DirectMetadataFallbackReason,
    DirectMetadataHint, DirectMetadataReadOutcome, DirectPinnedFileOpenOutcome,
    DirectPinnedFileOpenView, DirectStatMetadata,
};
use legofs_common::serving_transport::direct_mutation::{
    direct_ofd_token, DirectDirectoryLookupOutcome, DirectDirectoryReader,
    DirectDirectorySnapshotEntry, DirectMutationError, DirectMutationLease, DirectMutationWriter,
    DirectWriteDisposition, DirectWriteProofCell,
};
use legofs_common::serving_transport::direct_ofd::DirectOfdPinToken;
use legofs_common::serving_transport::direct_write::{
    DirectWriteRingProducer, DirectWriteRingPublication, DirectWriteRingSnapshot,
};
use legofs_common::serving_transport::internal::{DentryKey, FileId, TxId};
use legofs_common::serving_transport::lane::{
    ClientLane, DirectMetadataReadAdmission, DirectReadEpochToken, LaneAuthorityTimingSnapshot,
    LaneLocalAccessSnapshot, LaneSequenceSnapshot, PersistenceHandoffSnapshot,
    ServingTransportError,
};
use legofs_common::serving_transport::layout::RESPONSE_CELL_BYTES;
use legofs_common::serving_transport::recovery::{
    decode_recovery_response, encode_recovery_control, RecoveryControlCodecError,
    RecoveryControlOp, RecoveryControlResponse,
};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use legofs_common::cred::Cred;
use legofs_common::fabric::FabricPathStats;
use legofs_common::lifecycle::{
    HostPersistReceipt, LifecycleAudit, LifecycleDirectGrant, LifecycleDirectPrepareResult,
    LifecycleDirectWriteBatchItem, LifecycleDirectWriteOutcome, LifecycleDirtySpan,
    LifecycleFailpointSpec, LifecycleFileInfo, LifecycleLease, LifecycleOperationIdGrant,
    LifecycleOperationResult, LifecyclePayloadDisposition, LifecycleReadGrant, LifecycleReadLease,
    LifecycleReadRelease, LifecycleReadResult, LifecycleReadSnapshotGrant,
    LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease, LifecycleReadValidation,
    LifecycleReserveRequest, LogicalRange, PayloadPublicationIdentity,
    LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
};
use legofs_common::locks::{LockKind, LockScope};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::observation::{
    ComponentId, ObservationContext, ObservationKey, ObservationKind, ObservationResult,
    ObserverHandle, RequestEdge, RequestIdentity, RootSyscallFamily, StageId,
};
use legofs_common::rpc::{
    LegofsServiceClient, Blob, LifecycleCloseBatchItem, LifecycleCloseResult, LifecycleMetadataView,
    LifecycleOpenView, LifecycleReadSnapshotClose, RPCResult, StagedReadRequest,
    StagedWriteRequest, StatFs,
};

const FIRST_REQUEST_ID: u64 = 1;
const OP_ID_NAMESPACE: u64 = 1 << 63;
const CQ_SPIN_POLLS: u32 = 64;

fn cq_stall_diagnostic_checkpoint(sleep_calls: u64) -> bool {
    (sleep_calls >= 1024 && sleep_calls.is_power_of_two()) || sleep_calls == 100_000
}
// Direct read validation is optimistic and may retry a bounded number of
// times before failing closed. Capacity rollover is a different, authority-
// driven state machine and deliberately has no retry-count-to-EIO transition.
const DIRECT_MUTATION_READ_RETRY_LIMIT: u32 = 64;
const DIRECT_MUTATION_ROLLOVER_YIELDS: u64 = 8;
const DIRECT_MUTATION_ROLLOVER_MAX_BACKOFF_US: u64 = 1_000;
static DIRECT_MUTATION_APPLY_PROGRESS_SAMPLES: AtomicU64 = AtomicU64::new(0);

fn sample_direct_mutation_apply_progress() -> bool {
    DIRECT_MUTATION_APPLY_PROGRESS_SAMPLES
        .fetch_add(1, Ordering::Relaxed)
        .saturating_add(1)
        .is_power_of_two()
}

tokio::task_local! {
    static CURRENT_OBSERVATION_CONTEXT: ObservationContext;
}

/// Preserve the syscall root across asynchronous client helpers without
/// adding tracing fields to the serving wire or changing every RPC wrapper.
pub async fn with_observation_context<F>(context: ObservationContext, future: F) -> F::Output
where
    F: Future,
{
    CURRENT_OBSERVATION_CONTEXT.scope(context, future).await
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CqWaitMode {
    TimerSleep,
    CooperativeYield,
}

impl CqWaitMode {
    fn from_env() -> Result<Self, CxlServingClientError> {
        match legofs_common::env_compat::var("LEGOFS_SERVING_CQ_WAIT_MODE") {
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace_read_mapping_pool: Option<legofs_common::fabric_mapping::FabricReadMappingStats>,
    pub namespace_file_reads: namespace_io::NamespaceFileReadStats,
    pub sqe_submitted: u64,
    pub cqe_consumed: u64,
    pub shared_sequences: LaneSequenceSnapshot,
    pub persistence_handoff: PersistenceHandoffSnapshot,
    pub persistence_handoff_requests: u64,
    pub persistence_handoff_grants: u64,
    pub persistence_handoff_releases: u64,
    pub persistence_handoff_wait_ns: u64,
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
    pub batched_close_commands: u64,
    pub batched_close_items: u64,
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
    pub direct_metadata_fallback_reasons: BTreeMap<&'static str, u64>,
    pub direct_metadata_commands_elided: u64,
    /// Metadata reads satisfied by a mutation-overlay lookup that completed
    /// its own gate/root/marker revalidation under one admission. These do
    /// not traverse the immutable base reader and therefore are intentionally
    /// absent from that reader's gate/root audit counters.
    pub direct_metadata_overlay_validated_hits: u64,
    pub direct_metadata_membership_waits: u64,
    pub direct_metadata_membership_wait_ns: u64,
    pub direct_metadata_read_ns: u64,
    pub direct_metadata_gate_loads: u64,
    pub direct_metadata_root_loads: u64,
    pub direct_metadata_dentry_cell_loads: u64,
    pub direct_metadata_inode_record_loads: u64,
    pub direct_metadata_unstable_read_retries: u64,
    pub direct_metadata_unstable_read_recoveries: u64,
    pub direct_metadata_unstable_read_exhaustions: u64,
    pub direct_metadata_unstable_root_unavailable: u64,
    pub direct_metadata_unstable_dentry_decode: u64,
    pub direct_metadata_unstable_inode_decode: u64,
    pub direct_metadata_unstable_snapshot_changed: u64,
    pub direct_mutation_lease_installs: u64,
    pub direct_mutation_lease_replacements: u64,
    pub direct_mutation_generic_close_handoffs: u64,
    pub direct_write_delta_eligibility_checks: u64,
    pub direct_write_delta_eligible_windows: u64,
    pub direct_write_delta_eligible_records: u64,
    pub direct_write_delta_publications: u64,
    pub direct_write_ring_publications: u64,
    /// File clients require a real ring snapshot. Control/internal lanes have
    /// no file-write producer and serialize explicit null, not invented cursors.
    pub direct_write_ring_state: Option<DirectWriteRingSnapshot>,
    pub direct_write_apply_waits: u64,
    pub direct_write_apply_wait_yields: u64,
    pub direct_write_apply_wait_ns: u64,
    pub direct_write_proof_required: u64,
    pub direct_write_proof_not_required: u64,
    pub direct_write_proofs_published: u64,
    pub direct_write_ring_proofs_published: u64,
    pub direct_create_attempts: u64,
    pub direct_create_hits: u64,
    pub direct_create_fallbacks: u64,
    pub direct_create_commands_elided: u64,
    pub direct_create_post_grant_retry_hits: u64,
    pub direct_create_fallback_ineligible: u64,
    pub direct_create_fallback_no_parent_writer: u64,
    pub direct_create_fallback_existing: u64,
    pub direct_create_fallback_inode_exhausted: u64,
    pub direct_create_fallback_record_exhausted: u64,
    pub direct_create_fallback_unproven_namespace: u64,
    pub direct_create_errors: u64,
    pub direct_unlink_attempts: u64,
    pub direct_unlink_commands_elided: u64,
    pub direct_unlink_base_commands_elided: u64,
    pub direct_unlink_peer_applied_commands_elided: u64,
    pub direct_unlink_fallbacks: u64,
    pub direct_unlink_fallback_ineligible: u64,
    pub direct_unlink_fallback_no_parent_writer: u64,
    pub direct_unlink_fallback_unapplied_peer: u64,
    pub direct_unlink_fallback_base_unavailable: u64,
    pub direct_unlink_fallback_overlay_changed: u64,
    pub direct_unlink_fallback_unsupported_target: u64,
    pub direct_unlink_fallback_record_capacity: u64,
    pub direct_unlink_fallback_live_ofd: u64,
    pub direct_unlink_not_found: u64,
    pub direct_unlink_membership_changing: u64,
    pub direct_unlink_lease_revoked: u64,
    pub client_lane_access: LaneLocalAccessSnapshot,
    pub dispatches_by_opcode: BTreeMap<u16, u64>,
    pub cq_wait_ns_by_opcode: BTreeMap<u16, u64>,
    pub unsupported_serving_calls_after_cxl_ready: u64,
    pub filesystem_tcp_requests_after_cxl_ready: u64,
    pub legacy_tarpc_calls_after_cxl_ready: u64,
    pub blob_tcp_bytes_after_cxl_ready: u64,
    pub transport_fallbacks_after_cxl_ready: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectCreateResult {
    pub file: FileId,
    pub metadata: Metadata,
    pub mutation_lane_id: u32,
    pub mutation_lease_generation: u64,
    pub create_record_sequence: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectCreateOutcome {
    Created(DirectCreateResult),
    Existing,
    Fallback,
    /// The cached lease cannot allocate another complete file lifetime.  The
    /// caller must send this exact runtime identity to the authority so only
    /// that lane can be applied, dependency-closed, retired, and regranted.
    LeaseCapacityExhausted(DirectMutationCapacitySignal),
    RecordCapacityExhausted(DirectMutationCapacitySignal),
    /// A parent-scoped reader or mutation barrier currently owns the
    /// membership.  Drop read admission and retry through the CXL command
    /// path instead of spinning while the authority waits for grace.
    MembershipChanging,
    /// The authority retired this cached directory membership.  The caller
    /// must retry through the CXL command path, which may install a fresh
    /// lease; this is not a transport error and must never become EIO.
    LeaseRevoked,
}

async fn direct_mutation_rollover_backoff(retries: u64) {
    if retries <= DIRECT_MUTATION_ROLLOVER_YIELDS {
        tokio::task::yield_now().await;
        return;
    }
    let shift = retries
        .saturating_sub(DIRECT_MUTATION_ROLLOVER_YIELDS + 1)
        .min(10) as u32;
    let delay_us = (1u64 << shift).min(DIRECT_MUTATION_ROLLOVER_MAX_BACKOFF_US);
    tokio::time::sleep(Duration::from_micros(delay_us)).await;
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectUnlinkOutcome {
    Removed,
    NotFound,
    Fallback,
    RecordCapacityExhausted(DirectMutationCapacitySignal),
    MembershipChanging,
    LeaseRevoked,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum DirectCreateOrigin {
    PreCommand,
    PostGrantRetry,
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
    DirectMutation,
    MetadataMembershipChanging {
        parent: FileId,
    },
    DirectMetadataSnapshotChanged,
    ApplyBackpressure {
        lane_id: u32,
        visible: u64,
        applied: u64,
    },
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
    Legacy(LegofsServiceClient),
    Cxl(Arc<CxlServingClient>),
}

pub(crate) enum ServingPersistenceHandoff<'a> {
    Cxl(CxlPersistenceHandoff<'a>),
}

impl ServingPersistenceHandoff<'_> {
    pub(crate) fn release(self) -> Result<(), ServingCallError> {
        match self {
            Self::Cxl(handoff) => handoff.release().map_err(|_| ServingCallError::Cxl),
        }
    }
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
    pub(crate) fn begin_persistence_handoff(
        &self,
    ) -> Result<ServingPersistenceHandoff<'_>, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .begin_persistence_handoff()
                .map(ServingPersistenceHandoff::Cxl)
                .map_err(|error| {
                    eprintln!("LEGOFS_PERSIST_HANDOFF_ERROR error={error:?}");
                    ServingCallError::Cxl
                }),
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
        }
    }

    async fn cxl_call(&self, op: FsOp) -> Result<FsResponse, ServingCallError> {
        match self {
            Self::Cxl(client) => client.call(op).await.map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Err(ServingCallError::UnexpectedResponse),
        }
    }

    pub fn direct_mutation_publication_applied(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<bool, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_mutation_publication_applied(identity)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => match identity {
                PayloadPublicationIdentity::LayoutEpoch(_) => Ok(true),
                PayloadPublicationIdentity::DirectMutation { .. }
                | PayloadPublicationIdentity::DirectWriteRing { .. } => {
                    Err(ServingCallError::UnexpectedResponse)
                }
            },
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
                    if response.direct_mutation_retry || response.direct_mutation_lease.is_some() {
                        return Err(ServingCallError::UnexpectedResponse);
                    }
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
                    if response.direct_mutation_retry || response.direct_mutation_lease.is_some() {
                        return Err(ServingCallError::UnexpectedResponse);
                    }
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

    pub fn cxl_session_generation(&self) -> Option<u64> {
        match self {
            Self::Cxl(client) => Some(client.lane.session_generation()),
            Self::Legacy(_) => None,
        }
    }

    pub async fn direct_open_ro(
        &self,
        path: String,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectPinnedFileOpenOutcome, ServingCallError> {
        match self {
            Self::Legacy(_) => Ok(DirectPinnedFileOpenOutcome::Fallback),
            Self::Cxl(client) => client
                .direct_open_ro(path, owner, ofd_id)
                .await
                .map_err(|_| ServingCallError::Cxl),
        }
    }

    pub fn commit_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<DirectOfdPinToken, ServingCallError> {
        match self {
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
            Self::Cxl(client) => client
                .commit_direct_ofd_pin(token)
                .map_err(|_| ServingCallError::Cxl),
        }
    }

    pub fn abort_direct_ofd_pin(&self, token: DirectOfdPinToken) -> Result<(), ServingCallError> {
        match self {
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
            Self::Cxl(client) => client
                .lane
                .abort_direct_ofd_pin(token)
                .map_err(|_| ServingCallError::Cxl),
        }
    }

    pub fn release_direct_ofd_pin(&self, token: DirectOfdPinToken) -> Result<(), ServingCallError> {
        match self {
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
            Self::Cxl(client) => client
                .release_direct_ofd_pin(token)
                .map_err(|_| ServingCallError::Cxl),
        }
    }

    pub async fn materialize_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<RPCResult<()>, ServingCallError> {
        let Self::Cxl(_) = self else {
            return Err(ServingCallError::Unsupported);
        };
        match self
            .cxl_call(FsOp::MaterializeDirectOfdPin {
                owner: token.record.owner,
                ofd_id: token.record.ofd_id,
                file: token.record.file,
                lane_id: token.lane_id,
                slot_index: token.slot_index,
                slot_generation: token.record.slot_generation,
            })
            .await?
        {
            FsResponse::Unit(result) => Ok(result),
            _ => Err(ServingCallError::UnexpectedResponse),
        }
    }

    pub fn release_direct_read_epoch(
        &self,
        token: DirectReadEpochToken,
    ) -> Result<(), ServingCallError> {
        match self {
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
            Self::Cxl(client) => client
                .lane
                .release_direct_read_epoch(token)
                .map_err(|_| ServingCallError::Cxl),
        }
    }

    pub fn direct_create(
        &self,
        path: &str,
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectCreateOutcome, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_create(path, metadata, owner, ofd_id)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
        }
    }

    pub fn direct_unlink(
        &self,
        path: &str,
        owner: u64,
    ) -> Result<DirectUnlinkOutcome, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_unlink(path, owner)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Err(ServingCallError::Unsupported),
        }
    }

    pub fn has_direct_mutation_ofd(&self, file_id: u64, owner: u64, ofd_id: u64) -> bool {
        match self {
            Self::Cxl(client) => client.has_direct_mutation_ofd(file_id, owner, ofd_id),
            Self::Legacy(_) => false,
        }
    }

    pub fn direct_release_empty_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_release_empty_file(file_id, owner, ofd_id)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Ok(false),
        }
    }

    pub fn direct_first_version_eligible(&self, file_id: u64, owner: u64, ofd_id: u64) -> bool {
        match self {
            Self::Cxl(client) => client.direct_first_version_eligible(file_id, owner, ofd_id),
            Self::Legacy(_) => false,
        }
    }

    pub fn direct_write_delta_ofd(
        &self,
        file_id: u64,
        owner: u64,
        required_records: u64,
    ) -> Option<u64> {
        match self {
            Self::Cxl(client) => client.direct_write_delta_ofd(file_id, owner, required_records),
            Self::Legacy(_) => None,
        }
    }

    pub fn record_direct_write_delta_selection(&self, records: u64) {
        if let Self::Cxl(client) = self {
            client
                .direct_write_delta_eligible_windows
                .fetch_add(1, Ordering::Relaxed);
            client
                .direct_write_delta_eligible_records
                .fetch_add(records, Ordering::Relaxed);
        }
    }

    pub async fn wait_direct_mutation_publication_applied(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<(), ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .wait_direct_mutation_publication_applied(identity)
                .await
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn direct_publish_write_delta(
        &self,
        cred: &Cred,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        new_file_size: u64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<Option<PayloadPublicationIdentity>, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_publish_write_delta(
                    cred,
                    file_id,
                    owner,
                    ofd_id,
                    grant,
                    file_range,
                    dirty_span,
                    new_file_size,
                    zero_initialized,
                    writer_persisted,
                )
                .await
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Ok(None),
        }
    }

    pub fn publish_direct_write_proof(
        &self,
        receipt: HostPersistReceipt,
    ) -> Result<bool, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .publish_direct_write_proof(receipt)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Err(ServingCallError::UnexpectedResponse),
        }
    }

    pub fn direct_write_disposition(
        &self,
        receipt: &HostPersistReceipt,
    ) -> Result<Option<DirectWriteDisposition>, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_write_disposition(receipt)
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_WRITE_DISPOSITION_ERROR file={} completion_sequence={} publication={:?} error={error:?}",
                        receipt.ticket.file_id,
                        receipt.completion_sequence,
                        receipt.ticket.publication_identity,
                    );
                    ServingCallError::Cxl
                }),
            Self::Legacy(_) => Ok(Some(DirectWriteDisposition::WriterProofRequired)),
        }
    }

    pub fn begin_authoritative_write(
        &self,
        file_id: u64,
        owner: u64,
    ) -> Result<(), ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .begin_authoritative_write(file_id, owner)
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn direct_finalize_small_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        final_size: usize,
        mtime: i64,
        ctime: i64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<Option<PayloadPublicationIdentity>, ServingCallError> {
        match self {
            Self::Cxl(client) => client
                .direct_finalize_small_file(
                    file_id,
                    owner,
                    ofd_id,
                    grant,
                    file_range,
                    dirty_span,
                    final_size,
                    mtime,
                    ctime,
                    zero_initialized,
                    writer_persisted,
                )
                .map_err(|_| ServingCallError::Cxl),
            Self::Legacy(_) => Ok(None),
        }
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
        let response = client
            .call_open_lifecycle_path(cred, owner, ofd_id, &path, acquire_read_snapshot)
            .await?;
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

    pub async fn open_or_create_lifecycle_path(
        &self,
        _context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        metadata: Metadata,
        exclusive: bool,
        acquire_read_snapshot: bool,
        exhausted_direct_mutation: Option<DirectMutationCapacitySignal>,
    ) -> Result<RPCResult<Option<LifecycleOpenView>>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        let _direct_mutation_command = client.enter_direct_mutation_command().await;
        client.fused_open_attempts.fetch_add(1, Ordering::Relaxed);
        let mut lease_retry_count = 0u64;
        let mut last_retry_reason = "none";
        let retry_started = Instant::now();
        let mut exhausted_direct_mutation = exhausted_direct_mutation;
        let response = loop {
            let wire = match client
                .call(FsOp::OpenOrCreateLifecyclePath {
                    cred: cred.clone(),
                    owner,
                    ofd_id,
                    path: path.clone(),
                    metadata: metadata.clone(),
                    exclusive,
                    acquire_read_snapshot,
                    exhausted_direct_mutation,
                })
                .await
            {
                Ok(wire) => wire,
                Err(error) => {
                    eprintln!(
                        "LEGOFS_OPEN_OR_CREATE_FAILED stage=cxl-call path={:?} owner={} ofd={} retries={} last_retry={} error={:?}",
                        path, owner, ofd_id, lease_retry_count, last_retry_reason, error,
                    );
                    return Err(ServingCallError::Cxl);
                }
            };
            match wire {
                FsResponse::LifecycleOpenResult(result) => break result,
                FsResponse::LifecycleOpenResultWithHint(response) => {
                    if response.direct_mutation_retry {
                        if !matches!(&response.result, Ok(None)) {
                            eprintln!(
                                "LEGOFS_OPEN_OR_CREATE_FAILED stage=retry-contract path={:?} owner={} ofd={} retries={} last_retry={} lease_present={} result={:?}",
                                path,
                                owner,
                                ofd_id,
                                lease_retry_count,
                                last_retry_reason,
                                response.direct_mutation_lease.is_some(),
                                response.result,
                            );
                            return Err(ServingCallError::UnexpectedResponse);
                        }
                        let Some(encoded_lease) = response.direct_mutation_lease else {
                            // The authority could read the current namespace
                            // but could not safely mutate it while another
                            // direct OFD was live. The CQ is complete: release
                            // the lane and resubmit instead of making the
                            // authority poll an absent dentry inside dispatch.
                            lease_retry_count = lease_retry_count.saturating_add(1);
                            last_retry_reason = if exhausted_direct_mutation.is_some() {
                                "capacity-rollover-pending"
                            } else {
                                "authority-live-ofd"
                            };
                            if lease_retry_count.is_power_of_two() {
                                eprintln!(
                                    "LEGOFS_DIRECT_MUTATION_RETRY path={:?} owner={} ofd={} retries={} reason={} elapsed_ns={}",
                                    path,
                                    owner,
                                    ofd_id,
                                    lease_retry_count,
                                    last_retry_reason,
                                    retry_started.elapsed().as_nanos(),
                                );
                            }
                            direct_mutation_rollover_backoff(lease_retry_count).await;
                            continue;
                        };
                        if let Err(error) =
                            client.install_direct_mutation_lease(&path, Some(encoded_lease))
                        {
                            eprintln!(
                                "LEGOFS_DIRECT_CREATE_FAILED stage=install-lease path={:?} error={}",
                                path, error,
                            );
                            return Err(ServingCallError::Cxl);
                        }
                        exhausted_direct_mutation = None;
                        let direct_create = match client
                            .direct_create_after_grant(&path, &metadata, owner, ofd_id)
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) => {
                                eprintln!(
                                    "LEGOFS_DIRECT_CREATE_FAILED stage=post-grant-create path={:?} error={}",
                                    path,
                                    error,
                                );
                                return Err(ServingCallError::Cxl);
                            }
                        };
                        match direct_create {
                            DirectCreateOutcome::Created(created) => {
                                break Ok(Some(LifecycleOpenView {
                                    view: LifecycleMetadataView {
                                        metadata: created.metadata,
                                        range_length: 0,
                                        read_snapshot: None,
                                    },
                                    open_pinned: true,
                                }));
                            }
                            DirectCreateOutcome::Existing => {
                                if exclusive {
                                    break Err(legofs_common::error::Error::Exists);
                                }

                                // The direct shard lock jointly proved that
                                // another initiator already published this
                                // name.  O_CREAT without O_EXCL must now open
                                // that object; resubmitting create can only
                                // replay the same lease and eventually turn a
                                // valid POSIX race into EIO.  Open remains on
                                // the same CXL SQ/CQ lane and its authority
                                // barrier materializes any still-overlay-only
                                // producer before installing the OFD.
                                match client
                                    .call_open_lifecycle_path(
                                        cred.clone(),
                                        owner,
                                        ofd_id,
                                        &path,
                                        acquire_read_snapshot,
                                    )
                                    .await?
                                {
                                    Ok(None) => {
                                        // The name was unlinked after the
                                        // existence proof.  Resume the
                                        // bounded open-or-create state
                                        // machine; this is the only case that
                                        // may legitimately create it again.
                                        lease_retry_count = lease_retry_count.saturating_add(1);
                                        last_retry_reason = "post-grant-existing-disappeared";
                                        direct_mutation_rollover_backoff(lease_retry_count).await;
                                        continue;
                                    }
                                    opened => break opened,
                                }
                            }
                            DirectCreateOutcome::Fallback => {
                                lease_retry_count = lease_retry_count.saturating_add(1);
                                last_retry_reason = "post-grant-fallback";
                                direct_mutation_rollover_backoff(lease_retry_count).await;
                                continue;
                            }
                            DirectCreateOutcome::LeaseCapacityExhausted(signal)
                            | DirectCreateOutcome::RecordCapacityExhausted(signal) => {
                                exhausted_direct_mutation = Some(signal);
                                lease_retry_count = lease_retry_count.saturating_add(1);
                                last_retry_reason = "post-grant-capacity-exhausted";
                                direct_mutation_rollover_backoff(lease_retry_count).await;
                                continue;
                            }
                            DirectCreateOutcome::MembershipChanging => unreachable!(
                                "post-grant membership transitions are resolved before dispatch retry"
                            ),
                            DirectCreateOutcome::LeaseRevoked => {
                                lease_retry_count = lease_retry_count.saturating_add(1);
                                last_retry_reason = "post-grant-lease-revoked";
                                direct_mutation_rollover_backoff(lease_retry_count).await;
                                continue;
                            }
                        }
                    }
                    if matches!(&response.result, Ok(Some(_))) {
                        client.install_direct_metadata_hint(&path, response.direct_metadata_hint);
                    }
                    if response.direct_mutation_lease.is_some() {
                        eprintln!(
                            "LEGOFS_OPEN_OR_CREATE_FAILED stage=unexpected-lease path={:?} owner={} ofd={} retries={} result={:?}",
                            path, owner, ofd_id, lease_retry_count, response.result,
                        );
                        return Err(ServingCallError::UnexpectedResponse);
                    }
                    break response.result;
                }
                response => {
                    eprintln!(
                        "LEGOFS_OPEN_OR_CREATE_FAILED stage=unexpected-response path={:?} owner={} ofd={} retries={} response={:?}",
                        path, owner, ofd_id, lease_retry_count, response,
                    );
                    return Err(ServingCallError::UnexpectedResponse);
                }
            }
        };
        if lease_retry_count != 0 {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_RETRY_COMPLETE path={:?} owner={} ofd={} retries={} last_retry={} elapsed_ns={} result={:?}",
                path,
                owner,
                ofd_id,
                lease_retry_count,
                last_retry_reason,
                retry_started.elapsed().as_nanos(),
                response,
            );
        }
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
        owner: u64,
        path: String,
    ) -> Result<RPCResult<()>, ServingCallError> {
        self.remove_metadata_with_direct_capacity(context, cred, owner, path, None)
            .await
    }

    pub async fn remove_metadata_with_direct_capacity(
        &self,
        context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        path: String,
        exhausted_direct_mutation: Option<DirectMutationCapacitySignal>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .remove_metadata(context, cred, path)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(client) => {
                let _direct_mutation_command = client.enter_direct_mutation_command().await;
                let response_path = path;
                let mut exhausted_direct_mutation = exhausted_direct_mutation;
                loop {
                    let response = match client
                        .call(FsOp::RemoveMetadata {
                            cred: cred.clone(),
                            path: response_path.clone(),
                            exhausted_direct_mutation,
                        })
                        .await
                    {
                        Ok(response) => response,
                        Err(error) => {
                            eprintln!(
                                "LEGOFS_REMOVE_METADATA_FAILED stage=cxl-call path={:?} error={:?}",
                                response_path, error
                            );
                            return Err(ServingCallError::Cxl);
                        }
                    };
                    return match response {
                        FsResponse::Unit(result) => Ok(result),
                        FsResponse::UnitWithDirectMutationLease(response) => {
                            if response.direct_metadata_hint.is_some()
                                || response.direct_mutation_lease.is_none()
                            {
                                eprintln!(
                                "LEGOFS_REMOVE_METADATA_FAILED stage=response-contract path={:?} retry={} hint={} lease={}",
                                response_path,
                                response.direct_mutation_retry,
                                response.direct_metadata_hint.is_some(),
                                response.direct_mutation_lease.is_some(),
                            );
                                return Err(ServingCallError::UnexpectedResponse);
                            }
                            if response.direct_mutation_retry {
                                // Capacity is fixed for this generation. A capacity
                                // continuation must finish at the authority, never
                                // redirect us to another local publication attempt.
                                if let Some(signal) = exhausted_direct_mutation {
                                    eprintln!(
                                        "LEGOFS_REMOVE_METADATA_FAILED stage=capacity-redirect path={:?} exhausted={:?}",
                                        response_path, signal
                                    );
                                    return Err(ServingCallError::UnexpectedResponse);
                                }
                                if response.result.is_err() {
                                    return Err(ServingCallError::UnexpectedResponse);
                                }
                                if let Err(error) = client.install_direct_mutation_lease(
                                    &response_path,
                                    response.direct_mutation_lease,
                                ) {
                                    eprintln!(
                                    "LEGOFS_REMOVE_METADATA_FAILED stage=install-redirect-lease path={:?} error={:?}",
                                    response_path, error
                                );
                                    return Err(ServingCallError::Cxl);
                                }
                                return match client
                                    .direct_unlink_after_grant(&response_path, owner)
                                    .await
                                    .map_err(|_| ServingCallError::Cxl)?
                                {
                                    DirectUnlinkOutcome::Removed => Ok(Ok(())),
                                    DirectUnlinkOutcome::NotFound => {
                                        Ok(Err(legofs_common::error::Error::NotFound))
                                    }
                                    DirectUnlinkOutcome::RecordCapacityExhausted(signal) => {
                                        exhausted_direct_mutation = Some(signal);
                                        continue;
                                    }
                                    outcome => {
                                        eprintln!(
                                        "LEGOFS_REMOVE_METADATA_FAILED stage=redirect-unlink path={:?} outcome={:?}",
                                        response_path, outcome
                                    );
                                        Err(ServingCallError::Cxl)
                                    }
                                };
                            }
                            if response.result.is_ok() {
                                if let Err(error) = client.install_direct_mutation_lease(
                                    &response_path,
                                    response.direct_mutation_lease,
                                ) {
                                    eprintln!(
                                    "LEGOFS_REMOVE_METADATA_FAILED stage=install-lease path={:?} error={:?}",
                                    response_path, error
                                );
                                    return Err(ServingCallError::Cxl);
                                }
                            }
                            Ok(response.result)
                        }
                        unexpected => {
                            eprintln!(
                            "LEGOFS_REMOVE_METADATA_FAILED stage=response-kind path={:?} response={:?}",
                            response_path, unexpected
                        );
                            Err(ServingCallError::UnexpectedResponse)
                        }
                    };
                }
            }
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
            Self::Cxl(client) => client
                .read_dirents(father_path)
                .await
                .map_err(|_| ServingCallError::Cxl),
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
    ) -> Result<RPCResult<Vec<LifecycleDirectWriteOutcome>>, ServingCallError> {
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
                .map(|result| {
                    result.map(|operations| {
                        operations
                            .into_iter()
                            .map(|operation| {
                                // Operation-only legacy replies supply no proof for
                                // skipping writer persistence. Keep the conservative path.
                                LifecycleDirectWriteOutcome {
                                    operation,
                                    payload: LifecyclePayloadDisposition::Deferred,
                                }
                            })
                            .collect()
                    })
                })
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
                FsResponse::DirectWriteOutcomesResult(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_commit_direct_write_arena_batch_and_close(
        &self,
        _context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: u64,
        new_file_size: Option<usize>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    ) -> Result<RPCResult<Vec<LifecycleDirectWriteOutcome>>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        match self
            .cxl_call(FsOp::LifecycleCommitDirectWriteArenaBatchAndClose {
                cred,
                owner,
                ofd_id,
                path: path.clone(),
                file_id,
                new_file_size: new_file_size.map(|value| value as u64),
                items,
            })
            .await?
        {
            FsResponse::DirectWriteOutcomesResult(result) => {
                if result.as_ref().is_ok_and(|results| {
                    !results.is_empty()
                        && results.iter().all(|result| {
                            result.status
                                == legofs_common::lifecycle::LifecycleOperationStatus::Success
                        })
                }) {
                    client
                        .complete_direct_generic_close_handoff(file_id, owner, ofd_id, &path)
                        .map_err(|_| ServingCallError::Cxl)?;
                }
                Ok(result)
            }
            _ => Err(ServingCallError::UnexpectedResponse),
        }
    }

    pub fn lifecycle_commit_direct_write_arena_batch_and_close_fits(
        &self,
        cred: &Cred,
        owner: u64,
        ofd_id: u64,
        path: &str,
        file_id: u64,
        new_file_size: Option<usize>,
        items: &[LifecycleDirectWriteBatchItem],
    ) -> bool {
        let Self::Cxl(_) = self else {
            return false;
        };
        let Ok(new_file_size) = new_file_size.map(u64::try_from).transpose() else {
            return false;
        };
        encode_op(&FsOp::LifecycleCommitDirectWriteArenaBatchAndClose {
            cred: cred.clone(),
            owner,
            ofd_id,
            path: path.to_owned(),
            file_id,
            new_file_size,
            items: items.to_vec(),
        })
        .is_ok()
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
            Self::Cxl(_) => {
                let mut audit = match self.lifecycle_audit_summary(context).await? {
                    Ok(audit) => audit,
                    Err(error) => return Ok(Err(error)),
                };
                if audit.audit_snapshot_id == 0 {
                    return Err(ServingCallError::UnexpectedResponse);
                }

                let mut cursor = None;
                let mut expected_total = None;
                loop {
                    let page = match self
                        .cxl_call(FsOp::LifecycleAuditExtentStatesPage {
                            audit_snapshot_id: audit.audit_snapshot_id,
                            after_extent_id: cursor,
                            limit: LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
                        })
                        .await?
                    {
                        FsResponse::LifecycleAuditExtentStatesPageResult(Ok(page)) => page,
                        FsResponse::LifecycleAuditExtentStatesPageResult(Err(error)) => {
                            return Ok(Err(error));
                        }
                        _ => return Err(ServingCallError::UnexpectedResponse),
                    };
                    if page.audit_snapshot_id != audit.audit_snapshot_id
                        || page.server_epoch != audit.server_epoch
                        || page.layout_epoch != audit.layout_epoch
                        || page.namespace_epoch != audit.namespace_epoch
                        || page.metadata_lsn != audit.metadata_lsn
                        || page.extent_states.len() > LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS as usize
                        || expected_total
                            .map(|total| total != page.total_extent_states)
                            .unwrap_or(false)
                        || page
                            .extent_states
                            .keys()
                            .next()
                            .zip(cursor)
                            .map(|(first, previous)| *first <= previous)
                            .unwrap_or(false)
                    {
                        return Err(ServingCallError::UnexpectedResponse);
                    }
                    expected_total = Some(page.total_extent_states);
                    let page_len = page.extent_states.len();
                    let page_last = page.extent_states.keys().next_back().copied();
                    for (extent_id, state) in page.extent_states {
                        if audit.extent_states.insert(extent_id, state).is_some() {
                            return Err(ServingCallError::UnexpectedResponse);
                        }
                    }
                    match page.next_after_extent_id {
                        Some(next)
                            if page_len == LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS as usize
                                && page_last == Some(next)
                                && cursor.map(|previous| next > previous).unwrap_or(true) =>
                        {
                            cursor = Some(next);
                        }
                        Some(_) => return Err(ServingCallError::UnexpectedResponse),
                        None if audit.extent_states.len() == expected_total.unwrap_or_default() => {
                            return Ok(Ok(audit));
                        }
                        None => return Err(ServingCallError::UnexpectedResponse),
                    }
                }
            }
        }
    }

    /// Read the completion-fence fields in one authority snapshot. Unlike a
    /// full diagnostic audit, this operation never spans extent-state pages,
    /// so concurrent publishers cannot invalidate it between CXL commands.
    pub async fn lifecycle_audit_summary(
        &self,
        context: tarpc::context::Context,
    ) -> Result<RPCResult<LifecycleAudit>, ServingCallError> {
        match self {
            Self::Legacy(client) => {
                let result = client
                    .lifecycle_audit(context)
                    .await
                    .map_err(|_| ServingCallError::Legacy)?;
                Ok(result.map(|mut audit| {
                    audit.extent_states.clear();
                    audit
                }))
            }
            Self::Cxl(_) => match self.cxl_call(FsOp::LifecycleAuditSummary).await? {
                FsResponse::LifecycleAuditResult(Ok(audit)) if audit.extent_states.is_empty() => {
                    Ok(Ok(audit))
                }
                FsResponse::LifecycleAuditResult(Ok(_)) => {
                    Err(ServingCallError::UnexpectedResponse)
                }
                FsResponse::LifecycleAuditResult(Err(error)) => Ok(Err(error)),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_wait_durable(
        &self,
        context: tarpc::context::Context,
        file_id: Option<u64>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        match self {
            Self::Legacy(client) => client
                .lifecycle_wait_durable(context, file_id)
                .await
                .map_err(|_| ServingCallError::Legacy),
            Self::Cxl(_) => match self
                .cxl_call(FsOp::LifecycleWaitDurable { file_id })
                .await?
            {
                FsResponse::Unit(result) => Ok(result),
                _ => Err(ServingCallError::UnexpectedResponse),
            },
        }
    }

    pub async fn lifecycle_payload_persist_receipts(
        &self,
        _context: tarpc::context::Context,
        receipts: Vec<HostPersistReceipt>,
    ) -> Result<RPCResult<()>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        match client
            .call(FsOp::LifecyclePayloadPersistReceipts { receipts })
            .await
            .map_err(|_| ServingCallError::Cxl)?
        {
            FsResponse::Unit(result) => Ok(result),
            _ => Err(ServingCallError::UnexpectedResponse),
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
            Self::Cxl(client) => match self
                .cxl_call(FsOp::ClosePath {
                    cred,
                    owner,
                    ofd_id,
                    path: path.clone(),
                    file_id,
                })
                .await?
            {
                FsResponse::Unit(result) => {
                    if result.is_ok() {
                        if let Some(file_id) = file_id {
                            client
                                .complete_direct_generic_close_handoff(
                                    file_id, owner, ofd_id, &path,
                                )
                                .map_err(|_| ServingCallError::Cxl)?;
                        }
                    }
                    Ok(result)
                }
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
                path: path.clone(),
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
        if response.is_ok() {
            if let Some(file_id) = file_id {
                client
                    .complete_direct_generic_close_handoff(file_id, owner, ofd_id, &path)
                    .map_err(|_| ServingCallError::Cxl)?;
            }
        }
        Ok(response)
    }

    pub async fn close_lifecycle_paths(
        &self,
        _context: tarpc::context::Context,
        cred: Cred,
        owner: u64,
        items: Vec<LifecycleCloseBatchItem>,
    ) -> Result<RPCResult<Vec<LifecycleCloseResult>>, ServingCallError> {
        let Self::Cxl(client) = self else {
            return Err(ServingCallError::Unsupported);
        };
        let item_count = items.len() as u64;
        let identities = items
            .iter()
            .map(|item| (item.file_id, item.ofd_id))
            .collect::<Vec<_>>();
        client
            .fused_close_attempts
            .fetch_add(item_count, Ordering::Relaxed);
        let response = match client
            .call(FsOp::CloseLifecyclePaths { cred, owner, items })
            .await
            .map_err(|_| ServingCallError::Cxl)?
        {
            FsResponse::LifecycleCloseBatchResult(result) => result,
            _ => return Err(ServingCallError::UnexpectedResponse),
        };
        if response.is_ok() {
            for (file_id, ofd_id) in identities {
                client
                    .complete_direct_generic_close_handoff(file_id, owner, ofd_id, "")
                    .map_err(|_| ServingCallError::Cxl)?;
            }
            client
                .batched_close_commands
                .fetch_add(1, Ordering::Relaxed);
            client
                .batched_close_items
                .fetch_add(item_count, Ordering::Relaxed);
            client
                .fused_close_snapshot_releases
                .fetch_add(item_count, Ordering::Relaxed);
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
                        "legofs: compact owner-release attestation exceeds CXL request cell; \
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

impl From<DirectMutationError> for CxlServingClientError {
    fn from(error: DirectMutationError) -> Self {
        match error {
            DirectMutationError::ApplyBackpressure {
                lane_id,
                visible,
                applied,
            } => Self::ApplyBackpressure {
                lane_id,
                visible,
                applied,
            },
            _ => Self::DirectMutation,
        }
    }
}

/// Each attempt owns its read admission and all mutation guards. They have
/// been dropped when this closure returns a denial, before any wait occurs.
/// Only the authority's A cursor grants credit; neither time nor D does so.
fn with_apply_credit_progress<T>(
    kind: &str,
    mut wait_for_progress: impl FnMut(u32, u64, u64) -> Result<u64, CxlServingClientError>,
    mut attempt: impl FnMut() -> Result<T, CxlServingClientError>,
) -> Result<T, CxlServingClientError> {
    let mut started = None;
    let mut progress_events = 0u64;
    loop {
        match attempt() {
            Err(CxlServingClientError::ApplyBackpressure {
                lane_id,
                visible,
                applied,
            }) => {
                let started = *started.get_or_insert_with(Instant::now);
                let advanced_applied = wait_for_progress(lane_id, visible, applied)?;
                progress_events = progress_events.saturating_add(1);
                if sample_direct_mutation_apply_progress() {
                    eprintln!("LEGOFS_DIRECT_MUTATION_APPLY_PROGRESS kind={} lane={} visible={} applied={} advanced_applied={} progress_events={} elapsed_ns={}",
                        kind, lane_id, visible, applied, advanced_applied, progress_events,
                        started.elapsed().as_nanos());
                }
            }
            result => {
                if let Some(started) = started {
                    if result.is_err() || sample_direct_mutation_apply_progress() {
                        eprintln!("LEGOFS_DIRECT_MUTATION_APPLY_RESUME_COMPLETE kind={} progress_events={} elapsed_ns={} success={}",
                            kind, progress_events, started.elapsed().as_nanos(), result.is_ok());
                    }
                }
                return result;
            }
        }
    }
}

/// One logical SPSC lane. Calls are serialized until the process-wide progress
/// worker owns submission and completion demultiplexing.
#[derive(Debug)]
struct DirectMutationAllocationState {
    next_inode: u64,
    next_txid_sequence: u64,
    // Every successful create owns one future terminal publication. Unlink
    // and further creates may consume only records outside those reservations.
    terminal_reservations: u64,
}

impl DirectMutationAllocationState {
    fn available_records(&self, lease: DirectMutationLease) -> Result<u64, DirectMutationError> {
        let capacity = lease.records.length
            / legofs_common::serving_transport::direct_mutation::DIRECT_MUTATION_RECORD_BYTES as u64;
        let used = self
            .next_txid_sequence
            .checked_sub(1)
            .ok_or(DirectMutationError::InvalidTransition)?;
        capacity
            .checked_sub(used)
            .and_then(|free| free.checked_sub(self.terminal_reservations))
            .ok_or(DirectMutationError::InvalidTransition)
    }

    fn complete_terminal(&mut self) -> Result<(), DirectMutationError> {
        self.terminal_reservations = self
            .terminal_reservations
            .checked_sub(1)
            .ok_or(DirectMutationError::InvalidTransition)?;
        Ok(())
    }
}

#[derive(Debug)]
struct CachedDirectMutationWriter {
    writer: DirectMutationWriter,
    allocation: Mutex<DirectMutationAllocationState>,
    publication_gate: Mutex<()>,
    grant_publication_reserved: AtomicBool,
}

#[derive(Debug)]
struct DirectMutationOFDState {
    writer: Arc<CachedDirectMutationWriter>,
    dentry: DentryKey,
    file: FileId,
    metadata: Metadata,
    owner: u64,
    ofd_id: u64,
    ofd_token: [u8; 32],
    version: u64,
    /// Generic write publication owns disposition from this point onward.
    /// A later close cannot promise a new direct FileVersion dependency.
    first_version_eligible: bool,
}

impl CachedDirectMutationWriter {
    fn new(writer: DirectMutationWriter) -> Self {
        let lease = writer.lease();
        Self {
            writer,
            allocation: Mutex::new(DirectMutationAllocationState {
                next_inode: lease.inode_start,
                next_txid_sequence: 1,
                terminal_reservations: 0,
            }),
            publication_gate: Mutex::new(()),
            grant_publication_reserved: AtomicBool::new(true),
        }
    }

    fn exhausted_create_capacity(
        &self,
    ) -> Result<Option<DirectCreateOutcome>, DirectMutationError> {
        let allocation = self
            .allocation
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = self.writer.lease();
        let inode_end = lease
            .inode_start
            .checked_add(u64::from(lease.inode_count))
            .ok_or(DirectMutationError::Capacity)?;
        if allocation.next_inode >= inode_end {
            return Ok(Some(DirectCreateOutcome::LeaseCapacityExhausted(
                DirectMutationCapacitySignal {
                    lane_id: lease.lane_id,
                    lease_generation: lease.lease_generation,
                },
            )));
        }
        if allocation.available_records(lease)? < 2 {
            return Ok(Some(DirectCreateOutcome::RecordCapacityExhausted(
                DirectMutationCapacitySignal {
                    lane_id: lease.lane_id,
                    lease_generation: lease.lease_generation,
                },
            )));
        }
        Ok(None)
    }

    fn exhausted_record_capacity(
        &self,
        required: u64,
    ) -> Result<Option<DirectMutationCapacitySignal>, DirectMutationError> {
        let allocation = self
            .allocation
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = self.writer.lease();
        Ok((allocation.available_records(lease)? < required).then_some(
            DirectMutationCapacitySignal {
                lane_id: lease.lane_id,
                lease_generation: lease.lease_generation,
            },
        ))
    }

    fn create_if_absent(
        &self,
        reader: &DirectDirectoryReader,
        base_reader: &CxlDirectMetadataReader,
        admission: &DirectMetadataReadAdmission<'_>,
        path: &str,
        name: &[u8],
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectCreateOutcome, DirectMutationError> {
        let mut allocation = self
            .allocation
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = self.writer.lease();
        let dentry =
            DentryKey::new(lease.parent, name).map_err(|_| DirectMutationError::InvalidBody)?;
        loop {
            let shard_guard = match self.writer.lock_create(&dentry) {
                Ok(guard) => guard,
                Err(DirectMutationError::MembershipChanging) => {
                    return Ok(DirectCreateOutcome::MembershipChanging);
                }
                Err(error) => return Err(error),
            };
            let predecessor_logical_sequence =
                match reader.lookup_admitted(admission, lease.parent, name)? {
                    DirectDirectoryLookupOutcome::Hit { .. } => {
                        return Ok(DirectCreateOutcome::Existing);
                    }
                    DirectDirectoryLookupOutcome::Tombstoned {
                        producer_lane_id,
                        producer_record_sequence,
                        producer_logical_sequence,
                    } if reader
                        .publication_applied(producer_lane_id, producer_record_sequence)? =>
                    {
                        Some(producer_logical_sequence)
                    }
                    DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                        return Ok(DirectCreateOutcome::Fallback);
                    }
                    DirectDirectoryLookupOutcome::MembershipChanging => {
                        return Ok(DirectCreateOutcome::MembershipChanging);
                    }
                    DirectDirectoryLookupOutcome::Retry => {
                        drop(shard_guard);
                        std::thread::yield_now();
                        continue;
                    }
                    DirectDirectoryLookupOutcome::NotFound => {
                        // The overlay is only the volatile producer suffix. An
                        // authority-created or already-consolidated dentry may
                        // exist solely in the immutable base. Read that root
                        // while still holding both the shard guard and the
                        // caller's authority-local admission, then revalidate
                        // the overlay before publishing. Skipping this check let
                        // O_CREAT races allocate two FileIds for one name: the
                        // losing record was returned to the application and then
                        // retried forever as EEXIST by the authority.
                        let base = base_reader
                            .read_cold_admitted(admission, path)
                            .map_err(|_| DirectMutationError::Malformed)?;
                        if reader.lookup_admitted(admission, lease.parent, name)?
                            != DirectDirectoryLookupOutcome::NotFound
                        {
                            drop(shard_guard);
                            std::thread::yield_now();
                            continue;
                        }
                        match base {
                            DirectMetadataReadOutcome::Hit(_) => {
                                return Ok(DirectCreateOutcome::Existing);
                            }
                            DirectMetadataReadOutcome::NotFound => None,
                            DirectMetadataReadOutcome::Fallback(_) => {
                                return Ok(DirectCreateOutcome::Fallback);
                            }
                        }
                    }
                };
            let inode_end = lease
                .inode_start
                .checked_add(u64::from(lease.inode_count))
                .ok_or(DirectMutationError::Capacity)?;
            if allocation.next_inode >= inode_end {
                return Ok(DirectCreateOutcome::LeaseCapacityExhausted(
                    DirectMutationCapacitySignal {
                        lane_id: lease.lane_id,
                        lease_generation: lease.lease_generation,
                    },
                ));
            }
            // Applied records remain immutable until the authority detaches
            // this exact generation. Waiting for A does not create capacity.
            // Reserve both this create and its terminal before publishing either.
            if allocation.available_records(lease)? < 2 {
                eprintln!("LEGOFS_DIRECT_MUTATION_RECORD_CAPACITY lane={} lease_generation={} issued={} terminal_reservations={}",
                    lease.lane_id, lease.lease_generation, allocation.next_txid_sequence - 1,
                    allocation.terminal_reservations);
                return Ok(DirectCreateOutcome::RecordCapacityExhausted(
                    DirectMutationCapacitySignal {
                        lane_id: lease.lane_id,
                        lease_generation: lease.lease_generation,
                    },
                ));
            }
            let file = FileId {
                home_authority: lease.authority_id,
                home_generation: lease.inode_home_generation,
                local_ino: allocation.next_inode,
            };
            let txid = TxId {
                coordinator_authority: lease.authority_id,
                coordinator_generation: lease.format_generation,
                sequence: allocation.next_txid_sequence,
            };
            let direct_metadata = DirectStatMetadata::from_metadata(metadata)
                .map_err(|_| DirectMutationError::InvalidBody)?;
            let prepared = match predecessor_logical_sequence {
                Some(predecessor) => self.writer.prepare_create_after_applied_tombstone(
                    &shard_guard,
                    &dentry,
                    file,
                    direct_metadata,
                    predecessor,
                    txid,
                    owner,
                    ofd_id,
                )?,
                None => self.writer.prepare_create(
                    &shard_guard,
                    &dentry,
                    file,
                    direct_metadata,
                    txid,
                    owner,
                    ofd_id,
                )?,
            };
            let sealed = self.writer.seal_create(prepared)?;
            let create_visible = self.writer.publish_create_visible(&shard_guard, sealed)?;
            let create_record_sequence = create_visible
                .checked_sub(1)
                .ok_or(DirectMutationError::InvalidTransition)?;
            allocation.terminal_reservations += 1;
            allocation.next_inode = allocation
                .next_inode
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
            allocation.next_txid_sequence = allocation
                .next_txid_sequence
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
            let mut metadata = metadata.clone();
            metadata.ino = file.local_ino;
            metadata.home_authority = None;
            metadata.home_generation = 0;
            return Ok(DirectCreateOutcome::Created(DirectCreateResult {
                file,
                metadata,
                mutation_lane_id: lease.lane_id,
                mutation_lease_generation: lease.lease_generation,
                create_record_sequence,
            }));
        }
    }

    fn release_empty_file(
        &self,
        state: &DirectMutationOFDState,
    ) -> Result<u64, DirectMutationError> {
        let mut allocation = self
            .allocation
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = self.writer.lease();
        if state.file.home_authority != lease.authority_id
            || state.dentry.parent != lease.parent
            || state.metadata.size != 0
            || state.version != 1
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let txid = TxId {
            coordinator_authority: lease.authority_id,
            coordinator_generation: lease.format_generation,
            sequence: allocation.next_txid_sequence,
        };
        // A new producer lane closes the catalog membership only while its
        // roots are initialized and published.  This is an admission retry,
        // not a failed release: no mutation has been prepared yet and the
        // current OFD still owns its provisional pin.  Keep the operation on
        // the CXL path until the new even membership is observable.
        let shard_guard = loop {
            match self.writer.lock_create(&state.dentry) {
                Ok(guard) => break guard,
                Err(DirectMutationError::MembershipChanging) => {
                    std::thread::yield_now();
                }
                Err(error) => return Err(error),
            }
        };
        let prepared = self.writer.prepare_writer_release(
            &shard_guard,
            &state.dentry,
            state.file,
            state.version,
            txid,
            state.ofd_token,
        )?;
        let sealed = self.writer.seal_writer_release(prepared)?;
        let visible =
            self.writer
                .publish_writer_release_visible(&shard_guard, &state.dentry, sealed)?;
        allocation.next_txid_sequence = allocation
            .next_txid_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        allocation.complete_terminal()?;
        Ok(visible)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_write_delta(
        &self,
        state: &DirectMutationOFDState,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        new_file_size: u64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<PayloadPublicationIdentity, DirectMutationError> {
        let mut allocation = self
            .allocation
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = self.writer.lease();
        if state.file.home_authority != lease.authority_id
            || state.dentry.parent != lease.parent
            || state.owner != grant.lease.owner
            || state.ofd_token == [0; 32]
            || allocation.available_records(lease)? == 0
        {
            return Err(DirectMutationError::Capacity);
        }
        let txid = TxId {
            coordinator_authority: lease.authority_id,
            coordinator_generation: lease.format_generation,
            sequence: allocation.next_txid_sequence,
        };
        let prepared = self.writer.prepare_write_delta(
            state.file,
            state.owner,
            state.ofd_id,
            state.ofd_token,
            grant,
            file_range,
            dirty_span,
            new_file_size,
            zero_initialized,
            writer_persisted,
            txid,
        )?;
        let sealed = self.writer.seal_write_delta(prepared)?;
        let visible = self.writer.publish_write_delta_visible(sealed)?;
        let record_sequence = visible
            .checked_sub(1)
            .ok_or(DirectMutationError::InvalidTransition)?;
        allocation.next_txid_sequence = allocation
            .next_txid_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        Ok(PayloadPublicationIdentity::DirectMutation {
            lane_id: lease.lane_id,
            lane_generation: lease.lane_generation,
            record_sequence,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_small_file(
        &self,
        state: &DirectMutationOFDState,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        final_size: usize,
        mtime: i64,
        ctime: i64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<PayloadPublicationIdentity, DirectMutationError> {
        let started = Instant::now();
        let fail = |stage: &str, error: DirectMutationError| {
            if !matches!(error, DirectMutationError::ApplyBackpressure { .. }) {
                eprintln!("LEGOFS_DIRECT_FINALIZE_FAILURE stage={} lane={} generation={} file={} owner={} ofd={} version={} op={} extent={} extent_generation={} final_size={} elapsed_ns={} error={:?}",
                stage, self.writer.lease().lane_id, self.writer.lease().lane_generation,
                state.file.local_ino, state.owner, state.ofd_id, state.version,
                grant.lease.op_id, grant.lease.extent_id, grant.lease.extent_generation,
                final_size, started.elapsed().as_nanos(), error);
            }
            error
        };
        let mut allocation = self
            .allocation
            .lock()
            .map_err(|_| fail("allocation-lock", DirectMutationError::InvalidTransition))?;
        let lease = self.writer.lease();
        if state.file.home_authority != lease.authority_id
            || state.dentry.parent != lease.parent
            || state.owner != grant.lease.owner
            || final_size == 0
            || final_size > grant.data_length as usize
        {
            return Err(fail("identity", DirectMutationError::InvalidBody));
        }
        let mut metadata = state.metadata.clone();
        metadata.size = final_size;
        metadata.mtime = mtime;
        metadata.ctime = ctime;
        let direct_metadata = DirectStatMetadata::from_metadata(&metadata)
            .map_err(|_| fail("metadata", DirectMutationError::InvalidBody))?;
        let txid = TxId {
            coordinator_authority: lease.authority_id,
            coordinator_generation: lease.format_generation,
            sequence: allocation.next_txid_sequence,
        };
        let next_version = state
            .version
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        // The 4 KiB final publication has the same admission rule as create
        // and empty-file release.  A concurrent lane join makes the catalog
        // temporarily odd; retry before PREPARE instead of surfacing EIO from
        // close or falling back to a serving command.
        let shard_guard = loop {
            match self.writer.lock_create(&state.dentry) {
                Ok(guard) => break guard,
                Err(DirectMutationError::MembershipChanging) => {
                    std::thread::yield_now();
                }
                Err(error) => return Err(fail("shard-lock", error)),
            }
        };
        let prepared = self
            .writer
            .prepare_file_version_and_release(
                &shard_guard,
                &state.dentry,
                state.file,
                direct_metadata,
                next_version,
                txid,
                state.owner,
                state.ofd_id,
                state.ofd_token,
                grant,
                file_range,
                dirty_span,
                zero_initialized,
                writer_persisted,
            )
            .map_err(|error| fail("prepare", error))?;
        let sealed = self
            .writer
            .seal_file_version(prepared)
            .map_err(|error| fail("seal", error))?;
        let visible = self
            .writer
            .publish_file_version_visible(&shard_guard, &state.dentry, sealed)
            .map_err(|error| fail("publish-visible", error))?;
        allocation.next_txid_sequence = allocation
            .next_txid_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        allocation.complete_terminal()?;
        Ok(PayloadPublicationIdentity::DirectMutation {
            lane_id: lease.lane_id,
            lane_generation: lease.lane_generation,
            record_sequence: visible
                .checked_sub(1)
                .ok_or(DirectMutationError::InvalidTransition)?,
        })
    }
}

/// Outstanding receipts own their proof route independently of directory caching.
#[derive(Debug, Clone)]
enum PendingMutationPublication {
    FileVersion,
    WriteDelta(Arc<CachedDirectMutationWriter>),
}

#[derive(Debug)]
pub struct CxlServingClient {
    lane: ClientLane,
    namespace_io: tokio::sync::Mutex<namespace_io::NamespaceIo>,
    namespace_file_reads: namespace_io::NamespaceFileReadCounters,
    namespace_payload_pool: Option<Arc<legofs_common::fabric_mapping::FabricWriteMappingPool>>,
    namespace_read_pool: Option<legofs_common::fabric_mapping::FabricReadMappingPool>,
    namespace_payload_bounds: (u64, u64),
    namespace_payload_region: Option<legofs_common::fabric::FabricRegionId>,
    namespace_payload_alignment: u64,
    namespace_payload_gate: Option<Arc<legofs_common::serving_transport::gate::CxlServingGate>>,
    observer: ObserverHandle,
    authority_id: u32,
    process_id: u32,
    exec_incarnation: u64,
    direct_metadata_reader: Option<CxlDirectMetadataReader>,
    direct_metadata_hints: Mutex<HashMap<String, DirectMetadataHint>>,
    direct_mutation_writers: Mutex<HashMap<FileId, Arc<CachedDirectMutationWriter>>>,
    pending_mutation_publications:
        Mutex<HashMap<PayloadPublicationIdentity, PendingMutationPublication>>,
    direct_mutation_parents: Mutex<HashMap<String, FileId>>,
    direct_mutation_ofds: Mutex<HashMap<u64, Arc<Mutex<DirectMutationOFDState>>>>,
    direct_write_ring: Option<Arc<DirectWriteRingProducer>>,
    direct_write_pins: Mutex<HashMap<u64, DirectOfdPinToken>>,
    direct_write_publication_gate: tokio::sync::Mutex<()>,
    direct_directory_reader: Mutex<Option<Arc<DirectDirectoryReader>>>,
    direct_metadata_hint_capacity: usize,
    lane_role: ServingLaneRole,
    cq_wait_mode: CqWaitMode,
    call_gate: tokio::sync::Mutex<()>,
    directory_read_gate: tokio::sync::Mutex<()>,
    direct_mutation_command_gate: tokio::sync::Mutex<()>,
    direct_mutation_command_participants: AtomicU64,
    direct_mutation_fast_participants: AtomicU64,
    persistence_handoff_requests: AtomicU64,
    persistence_handoff_grants: AtomicU64,
    persistence_handoff_releases: AtomicU64,
    persistence_handoff_wait_ns: AtomicU64,
    next_request_id: AtomicU64,
    sqe_submitted: AtomicU64,
    cqe_consumed: AtomicU64,
    opcode_submitted: [AtomicU64; 256],
    cq_wait_ns_by_opcode: [AtomicU64; 256],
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
    batched_close_commands: AtomicU64,
    batched_close_items: AtomicU64,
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
    direct_metadata_fallback_reasons: [AtomicU64; DirectMetadataFallbackReason::COUNT],
    direct_metadata_commands_elided: AtomicU64,
    direct_metadata_overlay_validated_hits: AtomicU64,
    direct_metadata_membership_waits: AtomicU64,
    direct_metadata_membership_wait_ns: AtomicU64,
    direct_metadata_read_ns: AtomicU64,
    direct_mutation_lease_installs: AtomicU64,
    direct_mutation_lease_replacements: AtomicU64,
    direct_mutation_generic_close_handoffs: AtomicU64,
    direct_write_delta_eligibility_checks: AtomicU64,
    direct_write_delta_eligible_windows: AtomicU64,
    direct_write_delta_eligible_records: AtomicU64,
    direct_write_delta_publications: AtomicU64,
    direct_write_ring_publications: AtomicU64,
    direct_write_apply_waits: AtomicU64,
    direct_write_apply_wait_yields: AtomicU64,
    direct_write_apply_wait_ns: AtomicU64,
    direct_write_proof_required: AtomicU64,
    direct_write_proof_not_required: AtomicU64,
    direct_write_proofs_published: AtomicU64,
    direct_write_ring_proofs_published: AtomicU64,
    direct_create_attempts: AtomicU64,
    direct_create_hits: AtomicU64,
    direct_create_fallbacks: AtomicU64,
    direct_create_commands_elided: AtomicU64,
    direct_create_post_grant_retry_hits: AtomicU64,
    direct_create_fallback_ineligible: AtomicU64,
    direct_create_fallback_no_parent_writer: AtomicU64,
    direct_create_fallback_existing: AtomicU64,
    direct_create_fallback_inode_exhausted: AtomicU64,
    direct_create_fallback_record_exhausted: AtomicU64,
    direct_create_fallback_unproven_namespace: AtomicU64,
    direct_create_errors: AtomicU64,
    direct_unlink_attempts: AtomicU64,
    direct_unlink_commands_elided: AtomicU64,
    direct_unlink_base_commands_elided: AtomicU64,
    direct_unlink_peer_applied_commands_elided: AtomicU64,
    direct_unlink_fallbacks: AtomicU64,
    direct_unlink_fallback_ineligible: AtomicU64,
    direct_unlink_fallback_no_parent_writer: AtomicU64,
    direct_unlink_fallback_unapplied_peer: AtomicU64,
    direct_unlink_fallback_base_unavailable: AtomicU64,
    direct_unlink_fallback_overlay_changed: AtomicU64,
    direct_unlink_fallback_unsupported_target: AtomicU64,
    direct_unlink_fallback_record_capacity: AtomicU64,
    direct_unlink_fallback_live_ofd: AtomicU64,
    direct_unlink_not_found: AtomicU64,
    direct_unlink_membership_changing: AtomicU64,
    direct_unlink_lease_revoked: AtomicU64,
}

pub(crate) struct CxlPersistenceHandoff<'a> {
    client: &'a CxlServingClient,
    _call_gate: tokio::sync::MutexGuard<'a, ()>,
    generation: u64,
    released: bool,
}

struct DirectMutationCommandParticipant<'a>(&'a AtomicU64);

impl Drop for DirectMutationCommandParticipant<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct DirectMutationFastParticipant<'a>(&'a AtomicU64);

impl Drop for DirectMutationFastParticipant<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct DirectMutationCommandAdmission<'a> {
    _participant: DirectMutationCommandParticipant<'a>,
    _guard: tokio::sync::MutexGuard<'a, ()>,
}

impl CxlPersistenceHandoff<'_> {
    fn release(mut self) -> Result<(), CxlServingClientError> {
        let result = self
            .client
            .lane
            .release_persistence_handoff(self.generation)
            .map_err(CxlServingClientError::Transport);
        if result.is_ok() {
            self.client
                .persistence_handoff_releases
                .fetch_add(1, Ordering::Relaxed);
            self.released = true;
        }
        result
    }
}

impl Drop for CxlPersistenceHandoff<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        if self
            .client
            .lane
            .release_persistence_handoff(self.generation)
            .is_ok()
        {
            self.client
                .persistence_handoff_releases
                .fetch_add(1, Ordering::Relaxed);
            self.released = true;
        }
    }
}

impl CxlServingClient {
    pub async fn namespace_command(
        &self,
        operation: legofs_common::namespace::NamespaceOp,
    ) -> Result<
        legofs_common::rpc::RPCResult<legofs_common::namespace::NamespaceReply>,
        CxlServingClientError,
    > {
        match self.call(FsOp::Namespace(operation)).await? {
            FsResponse::NamespaceResult(result) => Ok(result),
            _ => Err(CxlServingClientError::Codec(CodecError::Malformed)),
        }
    }

    /// Read one identity-namespace binding from its manifest-selected owner.
    /// This primitive establishes a publication cut, not path authorization or
    /// an OFD. Unavailable is propagated without a legacy/TCP fallback.
    pub fn read_namespace_component(
        &self,
        manifest: &legofs_common::namespace::NamespaceManifest,
        parent: FileId,
        name: &[u8],
    ) -> Result<
        legofs_common::serving_transport::direct_metadata::DirectNamespaceRead<FileId>,
        CxlServingClientError,
    > {
        use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
        match &self.direct_metadata_reader {
            Some(reader) => reader
                .lookup_component(&self.lane, manifest, parent, name)
                .map_err(|_| CxlServingClientError::DirectMutation),
            None => Ok(DirectNamespaceRead::Unavailable),
        }
    }

    /// Fetch the inode record at its stable home, independently of dentry owner.
    pub fn read_namespace_inode(
        &self,
        manifest: &legofs_common::namespace::NamespaceManifest,
        file: FileId,
    ) -> Result<
        legofs_common::serving_transport::direct_metadata::DirectNamespaceRead<
            legofs_common::serving_transport::direct_metadata::DirectInodeRecord,
        >,
        CxlServingClientError,
    > {
        use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
        match &self.direct_metadata_reader {
            Some(reader) => reader
                .read_namespace_inode(&self.lane, manifest, file)
                .map_err(|_| CxlServingClientError::DirectMutation),
            None => Ok(DirectNamespaceRead::Unavailable),
        }
    }

    fn enter_direct_mutation_fast(&self) -> Option<DirectMutationFastParticipant<'_>> {
        self.direct_mutation_fast_participants
            .fetch_add(1, Ordering::AcqRel);
        let participant = DirectMutationFastParticipant(&self.direct_mutation_fast_participants);
        if self
            .direct_mutation_command_participants
            .load(Ordering::Acquire)
            != 0
        {
            drop(participant);
            None
        } else {
            Some(participant)
        }
    }

    async fn enter_direct_mutation_command(&self) -> DirectMutationCommandAdmission<'_> {
        self.direct_mutation_command_participants
            .fetch_add(1, Ordering::AcqRel);
        let participant =
            DirectMutationCommandParticipant(&self.direct_mutation_command_participants);
        let guard = self.direct_mutation_command_gate.lock().await;
        // A command closes admission before waiting here. Operations that
        // entered the direct path first finish their bounded publication;
        // later operations observe the command participant and join the
        // serialized command path. This is a state transition, not a retry
        // timer, and closes the last-capacity-credit race around a grant.
        while self
            .direct_mutation_fast_participants
            .load(Ordering::Acquire)
            != 0
        {
            tokio::task::yield_now().await;
        }
        DirectMutationCommandAdmission {
            _participant: participant,
            _guard: guard,
        }
    }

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
            0,
            0,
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
            0,
            0,
            0,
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
        authority_id: u32,
        process_id: u32,
        exec_incarnation: u64,
    ) -> Self {
        let direct_write_ring = (lane_role == ServingLaneRole::CLIENT_FS)
            .then(|| {
                DirectWriteRingProducer::open(
                    lane.mapping_arc(),
                    lane.region_layout(),
                    lane.lane_id(),
                    lane.format_generation(),
                    lane.session_generation(),
                    lane.lane_generation(),
                )
                .map(Arc::new)
            })
            .and_then(Result::ok);
        Self {
            lane,
            namespace_io: tokio::sync::Mutex::new(namespace_io::NamespaceIo::default()),
            namespace_file_reads: namespace_io::NamespaceFileReadCounters::default(),
            namespace_payload_pool: None,
            namespace_read_pool: None,
            namespace_payload_bounds: (0, 0),
            namespace_payload_region: None,
            namespace_payload_alignment: 0,
            namespace_payload_gate: None,
            observer: ObserverHandle::off(),
            authority_id,
            process_id,
            exec_incarnation,
            direct_metadata_reader,
            direct_metadata_hints: Mutex::new(HashMap::new()),
            direct_mutation_writers: Mutex::new(HashMap::new()),
            pending_mutation_publications: Mutex::new(HashMap::new()),
            direct_mutation_parents: Mutex::new(HashMap::new()),
            direct_mutation_ofds: Mutex::new(HashMap::new()),
            direct_write_ring,
            direct_write_pins: Mutex::new(HashMap::new()),
            direct_write_publication_gate: tokio::sync::Mutex::new(()),
            direct_directory_reader: Mutex::new(None),
            direct_metadata_hint_capacity,
            lane_role,
            cq_wait_mode,
            call_gate: tokio::sync::Mutex::new(()),
            directory_read_gate: tokio::sync::Mutex::new(()),
            direct_mutation_command_gate: tokio::sync::Mutex::new(()),
            direct_mutation_command_participants: AtomicU64::new(0),
            direct_mutation_fast_participants: AtomicU64::new(0),
            persistence_handoff_requests: AtomicU64::new(0),
            persistence_handoff_grants: AtomicU64::new(0),
            persistence_handoff_releases: AtomicU64::new(0),
            persistence_handoff_wait_ns: AtomicU64::new(0),
            next_request_id: AtomicU64::new(FIRST_REQUEST_ID),
            sqe_submitted: AtomicU64::new(0),
            cqe_consumed: AtomicU64::new(0),
            opcode_submitted: std::array::from_fn(|_| AtomicU64::new(0)),
            cq_wait_ns_by_opcode: std::array::from_fn(|_| AtomicU64::new(0)),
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
            batched_close_commands: AtomicU64::new(0),
            batched_close_items: AtomicU64::new(0),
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
            direct_metadata_fallback_reasons: std::array::from_fn(|_| AtomicU64::new(0)),
            direct_metadata_commands_elided: AtomicU64::new(0),
            direct_metadata_overlay_validated_hits: AtomicU64::new(0),
            direct_metadata_membership_waits: AtomicU64::new(0),
            direct_metadata_membership_wait_ns: AtomicU64::new(0),
            direct_metadata_read_ns: AtomicU64::new(0),
            direct_mutation_lease_installs: AtomicU64::new(0),
            direct_mutation_lease_replacements: AtomicU64::new(0),
            direct_mutation_generic_close_handoffs: AtomicU64::new(0),
            direct_write_delta_eligibility_checks: AtomicU64::new(0),
            direct_write_delta_eligible_windows: AtomicU64::new(0),
            direct_write_delta_eligible_records: AtomicU64::new(0),
            direct_write_delta_publications: AtomicU64::new(0),
            direct_write_ring_publications: AtomicU64::new(0),
            direct_write_apply_waits: AtomicU64::new(0),
            direct_write_apply_wait_yields: AtomicU64::new(0),
            direct_write_apply_wait_ns: AtomicU64::new(0),
            direct_write_proof_required: AtomicU64::new(0),
            direct_write_proof_not_required: AtomicU64::new(0),
            direct_write_proofs_published: AtomicU64::new(0),
            direct_write_ring_proofs_published: AtomicU64::new(0),
            direct_create_attempts: AtomicU64::new(0),
            direct_create_hits: AtomicU64::new(0),
            direct_create_fallbacks: AtomicU64::new(0),
            direct_create_commands_elided: AtomicU64::new(0),
            direct_create_post_grant_retry_hits: AtomicU64::new(0),
            direct_create_fallback_ineligible: AtomicU64::new(0),
            direct_create_fallback_no_parent_writer: AtomicU64::new(0),
            direct_create_fallback_existing: AtomicU64::new(0),
            direct_create_fallback_inode_exhausted: AtomicU64::new(0),
            direct_create_fallback_record_exhausted: AtomicU64::new(0),
            direct_create_fallback_unproven_namespace: AtomicU64::new(0),
            direct_create_errors: AtomicU64::new(0),
            direct_unlink_attempts: AtomicU64::new(0),
            direct_unlink_commands_elided: AtomicU64::new(0),
            direct_unlink_base_commands_elided: AtomicU64::new(0),
            direct_unlink_peer_applied_commands_elided: AtomicU64::new(0),
            direct_unlink_fallbacks: AtomicU64::new(0),
            direct_unlink_fallback_ineligible: AtomicU64::new(0),
            direct_unlink_fallback_no_parent_writer: AtomicU64::new(0),
            direct_unlink_fallback_unapplied_peer: AtomicU64::new(0),
            direct_unlink_fallback_base_unavailable: AtomicU64::new(0),
            direct_unlink_fallback_overlay_changed: AtomicU64::new(0),
            direct_unlink_fallback_unsupported_target: AtomicU64::new(0),
            direct_unlink_fallback_record_capacity: AtomicU64::new(0),
            direct_unlink_fallback_live_ofd: AtomicU64::new(0),
            direct_unlink_not_found: AtomicU64::new(0),
            direct_unlink_membership_changing: AtomicU64::new(0),
            direct_unlink_lease_revoked: AtomicU64::new(0),
        }
    }

    async fn call_open_lifecycle_path(
        &self,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: &str,
        acquire_read_snapshot: bool,
    ) -> Result<RPCResult<Option<LifecycleOpenView>>, ServingCallError> {
        match self
            .call(FsOp::OpenLifecyclePath {
                cred,
                owner,
                ofd_id,
                path: path.to_owned(),
                acquire_read_snapshot,
            })
            .await
            .map_err(|_| ServingCallError::Cxl)?
        {
            FsResponse::LifecycleOpenResult(result) => Ok(result),
            FsResponse::LifecycleOpenResultWithHint(response) => {
                if response.direct_mutation_retry || response.direct_mutation_lease.is_some() {
                    return Err(ServingCallError::UnexpectedResponse);
                }
                if matches!(&response.result, Ok(Some(_))) {
                    self.install_direct_metadata_hint(path, response.direct_metadata_hint);
                }
                Ok(response.result)
            }
            _ => Err(ServingCallError::UnexpectedResponse),
        }
    }

    /// Acquire the endpoint-wide call gate, request one exact authority
    /// grant, and retain both until the caller closes its host-local
    /// persistence boundary. Timeout is never a grant or release mechanism.
    fn begin_persistence_handoff(
        &self,
    ) -> Result<CxlPersistenceHandoff<'_>, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        let gate_started = Instant::now();
        let call_gate = self.call_gate.blocking_lock();
        self.call_gate_wait_ns
            .fetch_add(elapsed_ns(gate_started), Ordering::Relaxed);
        let generation = self
            .lane
            .request_persistence_handoff()
            .map_err(CxlServingClientError::Transport)?;
        self.persistence_handoff_requests
            .fetch_add(1, Ordering::Relaxed);
        let wait_started = Instant::now();
        let mut polls = 0u32;
        loop {
            match self
                .lane
                .observe_persistence_grant(generation)
                .map_err(CxlServingClientError::Transport)?
            {
                true => break,
                false => {
                    polls = polls.saturating_add(1);
                    if polls < 64 {
                        std::hint::spin_loop();
                    } else {
                        std::thread::sleep(Duration::from_micros(10));
                    }
                }
            }
        }
        self.persistence_handoff_wait_ns
            .fetch_add(elapsed_ns(wait_started), Ordering::Relaxed);
        self.persistence_handoff_grants
            .fetch_add(1, Ordering::Relaxed);
        Ok(CxlPersistenceHandoff {
            client: self,
            _call_gate: call_gate,
            generation,
            released: false,
        })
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
                        / legofs_common::serving_transport::direct_metadata::DIRECT_METADATA_DENTRY_BYTES,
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
        let client = Self::from_lane_with_bootstrap(
            lane,
            request.lane_role,
            cq_wait_mode,
            1,
            1,
            bootstrap_tcp_bytes,
            direct_metadata_reader,
            direct_metadata_hint_capacity,
            request.requested_authority,
            request.process_id,
            request.exec_incarnation,
        );
        if client.direct_metadata_reader.is_some() {
            let reader = DirectDirectoryReader::open(
                client.lane.mapping_arc(),
                client.lane.region_layout(),
                request.requested_authority,
                response_format_generation,
            )
            .map_err(|_| CxlServingClientError::Bootstrap)?;
            *client
                .direct_directory_reader
                .lock()
                .map_err(|_| CxlServingClientError::Bootstrap)? = Some(Arc::new(reader));
        }
        Ok((client, session))
    }

    pub fn with_observer(mut self, observer: ObserverHandle) -> Self {
        self.observer = observer;
        self
    }

    fn observation_context(&self, op: &FsOp) -> ObservationContext {
        let mut context = CURRENT_OBSERVATION_CONTEXT
            .try_with(|context| *context)
            .unwrap_or_else(|_| self.observer.begin_root(RootSyscallFamily::Other));
        context.semantic = op.semantic_family();
        context
    }

    fn request_identity(&self, request_id: u64, op_id: u64) -> RequestIdentity {
        RequestIdentity {
            peer_process_id: self.process_id,
            authority_id: self.authority_id,
            lane_id: self.lane.lane_id(),
            peer_exec_incarnation: self.exec_incarnation,
            session_generation: self.lane.session_generation(),
            lane_generation: self.lane.lane_generation(),
            request_id,
            op_id,
        }
    }

    pub async fn call(&self, op: FsOp) -> Result<FsResponse, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        let context = self.observation_context(&op);
        let opcode = op.opcode();
        let encode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::Encode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let encoded = encode_op(&op);
        let encoded_bytes = encoded.as_ref().map_or(0, Vec::len) as u64;
        encode_scope.finish(
            if encoded.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            encoded_bytes,
        );
        let body = encoded?;
        let response = self.call_encoded(context, opcode, body).await?;
        let decode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::Decode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let decoded = decode_response(&response);
        decode_scope.finish(
            if decoded.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            response.len() as u64,
        );
        Ok(decoded?)
    }

    /// Read the authority-owned base through the CXL SQ/CQ, then merge the
    /// immutable direct-mutation overlay while the caller's authority-local
    /// read admission prevents retirement or reuse. No network fallback and
    /// no synchronous authority materialization are permitted on this path.
    async fn read_directory_base(&self, father_path: &str) -> Result<Blob, CxlServingClientError> {
        let mut bytes = Vec::new();
        let mut snapshot_id = 0;
        let mut total = None;
        loop {
            let response = self
                .call(FsOp::ReadDirentsPage {
                    father_path: father_path.to_owned(),
                    snapshot_id,
                    offset: bytes.len() as u64,
                })
                .await?;
            let page = match response {
                FsResponse::DirectoryPageResult(Ok(page)) => page,
                FsResponse::DirectoryPageResult(Err(error)) => {
                    eprintln!(
                        "LEGOFS_READ_DIRECTORY_FAILED stage=base-page path={:?} error={:?}",
                        father_path, error
                    );
                    return Err(CxlServingClientError::DirectMutation);
                }
                _ => return Err(CxlServingClientError::UnsupportedOpcode),
            };
            let end = page
                .offset
                .checked_add(page.bytes.len() as u64)
                .ok_or(CxlServingClientError::DirectMutation)?;
            if page.snapshot_id == 0
                || (snapshot_id != 0 && snapshot_id != page.snapshot_id)
                || page.offset != bytes.len() as u64
                || total.is_some_and(|expected| expected != page.total_bytes)
                || end > page.total_bytes
                || page.bytes.len() > legofs_common::fs_ops::DIRECTORY_PAGE_BYTES
                || (page.bytes.is_empty() && end != page.total_bytes)
            {
                return Err(CxlServingClientError::DirectMutation);
            }
            snapshot_id = page.snapshot_id;
            total = Some(page.total_bytes);
            bytes.extend_from_slice(&page.bytes);
            if end == page.total_bytes {
                return Ok(Blob::new(bytes));
            }
        }
    }

    pub async fn read_dirents(&self, father_path: String) -> Result<Blob, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        // A lane owns one base snapshot. Serializing complete walks prevents
        // concurrent opens from replacing each other's continuation state.
        let _directory = self.directory_read_gate.lock().await;
        let overlay_reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone();
        let Some(overlay_reader) = overlay_reader else {
            return self.read_directory_base(&father_path).await;
        };

        let cached_parent = self
            .direct_mutation_parents
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(&father_path)
            .copied();
        for attempt in 0..DIRECT_MUTATION_READ_RETRY_LIMIT {
            // Admission must precede both the parent MetaRef lookup and the
            // base command. In particular, an authority cannot retire a
            // catalog that existed before the base read and thereby hide the
            // tombstone needed to interpret that response.
            let admission = self
                .lane
                .enter_direct_metadata_read()
                .map_err(CxlServingClientError::Transport)?;
            let parent = match cached_parent {
                Some(parent) => Some(parent),
                None => {
                    let reader = self
                        .direct_metadata_reader
                        .as_ref()
                        .ok_or(CxlServingClientError::DirectMutation)?;
                    match reader
                        .read_cold_admitted(&admission, &father_path)
                        .map_err(|_| CxlServingClientError::DirectMutation)?
                    {
                        DirectMetadataReadOutcome::Hit(metadata) if metadata.is_dir() => {
                            let file = FileId {
                                home_authority: metadata
                                    .home_authority
                                    .unwrap_or(self.authority_id),
                                home_generation: metadata
                                    .home_authority
                                    .map(|_| metadata.home_generation)
                                    .unwrap_or(self.lane.format_generation()),
                                local_ino: metadata.ino,
                            };
                            file.validate()
                                .map_err(|_| CxlServingClientError::DirectMutation)?;
                            (file.home_authority == self.authority_id).then_some(file)
                        }
                        DirectMetadataReadOutcome::NotFound => None,
                        outcome @ (DirectMetadataReadOutcome::Hit(_)
                        | DirectMetadataReadOutcome::Fallback(_)) => {
                            eprintln!("LEGOFS_READ_DIRECTORY_FAILED stage=parent-metadata path={:?} outcome={:?}", father_path, outcome);
                            return Err(CxlServingClientError::DirectMutation);
                        }
                    }
                }
            };
            let base = self.read_directory_base(&father_path).await?;
            let Some(parent) = parent else {
                return Ok(base);
            };
            if let Some(snapshot) = overlay_reader.snapshot_admitted(&admission, parent).map_err(|error| {
                eprintln!("LEGOFS_READ_DIRECTORY_FAILED stage=overlay path={:?} parent={:?} error={:?}", father_path, parent, error);
                error
            })? {
                return merge_direct_directory_snapshot(base, snapshot.entries);
            }
            // An odd membership generation cannot reopen while this reader is
            // admitted. Drop it and retry the complete base+overlay read;
            // retaining admission while spinning would create a grace-cycle.
            drop(admission);
            if (attempt + 1).is_power_of_two() {
                eprintln!("LEGOFS_READ_DIRECTORY_PENDING path={:?} parent={:?} attempt={} membership_ready={:?}", father_path, parent, attempt + 1, overlay_reader.membership_ready(parent));
            }
            tokio::task::yield_now().await;
        }
        Err(CxlServingClientError::DirectMutation)
    }

    async fn direct_open_ro(
        &self,
        path: String,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectPinnedFileOpenOutcome, CxlServingClientError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlServingClientError::LaneRole);
        }
        if owner == 0 || ofd_id == 0 {
            return Ok(DirectPinnedFileOpenOutcome::Fallback);
        }
        let _call = self.call_gate.lock().await;
        let admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::Transport(ServingTransportError::Protocol))?;
        let before = self.direct_joint_open_proof_admitted(&admission, &path)?;
        let DirectFileOpenProofOutcome::Hit(proof) = before else {
            return Ok(match before {
                DirectFileOpenProofOutcome::NotFound => DirectPinnedFileOpenOutcome::NotFound,
                DirectFileOpenProofOutcome::Fallback => DirectPinnedFileOpenOutcome::Fallback,
                DirectFileOpenProofOutcome::Hit(_) => unreachable!(),
            });
        };
        let captured_grace_sequence = admission
            .captured_grace_sequence()
            .map_err(|_| CxlServingClientError::Transport(ServingTransportError::Protocol))?;
        let Some(provisional) = self
            .lane
            .publish_provisional_direct_ofd_pin(
                owner,
                ofd_id,
                proof.file_id,
                proof.metadata_segment_generation,
                proof.layout_generation,
                proof.server_epoch,
                proof.layout_epoch,
                captured_grace_sequence,
            )
            .map_err(|_| CxlServingClientError::Transport(ServingTransportError::Protocol))?
        else {
            return Ok(DirectPinnedFileOpenOutcome::Fallback);
        };
        let after = self.direct_joint_open_proof_admitted(&admission, &path)?;
        if after != DirectFileOpenProofOutcome::Hit(proof.clone()) {
            self.lane
                .abort_direct_ofd_pin(provisional)
                .map_err(|_| CxlServingClientError::Transport(ServingTransportError::Protocol))?;
            return Ok(match after {
                DirectFileOpenProofOutcome::NotFound => DirectPinnedFileOpenOutcome::NotFound,
                DirectFileOpenProofOutcome::Hit(_) | DirectFileOpenProofOutcome::Fallback => {
                    DirectPinnedFileOpenOutcome::Fallback
                }
            });
        }
        drop(admission);
        Ok(DirectPinnedFileOpenOutcome::Hit(DirectPinnedFileOpenView {
            proof,
            pin: provisional,
        }))
    }

    fn commit_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<DirectOfdPinToken, CxlServingClientError> {
        let live = self
            .lane
            .commit_direct_ofd_pin(token)
            .map_err(CxlServingClientError::Transport)?;
        let mut pins = self
            .direct_write_pins
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if pins.insert(live.record.ofd_id, live).is_some() {
            return Err(CxlServingClientError::DirectMutation);
        }
        Ok(live)
    }

    fn release_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<(), CxlServingClientError> {
        self.lane
            .release_direct_ofd_pin(token)
            .map_err(CxlServingClientError::Transport)?;
        let mut pins = self
            .direct_write_pins
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        match pins.remove(&token.record.ofd_id) {
            Some(current) if current == token => Ok(()),
            _ => Err(CxlServingClientError::DirectMutation),
        }
    }

    /// Give a command-free create the same FileId-bound authority proof used
    /// by a command-free existing-file open. The create publication and this
    /// provisional pin are protected by one direct-metadata grace admission,
    /// so catalog retirement can observe neither an unpinned live OFD nor a
    /// pin for a reusable FileId.
    fn install_direct_created_write_pin(
        &self,
        admission: &DirectMetadataReadAdmission<'_>,
        lease: DirectMutationLease,
        file: FileId,
        owner: u64,
        ofd_id: u64,
        create_record_sequence: u64,
    ) -> Result<(), CxlServingClientError> {
        if self.direct_write_ring.is_none() {
            return Ok(());
        }
        let captured_grace_sequence = admission
            .captured_grace_sequence()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let Some(provisional) = self
            .lane
            .publish_provisional_direct_created_ofd_pin(
                owner,
                ofd_id,
                file,
                lease.lane_id,
                lease.lease_generation,
                create_record_sequence,
                lease.serving_incarnation,
                lease.gate_publication_generation,
                captured_grace_sequence,
            )
            .map_err(CxlServingClientError::Transport)?
        else {
            // Pin-table capacity is a fixed state, not a reason to retry a
            // create that is already visible. This OFD safely retains the
            // established direct-mutation write path.
            return Ok(());
        };
        self.commit_direct_ofd_pin(provisional)?;
        Ok(())
    }

    fn release_direct_created_write_pin(&self, ofd_id: u64) -> Result<(), CxlServingClientError> {
        let pin = self
            .direct_write_pins
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(&ofd_id)
            .copied();
        match pin {
            Some(pin) => self.release_direct_ofd_pin(pin),
            None => Ok(()),
        }
    }

    fn direct_joint_open_proof_admitted(
        &self,
        admission: &DirectMetadataReadAdmission<'_>,
        path: &str,
    ) -> Result<DirectFileOpenProofOutcome, CxlServingClientError> {
        let Some(base_reader) = self.direct_metadata_reader.as_ref() else {
            return Ok(DirectFileOpenProofOutcome::Fallback);
        };
        let base = || {
            base_reader
                .read_open_cold_admitted(admission, path)
                .map_err(|_| CxlServingClientError::DirectMutation)
        };
        let Some(parent_path) = direct_parent_path(path) else {
            return base();
        };
        let Some(name) = direct_basename(path) else {
            return base();
        };
        let parent = self
            .direct_mutation_parents
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(parent_path)
            .copied();
        let Some(parent) = parent else {
            return base();
        };
        let overlay_reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone();
        let Some(overlay_reader) = overlay_reader else {
            return Ok(DirectFileOpenProofOutcome::Fallback);
        };
        let before = overlay_reader.lookup_admitted(admission, parent, name.as_bytes())?;
        match &before {
            DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                return Ok(DirectFileOpenProofOutcome::NotFound);
            }
            DirectDirectoryLookupOutcome::Retry
            | DirectDirectoryLookupOutcome::MembershipChanging => {
                return Ok(DirectFileOpenProofOutcome::Fallback);
            }
            DirectDirectoryLookupOutcome::Hit { file, .. } => {
                let result = base()?;
                let after = overlay_reader.lookup_admitted(admission, parent, name.as_bytes())?;
                if after != before {
                    return Ok(DirectFileOpenProofOutcome::Fallback);
                }
                return Ok(match result {
                    DirectFileOpenProofOutcome::Hit(proof) if proof.file_id == *file => {
                        DirectFileOpenProofOutcome::Hit(proof)
                    }
                    DirectFileOpenProofOutcome::Hit(_)
                    | DirectFileOpenProofOutcome::NotFound
                    | DirectFileOpenProofOutcome::Fallback => DirectFileOpenProofOutcome::Fallback,
                });
            }
            DirectDirectoryLookupOutcome::NotFound => {}
        }
        let result = base()?;
        match overlay_reader.lookup_admitted(admission, parent, name.as_bytes())? {
            DirectDirectoryLookupOutcome::NotFound => Ok(result),
            DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                Ok(DirectFileOpenProofOutcome::NotFound)
            }
            DirectDirectoryLookupOutcome::Hit { .. }
            | DirectDirectoryLookupOutcome::Retry
            | DirectDirectoryLookupOutcome::MembershipChanging => {
                Ok(DirectFileOpenProofOutcome::Fallback)
            }
        }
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
        let read_op = FsOp::ReadMetadata { path: path.clone() };
        let context = self.observation_context(&read_op);
        let gate_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::CallGateWait,
                kind: ObservationKind::Wait,
            },
        );
        let gate_started = Instant::now();
        let call = self.call_gate.lock().await;
        self.call_gate_wait_ns
            .fetch_add(elapsed_ns(gate_started), Ordering::Relaxed);
        gate_scope.finish(ObservationResult::Success, 1, 0);

        let joint_started = Instant::now();
        let joint = loop {
            match self.direct_joint_metadata_read(&path) {
                Err(CxlServingClientError::MetadataMembershipChanging { parent }) => {
                    // The attempt's admission is gone before waiting: otherwise
                    // the authority cannot finish retiring the captured readers.
                    self.wait_direct_metadata_membership(parent).await?;
                }
                Err(CxlServingClientError::DirectMetadataSnapshotChanged) => {
                    // A seqlock/catalog validation proved that shared state
                    // changed during this attempt. Drop admission, yield to
                    // the publisher, and read the new state once it is visible.
                    tokio::task::yield_now().await;
                }
                result => {
                    break result.unwrap_or(Some(DirectMetadataReadOutcome::Fallback(
                        DirectMetadataFallbackReason::ReaderIo,
                    )))
                }
            }
        };
        let joint_attempted = joint.is_some();
        if let Some(outcome) = joint {
            self.direct_metadata_attempts
                .fetch_add(1, Ordering::Relaxed);
            self.direct_metadata_read_ns
                .fetch_add(elapsed_ns(joint_started), Ordering::Relaxed);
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
                DirectMetadataReadOutcome::Fallback(reason) => {
                    self.record_direct_metadata_fallback(reason, &path);
                }
            }
        }

        if !joint_attempted {
            if let Some(reader) = &self.direct_metadata_reader {
                self.direct_metadata_attempts
                    .fetch_add(1, Ordering::Relaxed);
                let direct_started = Instant::now();
                let hint = self.cached_direct_metadata_hint(&path);
                let hinted_outcome = match hint.as_ref() {
                    Some(hint) => reader.read(&self.lane, &path, hint).unwrap_or(
                        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::ReaderIo),
                    ),
                    None => {
                        self.direct_metadata_no_hint.fetch_add(1, Ordering::Relaxed);
                        DirectMetadataReadOutcome::Fallback(
                            DirectMetadataFallbackReason::HintInvalid,
                        )
                    }
                };
                let outcome = match hinted_outcome {
                    DirectMetadataReadOutcome::Fallback(_) => {
                        if hint.is_some() {
                            self.direct_metadata_stale.fetch_add(1, Ordering::Relaxed);
                        }
                        self.direct_metadata_cold_attempts
                            .fetch_add(1, Ordering::Relaxed);
                        match reader.read_cold(&self.lane, &path).unwrap_or(
                            DirectMetadataReadOutcome::Fallback(
                                DirectMetadataFallbackReason::ReaderIo,
                            ),
                        ) {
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
                            DirectMetadataReadOutcome::Fallback(reason) => {
                                self.direct_metadata_cold_fallbacks
                                    .fetch_add(1, Ordering::Relaxed);
                                DirectMetadataReadOutcome::Fallback(reason)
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
                    DirectMetadataReadOutcome::Fallback(reason) => {
                        self.record_direct_metadata_fallback(reason, &path);
                    }
                }
            }
        }

        let encode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::Encode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let encoded_request = encode_op(&read_op);
        let request_bytes = encoded_request.as_ref().map_or(0, Vec::len) as u64;
        encode_scope.finish(
            if encoded_request.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            request_bytes,
        );
        let body = encoded_request?;
        let encoded = self
            .call_encoded_while_locked(context, opcode::READ_METADATA, body, &call)
            .await?;
        let decode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::Decode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let decoded = decode_response(&encoded);
        decode_scope.finish(
            if decoded.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            encoded.len() as u64,
        );
        match decoded? {
            FsResponse::MetadataOption(result) => Ok(result),
            FsResponse::MetadataOptionWithHint(response) => {
                if response.direct_mutation_retry || response.direct_mutation_lease.is_some() {
                    return Err(CxlServingClientError::DirectMutation);
                }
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

    fn install_direct_mutation_lease(
        &self,
        path: &str,
        encoded: Option<Vec<u8>>,
    ) -> Result<(), CxlServingClientError> {
        let Some(encoded) = encoded else {
            return Ok(());
        };
        let lease = DirectMutationLease::decode_le(&encoded)?;
        let parent_path = direct_parent_path(path).ok_or(CxlServingClientError::DirectMutation)?;
        let already_installed = self
            .direct_mutation_writers
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(&lease.parent)
            .is_some_and(|writer| writer.writer.lease() == lease);
        if already_installed {
            // An exact replay is not a replacement: preserve the writer's
            // inode/txid allocation cursors and any live OFD state.
            self.direct_mutation_parents
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?
                .insert(parent_path.to_owned(), lease.parent);
            return Ok(());
        }
        let writer = Arc::new(CachedDirectMutationWriter::new(DirectMutationWriter::open(
            self.lane.mapping_arc(),
            self.lane.region_layout(),
            lease,
        )?));
        let mut direct_reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if direct_reader.is_none() {
            *direct_reader = Some(Arc::new(DirectDirectoryReader::open(
                self.lane.mapping_arc(),
                self.lane.region_layout(),
                lease.authority_id,
                lease.format_generation,
            )?));
        }
        drop(direct_reader);
        if self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .values()
            .any(|state| {
                state.lock().map_or(true, |state| {
                    state.writer.writer.lease().lane_id == lease.lane_id
                })
            })
        {
            return Err(CxlServingClientError::DirectMutation);
        }
        let mut writers = self
            .direct_mutation_writers
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let replaced_parents = writers
            .iter()
            .filter_map(|(parent, existing)| {
                let existing = existing.writer.lease();
                (existing.lane_id == lease.lane_id).then_some((*parent, existing))
            })
            .collect::<Vec<_>>();
        if replaced_parents.iter().any(|(_, existing)| {
            existing.lease_generation >= lease.lease_generation
                || existing.start_sequence > lease.start_sequence
        }) {
            return Err(CxlServingClientError::DirectMutation);
        }
        for (parent, _) in &replaced_parents {
            writers.remove(parent);
        }
        writers.insert(lease.parent, writer);
        drop(writers);
        if !replaced_parents.is_empty() {
            let replaced = replaced_parents
                .iter()
                .map(|(parent, _)| *parent)
                .collect::<std::collections::HashSet<_>>();
            self.direct_mutation_parents
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?
                .retain(|_, parent| !replaced.contains(parent));
            self.direct_mutation_lease_replacements
                .fetch_add(1, Ordering::Relaxed);
        }
        self.direct_mutation_parents
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .insert(parent_path.to_owned(), lease.parent);
        self.direct_mutation_lease_installs
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn retain_mutation_publication(
        &self,
        identity: PayloadPublicationIdentity,
        pending: PendingMutationPublication,
    ) -> Result<(), CxlServingClientError> {
        let mut publications = self
            .pending_mutation_publications
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        match publications.entry(identity) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(pending);
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                Err(CxlServingClientError::DirectMutation)
            }
        }
    }

    fn pending_mutation_publication(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<PendingMutationPublication, CxlServingClientError> {
        self.pending_mutation_publications
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(&identity)
            .cloned()
            .ok_or(CxlServingClientError::DirectMutation)
    }

    fn finish_mutation_publication(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<(), CxlServingClientError> {
        self.pending_mutation_publications
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .remove(&identity)
            .ok_or(CxlServingClientError::DirectMutation)?;
        Ok(())
    }

    fn direct_mutation_writer(&self, parent: FileId) -> Option<Arc<CachedDirectMutationWriter>> {
        self.direct_mutation_writers
            .lock()
            .ok()
            .and_then(|writers| writers.get(&parent).cloned())
    }

    pub fn direct_mutation_publication_applied(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<bool, CxlServingClientError> {
        let (lane_id, lane_generation, record_sequence) = match identity {
            PayloadPublicationIdentity::LayoutEpoch(_) => return Ok(true),
            PayloadPublicationIdentity::DirectWriteRing {
                lane_id,
                lane_generation,
                record_sequence,
            } => {
                let ring = self
                    .direct_write_ring
                    .as_ref()
                    .ok_or(CxlServingClientError::DirectMutation)?;
                return Ok(ring.publication_applied(DirectWriteRingPublication {
                    lane_id,
                    lane_generation,
                    record_sequence,
                })?);
            }
            PayloadPublicationIdentity::DirectMutation {
                lane_id,
                lane_generation,
                record_sequence,
            } => (lane_id, lane_generation, record_sequence),
        };
        let writers = self
            .direct_mutation_writers
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let mut matches = writers.values().filter(|writer| {
            let lease = writer.writer.lease();
            lease.lane_id == lane_id && lease.lane_generation == lane_generation
        });
        let writer = matches
            .next()
            .ok_or(CxlServingClientError::DirectMutation)?;
        if matches.next().is_some() {
            return Err(CxlServingClientError::DirectMutation);
        }
        Ok(writer.writer.publication_applied(record_sequence)?)
    }

    async fn wait_direct_mutation_publication_applied(
        &self,
        identity: PayloadPublicationIdentity,
    ) -> Result<(), CxlServingClientError> {
        let mut started = None;
        let mut yields = 0u64;
        loop {
            if self.direct_mutation_publication_applied(identity)? {
                if let Some(started) = started {
                    self.direct_write_apply_waits
                        .fetch_add(1, Ordering::Relaxed);
                    self.direct_write_apply_wait_yields
                        .fetch_add(yields, Ordering::Relaxed);
                    self.direct_write_apply_wait_ns.fetch_add(
                        u64::try_from(Instant::now().duration_since(started).as_nanos())
                            .unwrap_or(u64::MAX),
                        Ordering::Relaxed,
                    );
                }
                return Ok(());
            }
            started.get_or_insert_with(Instant::now);
            yields = yields.saturating_add(1);
            tokio::task::yield_now().await;
        }
    }

    fn direct_mutation_writer_for_path(
        &self,
        path: &str,
    ) -> Option<(FileId, Arc<CachedDirectMutationWriter>)> {
        let parent_path = direct_parent_path(path)?;
        let parent = self
            .direct_mutation_parents
            .lock()
            .ok()?
            .get(parent_path)
            .copied()?;
        self.direct_mutation_writer(parent)
            .map(|writer| (parent, writer))
    }

    /// Forget exactly one authority-revoked membership.  Generation matching
    /// prevents a delayed observation of an old tombstone from evicting a
    /// newly installed lease for the same parent.  A clean mutation barrier
    /// is allowed to revoke only after the authority has observed no open
    /// direct OFDs, and the client repeats that invariant before dropping its
    /// cached writer.
    fn evict_revoked_direct_mutation_writer(
        &self,
        parent: FileId,
        lease_generation: u64,
    ) -> Result<bool, CxlServingClientError> {
        let live_ofd = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .values()
            .any(|state| {
                state.lock().map_or(true, |state| {
                    let lease = state.writer.writer.lease();
                    lease.parent == parent && lease.lease_generation == lease_generation
                })
            });
        if live_ofd {
            return Err(CxlServingClientError::DirectMutation);
        }
        let removed = {
            let mut writers = self
                .direct_mutation_writers
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?;
            match writers.get(&parent) {
                Some(writer) if writer.writer.lease().lease_generation == lease_generation => {
                    writers.remove(&parent);
                    true
                }
                _ => false,
            }
        };
        if removed {
            self.direct_mutation_parents
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?
                .retain(|_, cached_parent| *cached_parent != parent);
        }
        Ok(removed)
    }

    async fn wait_direct_metadata_membership(
        &self,
        parent: FileId,
    ) -> Result<(), CxlServingClientError> {
        let reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone()
            .ok_or(CxlServingClientError::DirectMutation)?;
        self.direct_metadata_membership_waits
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        // Readiness is a protocol state, not a guessed number of fast retries.
        // There is no admission, shard ticket or allocation guard across await.
        tokio::task::yield_now().await;
        while !reader.membership_ready(parent)? {
            tokio::task::yield_now().await;
        }
        self.direct_metadata_membership_wait_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        Ok(())
    }

    fn wait_direct_mutation_apply_progress(
        &self,
        lane_id: u32,
        observed_visible: u64,
        observed_applied: u64,
    ) -> Result<u64, CxlServingClientError> {
        let reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone()
            .ok_or(CxlServingClientError::DirectMutation)?;
        loop {
            let (visible, applied) = reader.lane_apply_progress(lane_id)?;
            if visible < observed_visible || applied < observed_applied {
                return Err(CxlServingClientError::DirectMutation);
            }
            if applied > observed_applied {
                return Ok(applied);
            }
            std::thread::yield_now();
        }
    }

    /// Read one path against the mutation overlay and immutable base beneath
    /// a single lane admission. A base result is accepted only after a second
    /// overlay validation, preventing a create racing the base traversal from
    /// being reported as absent or stale.
    fn direct_joint_metadata_read(
        &self,
        path: &str,
    ) -> Result<Option<DirectMetadataReadOutcome>, CxlServingClientError> {
        let Some(base_reader) = self.direct_metadata_reader.as_ref() else {
            return Ok(None);
        };
        let Some(parent_path) = direct_parent_path(path) else {
            return Ok(None);
        };
        let Some(name) = direct_basename(path) else {
            return Ok(None);
        };
        let parent = self
            .direct_mutation_parents
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(parent_path)
            .copied();
        let Some(parent) = parent else {
            return Ok(None);
        };
        let overlay_reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone();
        let Some(overlay_reader) = overlay_reader else {
            return Ok(None);
        };
        let admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let overlay_before = overlay_reader.lookup_admitted(&admission, parent, name.as_bytes())?;
        let overlay_metadata =
            |file: FileId,
             inode: legofs_common::serving_transport::direct_metadata::DirectInodeRecord|
             -> Result<DirectMetadataReadOutcome, CxlServingClientError> {
                let metadata = inode
                    .metadata
                    .to_metadata(file, file.home_authority)
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                Ok(DirectMetadataReadOutcome::Hit(metadata))
            };
        match overlay_before {
            DirectDirectoryLookupOutcome::Hit {
                file,
                inode,
                layout: Some(_),
                ..
            } => {
                self.direct_metadata_overlay_validated_hits
                    .fetch_add(1, Ordering::Relaxed);
                return overlay_metadata(file, inode).map(Some);
            }
            DirectDirectoryLookupOutcome::Hit {
                producer_lane_id,
                producer_record_sequence,
                producer_logical_sequence,
                file,
                inode,
                layout: None,
            } => {
                // A create-only overlay owns the dentry identity, but its
                // version-1 inode is only the zero-length create after-image.
                // A larger write may subsequently be committed through the
                // ordinary lifecycle path. In that case the immutable base
                // carries the newer authority-published inode while the
                // create marker remains the namespace identity proof.
                //
                // Read the base under the same admission, then prove that the
                // overlay entry did not change. Returning the create inode
                // immediately here used to resurrect size=0 after the hint
                // cache cooled, making IO500 rnd4K reads observe premature
                // EOF even though the lifecycle layout was published.
                let base = base_reader
                    .read_cold_admitted(&admission, path)
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                let overlay_after =
                    overlay_reader.lookup_admitted(&admission, parent, name.as_bytes())?;
                if overlay_after == DirectDirectoryLookupOutcome::MembershipChanging {
                    return Err(CxlServingClientError::MetadataMembershipChanging { parent });
                }
                if overlay_after
                    != (DirectDirectoryLookupOutcome::Hit {
                        producer_lane_id,
                        producer_record_sequence,
                        producer_logical_sequence,
                        file,
                        inode,
                        layout: None,
                    })
                {
                    return Err(CxlServingClientError::DirectMetadataSnapshotChanged);
                }
                return match base {
                    DirectMetadataReadOutcome::Hit(metadata)
                        if metadata.ino == file.local_ino
                            && match metadata.home_authority {
                                Some(authority) => {
                                    authority == file.home_authority
                                        && metadata.home_generation == file.home_generation
                                }
                                None => {
                                    file.home_authority == self.authority_id
                                        && file.home_generation == self.lane.format_generation()
                                }
                            } =>
                    {
                        Ok(Some(DirectMetadataReadOutcome::Hit(metadata)))
                    }
                    DirectMetadataReadOutcome::NotFound => {
                        self.direct_metadata_overlay_validated_hits
                            .fetch_add(1, Ordering::Relaxed);
                        overlay_metadata(file, inode).map(Some)
                    }
                    DirectMetadataReadOutcome::Fallback(reason) => {
                        Ok(Some(DirectMetadataReadOutcome::Fallback(reason)))
                    }
                    DirectMetadataReadOutcome::Hit(_) => {
                        Ok(Some(DirectMetadataReadOutcome::Fallback(
                            DirectMetadataFallbackReason::SnapshotChanged,
                        )))
                    }
                };
            }
            DirectDirectoryLookupOutcome::MembershipChanging => {
                return Err(CxlServingClientError::MetadataMembershipChanging { parent });
            }
            DirectDirectoryLookupOutcome::Retry => {
                return Err(CxlServingClientError::DirectMetadataSnapshotChanged);
            }
            DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                return Ok(Some(DirectMetadataReadOutcome::NotFound));
            }
            DirectDirectoryLookupOutcome::NotFound => {}
        }
        let base = base_reader
            .read_cold_admitted(&admission, path)
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        match overlay_reader.lookup_admitted(&admission, parent, name.as_bytes())? {
            DirectDirectoryLookupOutcome::Hit { file, inode, .. } => {
                self.direct_metadata_overlay_validated_hits
                    .fetch_add(1, Ordering::Relaxed);
                overlay_metadata(file, inode).map(Some)
            }
            DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                Ok(Some(DirectMetadataReadOutcome::NotFound))
            }
            DirectDirectoryLookupOutcome::NotFound => Ok(Some(base)),
            DirectDirectoryLookupOutcome::MembershipChanging => {
                return Err(CxlServingClientError::MetadataMembershipChanging { parent });
            }
            DirectDirectoryLookupOutcome::Retry => {
                Err(CxlServingClientError::DirectMetadataSnapshotChanged)
            }
        }
    }

    pub fn direct_create(
        &self,
        path: &str,
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectCreateOutcome, CxlServingClientError> {
        self.direct_create_with_origin(
            path,
            metadata,
            owner,
            ofd_id,
            DirectCreateOrigin::PreCommand,
        )
    }

    fn direct_create_with_origin(
        &self,
        path: &str,
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
        origin: DirectCreateOrigin,
    ) -> Result<DirectCreateOutcome, CxlServingClientError> {
        // One logical attempt may resume admission after observed A progress
        // without becoming a failed or fallback operation. Preserve the
        // existing outcome accounting.
        self.direct_create_attempts.fetch_add(1, Ordering::Relaxed);
        with_apply_credit_progress(
            "create",
            |lane_id, visible, applied| {
                self.wait_direct_mutation_apply_progress(lane_id, visible, applied)
            },
            || self.try_direct_create_with_origin(path, metadata, owner, ofd_id, origin),
        )
    }

    fn try_direct_create_with_origin(
        &self,
        path: &str,
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
        origin: DirectCreateOrigin,
    ) -> Result<DirectCreateOutcome, CxlServingClientError> {
        if owner == 0
            || ofd_id == 0
            || metadata.ino != 0
            || metadata.is_dir()
            || metadata.is_symlink()
            || metadata.size != 0
            || metadata.nlink != 1
        {
            self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
            self.direct_create_fallback_ineligible
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectCreateOutcome::Fallback);
        }
        // Mutation uses the same authority-local lifetime domain as direct
        // metadata. Publish admission before the first cached lease can lead
        // to a Gate, catalog, root or marker load, and hold it through final
        // writer revalidation/publication. A catalog close can therefore
        // reclaim or reinitialize this lane only after observing inactivity.
        let admission = match self.lane.enter_direct_metadata_read() {
            Ok(admission) => admission,
            Err(error) => {
                self.direct_create_errors.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "LEGOFS_DIRECT_CREATE_FAILED stage=read-admission path={:?} origin={:?} error={}",
                    path, origin, error,
                );
                return Err(CxlServingClientError::DirectMutation);
            }
        };
        let Some(base_reader) = self.direct_metadata_reader.as_ref() else {
            self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
            self.direct_create_fallback_ineligible
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectCreateOutcome::Fallback);
        };
        let Some((parent, writer)) = self.direct_mutation_writer_for_path(path) else {
            self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
            self.direct_create_fallback_no_parent_writer
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectCreateOutcome::Fallback);
        };
        if origin == DirectCreateOrigin::PreCommand {
            match writer.writer.lease_is_catalog_member() {
                Ok(false) => {
                    let lease = writer.writer.lease();
                    self.evict_revoked_direct_mutation_writer(parent, lease.lease_generation)?;
                    self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                    self.direct_create_fallback_no_parent_writer
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(DirectCreateOutcome::LeaseRevoked);
                }
                Ok(true) | Err(DirectMutationError::MembershipChanging) => {}
                Err(error) => return Err(error.into()),
            }
            // Both inode and record capacity only decrease within one lease
            // generation, and every create needs one inode plus its create and
            // terminal records. Report fixed exhaustion before consulting the
            // directory membership state; a concurrent catalog transition must
            // not mask the generation that the first SQE needs to retire.
            if let Some(outcome) = writer.exhausted_create_capacity()? {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                match outcome {
                    DirectCreateOutcome::RecordCapacityExhausted(_) => {
                        self.direct_create_fallback_record_exhausted
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    DirectCreateOutcome::LeaseCapacityExhausted(_) => {
                        self.direct_create_fallback_inode_exhausted
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    _ => unreachable!("capacity probe returned a non-capacity outcome"),
                }
                return Ok(outcome);
            }
        }
        let fast_participant = (origin == DirectCreateOrigin::PreCommand)
            .then(|| self.enter_direct_mutation_fast())
            .flatten();
        let command_waiting =
            origin == DirectCreateOrigin::PreCommand && fast_participant.is_none();
        let publication_reserved = writer.grant_publication_reserved.load(Ordering::Acquire);
        if origin == DirectCreateOrigin::PreCommand && (command_waiting || publication_reserved) {
            return Ok(DirectCreateOutcome::MembershipChanging);
        }
        let _publication = writer
            .publication_gate
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if origin == DirectCreateOrigin::PreCommand
            && writer.grant_publication_reserved.load(Ordering::Acquire)
        {
            return Ok(DirectCreateOutcome::MembershipChanging);
        }
        let consumed_grant_reservation = origin == DirectCreateOrigin::PostGrantRetry
            && writer
                .grant_publication_reserved
                .swap(false, Ordering::AcqRel);
        let result = (|| {
            let reader = self
                .direct_directory_reader
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?
                .clone()
                .ok_or(CxlServingClientError::DirectMutation)?;
            let name = direct_basename(path).ok_or(CxlServingClientError::DirectMutation)?;
            let result = match writer.create_if_absent(
                &reader,
                base_reader,
                &admission,
                path,
                name.as_bytes(),
                metadata,
                owner,
                ofd_id,
            ) {
                Ok(result) => result,
                Err(DirectMutationError::InvalidTransition)
                | Err(DirectMutationError::InvalidIdentity) => {
                    let lease = writer.writer.lease();
                    self.evict_revoked_direct_mutation_writer(parent, lease.lease_generation)?;
                    return Ok(DirectCreateOutcome::LeaseRevoked);
                }
                Err(error) => {
                    if !matches!(error, DirectMutationError::ApplyBackpressure { .. }) {
                        eprintln!(
                        "LEGOFS_DIRECT_CREATE_FAILED stage=create-if-absent path={:?} parent={:?} lane={} origin={:?} error={}",
                        path,
                        parent,
                        writer.writer.lease().lane_id,
                        origin,
                        error,
                        );
                    }
                    return Err(error.into());
                }
            };
            if let DirectCreateOutcome::Created(created) = &result {
                let lease = writer.writer.lease();
                let dentry = DentryKey::new(parent, name.as_bytes())
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                let state = Arc::new(Mutex::new(DirectMutationOFDState {
                    writer: Arc::clone(&writer),
                    dentry,
                    file: created.file,
                    metadata: created.metadata.clone(),
                    owner,
                    ofd_id,
                    ofd_token: direct_ofd_token(lease, created.file, owner, ofd_id)?,
                    version: 1,
                    first_version_eligible: true,
                }));
                if self
                    .direct_mutation_ofds
                    .lock()
                    .map_err(|_| CxlServingClientError::DirectMutation)?
                    .insert(ofd_id, state)
                    .is_some()
                {
                    return Err(CxlServingClientError::DirectMutation);
                }
                self.install_direct_created_write_pin(
                    &admission,
                    lease,
                    created.file,
                    owner,
                    ofd_id,
                    created.create_record_sequence,
                )?;
            }
            Ok(result)
        })();
        if consumed_grant_reservation
            && matches!(&result, Ok(DirectCreateOutcome::MembershipChanging))
        {
            writer
                .grant_publication_reserved
                .store(true, Ordering::Release);
        }
        match &result {
            Ok(DirectCreateOutcome::Created(_)) => {
                self.direct_create_hits.fetch_add(1, Ordering::Relaxed);
                match origin {
                    DirectCreateOrigin::PreCommand => {
                        self.direct_create_commands_elided
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    DirectCreateOrigin::PostGrantRetry => {
                        self.direct_create_post_grant_retry_hits
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            Ok(DirectCreateOutcome::Existing) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_create_fallback_existing
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(DirectCreateOutcome::Fallback) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                // create_if_absent has a writer and valid input, but cannot
                // prove namespace absence: unapplied tombstone or an
                // unavailable immutable-base read. This remains a normal
                // CXL command fallback, not a serving TCP fallback.
                self.direct_create_fallback_unproven_namespace
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(DirectCreateOutcome::RecordCapacityExhausted(_)) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_create_fallback_record_exhausted
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(DirectCreateOutcome::LeaseCapacityExhausted(_)) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_create_fallback_inode_exhausted
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(DirectCreateOutcome::MembershipChanging) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_create_fallback_no_parent_writer
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(DirectCreateOutcome::LeaseRevoked) => {
                self.direct_create_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_create_fallback_no_parent_writer
                    .fetch_add(1, Ordering::Relaxed);
            }
            Err(CxlServingClientError::ApplyBackpressure { .. }) => {}
            Err(error) => {
                self.direct_create_errors.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "LEGOFS_DIRECT_CREATE_FAILED stage=direct-create-final path={:?} parent={:?} lane={} origin={:?} error={}",
                    path,
                    parent,
                    writer.writer.lease().lane_id,
                    origin,
                    error,
                );
            }
        }
        result
    }

    async fn direct_create_after_grant(
        &self,
        path: &str,
        metadata: &Metadata,
        owner: u64,
        ofd_id: u64,
    ) -> Result<DirectCreateOutcome, CxlServingClientError> {
        loop {
            let result = self.direct_create_with_origin(
                path,
                metadata,
                owner,
                ofd_id,
                DirectCreateOrigin::PostGrantRetry,
            );
            match result {
                Ok(DirectCreateOutcome::MembershipChanging) => {
                    // The grant is already installed and the create command
                    // has not been published. Wait for the catalog's odd/even
                    // state to stabilize, then retry only the local direct
                    // publication. Resubmitting an authority SQE would
                    // duplicate a command whose input state has not changed.
                    let Some((parent, _)) = self.direct_mutation_writer_for_path(path) else {
                        return Err(CxlServingClientError::DirectMutation);
                    };
                    self.wait_direct_metadata_membership(parent).await?;
                }
                terminal => {
                    self.accept_direct_mutation_grant_handoff()?;
                    return terminal;
                }
            }
        }
    }

    /// Finish one server-published CQ-to-direct-publication handoff. Entering
    /// a fresh reader epoch before decrementing preserves continuous
    /// protection even when the publication attempt dropped its own epoch.
    fn accept_direct_mutation_grant_handoff(&self) -> Result<(), CxlServingClientError> {
        let admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if !admission
            .accept_direct_mutation_handoff()
            .map_err(|_| CxlServingClientError::DirectMutation)?
        {
            eprintln!("LEGOFS_DIRECT_MUTATION_HANDOFF_FAILED stage=client-accept reason=missing");
            return Err(CxlServingClientError::DirectMutation);
        }
        Ok(())
    }

    /// Publish a name tombstone without submitting an SQE. A shard guard
    /// serializes the proof against direct writers and against the authority's
    /// generic-mutation barrier. The target may be owned by this lane's
    /// overlay or by the jointly revalidated immutable base. Directories,
    /// hard links, unapplied peer publications, and live direct OFDs remain
    /// on the command path.
    fn direct_unlink_fallback(&self, reason: &AtomicU64) -> DirectUnlinkOutcome {
        self.direct_unlink_fallbacks.fetch_add(1, Ordering::Relaxed);
        reason.fetch_add(1, Ordering::Relaxed);
        DirectUnlinkOutcome::Fallback
    }

    pub fn direct_unlink(
        &self,
        path: &str,
        owner: u64,
    ) -> Result<DirectUnlinkOutcome, CxlServingClientError> {
        self.direct_unlink_with_apply_progress(path, owner, false)
    }

    fn direct_unlink_with_apply_progress(
        &self,
        path: &str,
        owner: u64,
        post_grant: bool,
    ) -> Result<DirectUnlinkOutcome, CxlServingClientError> {
        self.direct_unlink_attempts.fetch_add(1, Ordering::Relaxed);
        with_apply_credit_progress(
            "unlink",
            |lane_id, visible, applied| {
                self.wait_direct_mutation_apply_progress(lane_id, visible, applied)
            },
            || self.try_direct_unlink(path, owner, post_grant),
        )
    }

    async fn direct_unlink_after_grant(
        &self,
        path: &str,
        owner: u64,
    ) -> Result<DirectUnlinkOutcome, CxlServingClientError> {
        loop {
            let result = self.direct_unlink_with_apply_progress(path, owner, true);
            match result {
                Ok(DirectUnlinkOutcome::MembershipChanging) => {
                    let Some((parent, _)) = self.direct_mutation_writer_for_path(path) else {
                        return Err(CxlServingClientError::DirectMutation);
                    };
                    self.wait_direct_metadata_membership(parent).await?;
                }
                terminal => {
                    self.accept_direct_mutation_grant_handoff()?;
                    return terminal;
                }
            }
        }
    }

    fn try_direct_unlink(
        &self,
        path: &str,
        owner: u64,
        post_grant: bool,
    ) -> Result<DirectUnlinkOutcome, CxlServingClientError> {
        if owner == 0 {
            return Ok(self.direct_unlink_fallback(&self.direct_unlink_fallback_ineligible));
        }
        // Admission precedes every Gate/catalog/root/marker access and stays
        // live until after the new root is published.
        let admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let Some((parent, writer)) = self.direct_mutation_writer_for_path(path) else {
            return Ok(self.direct_unlink_fallback(&self.direct_unlink_fallback_no_parent_writer));
        };
        let fast_participant = (!post_grant)
            .then(|| self.enter_direct_mutation_fast())
            .flatten();
        if !post_grant && fast_participant.is_none() {
            if let Some(signal) = writer.exhausted_record_capacity(1)? {
                self.direct_unlink_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_unlink_fallback_record_capacity
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(DirectUnlinkOutcome::RecordCapacityExhausted(signal));
            }
            self.direct_unlink_membership_changing
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectUnlinkOutcome::MembershipChanging);
        }
        let _publication = writer
            .publication_gate
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if !post_grant && writer.grant_publication_reserved.load(Ordering::Acquire) {
            if let Some(signal) = writer.exhausted_record_capacity(1)? {
                self.direct_unlink_fallbacks.fetch_add(1, Ordering::Relaxed);
                self.direct_unlink_fallback_record_capacity
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(DirectUnlinkOutcome::RecordCapacityExhausted(signal));
            }
            self.direct_unlink_membership_changing
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectUnlinkOutcome::MembershipChanging);
        }
        let consumed_grant_reservation = post_grant
            && writer
                .grant_publication_reserved
                .swap(false, Ordering::AcqRel);
        let reader = self
            .direct_directory_reader
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .clone()
            .ok_or(CxlServingClientError::DirectMutation)?;
        let name = direct_basename(path).ok_or(CxlServingClientError::DirectMutation)?;
        let dentry = DentryKey::new(parent, name.as_bytes())
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let shard_guard = match writer.writer.lock_create(&dentry) {
            Ok(guard) => guard,
            Err(DirectMutationError::MembershipChanging) => {
                if consumed_grant_reservation {
                    writer
                        .grant_publication_reserved
                        .store(true, Ordering::Release);
                }
                self.direct_unlink_membership_changing
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(DirectUnlinkOutcome::MembershipChanging);
            }
            Err(DirectMutationError::InvalidTransition)
            | Err(DirectMutationError::InvalidIdentity) => {
                let lease = writer.writer.lease();
                self.evict_revoked_direct_mutation_writer(parent, lease.lease_generation)?;
                self.direct_unlink_lease_revoked
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(DirectUnlinkOutcome::LeaseRevoked);
            }
            Err(error) => return Err(error.into()),
        };
        #[derive(Clone, Copy)]
        enum UnlinkSource {
            LocalOverlay,
            PeerAppliedOverlay { logical_sequence: u64 },
            ImmutableBase,
        }
        let (file, direct_metadata, source) =
            match reader.lookup_admitted(&admission, parent, name.as_bytes())? {
                DirectDirectoryLookupOutcome::Hit {
                    producer_lane_id,
                    producer_record_sequence,
                    producer_logical_sequence,
                    file,
                    inode,
                    ..
                } => {
                    let applied =
                        reader.publication_applied(producer_lane_id, producer_record_sequence)?;
                    let source = if producer_lane_id == writer.writer.lease().lane_id {
                        UnlinkSource::LocalOverlay
                    } else if applied {
                        UnlinkSource::PeerAppliedOverlay {
                            logical_sequence: producer_logical_sequence,
                        }
                    } else {
                        return Ok(self
                            .direct_unlink_fallback(&self.direct_unlink_fallback_unapplied_peer));
                    };
                    (file, inode.metadata, source)
                }
                DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                    self.direct_unlink_not_found.fetch_add(1, Ordering::Relaxed);
                    return Ok(DirectUnlinkOutcome::NotFound);
                }
                DirectDirectoryLookupOutcome::Retry
                | DirectDirectoryLookupOutcome::MembershipChanging => {
                    if consumed_grant_reservation {
                        writer
                            .grant_publication_reserved
                            .store(true, Ordering::Release);
                    }
                    self.direct_unlink_membership_changing
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(DirectUnlinkOutcome::MembershipChanging);
                }
                DirectDirectoryLookupOutcome::NotFound => {
                    let Some(base_reader) = self.direct_metadata_reader.as_ref() else {
                        return Ok(self.direct_unlink_fallback(
                            &self.direct_unlink_fallback_base_unavailable,
                        ));
                    };
                    let base = base_reader
                        .read_cold_admitted(&admission, path)
                        .map_err(|_| CxlServingClientError::DirectMutation)?;
                    match reader.lookup_admitted(&admission, parent, name.as_bytes())? {
                        DirectDirectoryLookupOutcome::NotFound => {}
                        DirectDirectoryLookupOutcome::Tombstoned { .. } => {
                            self.direct_unlink_not_found.fetch_add(1, Ordering::Relaxed);
                            return Ok(DirectUnlinkOutcome::NotFound);
                        }
                        DirectDirectoryLookupOutcome::Retry
                        | DirectDirectoryLookupOutcome::MembershipChanging => {
                            if consumed_grant_reservation {
                                writer
                                    .grant_publication_reserved
                                    .store(true, Ordering::Release);
                            }
                            self.direct_unlink_membership_changing
                                .fetch_add(1, Ordering::Relaxed);
                            return Ok(DirectUnlinkOutcome::MembershipChanging);
                        }
                        DirectDirectoryLookupOutcome::Hit { .. } => {
                            return Ok(self.direct_unlink_fallback(
                                &self.direct_unlink_fallback_overlay_changed,
                            ));
                        }
                    }
                    let metadata = match base {
                        DirectMetadataReadOutcome::Hit(metadata) => metadata,
                        DirectMetadataReadOutcome::NotFound => {
                            self.direct_unlink_not_found.fetch_add(1, Ordering::Relaxed);
                            return Ok(DirectUnlinkOutcome::NotFound);
                        }
                        DirectMetadataReadOutcome::Fallback(_) => {
                            return Ok(self.direct_unlink_fallback(
                                &self.direct_unlink_fallback_base_unavailable,
                            ));
                        }
                    };
                    let file = FileId {
                        home_authority: metadata.home_authority.unwrap_or(self.authority_id),
                        home_generation: if metadata.home_authority.is_some() {
                            metadata.home_generation
                        } else {
                            self.lane.format_generation()
                        },
                        local_ino: metadata.ino,
                    };
                    let direct_metadata = DirectStatMetadata::from_metadata(&metadata)
                        .map_err(|_| CxlServingClientError::DirectMutation)?;
                    (file, direct_metadata, UnlinkSource::ImmutableBase)
                }
            };
        if direct_metadata.nlink != 1
            || direct_metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32
        {
            return Ok(self.direct_unlink_fallback(&self.direct_unlink_fallback_unsupported_target));
        }
        let ofds = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if ofds
            .values()
            .any(|state| state.lock().map_or(true, |state| state.file == file))
        {
            return Ok(self.direct_unlink_fallback(&self.direct_unlink_fallback_live_ofd));
        }
        let mut allocation = writer
            .allocation
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let lease = writer.writer.lease();
        if allocation.available_records(lease)? == 0 {
            // Capacity is fixed until catalog retirement. Carry the exact
            // generation on the original remove command so the authority can
            // park that SQE through rollover and return a fresh producer.
            self.direct_unlink_fallbacks.fetch_add(1, Ordering::Relaxed);
            self.direct_unlink_fallback_record_capacity
                .fetch_add(1, Ordering::Relaxed);
            return Ok(DirectUnlinkOutcome::RecordCapacityExhausted(
                DirectMutationCapacitySignal {
                    lane_id: lease.lane_id,
                    lease_generation: lease.lease_generation,
                },
            ));
        }
        let txid = TxId {
            coordinator_authority: lease.authority_id,
            coordinator_generation: lease.format_generation,
            sequence: allocation.next_txid_sequence,
        };
        let prepared_result = match source {
            UnlinkSource::ImmutableBase => writer.writer.prepare_unlink_from_base(
                &shard_guard,
                &dentry,
                file,
                direct_metadata,
                txid,
                owner,
            ),
            UnlinkSource::PeerAppliedOverlay { logical_sequence } => {
                writer.writer.prepare_unlink_from_applied_overlay(
                    &shard_guard,
                    &dentry,
                    file,
                    direct_metadata,
                    logical_sequence,
                    txid,
                    owner,
                )
            }
            UnlinkSource::LocalOverlay => {
                writer
                    .writer
                    .prepare_unlink(&shard_guard, &dentry, file, txid, owner)
            }
        };
        let prepared = match prepared_result {
            Ok(prepared) => prepared,
            Err(DirectMutationError::InvalidTransition)
            | Err(DirectMutationError::InvalidIdentity) => {
                drop(allocation);
                drop(ofds);
                drop(shard_guard);
                self.evict_revoked_direct_mutation_writer(parent, lease.lease_generation)?;
                self.direct_unlink_lease_revoked
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(DirectUnlinkOutcome::LeaseRevoked);
            }
            Err(error) => return Err(error.into()),
        };
        let sealed = writer.writer.seal_unlink(prepared)?;
        writer.writer.publish_unlink_visible(&shard_guard, sealed)?;
        allocation.next_txid_sequence = allocation
            .next_txid_sequence
            .checked_add(1)
            .ok_or(CxlServingClientError::DirectMutation)?;
        self.direct_unlink_commands_elided
            .fetch_add(1, Ordering::Relaxed);
        match source {
            UnlinkSource::ImmutableBase => {
                self.direct_unlink_base_commands_elided
                    .fetch_add(1, Ordering::Relaxed);
            }
            UnlinkSource::PeerAppliedOverlay { .. } => {
                self.direct_unlink_peer_applied_commands_elided
                    .fetch_add(1, Ordering::Relaxed);
            }
            UnlinkSource::LocalOverlay => {}
        }
        Ok(DirectUnlinkOutcome::Removed)
    }

    pub fn has_direct_mutation_ofd(&self, file_id: u64, owner: u64, ofd_id: u64) -> bool {
        self.direct_mutation_ofds
            .lock()
            .ok()
            .and_then(|ofds| ofds.get(&ofd_id).cloned())
            .and_then(|state| {
                state.lock().ok().map(|state| {
                    state.file.local_ino == file_id
                        && state.owner == owner
                        && state.ofd_id == ofd_id
                })
            })
            .unwrap_or(false)
    }

    fn direct_write_delta_ofd(
        &self,
        file_id: u64,
        owner: u64,
        required_records: u64,
    ) -> Option<u64> {
        if required_records == 0 {
            return None;
        }
        if self
            .direct_write_ring
            .as_ref()
            .is_some_and(|ring| required_records <= ring.capacity())
        {
            let pins = self.direct_write_pins.lock().ok()?;
            let mut matches = pins.values().filter_map(|pin| {
                (pin.record.state
                    == legofs_common::serving_transport::direct_ofd::DirectOfdPinState::Live
                    && pin.record.file.local_ino == file_id
                    && pin.record.owner == owner)
                    .then_some(pin.record.ofd_id)
            });
            if let Some(ofd_id) = matches.next().filter(|_| matches.next().is_none()) {
                self.direct_write_delta_eligibility_checks
                    .fetch_add(1, Ordering::Relaxed);
                return Some(ofd_id);
            }
        }
        let ofds = self.direct_mutation_ofds.lock().ok()?;
        let mut matches = ofds.values().filter_map(|state| {
            let state = state.lock().ok()?;
            (state.file.local_ino == file_id
                && state.owner == owner
                && state
                    .writer
                    .exhausted_record_capacity(required_records)
                    .ok()
                    .flatten()
                    .is_none())
            .then_some(state.ofd_id)
        });
        let result = matches.next().filter(|_| matches.next().is_none());
        self.direct_write_delta_eligibility_checks
            .fetch_add(1, Ordering::Relaxed);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn direct_publish_write_delta(
        &self,
        cred: &Cred,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        new_file_size: u64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<Option<PayloadPublicationIdentity>, CxlServingClientError> {
        let ring_pin = self
            .direct_write_pins
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .get(&ofd_id)
            .copied()
            .filter(|pin| {
                pin.record.file.local_ino == file_id
                    && pin.record.owner == owner
                    && pin.record.ofd_id == ofd_id
                    && grant.lease.owner == owner
            });
        if let (Some(ring), Some(pin)) = (self.direct_write_ring.as_ref(), ring_pin) {
            // Serialize the one logical producer before observing reclaim.
            // Capacity is an authority-owned state transition, not a timed
            // publication retry. Once this guard observes one credit, no
            // peer producer can consume it before this record reaches V.
            let _producer = self.direct_write_publication_gate.lock().await;
            loop {
                let still_live = self
                    .direct_write_pins
                    .lock()
                    .map_err(|_| CxlServingClientError::DirectMutation)?
                    .get(&ofd_id)
                    .is_some_and(|current| *current == pin);
                if !still_live {
                    return Err(CxlServingClientError::DirectMutation);
                }
                if ring.has_capacity(1)? {
                    break;
                }
                tokio::task::yield_now().await;
            }
            // Direct publication bypasses SQ/CQ, but it still mutates the
            // client endpoint. Share the endpoint gate with persistence
            // handoff so a request cannot race a half-published V record.
            let published = {
                let _endpoint = self.call_gate.lock().await;
                ring.publish(
                    pin,
                    cred.uid,
                    cred.gid,
                    grant,
                    file_range,
                    dirty_span,
                    new_file_size,
                    zero_initialized,
                    writer_persisted,
                )
            };
            match published {
                Ok(publication) => {
                    self.direct_write_delta_publications
                        .fetch_add(1, Ordering::Relaxed);
                    self.direct_write_ring_publications
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(publication.payload_identity()));
                }
                Err(error) => {
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_RING_CLIENT_PUBLISH_FAILED lane={} file={} ofd={} op={} error={:?}",
                        self.lane.lane_id(),
                        file_id,
                        ofd_id,
                        grant.lease.op_id,
                        error,
                    );
                    return Err(error.into());
                }
            }
        }
        with_apply_credit_progress(
            "write-delta",
            |lane_id, visible, applied| {
                self.wait_direct_mutation_apply_progress(lane_id, visible, applied)
            },
            || {
                let ofds = self
                    .direct_mutation_ofds
                    .lock()
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                let Some(state) = ofds.get(&ofd_id).cloned() else {
                    return Ok(None);
                };
                let mut state = state
                    .lock()
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                if state.file.local_ino != file_id
                    || state.owner != owner
                    || state.ofd_id != ofd_id
                    || grant.lease.owner != owner
                {
                    return Err(CxlServingClientError::DirectMutation);
                }
                let identity = state.writer.publish_write_delta(
                    &state,
                    grant,
                    file_range,
                    dirty_span,
                    new_file_size,
                    zero_initialized,
                    writer_persisted,
                )?;
                if !writer_persisted {
                    self.retain_mutation_publication(
                        identity,
                        PendingMutationPublication::WriteDelta(Arc::clone(&state.writer)),
                    )?;
                }
                state.first_version_eligible = false;
                if new_file_size != 0 {
                    state.metadata.size = usize::try_from(new_file_size)
                        .map_err(|_| CxlServingClientError::DirectMutation)?;
                }
                self.direct_write_delta_publications
                    .fetch_add(1, Ordering::Relaxed);
                Ok(Some(identity))
            },
        )
    }

    fn publish_direct_write_proof(
        &self,
        receipt: HostPersistReceipt,
    ) -> Result<bool, CxlServingClientError> {
        receipt
            .validate()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let (lane_id, lane_generation, record_sequence) = match receipt.ticket.publication_identity
        {
            PayloadPublicationIdentity::DirectWriteRing {
                lane_id,
                lane_generation,
                record_sequence,
            } => {
                let ring = self
                    .direct_write_ring
                    .as_ref()
                    .ok_or(CxlServingClientError::DirectMutation)?;
                if lane_id != self.lane.lane_id() || lane_generation != self.lane.lane_generation()
                {
                    return Err(CxlServingClientError::DirectMutation);
                }
                ring.publish_proof(DirectWriteProofCell {
                    record_sequence,
                    provider_generation: receipt.provider_generation,
                    completion_sequence: receipt.completion_sequence,
                    evidence_digest: receipt.evidence_digest,
                })?;
                self.direct_write_proofs_published
                    .fetch_add(1, Ordering::Relaxed);
                self.direct_write_ring_proofs_published
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(true);
            }
            PayloadPublicationIdentity::DirectMutation {
                lane_id,
                lane_generation,
                record_sequence,
            } => (lane_id, lane_generation, record_sequence),
            PayloadPublicationIdentity::LayoutEpoch(_) => {
                return Err(CxlServingClientError::DirectMutation)
            }
        };
        let pending = self.pending_mutation_publication(receipt.ticket.publication_identity)?;
        let PendingMutationPublication::WriteDelta(writer) = pending else {
            self.finish_mutation_publication(receipt.ticket.publication_identity)?;
            return Ok(false);
        };
        let lease = writer.writer.lease();
        if lease.lane_id != lane_id || lease.lane_generation != lane_generation {
            return Err(CxlServingClientError::DirectMutation);
        }
        writer.writer.publish_write_proof(DirectWriteProofCell {
            record_sequence,
            provider_generation: receipt.provider_generation,
            completion_sequence: receipt.completion_sequence,
            evidence_digest: receipt.evidence_digest,
        })?;
        self.finish_mutation_publication(receipt.ticket.publication_identity)?;
        self.direct_write_proofs_published
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    fn direct_write_disposition(
        &self,
        receipt: &HostPersistReceipt,
    ) -> Result<Option<DirectWriteDisposition>, CxlServingClientError> {
        receipt
            .validate()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if let PayloadPublicationIdentity::DirectWriteRing {
            lane_id,
            lane_generation,
            record_sequence,
        } = receipt.ticket.publication_identity
        {
            let ring = self
                .direct_write_ring
                .as_ref()
                .ok_or(CxlServingClientError::DirectMutation)?;
            let disposition = ring
                .write_disposition_at(DirectWriteRingPublication {
                    lane_id,
                    lane_generation,
                    record_sequence,
                })
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_WRITE_RING_DISPOSITION_ERROR lane={lane_id} generation={lane_generation} sequence={record_sequence} snapshot={:?} error={error:?}",
                        ring.snapshot(),
                    );
                    error
                })?;
            match disposition {
                Some(DirectWriteDisposition::WriterProofRequired) => {
                    self.direct_write_proof_required
                        .fetch_add(1, Ordering::Relaxed);
                }
                Some(DirectWriteDisposition::ProofNotRequired) => {
                    self.direct_write_proof_not_required
                        .fetch_add(1, Ordering::Relaxed);
                }
                None => {}
            }
            return Ok(disposition);
        }
        let PayloadPublicationIdentity::DirectMutation {
            lane_id,
            lane_generation,
            record_sequence,
        } = receipt.ticket.publication_identity
        else {
            return Ok(Some(DirectWriteDisposition::WriterProofRequired));
        };
        let pending = self.pending_mutation_publication(receipt.ticket.publication_identity)?;
        let PendingMutationPublication::WriteDelta(writer) = pending else {
            return Ok(Some(DirectWriteDisposition::WriterProofRequired));
        };
        let lease = writer.writer.lease();
        if lease.lane_id != lane_id || lease.lane_generation != lane_generation {
            return Err(CxlServingClientError::DirectMutation);
        }
        let diagnostic = |stage: &str, error: DirectMutationError| {
            eprintln!("{}", format!("LEGOFS_MUTATION_DISPOSITION_ERROR stage={stage} lane={lane_id} generation={lane_generation} sequence={record_sequence} lease={:?} error={error:?}", writer.writer.lease()));
            error
        };
        let disposition = writer
            .writer
            .write_disposition_at(record_sequence)
            .map_err(|error| diagnostic("disposition-cell", error))?;
        match disposition {
            Some(disposition) => match disposition {
                DirectWriteDisposition::WriterProofRequired => {
                    self.direct_write_proof_required
                        .fetch_add(1, Ordering::Relaxed);
                }
                DirectWriteDisposition::ProofNotRequired => {
                    self.finish_mutation_publication(receipt.ticket.publication_identity)?;
                    self.direct_write_proof_not_required
                        .fetch_add(1, Ordering::Relaxed);
                }
            },
            None => {
                static PENDING: AtomicU64 = AtomicU64::new(0);
                let occurrence = PENDING.fetch_add(1, Ordering::Relaxed) + 1;
                if occurrence.is_power_of_two() {
                    let (visible, applied) = writer.writer.apply_progress()?;
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_DISPOSITION_PENDING lane={} sequence={} visible={} applied={} occurrence={}",
                        lane_id, record_sequence, visible, applied, occurrence
                    );
                }
            }
        }
        Ok(disposition)
    }

    fn direct_first_version_eligible(&self, file_id: u64, owner: u64, ofd_id: u64) -> bool {
        self.direct_mutation_ofds
            .lock()
            .ok()
            .and_then(|ofds| ofds.get(&ofd_id).cloned())
            .and_then(|state| {
                state.lock().ok().map(|state| {
                    state.file.local_ino == file_id
                        && state.owner == owner
                        && state.ofd_id == ofd_id
                        && state.first_version_eligible
                })
            })
            .unwrap_or(false)
    }

    fn begin_authoritative_write(
        &self,
        file_id: u64,
        owner: u64,
    ) -> Result<(), CxlServingClientError> {
        let ofds = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        for state in ofds.values() {
            let mut state = state
                .lock()
                .map_err(|_| CxlServingClientError::DirectMutation)?;
            if state.file.local_ino == file_id && state.owner == owner {
                state.first_version_eligible = false;
            }
        }
        Ok(())
    }

    fn complete_direct_generic_close_handoff(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        _path: &str,
    ) -> Result<bool, CxlServingClientError> {
        let mut ofds = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let Some(state) = ofds.get(&ofd_id).cloned() else {
            return Ok(false);
        };
        let state = state
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if state.file.local_ino != file_id || state.owner != owner || state.ofd_id != ofd_id {
            return Err(CxlServingClientError::DirectMutation);
        }
        state
            .writer
            .allocation
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .complete_terminal()?;
        drop(state);
        ofds.remove(&ofd_id);
        drop(ofds);
        self.release_direct_created_write_pin(ofd_id)?;
        self.direct_mutation_generic_close_handoffs
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    pub fn direct_release_empty_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, CxlServingClientError> {
        with_apply_credit_progress(
            "empty-close",
            |lane_id, visible, applied| {
                self.wait_direct_mutation_apply_progress(lane_id, visible, applied)
            },
            || self.try_direct_release_empty_file(file_id, owner, ofd_id),
        )
    }

    fn try_direct_release_empty_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, CxlServingClientError> {
        let _admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let mut ofds = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let Some(state) = ofds.get(&ofd_id).cloned() else {
            return Ok(false);
        };
        let state_guard = state
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if state_guard.file.local_ino != file_id
            || state_guard.owner != owner
            || state_guard.ofd_id != ofd_id
            || state_guard.metadata.size != 0
        {
            return Err(CxlServingClientError::DirectMutation);
        }
        state_guard.writer.release_empty_file(&state_guard)?;
        drop(state_guard);
        if !ofds
            .get(&ofd_id)
            .is_some_and(|current| Arc::ptr_eq(current, &state))
        {
            return Err(CxlServingClientError::DirectMutation);
        }
        ofds.remove(&ofd_id);
        drop(ofds);
        self.release_direct_created_write_pin(ofd_id)?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn direct_finalize_small_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        final_size: usize,
        mtime: i64,
        ctime: i64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<Option<PayloadPublicationIdentity>, CxlServingClientError> {
        with_apply_credit_progress(
            "small-close",
            |lane_id, visible, applied| {
                self.wait_direct_mutation_apply_progress(lane_id, visible, applied)
            },
            || {
                self.try_direct_finalize_small_file(
                    file_id,
                    owner,
                    ofd_id,
                    grant,
                    file_range,
                    dirty_span,
                    final_size,
                    mtime,
                    ctime,
                    zero_initialized,
                    writer_persisted,
                )
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn try_direct_finalize_small_file(
        &self,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        final_size: usize,
        mtime: i64,
        ctime: i64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<Option<PayloadPublicationIdentity>, CxlServingClientError> {
        let _admission = self
            .lane
            .enter_direct_metadata_read()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let mut ofds = self
            .direct_mutation_ofds
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        let state = ofds.get(&ofd_id).cloned();
        let Some(state) = state else {
            return Ok(None);
        };
        let state_guard = state
            .lock()
            .map_err(|_| CxlServingClientError::DirectMutation)?;
        if state_guard.file.local_ino != file_id
            || state_guard.owner != owner
            || state_guard.ofd_id != ofd_id
            || grant.lease.owner != owner
        {
            return Err(CxlServingClientError::DirectMutation);
        }
        if !state_guard.first_version_eligible {
            return Ok(None);
        }
        let publication_identity = state_guard.writer.finalize_small_file(
            &state_guard,
            grant,
            file_range,
            dirty_span,
            final_size,
            mtime,
            ctime,
            zero_initialized,
            writer_persisted,
        )?;
        if !writer_persisted {
            self.retain_mutation_publication(
                publication_identity,
                PendingMutationPublication::FileVersion,
            )?;
        }
        drop(state_guard);
        if !ofds
            .get(&ofd_id)
            .is_some_and(|current| Arc::ptr_eq(current, &state))
        {
            return Err(CxlServingClientError::DirectMutation);
        }
        ofds.remove(&ofd_id);
        drop(ofds);
        self.release_direct_created_write_pin(ofd_id)?;
        Ok(Some(publication_identity))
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
        let context = self.observer.begin_root(RootSyscallFamily::Other);
        let response = self.call_encoded(context, opcode, body).await?;
        Ok(decode_recovery_response(&response)?)
    }

    async fn call_encoded(
        &self,
        context: ObservationContext,
        opcode: u16,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, CxlServingClientError> {
        let gate_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::CallGateWait,
                kind: ObservationKind::Wait,
            },
        );
        let gate_started = Instant::now();
        let _call = self.call_gate.lock().await;
        self.call_gate_wait_ns
            .fetch_add(elapsed_ns(gate_started), Ordering::Relaxed);
        gate_scope.finish(ObservationResult::Success, 1, 0);
        self.call_encoded_while_locked(context, opcode, body, &_call)
            .await
    }

    async fn call_encoded_while_locked(
        &self,
        context: ObservationContext,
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
        let identity = self.request_identity(request_id, op_id);
        let request_context = self.observer.bind_request_context(context, identity);
        self.syscall_prepare_ns
            .fetch_add(elapsed_ns(prepare_started), Ordering::Relaxed);
        self.observer.record(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::SqCreditObserve,
                kind: ObservationKind::Counter,
            },
            ObservationResult::Success,
            1,
            body.len() as u64,
        );
        let publish_scope = self.observer.scope(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::SqPublish,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let publish_started = Instant::now();
        let submission = self.lane.submit(sqe, &body);
        self.sq_publish_ns
            .fetch_add(elapsed_ns(publish_started), Ordering::Relaxed);
        publish_scope.finish(
            if submission.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            body.len() as u64,
        );
        let sequence = submission?;
        self.sqe_submitted.fetch_add(1, Ordering::Relaxed);
        opcode_counter.fetch_add(1, Ordering::Relaxed);
        self.observer
            .record_request(request_context, identity, RequestEdge::Submit);

        // A scheduling yield is not a timeout. The SQ slot and lane remain
        // owned until a matching CQE arrives or generation validation fails.
        let remote_scope = self.observer.scope(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::TransportRemoteWait,
                kind: ObservationKind::Parent,
            },
        );
        let cq_wait_started = Instant::now();
        let mut empty_polls = 0u32;
        let mut poll_calls = 0u64;
        let mut active_poll_ns = 0u64;
        let mut sleep_calls = 0u64;
        let mut requested_sleep_ns = 0u64;
        let mut actual_sleep_ns = 0u64;
        let mut last_empty_poll = None;
        let completion_result: Result<_, CxlServingClientError> = loop {
            let active_started = request_context.duration_sampled.then(Instant::now);
            let polled = self.lane.poll_completion();
            if let Some(started) = active_started {
                active_poll_ns = active_poll_ns.saturating_add(elapsed_ns(started));
            }
            poll_calls = poll_calls.saturating_add(1);
            match polled {
                Ok(Some(completion)) => break Ok(completion),
                Ok(None) => {}
                Err(error) => break Err(error.into()),
            }
            empty_polls = empty_polls.saturating_add(1);
            self.cq_empty_polls.fetch_add(1, Ordering::Relaxed);
            last_empty_poll = request_context.duration_sampled.then(Instant::now);
            if empty_polls < CQ_SPIN_POLLS {
                self.cq_spin_polls.fetch_add(1, Ordering::Relaxed);
                std::hint::spin_loop();
            } else {
                sleep_calls = sleep_calls.saturating_add(1);
                if cq_stall_diagnostic_checkpoint(sleep_calls) {
                    // OS-clock reads are deliberately sparse; a slow provider
                    // must not turn each empty poll into another timed fence.
                    let elapsed = cq_wait_started.elapsed();
                    if elapsed >= Duration::from_secs(10) || sleep_calls == 100_000 {
                        let line = format!(
                            "LEGOFS_CXL_CQ_STALL authority={} lane={} opcode={} request_id={} poll_calls={} sleep_calls={} elapsed_ns={}\n",
                            self.authority_id,
                            self.lane.lane_id(),
                            opcode,
                            request_id,
                            poll_calls,
                            sleep_calls,
                            elapsed.as_nanos(),
                        );
                        let _ = std::io::Write::write_all(
                            &mut std::io::stderr().lock(),
                            line.as_bytes(),
                        );
                    }
                }
                let sleep_started = request_context.duration_sampled.then(Instant::now);
                match self.cq_wait_mode {
                    CqWaitMode::TimerSleep => {
                        self.cq_timer_sleeps.fetch_add(1, Ordering::Relaxed);
                        requested_sleep_ns = requested_sleep_ns.saturating_add(10_000);
                        tokio::time::sleep(Duration::from_micros(10)).await;
                    }
                    CqWaitMode::CooperativeYield => {
                        self.cq_cooperative_yields.fetch_add(1, Ordering::Relaxed);
                        tokio::task::yield_now().await;
                    }
                }
                if let Some(started) = sleep_started {
                    actual_sleep_ns = actual_sleep_ns.saturating_add(elapsed_ns(started));
                }
            }
        };
        let cq_wait_elapsed = elapsed_ns(cq_wait_started);
        self.cq_wait_ns
            .fetch_add(cq_wait_elapsed, Ordering::Relaxed);
        self.cq_wait_ns_by_opcode[usize::from(opcode)]
            .fetch_add(cq_wait_elapsed, Ordering::Relaxed);
        let completion_result_code = if completion_result.is_ok() {
            ObservationResult::Success
        } else {
            ObservationResult::Error
        };
        self.observer.record_duration(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::CqActivePoll,
                kind: ObservationKind::ExclusiveWork,
            },
            completion_result_code,
            active_poll_ns,
            poll_calls,
            0,
        );
        self.observer.record_duration(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::CqSleep,
                kind: ObservationKind::Wait,
            },
            completion_result_code,
            actual_sleep_ns,
            sleep_calls,
            requested_sleep_ns,
        );
        let completion = match completion_result {
            Ok(completion) => completion,
            Err(error) => {
                remote_scope.finish(ObservationResult::Error, 1, 0);
                return Err(error);
            }
        };
        let had_empty_poll = last_empty_poll.is_some();
        let detection_bound_ns = last_empty_poll.map(elapsed_ns).unwrap_or(0);
        self.observer.record_duration(
            request_context,
            ObservationKey {
                component: ComponentId::CxlClientTransport,
                stage: StageId::CqDetectionBound,
                kind: ObservationKind::Wait,
            },
            ObservationResult::Success,
            detection_bound_ns,
            u64::from(had_empty_poll),
            0,
        );
        if completion.absolute_sequence != sequence {
            remote_scope.finish(
                ObservationResult::Error,
                1,
                completion.response.len() as u64,
            );
            return Err(CxlServingClientError::CompletionSequence);
        }
        self.cqe_consumed.fetch_add(1, Ordering::Relaxed);
        self.observer
            .record_request(request_context, identity, RequestEdge::Consume);
        let completion_result_code =
            if completion.cqe.disposition == CompletionDisposition::Completed {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            };
        remote_scope.finish(completion_result_code, 1, completion.response.len() as u64);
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

    fn record_direct_metadata_fallback(&self, reason: DirectMetadataFallbackReason, path: &str) {
        self.direct_metadata_fallback_commands
            .fetch_add(1, Ordering::Relaxed);
        self.direct_metadata_fallback_reasons[reason.index()].fetch_add(1, Ordering::Relaxed);
        let mpi_rank =
            legofs_common::env_compat::var("OMPI_COMM_WORLD_RANK").unwrap_or_else(|_| "unknown".to_owned());
        eprintln!(
            "legofs_direct_metadata_fallback mpi_rank={} lane={} reason={} path={:?}",
            mpi_rank,
            self.lane.lane_id(),
            reason.as_str(),
            path
        );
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
        let cq_wait_ns_by_opcode = self
            .cq_wait_ns_by_opcode
            .iter()
            .enumerate()
            .filter_map(|(opcode, wait_ns)| {
                let wait_ns = wait_ns.load(Ordering::Relaxed);
                (wait_ns != 0).then_some((opcode as u16, wait_ns))
            })
            .collect();
        let direct_metadata_fallback_reasons = DirectMetadataFallbackReason::ALL
            .iter()
            .copied()
            .filter_map(|reason| {
                let count =
                    self.direct_metadata_fallback_reasons[reason.index()].load(Ordering::Relaxed);
                (count != 0).then_some((reason.as_str(), count))
            })
            .collect();
        let direct_write_ring_state = match (self.lane_role, self.direct_write_ring.as_ref()) {
            (ServingLaneRole::CLIENT_FS, Some(ring)) => Some(
                ring.snapshot()
                    .map_err(|_| ServingTransportError::Protocol)?,
            ),
            (ServingLaneRole::CLIENT_FS, None) | (_, Some(_)) => {
                return Err(ServingTransportError::Protocol);
            }
            (_, None) => None,
        };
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
            namespace_file_reads: self.namespace_file_reads.snapshot(),
            namespace_read_mapping_pool: self
                .namespace_read_pool
                .as_ref()
                .map(|pool| pool.stats().map_err(|_| ServingTransportError::Protocol))
                .transpose()?,
            sqe_submitted: self.sqe_submitted.load(Ordering::Relaxed),
            cqe_consumed: self.cqe_consumed.load(Ordering::Relaxed),
            shared_sequences: self.lane.sequence_snapshot()?,
            persistence_handoff: self.lane.persistence_handoff_snapshot()?,
            persistence_handoff_requests: self.persistence_handoff_requests.load(Ordering::Relaxed),
            persistence_handoff_grants: self.persistence_handoff_grants.load(Ordering::Relaxed),
            persistence_handoff_releases: self.persistence_handoff_releases.load(Ordering::Relaxed),
            persistence_handoff_wait_ns: self.persistence_handoff_wait_ns.load(Ordering::Relaxed),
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
            batched_close_commands: self.batched_close_commands.load(Ordering::Relaxed),
            batched_close_items: self.batched_close_items.load(Ordering::Relaxed),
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
            direct_metadata_fallback_reasons,
            direct_metadata_commands_elided: self
                .direct_metadata_commands_elided
                .load(Ordering::Relaxed),
            direct_metadata_overlay_validated_hits: self
                .direct_metadata_overlay_validated_hits
                .load(Ordering::Relaxed),
            direct_metadata_membership_waits: self
                .direct_metadata_membership_waits
                .load(Ordering::Relaxed),
            direct_metadata_membership_wait_ns: self
                .direct_metadata_membership_wait_ns
                .load(Ordering::Relaxed),
            direct_metadata_read_ns: self.direct_metadata_read_ns.load(Ordering::Relaxed),
            direct_metadata_gate_loads: direct_read_audit.gate_loads,
            direct_metadata_root_loads: direct_read_audit.root_loads,
            direct_metadata_dentry_cell_loads: direct_read_audit.dentry_cell_loads,
            direct_metadata_inode_record_loads: direct_read_audit.inode_record_loads,
            direct_metadata_unstable_read_retries: direct_read_audit.unstable_read_retries,
            direct_metadata_unstable_read_recoveries: direct_read_audit.unstable_read_recoveries,
            direct_metadata_unstable_read_exhaustions: direct_read_audit.unstable_read_exhaustions,
            direct_metadata_unstable_root_unavailable: direct_read_audit.unstable_root_unavailable,
            direct_metadata_unstable_dentry_decode: direct_read_audit.unstable_dentry_decode,
            direct_metadata_unstable_inode_decode: direct_read_audit.unstable_inode_decode,
            direct_metadata_unstable_snapshot_changed: direct_read_audit.unstable_snapshot_changed,
            direct_mutation_lease_installs: self
                .direct_mutation_lease_installs
                .load(Ordering::Relaxed),
            direct_mutation_lease_replacements: self
                .direct_mutation_lease_replacements
                .load(Ordering::Relaxed),
            direct_mutation_generic_close_handoffs: self
                .direct_mutation_generic_close_handoffs
                .load(Ordering::Relaxed),
            direct_write_delta_eligibility_checks: self
                .direct_write_delta_eligibility_checks
                .load(Ordering::Relaxed),
            direct_write_delta_eligible_windows: self
                .direct_write_delta_eligible_windows
                .load(Ordering::Relaxed),
            direct_write_delta_eligible_records: self
                .direct_write_delta_eligible_records
                .load(Ordering::Relaxed),
            direct_write_delta_publications: self
                .direct_write_delta_publications
                .load(Ordering::Relaxed),
            direct_write_ring_publications: self
                .direct_write_ring_publications
                .load(Ordering::Relaxed),
            direct_write_ring_state,
            direct_write_apply_waits: self.direct_write_apply_waits.load(Ordering::Relaxed),
            direct_write_apply_wait_yields: self
                .direct_write_apply_wait_yields
                .load(Ordering::Relaxed),
            direct_write_apply_wait_ns: self.direct_write_apply_wait_ns.load(Ordering::Relaxed),
            direct_write_proof_required: self.direct_write_proof_required.load(Ordering::Relaxed),
            direct_write_proof_not_required: self
                .direct_write_proof_not_required
                .load(Ordering::Relaxed),
            direct_write_proofs_published: self
                .direct_write_proofs_published
                .load(Ordering::Relaxed),
            direct_write_ring_proofs_published: self
                .direct_write_ring_proofs_published
                .load(Ordering::Relaxed),
            direct_create_attempts: self.direct_create_attempts.load(Ordering::Relaxed),
            direct_create_hits: self.direct_create_hits.load(Ordering::Relaxed),
            direct_create_fallbacks: self.direct_create_fallbacks.load(Ordering::Relaxed),
            direct_create_commands_elided: self
                .direct_create_commands_elided
                .load(Ordering::Relaxed),
            direct_create_post_grant_retry_hits: self
                .direct_create_post_grant_retry_hits
                .load(Ordering::Relaxed),
            direct_create_fallback_ineligible: self
                .direct_create_fallback_ineligible
                .load(Ordering::Relaxed),
            direct_create_fallback_no_parent_writer: self
                .direct_create_fallback_no_parent_writer
                .load(Ordering::Relaxed),
            direct_create_fallback_existing: self
                .direct_create_fallback_existing
                .load(Ordering::Relaxed),
            direct_create_fallback_record_exhausted: self
                .direct_create_fallback_record_exhausted
                .load(Ordering::Relaxed),
            direct_create_fallback_inode_exhausted: self
                .direct_create_fallback_inode_exhausted
                .load(Ordering::Relaxed),
            direct_create_fallback_unproven_namespace: self
                .direct_create_fallback_unproven_namespace
                .load(Ordering::Relaxed),
            direct_create_errors: self.direct_create_errors.load(Ordering::Relaxed),
            direct_unlink_attempts: self.direct_unlink_attempts.load(Ordering::Relaxed),
            direct_unlink_commands_elided: self
                .direct_unlink_commands_elided
                .load(Ordering::Relaxed),
            direct_unlink_base_commands_elided: self
                .direct_unlink_base_commands_elided
                .load(Ordering::Relaxed),
            direct_unlink_peer_applied_commands_elided: self
                .direct_unlink_peer_applied_commands_elided
                .load(Ordering::Relaxed),
            direct_unlink_fallbacks: self.direct_unlink_fallbacks.load(Ordering::Relaxed),
            direct_unlink_fallback_ineligible: self
                .direct_unlink_fallback_ineligible
                .load(Ordering::Relaxed),
            direct_unlink_fallback_no_parent_writer: self
                .direct_unlink_fallback_no_parent_writer
                .load(Ordering::Relaxed),
            direct_unlink_fallback_unapplied_peer: self
                .direct_unlink_fallback_unapplied_peer
                .load(Ordering::Relaxed),
            direct_unlink_fallback_base_unavailable: self
                .direct_unlink_fallback_base_unavailable
                .load(Ordering::Relaxed),
            direct_unlink_fallback_overlay_changed: self
                .direct_unlink_fallback_overlay_changed
                .load(Ordering::Relaxed),
            direct_unlink_fallback_record_capacity: self
                .direct_unlink_fallback_record_capacity
                .load(Ordering::Relaxed),
            direct_unlink_fallback_unsupported_target: self
                .direct_unlink_fallback_unsupported_target
                .load(Ordering::Relaxed),
            direct_unlink_fallback_live_ofd: self
                .direct_unlink_fallback_live_ofd
                .load(Ordering::Relaxed),
            direct_unlink_not_found: self.direct_unlink_not_found.load(Ordering::Relaxed),
            direct_unlink_membership_changing: self
                .direct_unlink_membership_changing
                .load(Ordering::Relaxed),
            direct_unlink_lease_revoked: self.direct_unlink_lease_revoked.load(Ordering::Relaxed),
            client_lane_access: self.lane.local_access_snapshot(),
            dispatches_by_opcode,
            cq_wait_ns_by_opcode,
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
        if count > legofs_common::serving_transport::direct_metadata::DIRECT_METADATA_MAX_COMPONENTS
        {
            return false;
        }
    }
    count != 0
}

fn direct_parent_path(path: &str) -> Option<&str> {
    let normalized = path.trim_end_matches('/');
    if !direct_metadata_cache_key(normalized) {
        return None;
    }
    let split = normalized.rfind('/')?;
    Some(if split == 0 {
        "/"
    } else {
        &normalized[..split]
    })
}

fn direct_basename(path: &str) -> Option<&str> {
    let normalized = path.trim_end_matches('/');
    if !direct_metadata_cache_key(normalized) {
        return None;
    }
    let split = normalized.rfind('/')?;
    let name = &normalized[split + 1..];
    (!name.is_empty()).then_some(name)
}

fn merge_direct_directory_snapshot(
    base: Blob,
    overlay: Vec<DirectDirectorySnapshotEntry>,
) -> Result<Blob, CxlServingClientError> {
    let mut entries = BTreeMap::new();
    let mut offset = 0usize;
    while offset < base.data.len() {
        let header_end = offset
            .checked_add(2)
            .ok_or(CxlServingClientError::DirectMutation)?;
        if header_end > base.data.len() {
            return Err(CxlServingClientError::DirectMutation);
        }
        let file_type = match base.data[offset] {
            value if value == FileType::Regular as u8 => FileType::Regular,
            value if value == FileType::Directory as u8 => FileType::Directory,
            value if value == FileType::Symlink as u8 => FileType::Symlink,
            _ => return Err(CxlServingClientError::DirectMutation),
        };
        let name_len = usize::from(base.data[offset + 1]);
        let name_end = header_end
            .checked_add(name_len)
            .ok_or(CxlServingClientError::DirectMutation)?;
        if name_len == 0 || name_end > base.data.len() {
            return Err(CxlServingClientError::DirectMutation);
        }
        let name = std::str::from_utf8(&base.data[header_end..name_end])
            .map_err(|_| CxlServingClientError::DirectMutation)?
            .to_owned();
        entries.insert(name, file_type);
        offset = name_end;
    }

    for entry in overlay {
        match entry {
            DirectDirectorySnapshotEntry::Present { dentry, inode, .. } => {
                let name = String::from_utf8(dentry.name)
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                let file_type = match inode.metadata.mode & libc::S_IFMT as u32 {
                    value if value == libc::S_IFREG as u32 => FileType::Regular,
                    value if value == libc::S_IFDIR as u32 => FileType::Directory,
                    value if value == libc::S_IFLNK as u32 => FileType::Symlink,
                    _ => return Err(CxlServingClientError::DirectMutation),
                };
                entries.insert(name, file_type);
            }
            DirectDirectorySnapshotEntry::Tombstone { dentry } => {
                let name = String::from_utf8(dentry.name)
                    .map_err(|_| CxlServingClientError::DirectMutation)?;
                entries.remove(&name);
            }
        }
    }

    let encoded_len = entries.iter().try_fold(0usize, |total, (name, _)| {
        if name.is_empty() || name.len() > u8::MAX as usize {
            return Err(CxlServingClientError::DirectMutation);
        }
        total
            .checked_add(2 + name.len())
            .ok_or(CxlServingClientError::DirectMutation)
    })?;
    let mut encoded = Vec::with_capacity(encoded_len);
    for (name, file_type) in entries {
        encoded.push(file_type as u8);
        encoded.push(name.len() as u8);
        encoded.extend_from_slice(name.as_bytes());
    }
    Ok(Blob::new(encoded))
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    #[test]
    fn cq_stall_clock_checks_are_logarithmically_bounded() {
        let checkpoints = (0..=100_000)
            .filter(|count| super::cq_stall_diagnostic_checkpoint(*count))
            .collect::<Vec<_>>();
        assert_eq!(
            checkpoints,
            vec![1024, 2048, 4096, 8192, 16384, 32768, 65536, 100000]
        );
    }

    use std::fs::OpenOptions;
    use std::sync::Barrier;

    use legofs_common::fabric_mapping::FabricMapAccess;
    use legofs_common::serving_transport::direct_metadata::{
        DirectDentryTarget, DirectMetadataMutation,
    };
    use legofs_common::serving_transport::direct_mutation::{
        AuthorityMutationReader, DirectDirectoryCatalog, DirectMutationGeometry,
    };
    use legofs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
    use legofs_common::serving_transport::lane::ServingRegionOwner;
    use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};

    use super::*;

    fn role_evidence_client(
        role: ServingLaneRole,
    ) -> (
        CxlServingClient,
        legofs_common::serving_transport::lane::AuthorityLane,
    ) {
        use legofs_common::serving_transport::lane::AuthorityLane;
        let path = std::env::temp_dir().join(format!(
            "legofs-role-evidence-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let layout =
            ServingRegionLayout::new(0, 1024 * 1024 * 1024, 64, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        let mapping = Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
                .unwrap(),
        );
        drop(file);
        // The mappings retain the inode; no named fixture survives a panic.
        std::fs::remove_file(path).unwrap();
        let owner =
            ServingRegionOwner::initialize(Arc::clone(&mapping), layout, 3, layout.layout_digest())
                .unwrap();
        let lane_id = if role == ServingLaneRole::CLIENT_FS {
            0
        } else if role == ServingLaneRole::RECOVERY_CONTROL {
            layout.recovery_control_lane_id(0).unwrap()
        } else {
            layout.authority_internal_lane_id(1, 0).unwrap()
        };
        owner.initialize_lane(lane_id, role, 11, 13).unwrap();
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 3, 9, 1, 2)
            .unwrap();
        gate.transition(gate.current().unwrap(), ServingGateState::Serving, 9)
            .unwrap();
        let authority = AuthorityLane::open(
            Arc::clone(&mapping),
            layout,
            lane_id,
            role,
            3,
            layout.layout_digest(),
            11,
            13,
        )
        .unwrap();
        let lane = ClientLane::open(
            mapping,
            layout,
            lane_id,
            role,
            3,
            layout.layout_digest(),
            11,
            13,
        )
        .unwrap();
        (
            CxlServingClient::from_lane_with_bootstrap(
                lane,
                role,
                CqWaitMode::TimerSleep,
                0,
                0,
                0,
                None,
                0,
                0,
                0,
                0,
            ),
            authority,
        )
    }

    #[test]
    fn role_evidence_control_lanes_have_no_file_write_ring() {
        for role in [
            ServingLaneRole::RECOVERY_CONTROL,
            ServingLaneRole::AUTHORITY_INTERNAL,
        ] {
            let (client, _) = role_evidence_client(role);
            assert!(client.direct_write_ring.is_none());
            let evidence = client
                .evidence(0)
                .expect("control evidence must not require a file ring");
            assert_eq!(evidence.lane_role, role.as_str());
            assert_eq!(evidence.sqe_submitted, 0);
            assert_eq!(evidence.shared_sequences.sq_produced, 0);
            let json = serde_json::to_value(evidence).unwrap();
            assert!(json
                .as_object()
                .unwrap()
                .contains_key("direct_write_ring_state"));
            assert!(json["direct_write_ring_state"].is_null());
        }
    }

    #[test]
    fn role_evidence_client_still_requires_a_real_write_ring() {
        let (mut client, _) = role_evidence_client(ServingLaneRole::CLIENT_FS);
        assert!(client.direct_write_ring.is_some());
        let json = serde_json::to_value(client.evidence(0).unwrap()).unwrap();
        assert!(json["direct_write_ring_state"].is_object());
        assert_eq!(json["direct_write_ring_state"]["visible"], 0);
        client.direct_write_ring = None;
        assert_eq!(client.evidence(0), Err(ServingTransportError::Protocol));
    }

    #[tokio::test]
    async fn role_evidence_survives_two_completed_recovery_commands() {
        use legofs_common::serving_transport::recovery::{
            decode_recovery_control, encode_recovery_response, RecoveryCheckpoint,
            RecoveryControlIdentity, RecoveryDataDomain, RecoveryLaneRetirement,
        };
        let (client, authority) = role_evidence_client(ServingLaneRole::RECOVERY_CONTROL);
        let identity = RecoveryControlIdentity {
            authority: 0,
            serving_incarnation: 9,
        };
        let operations = [
            RecoveryControlOp::RetireCleanClientLanes { identity },
            RecoveryControlOp::Checkpoint { identity },
        ];
        // A codec/transport fixture, not a substitute for the live durable
        // checkpoint test: responses cross the real shared SQ/CQ machinery.
        let serve = async {
            for operation in operations {
                let pending = loop {
                    if let Some(pending) = authority.poll_request().unwrap() {
                        break pending;
                    }
                    tokio::task::yield_now().await;
                };
                assert_eq!(decode_recovery_control(&pending.body).unwrap(), operation);
                assert_eq!(pending.sqe.opcode, operation.opcode());
                let response = match operation {
                    RecoveryControlOp::RetireCleanClientLanes { .. } => {
                        RecoveryControlResponse::RetiredClientLanes(Ok(RecoveryLaneRetirement {
                            identity,
                            retired_lanes: 4,
                            active_client_lanes: 0,
                        }))
                    }
                    RecoveryControlOp::Checkpoint { .. } => {
                        RecoveryControlResponse::Checkpoint(Ok(RecoveryCheckpoint {
                            identity,
                            data_domain: RecoveryDataDomain::Lifecycle,
                            metadata_lsn: 7,
                            data_lsn: 0,
                            lifecycle_lsn: 7,
                        }))
                    }
                    _ => unreachable!(),
                };
                authority
                    .complete(
                        &pending,
                        CompletionDisposition::Completed,
                        0,
                        0,
                        &encode_recovery_response(&response).unwrap(),
                    )
                    .unwrap();
            }
        };
        let call = async {
            for operation in operations {
                match client.call_recovery(operation).await.unwrap() {
                    RecoveryControlResponse::RetiredClientLanes(Ok(value)) => {
                        value.validate().unwrap()
                    }
                    RecoveryControlResponse::Checkpoint(Ok(value)) => value.validate().unwrap(),
                    other => panic!("unexpected recovery response: {:?}", other),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(serve, call);
        })
        .await
        .unwrap();
        let evidence = client
            .evidence(0)
            .expect("completed checkpoint must remain inspectable");
        assert_eq!((evidence.sqe_submitted, evidence.cqe_consumed), (2, 2));
        assert_eq!(
            evidence.shared_sequences,
            LaneSequenceSnapshot {
                sq_produced: 2,
                sq_consumed: 2,
                cq_produced: 2,
                cq_consumed: 2,
            }
        );
        assert_eq!(
            evidence.dispatches_by_opcode,
            BTreeMap::from([(1, 1), (2, 1)])
        );
        assert!(serde_json::to_value(evidence).unwrap()["direct_write_ring_state"].is_null());
    }

    #[test]
    fn apply_credit_waits_for_authority_progress_and_preserves_real_errors() {
        let admission = Mutex::new(());
        let mut attempts = 0;
        let mut progress_waits = 0;
        let value = with_apply_credit_progress(
            "test",
            |lane_id, visible, applied| {
                assert_eq!((lane_id, visible, applied), (3, 64, 0));
                progress_waits += 1;
                Ok(1)
            },
            || {
                // Re-entry would fail if a previous attempt retained admission.
                let _guard = admission
                    .try_lock()
                    .expect("previous admission must be released");
                attempts += 1;
                if attempts == 1 {
                    Err(DirectMutationError::ApplyBackpressure {
                        lane_id: 3,
                        visible: 64,
                        applied: 0,
                    }
                    .into())
                } else {
                    Ok(17)
                }
            },
        )
        .unwrap();
        assert_eq!((value, attempts, progress_waits), (17, 2, 1));
        assert!(admission.try_lock().is_ok());
        let mut attempts = 0;
        let failed: Result<(), _> = with_apply_credit_progress(
            "test-failed",
            |_, _, _| panic!("ordinary errors must not wait for apply progress"),
            || {
                attempts += 1;
                Err(CxlServingClientError::DirectMutation)
            },
        );
        assert_eq!(failed, Err(CxlServingClientError::DirectMutation));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn direct_directory_snapshot_overrides_base_without_materialization() {
        let mut base = Vec::new();
        for (name, file_type) in [("alpha", FileType::Directory), ("beta", FileType::Regular)] {
            base.push(file_type as u8);
            base.push(name.len() as u8);
            base.extend_from_slice(name.as_bytes());
        }
        let parent = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 7,
        };
        let file = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 8,
        };
        let merged = merge_direct_directory_snapshot(
            Blob::new(base),
            vec![
                DirectDirectorySnapshotEntry::Tombstone {
                    dentry: DentryKey::new(parent, b"alpha").unwrap(),
                },
                DirectDirectorySnapshotEntry::Present {
                    dentry: DentryKey::new(parent, b"gamma").unwrap(),
                    file,
                    inode: legofs_common::serving_transport::direct_metadata::DirectInodeRecord {
                        file_id: file,
                        version: 1,
                        metadata: DirectStatMetadata {
                            mode: libc::S_IFREG as u32 | 0o600,
                            uid: 1000,
                            gid: 1000,
                            nlink: 1,
                            size: 0,
                            blocks: 0,
                            atime: 1,
                            mtime: 1,
                            ctime: 1,
                        },
                        file_version_ref: 1,
                        layout_root: 0,
                    },
                    layout: None,
                },
            ],
        )
        .unwrap();
        let mut expected = Vec::new();
        for name in ["beta", "gamma"] {
            expected.push(FileType::Regular as u8);
            expected.push(name.len() as u8);
            expected.extend_from_slice(name.as_bytes());
        }
        assert_eq!(merged.data, expected);
    }

    #[test]
    fn cached_directory_lease_elides_create_sqe_and_publishes_complete_ofd() {
        exercise_cached_directory_lease(false);
    }

    #[test]
    fn mixed_mutation_record_exhaustion_preserves_open_file_close_credit() {
        exercise_cached_directory_lease(true);
    }

    fn exercise_cached_directory_lease(record_pressure: bool) {
        let path = std::env::temp_dir().join(format!(
            "legofs-client-direct-create-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let owner_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let owner = ServingRegionOwner::initialize(
            Arc::clone(&owner_mapping),
            layout,
            3,
            layout.layout_digest(),
        )
        .unwrap();
        owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 11, 13)
            .unwrap();
        owner
            .initialize_lane(1, ServingLaneRole::CLIENT_FS, 17, 19)
            .unwrap();
        let gate =
            CxlServingGate::initialize_genesis(Arc::clone(&owner_mapping), layout, 0, 3, 9, 1, 2)
                .unwrap();
        let serving_gate = gate
            .transition(gate.current().unwrap(), ServingGateState::Serving, 9)
            .unwrap();
        let lane_geometry = DirectMutationGeometry::new(layout)
            .unwrap()
            .lane(0)
            .unwrap();
        let parent = FileId {
            home_authority: 0,
            home_generation: 3,
            local_ino: 1,
        };
        let lease = DirectMutationLease {
            authority_id: 0,
            format_generation: 3,
            layout_digest: layout.layout_digest(),
            gate_publication_generation: serving_gate.publication_generation,
            serving_incarnation: serving_gate.serving_incarnation,
            session_generation: 11,
            lane_generation: 13,
            lane_id: 0,
            parent,
            directory_incarnation: 5,
            lease_generation: 7,
            shard_mask: u64::MAX,
            region: lane_geometry.lane,
            records: lane_geometry.records,
            markers: lane_geometry.markers,
            metadata: lane_geometry.metadata,
            layouts: lane_geometry.layouts,
            inode_start: 100,
            inode_count: if record_pressure {
                lane_geometry.capacity() as u32
            } else {
                64
            },
            inode_home_generation: 3,
            start_sequence: 0,
        };
        DirectDirectoryCatalog::open(Arc::clone(&owner_mapping), layout)
            .unwrap()
            .publish_lease(lease, 1)
            .unwrap();
        let client_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let lane = ClientLane::open(
            client_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            layout.layout_digest(),
            11,
            13,
        )
        .unwrap();
        let base_store =
            legofs_common::serving_transport::direct_metadata::CxlDirectMetadataStore::initialize(
                Arc::clone(&owner_mapping),
                layout,
                0,
                3,
                5,
                parent,
            )
            .unwrap();
        let base_reader =
            CxlDirectMetadataReader::open(Arc::clone(&owner_mapping), layout, 0, 3).unwrap();
        let client = Arc::new(CxlServingClient::from_lane_with_direct_metadata_for_test(
            lane,
            base_reader,
            0,
        ));
        client
            .install_direct_mutation_lease("/seed", Some(lease.encode_le().unwrap().to_vec()))
            .unwrap();
        client
            .direct_mutation_writer(parent)
            .unwrap()
            .grant_publication_reserved
            .store(false, Ordering::Release);
        let installs_before_replay = client
            .direct_mutation_lease_installs
            .load(Ordering::Relaxed);
        client
            .install_direct_mutation_lease("/replayed", Some(lease.encode_le().unwrap().to_vec()))
            .expect("an authority may deterministically reissue the exact live lease");
        assert_eq!(
            client
                .direct_mutation_lease_installs
                .load(Ordering::Relaxed),
            installs_before_replay,
            "reissuing an identical lease must reuse its allocation state instead of replacing it"
        );
        let metadata = Metadata::new_file(0o640, 1000, 1000, 20);
        let created = client.direct_create("/alpha", &metadata, 7, 9).unwrap();
        let DirectCreateOutcome::Created(created) = created else {
            panic!("cached lease did not create directly")
        };
        assert_eq!(created.file.local_ino, 100);
        assert_eq!(created.mutation_lane_id, lease.lane_id);
        assert_eq!(created.mutation_lease_generation, lease.lease_generation);
        assert_eq!(created.create_record_sequence, 0);
        assert_eq!(client.counters().sqe_submitted, 0);
        assert_eq!(
            client.direct_write_delta_ofd(created.file.local_ino, 7, 1),
            Some(9),
            "a production direct-create OFD must own a live ring pin"
        );
        assert_eq!(
            client.direct_write_pins.lock().unwrap().get(&9).map(|pin| (
                pin.record.state,
                pin.record.direct_create_dependency().unwrap()
            )),
            Some((
                legofs_common::serving_transport::direct_ofd::DirectOfdPinState::Live,
                Some(
                    legofs_common::serving_transport::direct_ofd::DirectOfdCreateDependency {
                        lane_id: lease.lane_id,
                        lease_generation: lease.lease_generation,
                        record_sequence: 0,
                    }
                )
            ))
        );
        let mut lifecycle_metadata = created.metadata.clone();
        lifecycle_metadata.size = 1024 * 1024;
        base_store
            .publish_batch(&[
                DirectMetadataMutation::Dentry {
                    key: DentryKey::new(parent, b"alpha").unwrap(),
                    target: DirectDentryTarget::Present(created.file),
                },
                DirectMetadataMutation::Inode {
                    file: created.file,
                    metadata: lifecycle_metadata,
                    layout_root: 0,
                },
            ])
            .unwrap();
        assert!(matches!(
            client.direct_joint_metadata_read("/alpha").unwrap(),
            Some(DirectMetadataReadOutcome::Hit(metadata)) if metadata.size == 1024 * 1024
        ));
        let authority =
            AuthorityMutationReader::open(Arc::clone(&owner_mapping), layout, 0).unwrap();
        let visible = authority.visible_create_at(lease, 0).unwrap().unwrap();
        assert_eq!(visible.owner, 7);
        assert_eq!(visible.ofd_id, 9);
        assert!(matches!(
            authority.next_visible().unwrap().map(|record| record.body),
            Some(legofs_common::serving_transport::direct_mutation::DirectMutationBody::Create(_))
        ));
        assert_eq!(authority.mark_applied(0).unwrap(), 1);
        assert_eq!(
            client.direct_create("/alpha", &metadata, 7, 10).unwrap(),
            DirectCreateOutcome::Existing
        );
        assert!(client.has_direct_mutation_ofd(created.file.local_ino, 7, 9));
        let arena_lease = LifecycleLease {
            op_id: 41,
            owner: 7,
            file_id: u64::MAX,
            range: LogicalRange::new(41 * 2 * 1024 * 1024, 4096).unwrap(),
            extent_id: 51,
            extent_generation: 3,
            lease_epoch: 9,
            prepared_layout_epoch: 11,
        };
        let grant = LifecycleDirectGrant {
            lease: arena_lease,
            region_id: legofs_common::fabric::FabricRegionId::from_u128(0x1234),
            mapping_offset: layout.data_pool_offset,
            mapping_length: 2 * 1024 * 1024,
            data_length: 4096,
            data_offset: 0,
            physical: legofs_common::lifecycle::LifecyclePhysicalRef::SmallCell(
                legofs_common::small_segment::SmallCellRef {
                    segment_id: 61,
                    segment_generation: 5,
                    cell_index: 0,
                    cell_generation: 3,
                },
            ),
        };
        let publication_identity = client
            .direct_finalize_small_file(
                created.file.local_ino,
                7,
                9,
                grant,
                LogicalRange::new(0, 4096).unwrap(),
                LifecycleDirtySpan {
                    offset: 0,
                    length: 3901,
                },
                3901,
                22,
                22,
                true,
                false,
            )
            .unwrap()
            .unwrap();
        let (range_set_digest, range_bytes) =
            legofs_common::lifecycle::payload_persist_range_set_digest(
                grant.mapping_length,
                &[(0, 3901)],
            )
            .unwrap();
        let receipt = HostPersistReceipt::new(
            legofs_common::lifecycle::PayloadPersistTicket {
                authority_id: 0,
                region_id: grant.region_id,
                allocation_generation: grant.lease.lease_epoch,
                writer_domain_id: 7,
                writer_session_generation: 11,
                file_id: created.file.local_ino,
                publication_identity,
                op_id: grant.lease.op_id,
                extent_id: grant.lease.extent_id,
                extent_generation: grant.lease.extent_generation,
                mapping_offset: grant.mapping_offset,
                mapping_length: grant.mapping_length,
                data_offset: grant.data_offset,
                data_length: grant.data_length,
                range_count: 1,
                range_bytes,
                range_set_digest,
            },
            19,
            1,
        )
        .unwrap();
        assert_eq!(
            client.direct_write_disposition(&receipt).unwrap(),
            Some(DirectWriteDisposition::WriterProofRequired)
        );
        // Directory caching does not own an outstanding publication's receipt.
        // Emulate replacement of that cache reference while the worker is paused.
        let cached = client
            .direct_mutation_writers
            .lock()
            .unwrap()
            .remove(&parent)
            .unwrap();
        assert_eq!(
            client.direct_write_disposition(&receipt).unwrap(),
            Some(DirectWriteDisposition::WriterProofRequired)
        );
        assert!(
            !client.publish_direct_write_proof(receipt).unwrap(),
            "FileVersion receipts must still use the CXL command path after cache eviction"
        );
        assert!(client
            .pending_mutation_publications
            .lock()
            .unwrap()
            .is_empty());
        assert!(
            client.direct_write_disposition(&receipt).is_err(),
            "a terminal publication must not silently bind to a cached successor"
        );
        client
            .direct_mutation_writers
            .lock()
            .unwrap()
            .insert(parent, cached);
        assert!(!client.has_direct_mutation_ofd(created.file.local_ino, 7, 9));
        assert!(!client.direct_write_pins.lock().unwrap().contains_key(&9));
        assert_eq!(client.counters().sqe_submitted, 0);
        assert!(matches!(
            client.direct_joint_metadata_read("/alpha").unwrap(),
            Some(DirectMetadataReadOutcome::Hit(metadata)) if metadata.size == 3901
        ));
        assert_eq!(authority.mark_durable(0).unwrap(), 1);
        let visible_version = authority.next_visible().unwrap().unwrap();
        let legofs_common::serving_transport::direct_mutation::DirectMutationBody::FileVersion(
            version,
        ) = visible_version.body
        else {
            panic!("expected a direct file version")
        };
        assert_eq!(version.size, 3901);
        assert_eq!(version.lifecycle_item().unwrap().request.file_id, 100);
        assert_eq!(authority.mark_applied(1).unwrap(), 2);
        assert_eq!(authority.mark_durable(1).unwrap(), 2);

        let empty = client.direct_create("/empty", &metadata, 7, 11).unwrap();
        let DirectCreateOutcome::Created(empty) = empty else {
            panic!("cached lease did not create the empty file directly")
        };
        assert!(client.has_direct_mutation_ofd(empty.file.local_ino, 7, 11));
        assert!(client
            .direct_release_empty_file(empty.file.local_ino, 7, 11)
            .unwrap());
        assert!(!client.has_direct_mutation_ofd(empty.file.local_ino, 7, 11));
        assert_eq!(client.counters().sqe_submitted, 0);
        assert!(matches!(
            client.direct_joint_metadata_read("/empty").unwrap(),
            Some(DirectMetadataReadOutcome::Hit(metadata)) if metadata.size == 0
        ));
        let empty_dentry = DentryKey::new(parent, b"empty").unwrap();
        assert!(authority.visible_create_at(lease, 2).unwrap().is_some());
        assert!(matches!(
            authority.next_visible().unwrap().map(|record| record.body),
            Some(legofs_common::serving_transport::direct_mutation::DirectMutationBody::Create(_))
        ));
        authority.mark_applied(2).unwrap();
        authority.mark_durable(2).unwrap();
        assert!(authority
            .visible_writer_release_at(lease, 3, &empty_dentry, empty.file, 7, 11, 1)
            .unwrap()
            .is_some());
        assert!(matches!(
            authority.next_visible().unwrap().map(|record| record.body),
            Some(
                legofs_common::serving_transport::direct_mutation::DirectMutationBody::WriterRelease(
                    _
                )
            )
        ));
        authority.mark_applied(3).unwrap();
        authority.mark_durable(3).unwrap();
        assert_eq!(
            client.direct_unlink("/empty", 7).unwrap(),
            DirectUnlinkOutcome::Removed
        );
        assert_eq!(client.counters().sqe_submitted, 0);
        assert_eq!(
            client.direct_joint_metadata_read("/empty").unwrap(),
            Some(DirectMetadataReadOutcome::NotFound),
            "a validated tombstone must suppress the immutable base"
        );
        assert_eq!(
            client.direct_unlink("/empty", 7).unwrap(),
            DirectUnlinkOutcome::NotFound
        );
        assert_eq!(client.evidence(0).unwrap().direct_unlink_not_found, 1);
        let visible_unlink = authority.visible_unlink_at(lease, 4).unwrap().unwrap();
        assert_eq!(visible_unlink.body.file, empty.file);
        // An unapplied tombstone cannot authorize recreation. This normal
        // pre-command fallback must have exactly one diagnostic reason.
        let before_fallback = client.evidence(0).unwrap();
        assert_eq!(
            client.direct_create("/empty", &metadata, 7, 50).unwrap(),
            DirectCreateOutcome::Fallback
        );
        let after_fallback = client.evidence(0).unwrap();
        assert_eq!(
            after_fallback.direct_create_fallbacks,
            before_fallback.direct_create_fallbacks + 1
        );
        assert_eq!(after_fallback.sqe_submitted, before_fallback.sqe_submitted);
        assert_eq!(
            after_fallback.direct_create_fallbacks,
            after_fallback.direct_create_fallback_ineligible
                + after_fallback.direct_create_fallback_no_parent_writer
                + after_fallback.direct_create_fallback_existing
                + after_fallback.direct_create_fallback_inode_exhausted
                + after_fallback.direct_create_fallback_record_exhausted
                + after_fallback.direct_create_fallback_unproven_namespace
        );
        assert_eq!(
            after_fallback.direct_create_fallback_unproven_namespace,
            before_fallback.direct_create_fallback_unproven_namespace + 1
        );
        authority.mark_applied(4).unwrap();
        authority.mark_durable(4).unwrap();

        // Materialize an entry that has no mutation-overlay create in this
        // lane. direct_unlink must jointly prove overlay absence plus the
        // immutable base identity and publish a tombstone without an SQE.
        let base_only_file = FileId {
            home_authority: lease.authority_id,
            home_generation: lease.inode_home_generation,
            local_ino: lease.inode_start + u64::from(lease.inode_count) + 9,
        };
        let mut base_only_metadata = Metadata::new_file(0o600, 1000, 1000, 23);
        base_only_metadata.ino = base_only_file.local_ino;
        base_only_metadata.size = 4096;
        base_store
            .publish_batch(&[
                DirectMetadataMutation::Dentry {
                    key: DentryKey::new(parent, b"base-only").unwrap(),
                    target: DirectDentryTarget::Present(base_only_file),
                },
                DirectMetadataMutation::Inode {
                    file: base_only_file,
                    metadata: base_only_metadata,
                    layout_root: 0,
                },
            ])
            .unwrap();
        assert!(matches!(
            client.direct_joint_metadata_read("/base-only").unwrap(),
            Some(DirectMetadataReadOutcome::Hit(metadata)) if metadata.ino == base_only_file.local_ino
        ));
        assert_eq!(
            client
                .direct_create(
                    "/base-only",
                    &Metadata::new_file(0o600, 1000, 1000, 24),
                    7,
                    12,
                )
                .unwrap(),
            DirectCreateOutcome::Existing,
            "an immutable-base dentry must prevent a duplicate direct FileId"
        );
        assert_eq!(
            client.direct_unlink("/base-only", 7).unwrap(),
            DirectUnlinkOutcome::Removed
        );
        assert_eq!(client.counters().sqe_submitted, 0);
        assert_eq!(
            client.direct_joint_metadata_read("/base-only").unwrap(),
            Some(DirectMetadataReadOutcome::NotFound)
        );
        let visible_base_unlink = authority.visible_unlink_at(lease, 5).unwrap().unwrap();
        assert_eq!(visible_base_unlink.body.file, base_only_file);
        authority.mark_applied(5).unwrap();
        authority.mark_durable(5).unwrap();

        let lane_one_geometry = DirectMutationGeometry::new(layout)
            .unwrap()
            .lane(1)
            .unwrap();
        let lane_one_lease = DirectMutationLease {
            authority_id: lease.authority_id,
            format_generation: lease.format_generation,
            layout_digest: lease.layout_digest,
            gate_publication_generation: lease.gate_publication_generation,
            serving_incarnation: lease.serving_incarnation,
            session_generation: 17,
            lane_generation: 19,
            lane_id: 1,
            parent,
            directory_incarnation: lease.directory_incarnation,
            lease_generation: lease.lease_generation + 1,
            shard_mask: u64::MAX,
            region: lane_one_geometry.lane,
            records: lane_one_geometry.records,
            markers: lane_one_geometry.markers,
            metadata: lane_one_geometry.metadata,
            layouts: lane_one_geometry.layouts,
            inode_start: lease.inode_start + u64::from(lease.inode_count),
            inode_count: lease.inode_count,
            inode_home_generation: lease.inode_home_generation,
            start_sequence: 0,
        };
        DirectDirectoryCatalog::open(Arc::clone(&client.lane.mapping_arc()), layout)
            .unwrap()
            .publish_lease(lane_one_lease, 2)
            .unwrap();
        let lane_one_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let lane_one = ClientLane::open(
            lane_one_mapping,
            layout,
            1,
            ServingLaneRole::CLIENT_FS,
            3,
            layout.layout_digest(),
            17,
            19,
        )
        .unwrap();
        let lane_one_base_reader =
            CxlDirectMetadataReader::open(Arc::clone(&owner_mapping), layout, 0, 3).unwrap();
        let lane_one_client = Arc::new(CxlServingClient::from_lane_with_direct_metadata_for_test(
            lane_one,
            lane_one_base_reader,
            0,
        ));
        lane_one_client
            .install_direct_mutation_lease(
                "/seed",
                Some(lane_one_lease.encode_le().unwrap().to_vec()),
            )
            .unwrap();
        lane_one_client
            .direct_mutation_writer(parent)
            .unwrap()
            .grant_publication_reserved
            .store(false, Ordering::Release);

        // Two independent SPSC lanes racing one DentryKey must serialize at
        // the directory shard. Exactly one lane publishes; the loser observes
        // that publication while it still owns admission and returns Existing.
        let start = Arc::new(Barrier::new(3));
        let race_metadata = Metadata::new_file(0o600, 1000, 1000, 21);
        let outcomes = std::thread::scope(|scope| {
            let left_start = Arc::clone(&start);
            let left_client = Arc::clone(&client);
            let left_metadata = race_metadata.clone();
            let left = scope.spawn(move || {
                left_start.wait();
                left_client.direct_create("/same", &left_metadata, 21, 31)
            });
            let right_start = Arc::clone(&start);
            let right_client = Arc::clone(&lane_one_client);
            let right_metadata = race_metadata.clone();
            let right = scope.spawn(move || {
                right_start.wait();
                right_client.direct_create("/same", &right_metadata, 22, 32)
            });
            start.wait();
            [
                left.join().unwrap().unwrap(),
                right.join().unwrap().unwrap(),
            ]
        });
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, DirectCreateOutcome::Created(_)))
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, DirectCreateOutcome::Existing))
                .count(),
            1
        );
        assert_eq!(client.counters().sqe_submitted, 0);
        assert_eq!(lane_one_client.counters().sqe_submitted, 0);
        if let DirectCreateOutcome::Created(created) = &outcomes[0] {
            assert!(client
                .direct_release_empty_file(created.file.local_ino, 21, 31)
                .unwrap());
        }
        if let DirectCreateOutcome::Created(created) = &outcomes[1] {
            assert!(lane_one_client
                .direct_release_empty_file(created.file.local_ino, 22, 32)
                .unwrap());
        }
        assert_eq!(
            client
                .direct_create("/same", &race_metadata, 23, 33)
                .unwrap(),
            DirectCreateOutcome::Existing
        );
        let lane_one_authority = AuthorityMutationReader::open(
            client.lane.mapping_arc(),
            layout,
            lane_one_lease.lane_id,
        )
        .unwrap();
        for authority_reader in [&authority, &lane_one_authority] {
            while let Some(record) = authority_reader.next_visible().unwrap() {
                authority_reader.mark_applied(record.sequence).unwrap();
                authority_reader.mark_durable(record.sequence).unwrap();
            }
        }
        let creator_lane = match &outcomes {
            [DirectCreateOutcome::Created(_), DirectCreateOutcome::Existing] => lease.lane_id,
            [DirectCreateOutcome::Existing, DirectCreateOutcome::Created(_)] => {
                lane_one_lease.lane_id
            }
            _ => unreachable!("the race outcome was validated above"),
        };
        let peer_unlink_client = if creator_lane == lease.lane_id {
            lane_one_client.as_ref()
        } else {
            client.as_ref()
        };
        let peer_unlinks_before = peer_unlink_client
            .evidence(0)
            .unwrap()
            .direct_unlink_peer_applied_commands_elided;
        assert_eq!(
            peer_unlink_client.direct_unlink("/same", 23).unwrap(),
            DirectUnlinkOutcome::Removed
        );
        let peer_unlink_evidence = peer_unlink_client.evidence(0).unwrap();
        assert_eq!(
            peer_unlink_evidence.direct_unlink_peer_applied_commands_elided,
            peer_unlinks_before + 1
        );
        assert_eq!(peer_unlink_evidence.sqe_submitted, 0);
        for authority_reader in [&authority, &lane_one_authority] {
            while let Some(record) = authority_reader.next_visible().unwrap() {
                authority_reader.mark_applied(record.sequence).unwrap();
                authority_reader.mark_durable(record.sequence).unwrap();
            }
        }
        let evidence_before_retry = client.evidence(0).unwrap();
        client
            .lane
            .mapping()
            .store_u64(
                layout.lane(0).unwrap().direct_mutation_handoff_offset,
                1,
                Ordering::Release,
            )
            .unwrap();
        let post_grant = client
            .direct_create_with_origin(
                "/post-grant",
                &race_metadata,
                23,
                34,
                DirectCreateOrigin::PostGrantRetry,
            )
            .unwrap();
        client.accept_direct_mutation_grant_handoff().unwrap();
        let DirectCreateOutcome::Created(post_grant) = post_grant else {
            panic!("post-grant retry did not create directly")
        };
        let evidence_after_retry = client.evidence(0).unwrap();
        assert_eq!(
            evidence_after_retry.direct_create_commands_elided,
            evidence_before_retry.direct_create_commands_elided
        );
        assert_eq!(
            evidence_after_retry.direct_create_post_grant_retry_hits,
            evidence_before_retry.direct_create_post_grant_retry_hits + 1
        );
        assert!(client
            .complete_direct_generic_close_handoff(post_grant.file.local_ino, 23, 34, "/post-grant")
            .unwrap());
        assert!(!client.has_direct_mutation_ofd(post_grant.file.local_ino, 23, 34));
        let catalog = DirectDirectoryCatalog::open(client.lane.mapping_arc(), layout).unwrap();
        let transient_membership = catalog.begin_retire_lease(lease).unwrap();
        let sqe_before_membership = client.counters().sqe_submitted;
        client
            .lane
            .mapping()
            .store_u64(
                layout.lane(0).unwrap().direct_mutation_handoff_offset,
                1,
                Ordering::Release,
            )
            .unwrap();
        let mut create_after_membership = Box::pin(client.direct_create_after_grant(
            "/stable-after-membership",
            &race_metadata,
            23,
            340,
        ));
        let membership_waker = futures::task::noop_waker();
        let mut membership_context = std::task::Context::from_waker(&membership_waker);
        assert!(std::future::Future::poll(
            create_after_membership.as_mut(),
            &mut membership_context,
        )
        .is_pending());
        catalog.abort_retire_lease(transient_membership).unwrap();
        let std::task::Poll::Ready(Ok(DirectCreateOutcome::Created(stable_created))) =
            std::future::Future::poll(create_after_membership.as_mut(), &mut membership_context)
        else {
            panic!("stable catalog did not resume the same local create")
        };
        drop(create_after_membership);
        assert_eq!(client.counters().sqe_submitted, sqe_before_membership);
        assert!(client
            .direct_release_empty_file(stable_created.file.local_ino, 23, 340)
            .unwrap());
        assert!(
            client
                .evidence(0)
                .unwrap()
                .direct_metadata_overlay_validated_hits
                >= 2
        );

        let cached_writer = client.direct_mutation_writer(parent).unwrap();
        let saved_next_inode = cached_writer.allocation.lock().unwrap().next_inode;
        cached_writer.allocation.lock().unwrap().next_inode =
            lease.inode_start + u64::from(lease.inode_count);
        let capacity_membership = catalog.begin_retire_lease(lease).unwrap();
        assert_eq!(
            client
                .direct_create("/capacity-signal", &race_metadata, 23, 35)
                .unwrap(),
            DirectCreateOutcome::LeaseCapacityExhausted(DirectMutationCapacitySignal {
                lane_id: lease.lane_id,
                lease_generation: lease.lease_generation,
            }),
            "membership transition must not mask the exact exhausted lease generation"
        );
        catalog.abort_retire_lease(capacity_membership).unwrap();

        cached_writer.allocation.lock().unwrap().next_inode = saved_next_inode;
        if record_pressure {
            // Fully apply each iteration, but retain its immutable published
            // records. Faster apply cannot free this generation's physical slots.
            let drain = || {
                while let Some(record) = authority.next_visible().unwrap() {
                    authority.mark_applied(record.sequence).unwrap();
                    authority.mark_durable(record.sequence).unwrap();
                }
            };
            drain();
            let DirectCreateOutcome::Created(held) = client
                .direct_create("/held-open", &race_metadata, 23, 5000)
                .unwrap()
            else {
                panic!("held-open create failed")
            };
            let mut completed = 0;
            for index in 0..lane_geometry.capacity() {
                drain();
                let path = format!("/mixed-{index}");
                match client
                    .direct_create(&path, &race_metadata, 23, 6000 + index)
                    .unwrap()
                {
                    DirectCreateOutcome::Created(created) => {
                        assert!(client
                            .direct_release_empty_file(created.file.local_ino, 23, 6000 + index)
                            .unwrap());
                        match client.direct_unlink(&path, 23).unwrap() {
                            DirectUnlinkOutcome::Removed => {}
                            DirectUnlinkOutcome::RecordCapacityExhausted(signal) => {
                                assert_eq!(
                                    signal,
                                    DirectMutationCapacitySignal {
                                        lane_id: lease.lane_id,
                                        lease_generation: lease.lease_generation,
                                    }
                                );
                                assert_eq!(
                                    cached_writer
                                        .allocation
                                        .lock()
                                        .unwrap()
                                        .available_records(lease)
                                        .unwrap(),
                                    0
                                );
                                assert_eq!(
                                    client
                                        .evidence(0)
                                        .unwrap()
                                        .direct_unlink_fallback_record_capacity,
                                    1
                                );
                            }
                            other => panic!("unexpected boundary unlink outcome: {:?}", other),
                        }
                        completed += 1;
                    }
                    DirectCreateOutcome::RecordCapacityExhausted(signal) => {
                        assert_eq!(signal.lane_id, lease.lane_id);
                        assert_eq!(signal.lease_generation, lease.lease_generation);
                        break;
                    }
                    other => panic!("unexpected mixed mutation outcome: {:?}", other),
                }
            }
            assert!(completed > 0);
            assert!(
                cached_writer.allocation.lock().unwrap().next_inode
                    < lease.inode_start + u64::from(lease.inode_count)
            );
            assert_eq!(
                client
                    .evidence(0)
                    .unwrap()
                    .direct_create_fallback_record_exhausted,
                1
            );
            cached_writer
                .grant_publication_reserved
                .store(true, Ordering::Release);
            assert_eq!(
                client
                    .direct_create("/capacity-while-command-parked", &race_metadata, 23, 6999)
                    .unwrap(),
                DirectCreateOutcome::RecordCapacityExhausted(DirectMutationCapacitySignal {
                    lane_id: lease.lane_id,
                    lease_generation: lease.lease_generation,
                }),
                "fixed exhaustion must survive grant-publication admission parking"
            );
            cached_writer
                .grant_publication_reserved
                .store(false, Ordering::Release);
            assert_eq!(
                client
                    .evidence(0)
                    .unwrap()
                    .direct_create_fallback_record_exhausted,
                2
            );
            drain();
            // Consume any last unreserved slot with a closed, existing file.
            // The next unlink must not steal held-open's terminal reservation.
            if cached_writer
                .allocation
                .lock()
                .unwrap()
                .available_records(lease)
                .unwrap()
                > 0
            {
                assert_eq!(
                    client.direct_unlink("/post-grant", 23).unwrap(),
                    DirectUnlinkOutcome::Removed
                );
            }
            let capacity_unlinks = client
                .evidence(0)
                .unwrap()
                .direct_unlink_fallback_record_capacity;
            assert_eq!(
                client.direct_unlink("/alpha", 23).unwrap(),
                DirectUnlinkOutcome::RecordCapacityExhausted(DirectMutationCapacitySignal {
                    lane_id: lease.lane_id,
                    lease_generation: lease.lease_generation,
                })
            );
            assert_eq!(
                client
                    .evidence(0)
                    .unwrap()
                    .direct_unlink_fallback_record_capacity,
                capacity_unlinks + 1
            );
            // Exercise the public remove command against a genuinely full
            // writer. The authority reissues the current lease on the first
            // command; the second must carry its exact capacity identity.
            let authority_lane = legofs_common::serving_transport::lane::AuthorityLane::open(
                Arc::clone(&owner_mapping),
                layout,
                0,
                ServingLaneRole::CLIENT_FS,
                3,
                layout.layout_digest(),
                11,
                13,
            )
            .unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            for reject_repeat_redirect in [false, true] {
                runtime.block_on(async {
                    let authority_commands = async {
                        for command in 0..2 {
                            let pending = loop {
                                if let Some(pending) = authority_lane.poll_request().unwrap() {
                                    break pending;
                                }
                                tokio::task::yield_now().await;
                            };
                            let FsOp::RemoveMetadata {
                                path,
                                exhausted_direct_mutation,
                                ..
                            } = legofs_common::fs_ops::decode_op(&pending.body).unwrap()
                            else {
                                panic!("expected remove command");
                            };
                            assert_eq!(path, "/alpha");
                            assert_eq!(
                                exhausted_direct_mutation,
                                (command == 1).then_some(DirectMutationCapacitySignal {
                                    lane_id: lease.lane_id,
                                    lease_generation: lease.lease_generation,
                                })
                            );
                            let response = if command == 0 || reject_repeat_redirect {
                                owner_mapping
                                    .store_u64(
                                        layout.lane(0).unwrap().direct_mutation_handoff_offset,
                                        1,
                                        Ordering::Release,
                                    )
                                    .unwrap();
                                FsResponse::UnitWithDirectMutationLease(
                                    legofs_common::rpc::CxlMetadataResponse {
                                        result: Ok(()),
                                        direct_metadata_hint: None,
                                        direct_mutation_lease: Some(
                                            lease.encode_le().unwrap().to_vec(),
                                        ),
                                        direct_mutation_retry: true,
                                    },
                                )
                            } else {
                                FsResponse::Unit(Ok(()))
                            };
                            authority_lane
                                .complete(
                                    &pending,
                                    CompletionDisposition::Completed,
                                    0,
                                    0,
                                    &legofs_common::fs_ops::encode_response(&response).unwrap(),
                                )
                                .unwrap();
                        }
                    };
                    let serving = ServingClient::Cxl(Arc::clone(&client));
                    let remove = serving.remove_metadata(
                        tarpc::context::current(),
                        Cred::root(),
                        23,
                        "/alpha".to_owned(),
                    );
                    let (_, result) =
                        tokio::time::timeout(std::time::Duration::from_secs(5), async {
                            tokio::join!(authority_commands, remove)
                        })
                        .await
                        .expect("capacity continuation must not retry indefinitely");
                    if reject_repeat_redirect {
                        assert!(matches!(result, Err(ServingCallError::UnexpectedResponse)));
                    } else {
                        assert!(matches!(result, Ok(Ok(()))));
                    }
                });
            }
            assert_eq!(client.counters().sqe_submitted, 4);
            assert!(client
                .direct_release_empty_file(held.file.local_ino, 23, 5000)
                .unwrap());
            assert_eq!(
                cached_writer
                    .allocation
                    .lock()
                    .unwrap()
                    .terminal_reservations,
                0
            );
            assert_eq!(client.counters().sqe_submitted, 4);
            drain();
        }

        // A successful authoritative namespace mutation retires the complete
        // captured membership.  Old writers must turn the tombstone into a
        // normal CXL fallback (once), never EIO or an infinite odd-sequence
        // spin, and must not retain a locator for the revoked parent.
        let retire = catalog.begin_retire_lease(lease).unwrap();
        assert!(matches!(client.direct_joint_metadata_read("/alpha"),
            Err(CxlServingClientError::MetadataMembershipChanging { parent: observed }) if observed == parent));
        assert_eq!(client.lane.direct_metadata_reader_state().unwrap(), (0, 0));
        let membership_waits_before = client.evidence(0).unwrap().direct_metadata_membership_waits;
        let mut waiter = Box::pin(client.wait_direct_metadata_membership(parent));
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        assert!(std::future::Future::poll(waiter.as_mut(), &mut context).is_pending());
        assert_eq!(
            client.lane.direct_metadata_reader_state().unwrap(),
            (0, 0),
            "membership waiting must release the reader captured by retirement"
        );
        let mut retired_lanes = catalog.finish_retire_membership(retire).unwrap();
        assert!(matches!(
            std::future::Future::poll(waiter.as_mut(), &mut context),
            std::task::Poll::Ready(Ok(()))
        ));
        assert_eq!(
            client.evidence(0).unwrap().direct_metadata_membership_waits,
            membership_waits_before + 1
        );
        retired_lanes.sort_unstable();
        assert_eq!(retired_lanes, vec![0, 1]);
        assert_eq!(catalog.lookup_all(parent).unwrap(), Vec::new());
        assert!(
            matches!(
                client.direct_joint_metadata_read("/alpha").unwrap(),
                Some(DirectMetadataReadOutcome::Hit(metadata)) if metadata.size == 1024 * 1024
            ),
            "a retired overlay must resolve the stable base without command fallback"
        );
        assert_eq!(
            client
                .direct_create("/after-revoke", &race_metadata, 23, 35)
                .unwrap(),
            DirectCreateOutcome::LeaseRevoked
        );
        assert_eq!(
            client
                .direct_create("/after-revoke", &race_metadata, 23, 35)
                .unwrap(),
            DirectCreateOutcome::Fallback
        );
        assert_eq!(
            lane_one_client
                .direct_create("/after-revoke-peer", &race_metadata, 24, 36)
                .unwrap(),
            DirectCreateOutcome::LeaseRevoked
        );
        std::fs::remove_file(path).unwrap();
    }
}
