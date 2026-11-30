use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::fmt;
use std::future::Future;
use std::io;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use legofs_common::error::Error;
use legofs_common::fabric_mapping::FabricRegionMapping;
use legofs_common::fs_ops::{opcode, semantic_family_for_opcode};
use legofs_common::lifecycle::PayloadPublicationIdentity;
use legofs_common::observation::{
    ComponentId, ObservationContext, ObservationKey, ObservationKind, ObservationMode,
    ObservationResult, ObserverHandle, RequestEdge, RequestIdentity, RootSyscallFamily,
    SemanticOperationFamily, StageId,
};
use legofs_common::range_persist::{RangePersistAdmission, RangePersistAdmissionGuard};
use legofs_common::serving_transport::abi::CompletionDisposition;
use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::clean_restart::{CleanRestartError, CxlCleanRestartStore};
use legofs_common::serving_transport::direct_mutation::DirectWriteDisposition;
use legofs_common::serving_transport::direct_ofd::{DirectOfdPinState, DirectOfdPinToken};
use legofs_common::serving_transport::direct_write::{
    DirectWritePinCapability, DirectWriteRingConsumer,
};
use legofs_common::serving_transport::gate::{
    CxlServingGate, ServingGateError, ServingGateSnapshot, ServingGateState,
};
use legofs_common::serving_transport::lane::{
    AuthorityLane, LaneAuthorityTimingSnapshot, PersistenceHandoffPhase, ServingRegionOwner,
    ServingTransportError,
};
use legofs_common::serving_transport::layout::ServingRegionLayout;
use legofs_common::serving_transport::recovery::opcode as recovery_opcode;

use crate::direct_mutation::{
    DirectMutationLaneIdentity, DirectMutationReaderRegistry, DirectMutationService,
};
use crate::dispatcher::CxlFsDispatcher;
use crate::internal_dispatcher::AuthorityInternalDispatcher;
use crate::recovery_dispatcher::RecoveryControlDispatcher;
use crate::rpc::DirectOfdPinInspector;
use crate::LegofsServer;

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct CxlAuthorityCounters {
    pub sqe_polled: u64,
    pub completed: u64,
    pub rejected: u64,
    pub handoff_requests: u64,
    pub handoff_grants: u64,
    pub handoff_releases: u64,
    pub handoff_drain_wait_ns: u64,
}

/// Empty-SQ scheduling only; this never grants semantic progress or a timeout.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub enum AuthorityIdleWaitMode {
    #[default]
    TimerSleep,
    CooperativeYield,
}

impl AuthorityIdleWaitMode {
    pub fn parse(value: &str) -> Result<Self, &'static str> {
        match value {
            "timer_sleep" => Ok(Self::TimerSleep),
            "cooperative_yield" => Ok(Self::CooperativeYield),
            _ => Err("expected timer_sleep or cooperative_yield"),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TimerSleep => "timer_sleep",
            Self::CooperativeYield => "cooperative_yield",
        }
    }

    async fn wait(self) {
        match self {
            Self::TimerSleep => tokio::time::sleep(Duration::from_micros(50)).await,
            Self::CooperativeYield => tokio::task::yield_now().await,
        }
    }
}

const PERSISTENCE_HANDOFF_EMPTY_PROBE_STRIDE: u64 = 8;

/// Charge only a runnable poll to the authority execution budget. A future
/// returning Pending retains its lane/request and all semantic ownership, but
/// gives other lanes the execution credit needed to satisfy its dependency.
/// Reacquire before every continuation, including a wake racing this poll.
fn with_execution_budget<F: Future>(
    budget: Arc<tokio::sync::Semaphore>,
    future: F,
) -> impl Future<Output = F::Output> {
    // Box before constructing the wrapper future. Doing this inside an async
    // fn leaves the whole unpolled dispatcher in its initial state, which then
    // enlarges every enclosing spawned task and its allocation/move cost.
    let mut future = Box::pin(future);
    async move {
        let mut acquire = Box::pin(Arc::clone(&budget).acquire_owned());
        futures::future::poll_fn(|context| {
            let permit = match acquire.as_mut().poll(context) {
                std::task::Poll::Ready(permit) => {
                    permit.expect("authority execution budget closed")
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            };
            let result = future.as_mut().poll(context);
            drop(permit);
            acquire.set(Arc::clone(&budget).acquire_owned());
            result
        })
        .await
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct CxlAuthorityQuiescence {
    pub retired_client_lanes: u32,
    pub active_client_lanes: u32,
    pub busy_non_recovery_lanes: u32,
    pub unbalanced_non_recovery_lanes: u32,
}

impl CxlAuthorityQuiescence {
    pub const fn is_clean(self) -> bool {
        self.retired_client_lanes != 0
            && self.active_client_lanes == 0
            && self.busy_non_recovery_lanes == 0
            && self.unbalanced_non_recovery_lanes == 0
    }
}

#[derive(Debug)]
pub enum CxlAuthorityError {
    Transport(ServingTransportError),
    Gate(ServingGateError),
    CleanRestart(CleanRestartError),
    AdmissionClosed,
    DuplicateLane,
    InvalidWorkerCount,
    UnsupportedLaneRole,
    DirectMutationInstallation,
}

impl fmt::Display for CxlAuthorityError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "CXL serving authority failed: {:?}", self)
    }
}

impl std::error::Error for CxlAuthorityError {}

impl From<ServingTransportError> for CxlAuthorityError {
    fn from(error: ServingTransportError) -> Self {
        Self::Transport(error)
    }
}

impl From<ServingGateError> for CxlAuthorityError {
    fn from(error: ServingGateError) -> Self {
        Self::Gate(error)
    }
}

impl From<CleanRestartError> for CxlAuthorityError {
    fn from(error: CleanRestartError) -> Self {
        Self::CleanRestart(error)
    }
}

struct ActiveLane {
    lane_id: u32,
    lane: AuthorityLane,
    dispatcher: LaneDispatcher,
    reclaim_server: Option<LegofsServer>,
    observer: ObserverHandle,
    authority_id: u32,
    peer_process_id: u32,
    peer_exec_incarnation: u64,
    empty_poll_clock_stride: u64,
    busy: AtomicBool,
    clean_retire_requested: AtomicBool,
    handoff_observed_generation: AtomicU64,
    handoff_pending_generation: AtomicU64,
    handoff_granted_generation: AtomicU64,
    handoff_drain_started: Mutex<Option<(u64, Instant)>>,
    handoff_failed: AtomicBool,
    handoff_empty_polls: AtomicU64,
    direct_ofd_pin_sequence: AtomicU64,
    direct_write_consumer: Option<Arc<DirectWriteRingConsumer>>,
    direct_write_busy: AtomicBool,
    sqe_consumed: AtomicU64,
    cqe_published: AtomicU64,
    authority_queue_wait_ns: AtomicU64,
    successful_request_poll_ns: AtomicU64,
    dispatcher_backend_ns: AtomicU64,
    completion_publication_wait_ns: AtomicU64,
    cqe_publish_ns: AtomicU64,
}

#[derive(Default)]
struct LanePollObservation {
    empty_polls_since_request: u64,
    last_sampled_empty_poll: Option<Instant>,
}

enum LaneDispatcher {
    ClientFs(CxlFsDispatcher),
    AuthorityInternal(AuthorityInternalDispatcher),
    RecoveryControl(RecoveryControlDispatcher),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum PersistenceHandoffLaneAction {
    Normal,
    Blocked,
    Progressed,
}

impl LaneDispatcher {
    async fn dispatch(
        &self,
        context: ObservationContext,
        opcode: u16,
        body: &[u8],
        recovery_only: bool,
    ) -> Result<Vec<u8>, ()> {
        match self {
            Self::ClientFs(dispatcher) => dispatcher
                .dispatch_with_context(context, opcode, body)
                .await
                .map_err(|_| ()),
            Self::AuthorityInternal(dispatcher) => {
                if recovery_only {
                    dispatcher
                        .dispatch_recovery(opcode, body)
                        .await
                        .map_err(|_| ())
                } else {
                    dispatcher.dispatch(opcode, body).await.map_err(|_| ())
                }
            }
            Self::RecoveryControl(dispatcher) => {
                dispatcher.dispatch(opcode, body).await.map_err(|_| ())
            }
        }
    }
}

impl ActiveLane {
    fn observation_context(&self, opcode: u16) -> ObservationContext {
        let mut context = self.observer.begin_root(RootSyscallFamily::Other);
        context.semantic =
            semantic_family_for_opcode(opcode).unwrap_or(SemanticOperationFamily::Other);
        context
    }

    fn request_identity(&self, request_id: u64, op_id: u64) -> RequestIdentity {
        RequestIdentity {
            peer_process_id: self.peer_process_id,
            authority_id: self.authority_id,
            lane_id: self.lane_id,
            peer_exec_incarnation: self.peer_exec_incarnation,
            session_generation: self.lane.session_generation(),
            lane_generation: self.lane.lane_generation(),
            request_id,
            op_id,
        }
    }

    fn record_request_service(
        &self,
        context: ObservationContext,
        started: Instant,
        result: ObservationResult,
        bytes: u64,
    ) {
        self.observer.record_duration(
            context,
            ObservationKey {
                component: ComponentId::AuthorityProgress,
                stage: StageId::AuthorityRequestService,
                kind: ObservationKind::Parent,
            },
            result,
            elapsed_ns(started),
            1,
            bytes,
        );
    }

    fn timing_snapshot(&self, completing_current: bool) -> LaneAuthorityTimingSnapshot {
        LaneAuthorityTimingSnapshot {
            sqe_consumed: self.sqe_consumed.load(Ordering::Relaxed),
            cqe_published: self
                .cqe_published
                .load(Ordering::Relaxed)
                .saturating_add(u64::from(completing_current)),
            authority_queue_wait_ns: self.authority_queue_wait_ns.load(Ordering::Relaxed),
            successful_request_poll_ns: self.successful_request_poll_ns.load(Ordering::Relaxed),
            dispatcher_backend_ns: self.dispatcher_backend_ns.load(Ordering::Relaxed),
            completion_publication_wait_ns: self
                .completion_publication_wait_ns
                .load(Ordering::Relaxed),
            // The clean-release CQ publication itself follows this evidence
            // snapshot, so this total intentionally covers prior CQEs only.
            cqe_publish_ns: self.cqe_publish_ns.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
struct CompletionPersistenceState {
    persistence_active: AtomicBool,
    completion_publishers: AtomicU64,
}

struct CompletionPublicationGuard {
    state: Arc<CompletionPersistenceState>,
}

impl Drop for CompletionPublicationGuard {
    fn drop(&mut self) {
        self.state
            .completion_publishers
            .fetch_sub(1, Ordering::Release);
    }
}

struct CxlRangePersistAdmission {
    authority: Weak<CxlServingAuthority>,
}

struct CxlRangePersistGuard {
    state: Arc<CompletionPersistenceState>,
}

impl Drop for CxlRangePersistGuard {
    fn drop(&mut self) {
        self.state
            .persistence_active
            .store(false, Ordering::Release);
    }
}

impl RangePersistAdmission for CxlRangePersistAdmission {
    fn enter(&self) -> io::Result<Box<dyn RangePersistAdmissionGuard>> {
        let authority = self.authority.upgrade().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "CXL serving authority stopped before range persistence",
            )
        })?;
        authority
            .begin_range_persistence()
            .map(|guard| Box::new(guard) as Box<dyn RangePersistAdmissionGuard>)
    }
}

pub struct CxlServingAuthority {
    owner: ServingRegionOwner,
    authority_id: u32,
    // Runtime admission exists in both profiles. It is visibility state, not
    // durable recovery authority; advanced recovery separately proves when a
    // successor may reopen it.
    gate: Option<CxlServingGate>,
    local_gate_state: AtomicU64,
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    format_generation: u32,
    lanes: RwLock<Vec<Arc<ActiveLane>>>,
    // Limit concurrent future polls, not the number of requests waiting for
    // durability, reader grace, or a CQ publication cut. The registered lane
    // count and ActiveLane::busy bound retained requests independently.
    dispatch_permits: Arc<tokio::sync::Semaphore>,
    sqe_polled: Arc<AtomicU64>,
    completed: Arc<AtomicU64>,
    rejected: Arc<AtomicU64>,
    handoff_requests: AtomicU64,
    handoff_grants: AtomicU64,
    handoff_releases: AtomicU64,
    handoff_drain_wait_ns: AtomicU64,
    retired_client_lanes: AtomicU64,
    completion_persistence: Arc<CompletionPersistenceState>,
    direct_reader_registry: Arc<DirectMutationReaderRegistry>,
    direct_mutation: RwLock<Option<Arc<DirectMutationService>>>,
}

impl CxlServingAuthority {
    /// Initialize the shared CLIENT_FS lane catalog, runtime Gate, and fixed
    /// progress workers without constructing transaction/recovery services.
    #[allow(clippy::too_many_arguments)]
    pub fn initialize_transport_only(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        format_generation: u32,
        authority_id: u32,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
        dispatch_workers: usize,
    ) -> Result<Arc<Self>, CxlAuthorityError> {
        if dispatch_workers == 0 {
            return Err(CxlAuthorityError::InvalidWorkerCount);
        }
        let owner = ServingRegionOwner::initialize(
            Arc::clone(&mapping),
            layout,
            format_generation,
            layout.layout_digest(),
        )?;
        let gate = CxlServingGate::initialize_genesis(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
            serving_incarnation,
            controller_term,
            controller_token,
        )?;
        Ok(Arc::new(Self {
            owner,
            authority_id,
            gate: Some(gate),
            local_gate_state: AtomicU64::new(ServingGateState::AdmissionClosed as u64),
            mapping,
            layout,
            format_generation,
            lanes: RwLock::new(Vec::new()),
            dispatch_permits: Arc::new(tokio::sync::Semaphore::new(dispatch_workers)),
            sqe_polled: Arc::new(AtomicU64::new(0)),
            completed: Arc::new(AtomicU64::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            handoff_requests: AtomicU64::new(0),
            handoff_grants: AtomicU64::new(0),
            handoff_releases: AtomicU64::new(0),
            handoff_drain_wait_ns: AtomicU64::new(0),
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
            direct_reader_registry: Arc::new(DirectMutationReaderRegistry::default()),
            direct_mutation: RwLock::new(None),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn initialize_genesis(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        format_generation: u32,
        authority_id: u32,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
        dispatch_workers: usize,
    ) -> Result<Arc<Self>, CxlAuthorityError> {
        if dispatch_workers == 0 {
            return Err(CxlAuthorityError::InvalidWorkerCount);
        }
        let owner = ServingRegionOwner::initialize(
            Arc::clone(&mapping),
            layout,
            format_generation,
            layout.layout_digest(),
        )?;
        let gate = CxlServingGate::initialize_genesis(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
            serving_incarnation,
            controller_term,
            controller_token,
        )?;
        Ok(Arc::new(Self {
            owner,
            authority_id,
            gate: Some(gate),
            local_gate_state: AtomicU64::new(ServingGateState::AdmissionClosed as u64),
            mapping,
            layout,
            format_generation,
            lanes: RwLock::new(Vec::new()),
            dispatch_permits: Arc::new(tokio::sync::Semaphore::new(dispatch_workers)),
            sqe_polled: Arc::new(AtomicU64::new(0)),
            completed: Arc::new(AtomicU64::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            handoff_requests: AtomicU64::new(0),
            handoff_grants: AtomicU64::new(0),
            handoff_releases: AtomicU64::new(0),
            handoff_drain_wait_ns: AtomicU64::new(0),
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
            direct_reader_registry: Arc::new(DirectMutationReaderRegistry::default()),
            direct_mutation: RwLock::new(None),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_clean_successor(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        format_generation: u32,
        authority_id: u32,
        target_serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
        dispatch_workers: usize,
    ) -> Result<Arc<Self>, CxlAuthorityError> {
        if dispatch_workers == 0 {
            return Err(CxlAuthorityError::InvalidWorkerCount);
        }
        let gate = CxlServingGate::open(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
        )?;
        let records = CxlCleanRestartStore::open(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
        )?;
        let certificate = records
            .read_certificate()?
            .ok_or(CxlAuthorityError::AdmissionClosed)?;
        let authorization = records
            .read_authorization(&certificate)?
            .ok_or(CxlAuthorityError::AdmissionClosed)?;
        if authorization.target_serving_incarnation != target_serving_incarnation
            || authorization.controller_term != controller_term
            || authorization.controller_token != controller_token
        {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        let current = gate.current()?;
        let recovering = match current.state {
            ServingGateState::CleanStopped => gate.transition_recovering(
                current,
                target_serving_incarnation,
                controller_term,
                controller_token,
            )?,
            ServingGateState::Recovering
                if current.serving_incarnation == target_serving_incarnation
                    && current.publication_generation
                        == authorization.target_recovering_gate_generation
                    && current.controller_term == controller_term
                    && current.controller_token == controller_token =>
            {
                current
            }
            _ => return Err(CxlAuthorityError::AdmissionClosed),
        };
        let owner = ServingRegionOwner::open_clean_successor(
            Arc::clone(&mapping),
            layout,
            format_generation,
            layout.layout_digest(),
            certificate,
            authorization,
            recovering,
        )?;
        Ok(Arc::new(Self {
            owner,
            authority_id,
            gate: Some(gate),
            local_gate_state: AtomicU64::new(ServingGateState::Recovering as u64),
            mapping,
            layout,
            format_generation,
            lanes: RwLock::new(Vec::new()),
            dispatch_permits: Arc::new(tokio::sync::Semaphore::new(dispatch_workers)),
            sqe_polled: Arc::new(AtomicU64::new(0)),
            completed: Arc::new(AtomicU64::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            handoff_requests: AtomicU64::new(0),
            handoff_grants: AtomicU64::new(0),
            handoff_releases: AtomicU64::new(0),
            handoff_drain_wait_ns: AtomicU64::new(0),
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
            direct_reader_registry: Arc::new(DirectMutationReaderRegistry::default()),
            direct_mutation: RwLock::new(None),
        }))
    }

    pub fn direct_reader_registry(&self) -> Arc<DirectMutationReaderRegistry> {
        Arc::clone(&self.direct_reader_registry)
    }

    pub fn install_direct_mutation_service(
        &self,
        service: Arc<DirectMutationService>,
    ) -> Result<(), CxlAuthorityError> {
        let mut current = self
            .direct_mutation
            .write()
            .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?;
        if current.is_some() {
            return Err(CxlAuthorityError::DirectMutationInstallation);
        }
        *current = Some(service);
        Ok(())
    }

    /// Bind the backend's physical persistence primitive to this authority's
    /// completion-publication boundary. The admission object holds only a
    /// weak reference, so installing it in the backend does not create a
    /// server/dispatcher/authority ownership cycle.
    pub fn range_persist_admission(self: &Arc<Self>) -> Arc<dyn RangePersistAdmission> {
        Arc::new(CxlRangePersistAdmission {
            authority: Arc::downgrade(self),
        })
    }

    fn begin_range_persistence(&self) -> io::Result<CxlRangePersistGuard> {
        let mut polls = 0u32;
        loop {
            if self
                .completion_persistence
                .persistence_active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
            quiescence_wait(&mut polls);
        }
        let guard = CxlRangePersistGuard {
            state: Arc::clone(&self.completion_persistence),
        };

        polls = 0;
        while self
            .completion_persistence
            .completion_publishers
            .load(Ordering::Acquire)
            != 0
        {
            quiescence_wait(&mut polls);
        }

        // No new completion can begin after persistence_active became true.
        // Wait until clients have consumed every completion published before
        // that boundary, then keep the boundary closed for the provider's
        // complete physical handoff.
        loop {
            let lanes = self
                .lanes
                .read()
                .map_err(|_| io::Error::other("CXL serving lane registry poisoned"))?
                .clone();
            let mut drained = true;
            for active in lanes {
                drained &= active
                    .lane
                    .completion_queue_empty()
                    .map_err(|error| io::Error::other(error.to_string()))?;
            }
            if drained {
                return Ok(guard);
            }
            quiescence_wait(&mut polls);
        }
    }

    /// Publish the recovered Genesis authority as SERVING. The shared Gate is
    /// visible before the O(1) process-local admission mirror opens.
    pub fn publish_genesis_serving(&self) -> Result<ServingGateSnapshot, CxlAuthorityError> {
        let gate = self.durable_gate()?;
        let current = gate.current()?;
        let serving = gate.transition(
            current,
            ServingGateState::Serving,
            current.serving_incarnation,
        )?;
        self.local_gate_state
            .store(ServingGateState::Serving as u64, Ordering::Release);
        Ok(serving)
    }

    pub fn publish_recovered_successor(&self) -> Result<ServingGateSnapshot, CxlAuthorityError> {
        let gate = self.durable_gate()?;
        let current = gate.current()?;
        if current.state != ServingGateState::Recovering {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        let serving = gate.transition(
            current,
            ServingGateState::Serving,
            current.serving_incarnation,
        )?;
        self.local_gate_state
            .store(ServingGateState::Serving as u64, Ordering::Release);
        Ok(serving)
    }

    pub fn serving_gate_snapshot(&self) -> Result<ServingGateSnapshot, CxlAuthorityError> {
        self.durable_gate()?.current().map_err(Into::into)
    }

    /// Fail closed locally first, then publish the shared admission boundary.
    /// In-flight requests may finish and are accounted for by
    /// `clean_quiescence`; no new non-recovery SQE is consumed afterward.
    pub fn close_serving_admission(&self) -> Result<ServingGateSnapshot, CxlAuthorityError> {
        self.local_gate_state
            .store(ServingGateState::AdmissionClosed as u64, Ordering::Release);
        let gate = self.durable_gate()?;
        let current = gate.current()?;
        match current.state {
            ServingGateState::Serving => gate
                .transition(
                    current,
                    ServingGateState::AdmissionClosed,
                    current.serving_incarnation,
                )
                .map_err(Into::into),
            ServingGateState::AdmissionClosed => Ok(current),
            ServingGateState::CleanStopped | ServingGateState::Recovering => {
                Err(CxlAuthorityError::AdmissionClosed)
            }
        }
    }

    /// O(active lanes) evidence scan used only by clean-stop control. The
    /// steady syscall path continues to use the process-local Gate mirror.
    pub fn clean_quiescence(&self) -> Result<CxlAuthorityQuiescence, CxlAuthorityError> {
        let lanes = self
            .lanes
            .read()
            .map_err(|_| CxlAuthorityError::DuplicateLane)?;
        let mut result = CxlAuthorityQuiescence {
            retired_client_lanes: u32::try_from(self.retired_client_lanes.load(Ordering::Acquire))
                .unwrap_or(u32::MAX),
            ..CxlAuthorityQuiescence::default()
        };
        for active in lanes.iter() {
            if active.lane.lane_role() == ServingLaneRole::RECOVERY_CONTROL {
                continue;
            }
            if active.lane.lane_role() == ServingLaneRole::CLIENT_FS {
                result.active_client_lanes = result.active_client_lanes.saturating_add(1);
            }
            if active.busy.load(Ordering::Acquire) {
                result.busy_non_recovery_lanes = result.busy_non_recovery_lanes.saturating_add(1);
            }
            let sequence = active.lane.sequence_snapshot()?;
            if sequence.sq_produced != sequence.sq_consumed
                || sequence.cq_produced != sequence.cq_consumed
            {
                result.unbalanced_non_recovery_lanes =
                    result.unbalanced_non_recovery_lanes.saturating_add(1);
            }
        }
        Ok(result)
    }

    pub fn publish_clean_stopped(
        &self,
        expected_closed: ServingGateSnapshot,
    ) -> Result<ServingGateSnapshot, CxlAuthorityError> {
        if expected_closed.state != ServingGateState::AdmissionClosed {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        self.local_gate_state
            .store(ServingGateState::AdmissionClosed as u64, Ordering::Release);
        self.durable_gate()?
            .transition(
                expected_closed,
                ServingGateState::CleanStopped,
                expected_closed.serving_incarnation,
            )
            .map_err(Into::into)
    }

    pub fn register_lane(
        self: &Arc<Self>,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
        connection: LegofsServer,
    ) -> Result<(), CxlAuthorityError> {
        self.register_lane_with_peer(
            lane_id,
            lane_role,
            session_generation,
            lane_generation,
            0,
            lane_generation,
            connection,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_lane_with_peer(
        self: &Arc<Self>,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
        peer_process_id: u32,
        peer_exec_incarnation: u64,
        connection: LegofsServer,
    ) -> Result<(), CxlAuthorityError> {
        if !self.serving_admission_open() {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        if lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlAuthorityError::UnsupportedLaneRole);
        }
        let inspector: Arc<dyn DirectOfdPinInspector> = self.clone();
        connection
            .install_direct_ofd_pin_inspector(inspector)
            .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?;
        let observer = connection.observer_handle().for_workload_endpoint(lane_id);
        let direct_mutation = self
            .direct_mutation
            .read()
            .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?
            .clone();
        let dispatcher = CxlFsDispatcher::new_for_cxl_lane(
            connection.clone(),
            direct_mutation,
            self.authority_id,
            DirectMutationLaneIdentity {
                lane_id,
                session_generation,
                lane_generation,
            },
        );
        self.register_active_lane(
            lane_id,
            lane_role,
            session_generation,
            lane_generation,
            observer,
            peer_process_id,
            peer_exec_incarnation,
            LaneDispatcher::ClientFs(dispatcher),
            Some(connection),
        )
    }

    pub(crate) fn namespace_layout(
        &self,
        namespace: &crate::namespace_authority::NamespaceAuthority,
    ) -> Result<ServingRegionLayout, CxlAuthorityError> {
        if !namespace.accepts_transport(
            &self.mapping,
            self.layout,
            self.authority_id,
            self.format_generation,
            false,
        ) {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        Ok(self.layout)
    }

    /// Register the identity namespace directly, without constructing legacy
    /// metadata/lifecycle state. Bootstrap must already have checked manifest
    /// compatibility; this boundary also binds the exact publication mapping.
    #[allow(clippy::too_many_arguments)]
    pub fn register_namespace_lane(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        peer_process_id: u32,
        peer_exec_incarnation: u64,
        namespace: Arc<crate::namespace_authority::NamespaceAuthority>,
        observer: ObserverHandle,
    ) -> Result<(), CxlAuthorityError> {
        if !self.serving_admission_open()
            || !namespace.accepts_transport(
                &self.mapping,
                self.layout,
                self.authority_id,
                self.format_generation,
                true,
            )
        {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        let observer = observer.for_workload_endpoint(lane_id);
        let dispatcher = CxlFsDispatcher::new_namespace_for_lane(
            namespace,
            observer.clone(),
            self.authority_id,
            crate::direct_mutation::DirectMutationLaneIdentity {
                lane_id,
                session_generation,
                lane_generation,
            },
        );
        self.register_active_lane(
            lane_id,
            ServingLaneRole::CLIENT_FS,
            session_generation,
            lane_generation,
            observer,
            peer_process_id,
            peer_exec_incarnation,
            LaneDispatcher::ClientFs(dispatcher),
            None,
        )
    }

    pub fn register_internal_lane(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        dispatcher: AuthorityInternalDispatcher,
    ) -> Result<(), CxlAuthorityError> {
        if !dispatcher.accepts_namespace_transport(
            &self.mapping,
            self.layout,
            self.authority_id,
            self.format_generation,
        ) {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        if let Some((source, destination)) = dispatcher.bound_peer() {
            if destination != self.authority_id
                || self
                    .layout
                    .authority_internal_lane_id(source, destination)
                    .ok()
                    != Some(lane_id)
            {
                return Err(CxlAuthorityError::UnsupportedLaneRole);
            }
        }
        self.register_active_lane(
            lane_id,
            ServingLaneRole::AUTHORITY_INTERNAL,
            session_generation,
            lane_generation,
            ObserverHandle::off(),
            0,
            0,
            LaneDispatcher::AuthorityInternal(dispatcher),
            None,
        )
    }

    pub fn register_recovery_lane(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        dispatcher: RecoveryControlDispatcher,
    ) -> Result<(), CxlAuthorityError> {
        self.register_active_lane(
            lane_id,
            ServingLaneRole::RECOVERY_CONTROL,
            session_generation,
            lane_generation,
            ObserverHandle::off(),
            0,
            0,
            LaneDispatcher::RecoveryControl(dispatcher),
            None,
        )
    }

    fn register_active_lane(
        &self,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
        observer: ObserverHandle,
        peer_process_id: u32,
        peer_exec_incarnation: u64,
        dispatcher: LaneDispatcher,
        reclaim_server: Option<LegofsServer>,
    ) -> Result<(), CxlAuthorityError> {
        let empty_poll_clock_stride = match observer.effective_mode() {
            ObservationMode::Off => 0,
            ObservationMode::Aggregate => 1024,
            ObservationMode::Sampled => 1,
        };
        let _publication =
            acquire_completion_publication_blocking(Arc::clone(&self.completion_persistence));
        let mut lanes = self
            .lanes
            .write()
            .map_err(|_| CxlAuthorityError::DuplicateLane)?;
        if lanes.iter().any(|lane| lane.lane_id == lane_id) {
            return Err(CxlAuthorityError::DuplicateLane);
        }
        self.owner
            .initialize_lane(lane_id, lane_role, session_generation, lane_generation)?;
        let lane = AuthorityLane::open(
            Arc::clone(&self.mapping),
            self.layout,
            lane_id,
            lane_role,
            self.format_generation,
            self.layout.layout_digest(),
            session_generation,
            lane_generation,
        )?;
        let direct_ofd_pin_sequence = lane.direct_ofd_pin_table_sequence()?;
        let direct_write_consumer = (lane_role == ServingLaneRole::CLIENT_FS)
            .then(|| {
                DirectWriteRingConsumer::open(
                    Arc::clone(&self.mapping),
                    self.layout,
                    lane_id,
                    self.format_generation,
                    session_generation,
                    lane_generation,
                )
                .map(Arc::new)
            })
            .transpose()
            .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?;
        if lane_role == ServingLaneRole::CLIENT_FS {
            self.direct_reader_registry
                .register(DirectMutationLaneIdentity {
                    lane_id,
                    session_generation,
                    lane_generation,
                })
                .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?;
        }
        lanes.push(Arc::new(ActiveLane {
            lane_id,
            lane,
            dispatcher,
            reclaim_server,
            observer,
            authority_id: self.authority_id,
            peer_process_id,
            peer_exec_incarnation,
            empty_poll_clock_stride,
            busy: AtomicBool::new(false),
            clean_retire_requested: AtomicBool::new(false),
            handoff_observed_generation: AtomicU64::new(0),
            handoff_pending_generation: AtomicU64::new(0),
            handoff_granted_generation: AtomicU64::new(0),
            handoff_drain_started: Mutex::new(None),
            handoff_failed: AtomicBool::new(false),
            handoff_empty_polls: AtomicU64::new(0),
            direct_ofd_pin_sequence: AtomicU64::new(direct_ofd_pin_sequence),
            direct_write_consumer,
            direct_write_busy: AtomicBool::new(false),
            sqe_consumed: AtomicU64::new(0),
            cqe_published: AtomicU64::new(0),
            authority_queue_wait_ns: AtomicU64::new(0),
            successful_request_poll_ns: AtomicU64::new(0),
            dispatcher_backend_ns: AtomicU64::new(0),
            completion_publication_wait_ns: AtomicU64::new(0),
            cqe_publish_ns: AtomicU64::new(0),
        }));
        Ok(())
    }

    /// Finalize only lanes whose successful RELEASE_OWNER response has been
    /// consumed by the client. Retired descriptors remain non-reusable in the
    /// current serving generation.
    pub fn retire_clean_client_lanes(&self) -> Result<(u32, u32), CxlAuthorityError> {
        let mut lanes = self
            .lanes
            .write()
            .map_err(|_| CxlAuthorityError::DuplicateLane)?;
        let mut pending = std::mem::take(&mut *lanes).into_iter();
        let mut retained = Vec::new();
        let mut retired = 0u32;
        while let Some(active) = pending.next() {
            let eligible = active.lane.lane_role() == ServingLaneRole::CLIENT_FS
                && active.clean_retire_requested.load(Ordering::Acquire)
                && !active.busy.load(Ordering::Acquire)
                && !active.direct_write_busy.load(Ordering::Acquire)
                && active
                    .direct_write_consumer
                    .as_ref()
                    .map_or(true, |ring| ring.is_idle().unwrap_or(false));
            if !eligible {
                retained.push(active);
                continue;
            }
            match self.owner.retire_lane(
                active.lane.lane_id(),
                active.lane.lane_role(),
                active.lane.session_generation(),
                active.lane.lane_generation(),
            ) {
                Ok(true) => {
                    self.direct_reader_registry
                        .unregister(DirectMutationLaneIdentity {
                            lane_id: active.lane.lane_id(),
                            session_generation: active.lane.session_generation(),
                            lane_generation: active.lane.lane_generation(),
                        })
                        .map_err(|_| CxlAuthorityError::DirectMutationInstallation)?;
                    retired = retired.saturating_add(1);
                }
                Ok(false) => retained.push(active),
                Err(error) => {
                    retained.push(active);
                    retained.extend(pending);
                    *lanes = retained;
                    return Err(error.into());
                }
            }
        }
        let active_client_lanes = retained
            .iter()
            .filter(|active| active.lane.lane_role() == ServingLaneRole::CLIENT_FS)
            .count();
        let active_client_lanes = u32::try_from(active_client_lanes).unwrap_or(u32::MAX);
        self.retired_client_lanes
            .fetch_add(u64::from(retired), Ordering::AcqRel);
        *lanes = retained;
        Ok((retired, active_client_lanes))
    }

    fn fail_persistence_handoff(&self, active: &ActiveLane) {
        if !active.handoff_failed.swap(true, Ordering::AcqRel) {
            self.rejected.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Once a lane has granted a handoff, do not poll its SQ until the exact
    /// generation is released. Ordinary timeout or inactivity is never a
    /// release proof.
    fn progress_granted_persistence_handoff(
        &self,
        active: &ActiveLane,
    ) -> PersistenceHandoffLaneAction {
        if active.lane.lane_role() != ServingLaneRole::CLIENT_FS {
            return PersistenceHandoffLaneAction::Normal;
        }
        if active.handoff_failed.load(Ordering::Acquire) {
            return PersistenceHandoffLaneAction::Blocked;
        }
        let generation = active.handoff_granted_generation.load(Ordering::Acquire);
        if generation == 0 {
            return PersistenceHandoffLaneAction::Normal;
        }
        match active.lane.probe_persistence_release_generation() {
            Ok(release) if release != generation => PersistenceHandoffLaneAction::Blocked,
            Ok(_) => match active.lane.observe_persistence_handoff() {
                Ok(PersistenceHandoffPhase::Idle(observed)) if observed == generation => {
                    active
                        .handoff_granted_generation
                        .store(0, Ordering::Release);
                    self.handoff_releases.fetch_add(1, Ordering::Relaxed);
                    PersistenceHandoffLaneAction::Progressed
                }
                Ok(PersistenceHandoffPhase::Granted(observed)) if observed == generation => {
                    PersistenceHandoffLaneAction::Blocked
                }
                Ok(_) | Err(_) => {
                    self.fail_persistence_handoff(active);
                    PersistenceHandoffLaneAction::Blocked
                }
            },
            Err(_) => {
                self.fail_persistence_handoff(active);
                PersistenceHandoffLaneAction::Blocked
            }
        }
    }

    /// Grant only after the lane is cursor-balanced and no dispatched request
    /// remains active. The writer then owns this endpoint until release.
    fn try_grant_persistence_handoff(&self, active: &ActiveLane) -> bool {
        let generation = active.handoff_pending_generation.load(Ordering::Acquire);
        if generation == 0 {
            return false;
        }
        match active.lane.observe_persistence_handoff() {
            Ok(PersistenceHandoffPhase::Requested(observed)) if observed == generation => {}
            Ok(_) | Err(_) => {
                self.fail_persistence_handoff(active);
                return false;
            }
        }
        let sequence = match active.lane.sequence_snapshot() {
            Ok(sequence) => sequence,
            Err(_) => {
                self.fail_persistence_handoff(active);
                return false;
            }
        };
        if sequence.sq_produced != sequence.sq_consumed
            || sequence.sq_consumed != sequence.cq_produced
            || sequence.cq_produced != sequence.cq_consumed
            || active.direct_write_busy.load(Ordering::Acquire)
        {
            return false;
        }
        let drain_started = active
            .handoff_drain_started
            .lock()
            .ok()
            .and_then(|mut started| started.take());
        let started = match drain_started {
            Some((observed, started)) if observed == generation => started,
            _ => {
                self.fail_persistence_handoff(active);
                return false;
            }
        };
        if active.lane.grant_persistence_handoff(generation).is_err() {
            self.fail_persistence_handoff(active);
            return false;
        }
        self.handoff_drain_wait_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        active
            .handoff_pending_generation
            .store(0, Ordering::Release);
        active
            .handoff_granted_generation
            .store(generation, Ordering::Release);
        self.handoff_grants.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Probe the CXL request word only after a bounded number of empty SQ
    /// polls, keeping the successful command path free of handoff traffic.
    fn probe_persistence_handoff_after_empty(&self, active: &ActiveLane, empty_polls: u64) -> bool {
        if active.lane.lane_role() != ServingLaneRole::CLIENT_FS
            || active.handoff_failed.load(Ordering::Acquire)
            || empty_polls % PERSISTENCE_HANDOFF_EMPTY_PROBE_STRIDE != 0
        {
            return false;
        }
        if active.handoff_pending_generation.load(Ordering::Acquire) != 0 {
            return self.try_grant_persistence_handoff(active);
        }
        let request = match active.lane.probe_persistence_request_generation() {
            Ok(request) => request,
            Err(_) => {
                self.fail_persistence_handoff(active);
                return false;
            }
        };
        let observed = active.handoff_observed_generation.load(Ordering::Acquire);
        if request == observed {
            return false;
        }
        if observed.checked_add(1) != Some(request)
            || !matches!(
                active.lane.observe_persistence_handoff(),
                Ok(PersistenceHandoffPhase::Requested(generation)) if generation == request
            )
        {
            self.fail_persistence_handoff(active);
            return false;
        }
        let mut drain_started = match active.handoff_drain_started.lock() {
            Ok(started) => started,
            Err(_) => {
                self.fail_persistence_handoff(active);
                return false;
            }
        };
        if drain_started.is_some() {
            self.fail_persistence_handoff(active);
            return false;
        }
        *drain_started = Some((request, Instant::now()));
        drop(drain_started);
        active
            .handoff_observed_generation
            .store(request, Ordering::Release);
        active
            .handoff_pending_generation
            .store(request, Ordering::Release);
        self.handoff_requests.fetch_add(1, Ordering::Relaxed);
        self.try_grant_persistence_handoff(active)
    }

    pub fn spawn_progress(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        self.spawn_progress_with_wait_mode(AuthorityIdleWaitMode::default())
    }

    pub fn spawn_progress_with_wait_mode(
        self: &Arc<Self>,
        mode: AuthorityIdleWaitMode,
    ) -> tokio::task::JoinHandle<()> {
        let authority = Arc::clone(self);
        tokio::spawn(async move { authority.progress_forever(mode).await })
    }

    fn progress_direct_write_proofs(&self, active: &ActiveLane) -> bool {
        let (Some(ring), Some(server)) = (
            active.direct_write_consumer.as_ref(),
            active.reclaim_server.as_ref(),
        ) else {
            return false;
        };
        let proofs = match ring.proof_prefix(32) {
            Ok(proofs) => proofs,
            Err(error) => {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_PROOF_SCAN_FAILED lane={} error={:?}",
                    active.lane_id,
                    error,
                );
                return false;
            }
        };
        let mut progressed = false;
        for proof in proofs {
            let record = match ring.record_at(proof.record_sequence) {
                Ok(record) => record,
                Err(error) => {
                    log::warn!(
                        "LEGOFS_DIRECT_WRITE_RING_PROOF_RECORD_FAILED lane={} sequence={} error={:?}",
                        active.lane_id,
                        proof.record_sequence,
                        error,
                    );
                    let _ = ring.fail_at(proof.record_sequence);
                    break;
                }
            };
            let identity = PayloadPublicationIdentity::DirectWriteRing {
                lane_id: active.lane_id,
                lane_generation: active.lane.lane_generation(),
                record_sequence: proof.record_sequence,
            };
            let result = server.record_direct_mutation_write_proof(
                self.authority_id,
                active.lane.session_generation(),
                record.body.owner,
                record.body.file.local_ino,
                identity,
                record.body.arena_lease.op_id,
                proof.provider_generation,
                proof.completion_sequence,
                proof.evidence_digest,
            );
            if let Err(error) = result {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_PROOF_APPLY_FAILED lane={} sequence={} error={:?}",
                    active.lane_id,
                    proof.record_sequence,
                    error,
                );
                let _ = ring.fail_at(proof.record_sequence);
                break;
            }
            if let Err(error) = ring.mark_durable(proof.record_sequence, proof.record_sequence + 1)
            {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_DURABLE_FAILED lane={} sequence={} error={:?}",
                    active.lane_id,
                    proof.record_sequence,
                    error,
                );
                let _ = ring.fail_at(proof.record_sequence);
                break;
            }
            if let Err(error) = ring.advance_authority_durable() {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_AUTHORITY_DURABLE_FAILED lane={} sequence={} error={:?}",
                    active.lane_id,
                    proof.record_sequence,
                    error,
                );
                let _ = ring.fail_at(proof.record_sequence);
                break;
            }
            progressed = true;
        }
        progressed
    }

    fn schedule_direct_write_apply(self: &Arc<Self>, active: &Arc<ActiveLane>) -> bool {
        let (Some(ring), Some(server)) = (
            active.direct_write_consumer.as_ref(),
            active.reclaim_server.as_ref(),
        ) else {
            return false;
        };
        match ring.failed_sequence() {
            Ok(failed_sequence) if failed_sequence != 0 => return false,
            Ok(_) => {}
            Err(error) => {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_SNAPSHOT_FAILED lane={} error={:?}",
                    active.lane_id,
                    error,
                );
                return false;
            }
        }
        if active
            .direct_write_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        let records = match ring.visible_prefix(32) {
            Ok(records) => records,
            Err(error) => {
                log::warn!(
                    "LEGOFS_DIRECT_WRITE_RING_SCAN_FAILED lane={} error={:?}",
                    active.lane_id,
                    error,
                );
                active.direct_write_busy.store(false, Ordering::Release);
                return false;
            }
        };
        if records.is_empty() {
            active.direct_write_busy.store(false, Ordering::Release);
            return false;
        }

        let authority = Arc::clone(self);
        let active = Arc::clone(active);
        let ring = Arc::clone(ring);
        let server = server.clone();
        let execution_budget = Arc::clone(&self.dispatch_permits);
        tokio::spawn(async move {
            let mut dependencies = HashSet::new();
            for record in &records {
                let capability = match DirectWritePinCapability::decode(record.body.ofd_token) {
                    Ok(capability) => capability,
                    Err(error) => {
                        log::warn!(
                            "LEGOFS_DIRECT_WRITE_RING_PIN_DECODE_FAILED lane={} sequence={} error={:?}",
                            active.lane_id,
                            record.sequence,
                            error,
                        );
                        let _ = ring.fail_at(record.sequence);
                        active.direct_write_busy.store(false, Ordering::Release);
                        return;
                    }
                };
                let pin = authority
                    .live_pin_token(
                        active.lane_id,
                        active.lane.session_generation(),
                        active.lane.lane_generation(),
                        record.body.owner,
                        record.body.ofd_id,
                        record.body.file,
                        capability.slot_index,
                        capability.slot_generation,
                    )
                    .ok()
                    .flatten();
                let Some(pin) = pin else {
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_RING_PIN_REJECTED lane={} sequence={} ofd={}",
                        active.lane_id, record.sequence, record.body.ofd_id,
                    );
                    let _ = ring.fail_at(record.sequence);
                    active.direct_write_busy.store(false, Ordering::Release);
                    return;
                };
                match pin.record.direct_create_dependency() {
                    Ok(Some(dependency)) => {
                        dependencies.insert(dependency);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        log::warn!(
                            "LEGOFS_DIRECT_WRITE_RING_DEPENDENCY_DECODE_FAILED lane={} sequence={} error={:?}",
                            active.lane_id,
                            record.sequence,
                            error,
                        );
                        let _ = ring.fail_at(record.sequence);
                        active.direct_write_busy.store(false, Ordering::Release);
                        return;
                    }
                }
            }
            let direct_mutation = authority
                .direct_mutation
                .read()
                .ok()
                .and_then(|service| service.clone());
            if let Some(direct_mutation) = direct_mutation {
                for dependency in dependencies {
                    if let Err(error) = direct_mutation
                        .progress_write_ring_dependency(dependency)
                        .await
                    {
                        log::warn!(
                            "LEGOFS_DIRECT_WRITE_RING_DEPENDENCY_FAILED serving_lane={} mutation_lane={} lease_generation={} record_sequence={} error={:?}",
                            active.lane_id,
                            dependency.lane_id,
                            dependency.lease_generation,
                            dependency.record_sequence,
                            error,
                        );
                        let _ = ring.fail_at(records[0].sequence);
                        active.direct_write_busy.store(false, Ordering::Release);
                        return;
                    }
                }
            }
            // A direct-created OFD was installed by the dependency cut above;
            // an existing-file direct open has only its LIVE shared pin. Make
            // both cases converge on one idempotent OpenSet entry before the
            // lifecycle write becomes visible. This replaces a separate
            // MaterializeDirectOfdPin SQE while preserving close/unlink rules.
            let mut materialized = HashSet::new();
            for record in &records {
                let capability = match DirectWritePinCapability::decode(record.body.ofd_token) {
                    Ok(capability) => capability,
                    Err(error) => {
                        log::warn!(
                            "LEGOFS_DIRECT_WRITE_RING_PIN_DECODE_FAILED lane={} sequence={} error={:?}",
                            active.lane_id,
                            record.sequence,
                            error,
                        );
                        let _ = ring.fail_at(record.sequence);
                        active.direct_write_busy.store(false, Ordering::Release);
                        return;
                    }
                };
                if !materialized.insert((
                    record.body.ofd_id,
                    capability.slot_index,
                    capability.slot_generation,
                )) {
                    continue;
                }
                if let Err(error) = server.materialize_direct_ofd_pin(
                    active.lane_id,
                    active.lane.session_generation(),
                    active.lane.lane_generation(),
                    record.body.owner,
                    record.body.ofd_id,
                    record.body.file,
                    active.lane_id,
                    capability.slot_index,
                    capability.slot_generation,
                ) {
                    log::warn!(
                        "LEGOFS_DIRECT_WRITE_RING_OFD_MATERIALIZE_FAILED lane={} sequence={} ofd={} error={:?}",
                        active.lane_id,
                        record.sequence,
                        record.body.ofd_id,
                        error,
                    );
                    let _ = ring.fail_at(record.sequence);
                    active.direct_write_busy.store(false, Ordering::Release);
                    return;
                }
            }
            let applied = with_execution_budget(
                Arc::clone(&execution_budget),
                server.apply_direct_write_ring_records(
                    active.lane_id,
                    active.lane.lane_generation(),
                    &records,
                ),
            )
            .await;
            match applied {
                Ok(dispositions) if dispositions.len() == records.len() => {
                    for (record, writer_receipt_required) in
                        records.iter().zip(dispositions.into_iter())
                    {
                        let sequence = record.sequence;
                        let disposition = if writer_receipt_required {
                            DirectWriteDisposition::WriterProofRequired
                        } else {
                            DirectWriteDisposition::ProofNotRequired
                        };
                        if let Err(error) = ring.mark_applied(sequence, sequence + 1, disposition) {
                            log::warn!(
                                "LEGOFS_DIRECT_WRITE_RING_APPLIED_CURSOR_FAILED lane={} sequence={} error={:?}",
                                active.lane_id,
                                sequence,
                                error,
                            );
                            let _ = ring.fail_at(sequence);
                            break;
                        }
                        if !writer_receipt_required {
                            if let Err(error) = ring.advance_authority_durable() {
                                eprintln!(
                                    "LEGOFS_DIRECT_WRITE_RING_AUTHORITY_DURABLE_FAILED lane={} sequence={} error={:?}",
                                    active.lane_id,
                                    sequence,
                                    error,
                                );
                                let _ = ring.fail_at(sequence);
                                break;
                            }
                        }
                    }
                }
                Ok(_) => {
                    let sequence = records[0].sequence;
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_RING_APPLY_FAILED lane={} sequence={} error=outcome-count",
                        active.lane_id, sequence,
                    );
                    let _ = ring.fail_at(sequence);
                }
                Err(error) => {
                    let sequence = records[0].sequence;
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_RING_APPLY_FAILED lane={} sequence={} error={:?}",
                        active.lane_id, sequence, error,
                    );
                    let _ = ring.fail_at(sequence);
                }
            }
            active.direct_write_busy.store(false, Ordering::Release);
        });
        true
    }

    async fn progress_forever(self: Arc<Self>, mode: AuthorityIdleWaitMode) {
        let started = Instant::now();
        let mut last_report = started;
        let mut idle_waits = 0_u64;
        let mut idle_wait_ns = 0_u64;
        let mut poll_observation = HashMap::<u32, LanePollObservation>::new();
        let policy = format!(
            "LEGOFS_CXL_EXECUTION_POLICY mode=runnable-poll budget={} request_bound=one-per-registered-lane idle_wait_mode={}\n",
            self.dispatch_permits.available_permits(),
            mode.as_str()
        );
        let _ = std::io::stderr().lock().write_all(policy.as_bytes());
        loop {
            let lanes = self
                .lanes
                .read()
                .map(|lanes| lanes.clone())
                .unwrap_or_default();
            // Every registered lane owns at most one dispatch future through
            // CQ publication. Runnable polls share the fixed execution budget;
            // parked futures cannot exclude the commands that wake them.
            let mut made_progress = false;
            for active in lanes {
                let gate_state = self.local_gate_state.load(Ordering::Acquire);
                let recovery_only = active.lane.lane_role() == ServingLaneRole::AUTHORITY_INTERNAL
                    && gate_state == ServingGateState::Recovering as u64;
                if active.lane.lane_role() != ServingLaneRole::RECOVERY_CONTROL
                    && !recovery_only
                    && gate_state != ServingGateState::Serving as u64
                {
                    continue;
                }
                match self.progress_granted_persistence_handoff(&active) {
                    PersistenceHandoffLaneAction::Normal => {}
                    PersistenceHandoffLaneAction::Blocked => continue,
                    PersistenceHandoffLaneAction::Progressed => {
                        made_progress = true;
                        continue;
                    }
                }
                if active.handoff_pending_generation.load(Ordering::Acquire) != 0 {
                    if active
                        .busy
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        made_progress |= self.try_grant_persistence_handoff(&active);
                        active.busy.store(false, Ordering::Release);
                    }
                    continue;
                }
                // The direct-write ring is part of the same endpoint as the
                // SQ/CQ. Once a persistence handoff is pending or granted,
                // the authority must not touch either surface. A ring apply
                // that began before the request is observed keeps
                // `direct_write_busy` set, so try_grant_persistence_handoff
                // cannot publish the grant until that access has completed.
                made_progress |= self.progress_direct_write_proofs(&active);
                made_progress |= self.schedule_direct_write_apply(&active);
                if active
                    .busy
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    continue;
                }
                let poll_started = Instant::now();
                match active.lane.poll_request() {
                    Ok(Some(pending)) => {
                        active.handoff_empty_polls.store(0, Ordering::Relaxed);
                        let request_started = poll_started.clone();
                        let successful_poll_ns = elapsed_ns(poll_started);
                        active
                            .successful_request_poll_ns
                            .fetch_add(successful_poll_ns, Ordering::Relaxed);
                        made_progress = true;
                        self.sqe_polled.fetch_add(1, Ordering::Relaxed);
                        active.sqe_consumed.fetch_add(1, Ordering::Relaxed);
                        let identity =
                            active.request_identity(pending.sqe.request_id, pending.sqe.op_id);
                        let context = active.observer.bind_request_context(
                            active.observation_context(pending.sqe.opcode),
                            identity,
                        );
                        let poll_state = poll_observation.entry(active.lane_id).or_default();
                        let last_sampled_empty_poll = poll_state.last_sampled_empty_poll.take();
                        let empty_polls = std::mem::take(&mut poll_state.empty_polls_since_request);
                        let sq_detection_bound_ns = if context.duration_sampled {
                            last_sampled_empty_poll.map(elapsed_ns).unwrap_or(0)
                        } else {
                            0
                        };
                        active.observer.record_duration(
                            context,
                            ObservationKey {
                                component: ComponentId::AuthorityProgress,
                                stage: StageId::SqDetectionBound,
                                kind: ObservationKind::Wait,
                            },
                            ObservationResult::Success,
                            sq_detection_bound_ns,
                            u64::from(last_sampled_empty_poll.is_some()),
                            0,
                        );
                        active.observer.record(
                            context,
                            ObservationKey {
                                component: ComponentId::AuthorityProgress,
                                stage: StageId::LaneScan,
                                kind: ObservationKind::Counter,
                            },
                            ObservationResult::Success,
                            empty_polls.saturating_add(1),
                            empty_polls,
                        );
                        active.observer.record_duration(
                            context,
                            ObservationKey {
                                component: ComponentId::AuthorityProgress,
                                stage: StageId::Admission,
                                kind: ObservationKind::ExclusiveWork,
                            },
                            ObservationResult::Success,
                            successful_poll_ns,
                            1,
                            pending.body.len() as u64,
                        );
                        active
                            .observer
                            .record_request(context, identity, RequestEdge::Observe);
                        let dequeued = Instant::now();
                        let completed = Arc::clone(&self.completed);
                        let rejected = Arc::clone(&self.rejected);
                        let completion_persistence = Arc::clone(&self.completion_persistence);
                        let execution_budget = Arc::clone(&self.dispatch_permits);
                        tokio::spawn(async move {
                            let scheduler_wait_ns = elapsed_ns(dequeued);
                            active
                                .authority_queue_wait_ns
                                .fetch_add(scheduler_wait_ns, Ordering::Relaxed);
                            active.observer.record_duration(
                                context,
                                ObservationKey {
                                    component: ComponentId::AuthorityProgress,
                                    stage: StageId::SchedulerWait,
                                    kind: ObservationKind::Wait,
                                },
                                ObservationResult::Success,
                                scheduler_wait_ns,
                                1,
                                0,
                            );
                            let dispatch_scope = active.observer.scope(
                                context,
                                ObservationKey {
                                    component: ComponentId::AuthorityProgress,
                                    stage: StageId::ActiveDispatch,
                                    kind: ObservationKind::Parent,
                                },
                            );
                            let dispatch_started = Instant::now();
                            let dispatch_result = with_execution_budget(
                                execution_budget,
                                active.dispatcher.dispatch(
                                    context,
                                    pending.sqe.opcode,
                                    &pending.body,
                                    recovery_only,
                                ),
                            )
                            .await;
                            let dispatch_ns = elapsed_ns(dispatch_started);
                            active
                                .dispatcher_backend_ns
                                .fetch_add(dispatch_ns, Ordering::Relaxed);
                            dispatch_scope.finish(
                                if dispatch_result.is_ok() {
                                    ObservationResult::Success
                                } else {
                                    ObservationResult::Error
                                },
                                1,
                                pending.body.len() as u64,
                            );
                            match dispatch_result {
                                Ok(response) => {
                                    let publication_wait_scope = active.observer.scope(
                                        context,
                                        ObservationKey {
                                            component: ComponentId::AuthorityProgress,
                                            stage: StageId::CompletionPublicationWait,
                                            kind: ObservationKind::Wait,
                                        },
                                    );
                                    let publication_wait_started = Instant::now();
                                    let _publication = acquire_completion_publication(Arc::clone(
                                        &completion_persistence,
                                    ))
                                    .await;
                                    active.completion_publication_wait_ns.fetch_add(
                                        elapsed_ns(publication_wait_started),
                                        Ordering::Relaxed,
                                    );
                                    publication_wait_scope.finish(ObservationResult::Success, 1, 0);
                                    let evidence_boundary = (active.lane.lane_role()
                                        == ServingLaneRole::CLIENT_FS
                                        && pending.sqe.opcode == opcode::RELEASE_OWNER)
                                        || (active.lane.lane_role()
                                            == ServingLaneRole::RECOVERY_CONTROL
                                            && pending.sqe.opcode == recovery_opcode::CHECKPOINT);
                                    if evidence_boundary {
                                        if active
                                            .lane
                                            .publish_timing_evidence(active.timing_snapshot(true))
                                            .is_err()
                                        {
                                            rejected.fetch_add(1, Ordering::Relaxed);
                                            active.record_request_service(
                                                context,
                                                request_started,
                                                ObservationResult::Error,
                                                response.len() as u64,
                                            );
                                            active.busy.store(false, Ordering::Release);
                                            return;
                                        }
                                    }
                                    let clean_release = active.lane.lane_role()
                                        == ServingLaneRole::CLIENT_FS
                                        && pending.sqe.opcode == opcode::RELEASE_OWNER;
                                    if clean_release {
                                        // Publish eligibility before the CQE;
                                        // consuming that CQE is the grace edge
                                        // checked by retire_lane's counters.
                                        active
                                            .clean_retire_requested
                                            .store(true, Ordering::Release);
                                    }
                                    let publish_scope = active.observer.scope(
                                        context,
                                        ObservationKey {
                                            component: ComponentId::AuthorityProgress,
                                            stage: StageId::CqePublish,
                                            kind: ObservationKind::ExclusiveWork,
                                        },
                                    );
                                    let publish_started = Instant::now();
                                    let completion_published = active
                                        .lane
                                        .complete(
                                            &pending,
                                            CompletionDisposition::Completed,
                                            0,
                                            0,
                                            &response,
                                        )
                                        .is_ok();
                                    publish_scope.finish(
                                        if completion_published {
                                            ObservationResult::Success
                                        } else {
                                            ObservationResult::Error
                                        },
                                        1,
                                        response.len() as u64,
                                    );
                                    if completion_published {
                                        active.cqe_publish_ns.fetch_add(
                                            elapsed_ns(publish_started),
                                            Ordering::Relaxed,
                                        );
                                        active.cqe_published.fetch_add(1, Ordering::Relaxed);
                                        completed.fetch_add(1, Ordering::Relaxed);
                                        active.observer.record_request(
                                            context,
                                            identity,
                                            RequestEdge::Publish,
                                        );
                                        active.record_request_service(
                                            context,
                                            request_started,
                                            ObservationResult::Success,
                                            response.len() as u64,
                                        );
                                    } else {
                                        if clean_release {
                                            active
                                                .clean_retire_requested
                                                .store(false, Ordering::Release);
                                        }
                                        rejected.fetch_add(1, Ordering::Relaxed);
                                        active.record_request_service(
                                            context,
                                            request_started,
                                            ObservationResult::Error,
                                            response.len() as u64,
                                        );
                                    }
                                }
                                Err(_) => {
                                    let publication_wait_scope = active.observer.scope(
                                        context,
                                        ObservationKey {
                                            component: ComponentId::AuthorityProgress,
                                            stage: StageId::CompletionPublicationWait,
                                            kind: ObservationKind::Wait,
                                        },
                                    );
                                    let publication_wait_started = Instant::now();
                                    let _publication = acquire_completion_publication(Arc::clone(
                                        &completion_persistence,
                                    ))
                                    .await;
                                    active.completion_publication_wait_ns.fetch_add(
                                        elapsed_ns(publication_wait_started),
                                        Ordering::Relaxed,
                                    );
                                    publication_wait_scope.finish(ObservationResult::Success, 1, 0);
                                    let publish_scope = active.observer.scope(
                                        context,
                                        ObservationKey {
                                            component: ComponentId::AuthorityProgress,
                                            stage: StageId::CqePublish,
                                            kind: ObservationKind::ExclusiveWork,
                                        },
                                    );
                                    let publish_started = Instant::now();
                                    let completion_published = active
                                        .lane
                                        .complete(
                                            &pending,
                                            CompletionDisposition::Rejected,
                                            libc::EPROTO,
                                            -1,
                                            &[],
                                        )
                                        .is_ok();
                                    publish_scope.finish(
                                        if completion_published {
                                            ObservationResult::Success
                                        } else {
                                            ObservationResult::Error
                                        },
                                        1,
                                        0,
                                    );
                                    active
                                        .cqe_publish_ns
                                        .fetch_add(elapsed_ns(publish_started), Ordering::Relaxed);
                                    active.cqe_published.fetch_add(1, Ordering::Relaxed);
                                    rejected.fetch_add(1, Ordering::Relaxed);
                                    if completion_published {
                                        active.observer.record_request(
                                            context,
                                            identity,
                                            RequestEdge::Publish,
                                        );
                                    }
                                    active.record_request_service(
                                        context,
                                        request_started,
                                        ObservationResult::Error,
                                        0,
                                    );
                                }
                            }
                            active.busy.store(false, Ordering::Release);
                        });
                    }
                    Ok(None) => {
                        let handoff_empty_polls = active
                            .handoff_empty_polls
                            .fetch_add(1, Ordering::Relaxed)
                            .saturating_add(1);
                        if active.empty_poll_clock_stride != 0 {
                            let state = poll_observation.entry(active.lane_id).or_default();
                            state.empty_polls_since_request =
                                state.empty_polls_since_request.saturating_add(1);
                            if state.empty_polls_since_request % active.empty_poll_clock_stride == 0
                            {
                                state.last_sampled_empty_poll = Some(Instant::now());
                            }
                        }
                        made_progress |= self
                            .probe_persistence_handoff_after_empty(&active, handoff_empty_polls);
                        if let Some(server) = active
                            .reclaim_server
                            .as_ref()
                            .filter(|server| server.has_pending_direct_ofd_reclaims())
                        {
                            if let Ok(sequence) = active.lane.direct_ofd_pin_table_sequence() {
                                let previous =
                                    active.direct_ofd_pin_sequence.load(Ordering::Acquire);
                                if sequence != previous && sequence != 0 && sequence & 1 == 0 {
                                    active
                                        .direct_ofd_pin_sequence
                                        .store(sequence, Ordering::Release);
                                    match server.schedule_released_direct_ofd_pin_reap() {
                                        Ok(()) => made_progress = true,
                                        Err(error) => log::warn!(
                                            "LEGOFS_DIRECT_OFD_REAP_SCHEDULE_FAILED lane={} sequence={} error={:?}",
                                            active.lane_id,
                                            sequence,
                                            error,
                                        ),
                                    }
                                }
                            }
                        }
                        active.busy.store(false, Ordering::Release);
                    }
                    Err(_) => {
                        self.rejected.fetch_add(1, Ordering::Relaxed);
                        active.busy.store(false, Ordering::Release);
                    }
                };
            }
            if !made_progress {
                // Device-DAX atomics are ordinary coherent loads on hardware,
                // but the QEMU functional adapter turns each miss into a
                // protocol transaction. Bound idle traffic so persistence
                // fences cannot be starved by an empty-SQ poll storm.
                // The default preserves that adapter policy. Native coherent
                // loads may explicitly select cooperative scheduling instead.
                let wait_started = Instant::now();
                mode.wait().await;
                idle_waits = idle_waits.saturating_add(1);
                idle_wait_ns = idle_wait_ns.saturating_add(elapsed_ns(wait_started));
            }
            if last_report.elapsed() >= Duration::from_secs(5) {
                eprintln!("LEGOFS_CXL_AUTHORITY_IDLE mode={} cumulative=true waits={} wait_ns={} elapsed_ns={} sqe_polled={} completed={}",
                    mode.as_str(), idle_waits, idle_wait_ns, elapsed_ns(started),
                    self.sqe_polled.load(Ordering::Relaxed), self.completed.load(Ordering::Relaxed));
                last_report = Instant::now();
            }
        }
    }

    pub fn counters(&self) -> CxlAuthorityCounters {
        CxlAuthorityCounters {
            sqe_polled: self.sqe_polled.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            handoff_requests: self.handoff_requests.load(Ordering::Relaxed),
            handoff_grants: self.handoff_grants.load(Ordering::Relaxed),
            handoff_releases: self.handoff_releases.load(Ordering::Relaxed),
            handoff_drain_wait_ns: self.handoff_drain_wait_ns.load(Ordering::Relaxed),
        }
    }

    fn serving_admission_open(&self) -> bool {
        self.local_gate_state.load(Ordering::Acquire) == ServingGateState::Serving as u64
    }

    fn durable_gate(&self) -> Result<&CxlServingGate, CxlAuthorityError> {
        self.gate.as_ref().ok_or(CxlAuthorityError::AdmissionClosed)
    }
}

impl CxlServingAuthority {
    #[allow(clippy::too_many_arguments)]
    fn live_pin_token(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        owner: u64,
        ofd_id: u64,
        file: legofs_common::serving_transport::internal::FileId,
        slot_index: u32,
        slot_generation: u64,
    ) -> Result<Option<DirectOfdPinToken>, Error> {
        if file.home_authority != self.authority_id
            || file.home_generation != self.format_generation
        {
            return Ok(None);
        }
        let lanes = self.lanes.read().map_err(|_| Error::Io)?;
        let Some(active) = lanes.iter().find(|active| {
            active.lane_id == lane_id
                && active.lane.lane_role() == ServingLaneRole::CLIENT_FS
                && active.lane.session_generation() == session_generation
                && active.lane.lane_generation() == lane_generation
        }) else {
            return Ok(None);
        };
        let snapshot = active
            .lane
            .direct_ofd_pin_snapshot()
            .map_err(|_| Error::Io)?;
        Ok(snapshot.active.into_iter().find(|pin| {
            pin.lane_id == lane_id
                && pin.slot_index == slot_index
                && pin.record.slot_generation == slot_generation
                && pin.record.state == DirectOfdPinState::Live
                && pin.record.session_generation == session_generation
                && pin.record.lane_generation == lane_generation
                && pin.record.owner == owner
                && pin.record.ofd_id == ofd_id
                && pin.record.file == file
        }))
    }
}

impl DirectOfdPinInspector for CxlServingAuthority {
    fn active_local_pins(&self) -> Result<HashSet<u64>, Error> {
        let lanes = self.lanes.read().map_err(|_| Error::Io)?;
        let mut pinned = HashSet::new();
        for active in lanes.iter() {
            if active.lane.lane_role() != ServingLaneRole::CLIENT_FS {
                continue;
            }
            // One unreadable lane invalidates the complete authority snapshot.
            // The reclaim caller treats that error as every candidate pinned;
            // neither timeout nor a torn client record authorizes reclaim.
            let snapshot = active
                .lane
                .direct_ofd_pin_snapshot()
                .map_err(|_| Error::Io)?;
            for pin in snapshot.active {
                if pin.record.file.home_authority == self.authority_id
                    && pin.record.file.home_generation == self.format_generation
                {
                    pinned.insert(pin.record.file.local_ino);
                }
            }
        }
        Ok(pinned)
    }

    fn validate_live_pin(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        owner: u64,
        ofd_id: u64,
        file: legofs_common::serving_transport::internal::FileId,
        slot_index: u32,
        slot_generation: u64,
    ) -> Result<bool, Error> {
        Ok(self
            .live_pin_token(
                lane_id,
                session_generation,
                lane_generation,
                owner,
                ofd_id,
                file,
                slot_index,
                slot_generation,
            )?
            .is_some())
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

async fn acquire_completion_publication(
    state: Arc<CompletionPersistenceState>,
) -> CompletionPublicationGuard {
    let mut polls = 0u32;
    loop {
        while state.persistence_active.load(Ordering::Acquire) {
            async_quiescence_wait(&mut polls).await;
        }
        state.completion_publishers.fetch_add(1, Ordering::AcqRel);
        if !state.persistence_active.load(Ordering::Acquire) {
            return CompletionPublicationGuard { state };
        }
        state.completion_publishers.fetch_sub(1, Ordering::Release);
        async_quiescence_wait(&mut polls).await;
    }
}

fn acquire_completion_publication_blocking(
    state: Arc<CompletionPersistenceState>,
) -> CompletionPublicationGuard {
    let mut polls = 0u32;
    loop {
        while state.persistence_active.load(Ordering::Acquire) {
            quiescence_wait(&mut polls);
        }
        state.completion_publishers.fetch_add(1, Ordering::AcqRel);
        if !state.persistence_active.load(Ordering::Acquire) {
            return CompletionPublicationGuard { state };
        }
        state.completion_publishers.fetch_sub(1, Ordering::Release);
        quiescence_wait(&mut polls);
    }
}

async fn async_quiescence_wait(polls: &mut u32) {
    *polls = polls.saturating_add(1);
    if *polls < 64 {
        tokio::task::yield_now().await;
    } else {
        tokio::time::sleep(Duration::from_micros(10)).await;
    }
}

fn quiescence_wait(polls: &mut u32) {
    *polls = polls.saturating_add(1);
    if *polls < 64 {
        std::hint::spin_loop();
    } else {
        std::thread::sleep(Duration::from_micros(10));
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use legofs_common::fabric_mapping::FabricMapAccess;
    use legofs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
    use legofs_common::serving_transport::abi::ServingSqe;
    use legofs_common::serving_transport::lane::ClientLane;
    use legofs_common::serving_transport::layout::{DEFAULT_LANE_DEPTH, RESPONSE_CELL_BYTES};

    use crate::ServerConfig;

    use super::*;

    #[tokio::test]
    async fn execution_budget_frame_does_not_embed_large_request_state() {
        let payload = std::hint::black_box([0u8; 64 * 1024]);
        let body = async move {
            std::future::pending::<()>().await;
            std::hint::black_box(payload);
        };
        let body_bytes = std::mem::size_of_val(&body);
        let wrapped = with_execution_budget(Arc::new(tokio::sync::Semaphore::new(1)), body);
        let frame_bytes = std::mem::size_of_val(&wrapped);
        eprintln!("execution budget: body_bytes={body_bytes} frame_bytes={frame_bytes}");
        assert!(body_bytes >= 64 * 1024);
        assert!(
            frame_bytes <= 512,
            "request state must not travel inside each task frame"
        );
        let (path, authority, clients) = progress_fixture(1);
        {
            let active = Arc::clone(&authority.lanes.read().unwrap()[0]);
            let context = ObserverHandle::off().begin_root(RootSyscallFamily::Other);
            let dispatch = active.dispatcher.dispatch(context, 0, &[], false);
            let dispatch_bytes = std::mem::size_of_val(&dispatch);
            let wrapped = with_execution_budget(Arc::clone(&authority.dispatch_permits), dispatch);
            let frame_bytes = std::mem::size_of_val(&wrapped);
            eprintln!("actual dispatcher: body_bytes={dispatch_bytes} frame_bytes={frame_bytes}");
            assert!(frame_bytes <= 512);
        }
        drop(clients);
        drop(authority);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn parked_backend_does_not_exclude_its_dependency() {
        let budget = Arc::new(tokio::sync::Semaphore::new(1));
        let dependency = Arc::new(tokio::sync::Notify::new());
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let waiter_budget = Arc::clone(&budget);
        let waiter_dependency = Arc::clone(&dependency);
        let waiter = tokio::spawn(async move {
            with_execution_budget(waiter_budget, async {
                entered.send(()).unwrap();
                waiter_dependency.notified().await;
                42
            })
            .await
        });
        waiting.await.unwrap();
        tokio::time::timeout(
            Duration::from_millis(250),
            with_execution_budget(Arc::clone(&budget), async {
                dependency.notify_one();
            }),
        )
        .await
        .expect("waiter retained the execution credit needed by its dependency");
        assert_eq!(waiter.await.unwrap(), 42);
        assert_eq!(budget.available_permits(), 1);
    }

    #[test]
    fn every_woken_continuation_reacquires_execution_credit() {
        use std::cell::Cell;
        use std::task::{Context, Poll};
        let budget = Arc::new(tokio::sync::Semaphore::new(1));
        let polls = Cell::new(0);
        let body = futures::future::poll_fn(|_| {
            polls.set(polls.get() + 1);
            if polls.get() == 1 {
                Poll::Pending
            } else {
                Poll::Ready(42)
            }
        });
        let mut future = Box::pin(with_execution_budget(Arc::clone(&budget), body));
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        assert!(future.as_mut().poll(&mut context).is_pending());
        assert_eq!(budget.available_permits(), 1);
        let occupied = Arc::clone(&budget).try_acquire_owned().unwrap();
        assert!(future.as_mut().poll(&mut context).is_pending());
        assert_eq!(
            polls.get(),
            1,
            "a ready continuation bypassed the execution bound"
        );
        drop(occupied);
        assert_eq!(future.as_mut().poll(&mut context), Poll::Ready(42));
        assert_eq!(budget.available_permits(), 1);
    }

    #[test]
    fn canceled_budget_wait_does_not_leak_a_granted_credit() {
        use std::task::Context;
        let budget = Arc::new(tokio::sync::Semaphore::new(1));
        let occupied = Arc::clone(&budget).try_acquire_owned().unwrap();
        let mut future = Box::pin(with_execution_budget(Arc::clone(&budget), async { 42 }));
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        assert!(future.as_mut().poll(&mut context).is_pending());
        drop(occupied); // The queued acquire may now own the permit internally.
        drop(future);
        assert_eq!(budget.available_permits(), 1);
    }

    fn progress_fixture(
        count: u32,
    ) -> (
        std::path::PathBuf,
        Arc<CxlServingAuthority>,
        Vec<ClientLane>,
    ) {
        let path = std::env::temp_dir().join(format!(
            "legofs-cxl-dispatch-progress-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, count, DEFAULT_LANE_DEPTH, 4096)
                .unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = || {
            Arc::new(
                FabricRegionMapping::open(
                    &path,
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            )
        };
        let authority =
            CxlServingAuthority::initialize_transport_only(mapping(), layout, 1, 0, 1, 1, 1, 1)
                .unwrap();
        authority.publish_genesis_serving().unwrap();
        let server = LegofsServer::new(&ServerConfig::memory_for_test());
        let mut clients = Vec::new();
        for lane in 0..count {
            authority
                .register_lane(
                    lane,
                    ServingLaneRole::CLIENT_FS,
                    7,
                    9,
                    server.for_connection_for_test(),
                )
                .unwrap();
            clients.push(
                ClientLane::open(
                    mapping(),
                    layout,
                    lane,
                    ServingLaneRole::CLIENT_FS,
                    1,
                    layout.layout_digest(),
                    7,
                    9,
                )
                .unwrap(),
            );
        }
        (path, authority, clients)
    }

    fn submit(client: &ClientLane, request_id: u64, operation: FsOp) {
        let body = encode_op(&operation).unwrap();
        client
            .submit(
                ServingSqe {
                    opcode: operation.opcode(),
                    flags: 0,
                    format_generation: 1,
                    session_generation: 7,
                    lane_generation: 9,
                    request_id,
                    op_id: 1 << 63 | request_id,
                    body_len: body.len() as u32,
                    response_capacity: RESPONSE_CELL_BYTES as u32,
                },
                &body,
            )
            .unwrap();
    }

    #[test]
    fn persistence_handoff_waits_for_inflight_direct_write_apply() {
        let (path, authority, clients) = progress_fixture(1);
        let active = authority.lanes.read().unwrap()[0].clone();
        active.direct_write_busy.store(true, Ordering::Release);

        assert_eq!(clients[0].request_persistence_handoff().unwrap(), 1);
        assert!(!authority.probe_persistence_handoff_after_empty(
            &active,
            PERSISTENCE_HANDOFF_EMPTY_PROBE_STRIDE,
        ));
        assert_eq!(
            clients[0]
                .persistence_handoff_snapshot()
                .unwrap()
                .phase()
                .unwrap(),
            PersistenceHandoffPhase::Requested(1),
        );
        assert_eq!(authority.counters().handoff_grants, 0);

        active.direct_write_busy.store(false, Ordering::Release);
        assert!(authority.try_grant_persistence_handoff(&active));
        assert!(clients[0].observe_persistence_grant(1).unwrap());
        clients[0].release_persistence_handoff(1).unwrap();
        assert_eq!(
            authority.progress_granted_persistence_handoff(&active),
            PersistenceHandoffLaneAction::Progressed,
        );

        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn waiting_cq_retains_lane_and_reader_ownership_but_not_execution_credit() {
        for mode in [
            AuthorityIdleWaitMode::TimerSleep,
            AuthorityIdleWaitMode::CooperativeYield,
        ] {
            check_waiting_cq_ownership(mode).await;
        }
    }

    async fn check_waiting_cq_ownership(mode: AuthorityIdleWaitMode) {
        let (path, authority, clients) = progress_fixture(2);
        let admission = clients[0].enter_direct_metadata_read().unwrap();
        authority
            .completion_persistence
            .persistence_active
            .store(true, Ordering::Release);
        submit(
            &clients[0],
            1,
            FsOp::ReadDirents {
                father_path: "/".into(),
            },
        );
        submit(&clients[0], 2, FsOp::FabricStats);
        submit(&clients[1], 1, FsOp::FabricStats);
        let progress = authority.spawn_progress_with_wait_mode(mode);
        let prepared = tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                if authority
                    .lanes
                    .read()
                    .unwrap()
                    .iter()
                    .all(|lane| lane.dispatcher_backend_ns.load(Ordering::Acquire) > 0)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        let first = clients[0].sequence_snapshot().unwrap();
        let second = clients[1].sequence_snapshot().unwrap();
        let consumed: Vec<_> = authority
            .lanes
            .read()
            .unwrap()
            .iter()
            .map(|lane| lane.sqe_consumed.load(Ordering::Acquire))
            .collect();
        let free = authority.dispatch_permits.available_permits();
        // Release the actual completion cut, never fabricate D or a CQ.
        authority
            .completion_persistence
            .persistence_active
            .store(false, Ordering::Release);
        let completed = tokio::time::timeout(Duration::from_millis(250), async {
            let mut responses = [Vec::new(), Vec::new()];
            while responses[0].len() < 2 || responses[1].is_empty() {
                for (index, client) in clients.iter().enumerate() {
                    if let Some(completion) = client.poll_completion().unwrap() {
                        responses[index].push(decode_response(&completion.response).unwrap());
                    }
                }
                tokio::task::yield_now().await;
            }
            responses
        })
        .await;
        // Even while CQ is delayed and after it arrives, server-side credit
        // management cannot release the client's protected directory view.
        assert_ne!(clients[0].direct_metadata_reader_state().unwrap(), (0, 0));
        drop(admission);
        progress.abort();
        let _ = progress.await;
        std::fs::remove_file(path).unwrap();
        prepared.expect("one parked CQ excluded an independent ordinary request");
        assert_eq!(first.sq_produced, 2);
        // Owned SQ consumption is published with CQ; the authority's local
        // consumption counters expose the in-flight boundary before that cut.
        assert_eq!(
            consumed,
            vec![1, 1],
            "later same-lane SQ overtook its pending CQ"
        );
        assert_eq!(first.cq_produced, 0);
        assert_eq!(second.cq_produced, 0);
        assert_eq!(
            free, 1,
            "a prepared response retained authority execution credit"
        );
        let responses = completed.expect("responses did not finish after the real cut reopened");
        assert!(matches!(responses[0][0], FsResponse::Blob(_)));
        assert!(matches!(responses[0][1], FsResponse::FabricStats(_)));
        assert!(matches!(responses[1][0], FsResponse::FabricStats(_)));
    }
}
