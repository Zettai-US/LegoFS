use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use badfs_common::error::Error;
use badfs_common::fabric_mapping::FabricRegionMapping;
use badfs_common::fs_ops::{opcode, semantic_family_for_opcode};
use badfs_common::observation::{
    ComponentId, ObservationContext, ObservationKey, ObservationKind, ObservationMode,
    ObservationResult, ObserverHandle, RequestEdge, RequestIdentity, RootSyscallFamily,
    SemanticOperationFamily, StageId,
};
use badfs_common::range_persist::{RangePersistAdmission, RangePersistAdmissionGuard};
use badfs_common::serving_transport::abi::CompletionDisposition;
use badfs_common::serving_transport::bootstrap::ServingLaneRole;
use badfs_common::serving_transport::clean_restart::{CleanRestartError, CxlCleanRestartStore};
use badfs_common::serving_transport::direct_ofd::DirectOfdPinState;
use badfs_common::serving_transport::gate::{
    CxlServingGate, ServingGateError, ServingGateSnapshot, ServingGateState,
};
use badfs_common::serving_transport::lane::{
    AuthorityLane, LaneAuthorityTimingSnapshot, PersistenceHandoffPhase, ServingRegionOwner,
    ServingTransportError,
};
use badfs_common::serving_transport::layout::ServingRegionLayout;
use badfs_common::serving_transport::recovery::opcode as recovery_opcode;

use crate::direct_mutation::{
    DirectMutationLaneIdentity, DirectMutationReaderRegistry, DirectMutationService,
};
use crate::dispatcher::CxlFsDispatcher;
use crate::internal_dispatcher::AuthorityInternalDispatcher;
use crate::recovery_dispatcher::RecoveryControlDispatcher;
use crate::rpc::DirectOfdPinInspector;
use crate::BadfsServer;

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

const PERSISTENCE_HANDOFF_EMPTY_PROBE_STRIDE: u64 = 8;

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
    reclaim_server: Option<BadfsServer>,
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
    admission_wait: Option<(Instant, u64)>,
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
    ) -> Result<Vec<u8>, ()> {
        match self {
            Self::ClientFs(dispatcher) => dispatcher
                .dispatch_with_context(context, opcode, body)
                .await
                .map_err(|_| ()),
            Self::AuthorityInternal(dispatcher) => {
                dispatcher.dispatch(opcode, body).await.map_err(|_| ())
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
    dispatch_permits: Arc<tokio::sync::Semaphore>,
    // Receipt acceptance is the dependency that lets wait-durable dispatches
    // finish. Keep one bounded admission outside the ordinary pool so those
    // waiters can never consume every path by which D is able to advance.
    dependency_progress_permits: Arc<tokio::sync::Semaphore>,
    // A readdir retains a direct-reader epoch across its base SQ/CQ request.
    // Namespace dispatches can occupy the entire ordinary pool while waiting
    // for that epoch's grace. Keep its completion path independently bounded
    // and independent of receipt admission (CQ can wait for persistence).
    reader_progress_permits: Arc<tokio::sync::Semaphore>,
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
            dependency_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
            reader_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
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
            dependency_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
            reader_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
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
            dependency_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
            reader_progress_permits: Arc::new(tokio::sync::Semaphore::new(1)),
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
        connection: BadfsServer,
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
        connection: BadfsServer,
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

    pub fn register_internal_lane(
        &self,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
        dispatcher: AuthorityInternalDispatcher,
    ) -> Result<(), CxlAuthorityError> {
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
        reclaim_server: Option<BadfsServer>,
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
                && !active.busy.load(Ordering::Acquire);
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
        let authority = Arc::clone(self);
        tokio::spawn(async move { authority.progress_forever().await })
    }

    async fn progress_forever(self: Arc<Self>) {
        let mut poll_observation = HashMap::<u32, LanePollObservation>::new();
        let mut last_reserved_reader = None;
        loop {
            let lanes = self
                .lanes
                .read()
                .map(|lanes| lanes.clone())
                .unwrap_or_default();
            // When the ordinary pool is saturated, rotate after the reader
            // that last used the reserve. A repeatedly submitting low lane
            // cannot monopolize the one slot ahead of a queued high lane.
            // The registered lane set bounds both storage and each O(lanes)
            // sweep; no waiting futures or copied request bodies accumulate.
            let scan_start = last_reserved_reader
                .and_then(|last| lanes.iter().position(|active| active.lane_id == last))
                .map_or(0, |index| index + 1);
            let mut made_progress = false;
            for active in lanes.iter().cycle().skip(scan_start).take(lanes.len()).cloned() {
                if active.lane.lane_role() != ServingLaneRole::RECOVERY_CONTROL
                    && !self.serving_admission_open()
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
                if active
                    .busy
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    continue;
                }
                let permit = Arc::clone(&self.dispatch_permits).try_acquire_owned().ok();
                if permit.is_none()
                    && self.dependency_progress_permits.available_permits() == 0
                    && self.reader_progress_permits.available_permits() == 0
                {
                    active.busy.store(false, Ordering::Release);
                    continue;
                }
                let poll_started = Instant::now();
                match active.lane.poll_request() {
                    Ok(Some(pending)) => {
                        // Inspect once, then admit only through the opcode's
                        // proven progress pool. Deferral does not consume SQ
                        // sequence or allow a later request to overtake it.
                        let reader_progress_only = permit.is_none()
                            && active.lane.lane_role() == ServingLaneRole::CLIENT_FS
                            && pending.sqe.opcode == opcode::READ_DIRENTS;
                        let admitted = permit.map(|permit| (permit, false)).or_else(|| {
                            let (pool, receipt) = match pending.sqe.opcode {
                                opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT =>
                                    (&self.dependency_progress_permits, true),
                                opcode::READ_DIRENTS
                                    if active.lane.lane_role() == ServingLaneRole::CLIENT_FS =>
                                    (&self.reader_progress_permits, false),
                                _ => return None,
                            };
                            Arc::clone(pool).try_acquire_owned().ok().map(|permit| (permit, receipt))
                        });
                        let Some((permit, dependency_progress_only)) = admitted else {
                            let wait = poll_observation.entry(active.lane_id).or_default()
                                .admission_wait.get_or_insert_with(|| (Instant::now(), 0));
                            wait.1 = wait.1.saturating_add(1);
                            // Real clock checks only at exponentially spaced
                            // retries, not on every shared-region poll.
                            if wait.1.is_power_of_two() {
                                let elapsed_ns = elapsed_ns(wait.0);
                                if elapsed_ns >= 1_000_000_000 {
                                    eprintln!(
                                        "BADFS_CXL_ADMISSION_WAIT lane={} opcode={} request_id={} retries={} elapsed_ns={} ordinary_available={} receipt_available={} reader_available={}",
                                        active.lane_id, pending.sqe.opcode, pending.sqe.request_id,
                                        wait.1, elapsed_ns, self.dispatch_permits.available_permits(),
                                        self.dependency_progress_permits.available_permits(),
                                        self.reader_progress_permits.available_permits(),
                                    );
                                }
                            }
                            if active.lane.defer_request(&pending).is_err() {
                                self.rejected.fetch_add(1, Ordering::Relaxed);
                            }
                            active.busy.store(false, Ordering::Release);
                            continue;
                        };
                        if reader_progress_only {
                            last_reserved_reader = Some(active.lane_id);
                            eprintln!(
                                "BADFS_CXL_READER_PROGRESS_ADMITTED lane={} request_id={} ordinary_available={}",
                                active.lane_id, pending.sqe.request_id,
                                self.dispatch_permits.available_permits(),
                            );
                        }
                        if let Some((started, retries)) = poll_observation
                            .entry(active.lane_id).or_default().admission_wait.take()
                        {
                            let elapsed_ns = elapsed_ns(started);
                            if elapsed_ns >= 1_000_000_000 {
                                eprintln!(
                                    "BADFS_CXL_ADMISSION_COMPLETE lane={} opcode={} request_id={} retries={} elapsed_ns={}",
                                    active.lane_id, pending.sqe.opcode, pending.sqe.request_id,
                                    retries, elapsed_ns,
                                );
                            }
                        }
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
                        tokio::spawn(async move {
                            let mut dispatch_permit = Some(permit);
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
                            let dispatch_result = active
                                .dispatcher
                                .dispatch(context, pending.sqe.opcode, &pending.body)
                                .await;
                            // The reserved dependency slot exists to admit
                            // receipt evidence into the authority ledger.  A
                            // CQ publication can legitimately pause behind a
                            // physical persistence boundary; retaining the
                            // sole reserved slot across that pause would stop
                            // every remaining receipt from satisfying the
                            // same boundary.  Ordinary dispatch permits keep
                            // their existing end-to-end concurrency bound.
                            if dependency_progress_only {
                                drop(dispatch_permit.take());
                            }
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
                                            "BADFS_DIRECT_OFD_REAP_SCHEDULE_FAILED lane={} sequence={} error={:?}",
                                            active.lane_id,
                                            sequence,
                                            error,
                                        ),
                                    }
                                }
                            }
                        }
                        drop(permit);
                        active.busy.store(false, Ordering::Release);
                    }
                    Err(_) => {
                        drop(permit);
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
                tokio::time::sleep(Duration::from_micros(50)).await;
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
        file: badfs_common::serving_transport::internal::FileId,
        slot_index: u32,
        slot_generation: u64,
    ) -> Result<bool, Error> {
        if file.home_authority != self.authority_id
            || file.home_generation != self.format_generation
        {
            return Ok(false);
        }
        let lanes = self.lanes.read().map_err(|_| Error::Io)?;
        let Some(active) = lanes.iter().find(|active| {
            active.lane_id == lane_id
                && active.lane.lane_role() == ServingLaneRole::CLIENT_FS
                && active.lane.session_generation() == session_generation
                && active.lane.lane_generation() == lane_generation
        }) else {
            return Ok(false);
        };
        let snapshot = active
            .lane
            .direct_ofd_pin_snapshot()
            .map_err(|_| Error::Io)?;
        Ok(snapshot.active.iter().any(|pin| {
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

    use badfs_common::fabric_mapping::FabricMapAccess;
    use badfs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
    use badfs_common::serving_transport::abi::ServingSqe;
    use badfs_common::serving_transport::lane::ClientLane;
    use badfs_common::serving_transport::layout::{DEFAULT_LANE_DEPTH, RESPONSE_CELL_BYTES};

    use crate::ServerConfig;

    use super::*;

    fn reader_progress_fixture() -> (std::path::PathBuf, Arc<CxlServingAuthority>, ClientLane) {
        let path = std::env::temp_dir().join(format!(
            "legofs-cxl-reader-progress-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new().create_new(true).read(true).write(true)
            .open(&path).unwrap();
        file.set_len(layout.region_length).unwrap();
        let mapping = || Arc::new(FabricRegionMapping::open(
            &path, layout.region_offset, layout.region_length, FabricMapAccess::ReadWrite,
        ).unwrap());
        let authority = CxlServingAuthority::initialize_transport_only(
            mapping(), layout, 1, 0, 1, 1, 1, 1,
        ).unwrap();
        authority.publish_genesis_serving().unwrap();
        authority.register_lane(
            1, ServingLaneRole::CLIENT_FS, 7, 9,
            BadfsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        ).unwrap();
        let client = ClientLane::open(
            mapping(), layout, 1, ServingLaneRole::CLIENT_FS, 1,
            layout.layout_digest(), 7, 9,
        ).unwrap();
        (path, authority, client)
    }

    fn submit_reader_progress_request(client: &ClientLane, operation: FsOp) {
        let body = encode_op(&operation).unwrap();
        client.submit(ServingSqe {
            opcode: operation.opcode(), flags: 0, format_generation: 1,
            session_generation: 7, lane_generation: 9, request_id: 1,
            op_id: 1 << 63 | 1, body_len: body.len() as u32,
            response_capacity: RESPONSE_CELL_BYTES as u32,
        }, &body).unwrap();
    }

    #[tokio::test]
    async fn admitted_directory_reader_progresses_with_general_and_receipt_pools_exhausted() {
        let (path, authority, client) = reader_progress_fixture();
        // This is the wait edge in standard's easy-delete failure: ordinary
        // dispatches retain permits while awaiting this reader's grace. A
        // receipt reserve is a different dependency and may already be busy.
        let _ordinary = Arc::clone(&authority.dispatch_permits).acquire_owned().await.unwrap();
        let _receipt = Arc::clone(&authority.dependency_progress_permits).acquire_owned().await.unwrap();
        let admission = client.enter_direct_metadata_read().unwrap();
        submit_reader_progress_request(&client, FsOp::ReadDirents { father_path: "/".into() });
        let progress = authority.spawn_progress();
        let completion = tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                if let Some(completion) = client.poll_completion().unwrap() {
                    break completion;
                }
                tokio::task::yield_now().await;
            }
        }).await;
        // Keep the real reader marker set until the base CQ has arrived.
        drop(admission);
        progress.abort();
        std::fs::remove_file(path).unwrap();
        let completion = completion.expect("directory reader excluded by the dispatches waiting for its grace");
        assert!(matches!(decode_response(&completion.response).unwrap(), FsResponse::Blob(_)));
    }

    #[tokio::test]
    async fn reader_reserve_does_not_admit_ordinary_metadata_or_consume_its_sqe() {
        let (path, authority, client) = reader_progress_fixture();
        let ordinary = Arc::clone(&authority.dispatch_permits).acquire_owned().await.unwrap();
        let _receipt = Arc::clone(&authority.dependency_progress_permits).acquire_owned().await.unwrap();
        submit_reader_progress_request(&client, FsOp::ReadMetadata { path: "/".into() });
        let progress = authority.spawn_progress();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(authority.sqe_polled.load(Ordering::Acquire), 0);
        assert_eq!(authority.reader_progress_permits.available_permits(), 1);
        assert!(client.poll_completion().unwrap().is_none());
        drop(ordinary);
        let completion = tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                if let Some(completion) = client.poll_completion().unwrap() {
                    break completion;
                }
                tokio::task::yield_now().await;
            }
        }).await;
        progress.abort();
        std::fs::remove_file(path).unwrap();
        assert!(completion.is_ok(), "deferred ordinary SQE lost after its pool reopened");
        assert_eq!(authority.sqe_polled.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn reader_reserve_is_bounded_through_cq_publication() {
        let (path, authority, client1) = reader_progress_fixture();
        authority.register_lane(
            0, ServingLaneRole::CLIENT_FS, 7, 9,
            BadfsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        ).unwrap();
        let client0 = ClientLane::open(
            Arc::clone(&authority.mapping), authority.layout, 0, ServingLaneRole::CLIENT_FS,
            1, authority.layout.layout_digest(), 7, 9,
        ).unwrap();
        let _ordinary = Arc::clone(&authority.dispatch_permits).acquire_owned().await.unwrap();
        authority.completion_persistence.persistence_active.store(true, Ordering::Release);
        let admission0 = client0.enter_direct_metadata_read().unwrap();
        let admission1 = client1.enter_direct_metadata_read().unwrap();
        for client in [&client0, &client1] {
            submit_reader_progress_request(client, FsOp::ReadDirents { father_path: "/".into() });
        }
        let progress = authority.spawn_progress();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(authority.sqe_polled.load(Ordering::Acquire), 1);
        assert_eq!(authority.reader_progress_permits.available_permits(), 0);
        assert_eq!(authority.dependency_progress_permits.available_permits(), 1);
        assert!(client0.poll_completion().unwrap().is_none());
        assert!(client1.poll_completion().unwrap().is_none());
        authority.completion_persistence.persistence_active.store(false, Ordering::Release);
        for client in [&client0, &client1] {
            tokio::time::timeout(Duration::from_millis(250), async {
                loop {
                    if client.poll_completion().unwrap().is_some() { break; }
                    tokio::task::yield_now().await;
                }
            }).await.expect("reader CQE did not progress after real persistence completion");
        }
        drop((admission0, admission1));
        progress.abort();
        std::fs::remove_file(path).unwrap();
        assert_eq!(authority.sqe_polled.load(Ordering::Acquire), 2);
        assert_eq!(authority.reader_progress_permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn durability_receipt_progresses_when_general_dispatch_pool_is_exhausted() {
        let path = std::env::temp_dir().join(format!(
            "legofs-cxl-dependency-progress-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 1, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let open_mapping = || {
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
        let authority = CxlServingAuthority::initialize_transport_only(
            open_mapping(),
            layout,
            1,
            0,
            1,
            1,
            1,
            1,
        )
        .unwrap();
        authority.publish_genesis_serving().unwrap();
        authority
            .register_lane(
                0,
                ServingLaneRole::CLIENT_FS,
                7,
                9,
                BadfsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
            )
            .unwrap();
        let client = ClientLane::open(
            open_mapping(),
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            1,
            layout.layout_digest(),
            7,
            9,
        )
        .unwrap();

        let _held_general_permit = Arc::clone(&authority.dispatch_permits)
            .acquire_owned()
            .await
            .unwrap();
        let progress = authority.spawn_progress();
        let operation = FsOp::LifecyclePayloadPersistReceipts {
            receipts: Vec::new(),
        };
        let body = encode_op(&operation).unwrap();
        client
            .submit(
                ServingSqe {
                    opcode: operation.opcode(),
                    flags: 0,
                    format_generation: 1,
                    session_generation: 7,
                    lane_generation: 9,
                    request_id: 1,
                    op_id: 1 << 63 | 1,
                    body_len: body.len() as u32,
                    response_capacity: RESPONSE_CELL_BYTES as u32,
                },
                &body,
            )
            .unwrap();

        let completion = tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                if let Some(completion) = client.poll_completion().unwrap() {
                    break completion;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("durability receipt was starved behind blocking dispatch work");
        assert!(matches!(
            decode_response(&completion.response).unwrap(),
            FsResponse::Unit(_)
        ));
        progress.abort();
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn receipt_admission_does_not_wait_for_an_earlier_receipt_cqe() {
        let path = std::env::temp_dir().join(format!(
            "legofs-cxl-dependency-cqe-progress-{}-{}",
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
        let open_mapping = || {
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
        let authority = CxlServingAuthority::initialize_transport_only(
            open_mapping(),
            layout,
            1,
            0,
            1,
            1,
            1,
            1,
        )
        .unwrap();
        authority.publish_genesis_serving().unwrap();
        for (lane_id, session_generation) in [(0, 7), (1, 8)] {
            authority
                .register_lane(
                    lane_id,
                    ServingLaneRole::CLIENT_FS,
                    session_generation,
                    9,
                    BadfsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
                )
                .unwrap();
        }
        let client0 = ClientLane::open(
            open_mapping(),
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            1,
            layout.layout_digest(),
            7,
            9,
        )
        .unwrap();
        let client1 = ClientLane::open(
            open_mapping(),
            layout,
            1,
            ServingLaneRole::CLIENT_FS,
            1,
            layout.layout_digest(),
            8,
            9,
        )
        .unwrap();
        let submit = |client: &ClientLane, request_id: u64, session_generation: u64| {
            let operation = FsOp::LifecyclePayloadPersistReceipts {
                receipts: Vec::new(),
            };
            let body = encode_op(&operation).unwrap();
            client
                .submit(
                    ServingSqe {
                        opcode: operation.opcode(),
                        flags: 0,
                        format_generation: 1,
                        session_generation,
                        lane_generation: 9,
                        request_id,
                        op_id: 1 << 63 | request_id,
                        body_len: body.len() as u32,
                        response_capacity: RESPONSE_CELL_BYTES as u32,
                    },
                    &body,
                )
                .unwrap();
        };

        // Exclude the ordinary pool and hold CQ publication closed.  The
        // first receipt may finish ledger dispatch but cannot publish its
        // CQE.  The reserved dependency slot must nevertheless admit the
        // second receipt instead of turning CQ ordering into a dependency
        // cycle.
        let _held_general_permit = Arc::clone(&authority.dispatch_permits)
            .acquire_owned()
            .await
            .unwrap();
        // A directory reader may hold its own slot while its CQ waits for
        // this same persistence cut. It must not exclude receipt admission.
        let _held_reader_permit = Arc::clone(&authority.reader_progress_permits)
            .acquire_owned().await.unwrap();
        authority
            .completion_persistence
            .persistence_active
            .store(true, Ordering::Release);
        let progress = authority.spawn_progress();
        submit(&client0, 1, 7);
        let first_admitted = tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                if authority.dependency_progress_permits.available_permits() == 1
                    && authority.sqe_polled.load(Ordering::Acquire) == 1
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            first_admitted.is_ok(),
            "first receipt retained dependency admission until CQ publication: permits={} sequence={:?} polled={} progress_finished={} gate={} lanes={:?}",
            authority.dependency_progress_permits.available_permits(),
            client0.sequence_snapshot().unwrap(),
            authority.sqe_polled.load(Ordering::Acquire),
            progress.is_finished(),
            authority.local_gate_state.load(Ordering::Acquire),
            authority
                .lanes
                .read()
                .unwrap()
                .iter()
                .map(|active| (active.lane_id, active.busy.load(Ordering::Acquire)))
                .collect::<Vec<_>>(),
        );

        submit(&client1, 2, 8);
        tokio::time::timeout(Duration::from_millis(250), async {
            while authority.sqe_polled.load(Ordering::Acquire) != 2
                || authority.dependency_progress_permits.available_permits() != 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second receipt was blocked by the first receipt's CQ publication");

        authority
            .completion_persistence
            .persistence_active
            .store(false, Ordering::Release);
        for client in [&client0, &client1] {
            tokio::time::timeout(Duration::from_millis(250), async {
                loop {
                    if client.poll_completion().unwrap().is_some() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("receipt CQE did not publish after persistence admission reopened");
        }
        progress.abort();
        std::fs::remove_file(path).unwrap();
    }
}
