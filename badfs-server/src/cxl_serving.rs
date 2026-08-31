use std::convert::TryFrom;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

use badfs_common::fabric_mapping::FabricRegionMapping;
use badfs_common::fs_ops::opcode;
use badfs_common::range_persist::{RangePersistAdmission, RangePersistAdmissionGuard};
use badfs_common::serving_transport::abi::CompletionDisposition;
use badfs_common::serving_transport::bootstrap::ServingLaneRole;
use badfs_common::serving_transport::clean_restart::{CleanRestartError, CxlCleanRestartStore};
use badfs_common::serving_transport::gate::{
    CxlServingGate, ServingGateError, ServingGateSnapshot, ServingGateState,
};
use badfs_common::serving_transport::lane::{
    AuthorityLane, LaneAuthorityTimingSnapshot, ServingRegionOwner, ServingTransportError,
};
use badfs_common::serving_transport::layout::ServingRegionLayout;
use badfs_common::serving_transport::recovery::opcode as recovery_opcode;

use crate::dispatcher::CxlFsDispatcher;
use crate::internal_dispatcher::AuthorityInternalDispatcher;
use crate::recovery_dispatcher::RecoveryControlDispatcher;
use crate::BadfsServer;

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct CxlAuthorityCounters {
    pub sqe_polled: u64,
    pub completed: u64,
    pub rejected: u64,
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
    busy: AtomicBool,
    clean_retire_requested: AtomicBool,
    sqe_consumed: AtomicU64,
    cqe_published: AtomicU64,
    authority_queue_wait_ns: AtomicU64,
    successful_request_poll_ns: AtomicU64,
    dispatcher_backend_ns: AtomicU64,
    completion_publication_wait_ns: AtomicU64,
    cqe_publish_ns: AtomicU64,
}

enum LaneDispatcher {
    ClientFs(CxlFsDispatcher),
    AuthorityInternal(AuthorityInternalDispatcher),
    RecoveryControl(RecoveryControlDispatcher),
}

impl LaneDispatcher {
    async fn dispatch(&self, opcode: u16, body: &[u8]) -> Result<Vec<u8>, ()> {
        match self {
            Self::ClientFs(dispatcher) => dispatcher.dispatch(opcode, body).await.map_err(|_| ()),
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
    sqe_polled: Arc<AtomicU64>,
    completed: Arc<AtomicU64>,
    rejected: Arc<AtomicU64>,
    retired_client_lanes: AtomicU64,
    completion_persistence: Arc<CompletionPersistenceState>,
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
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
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
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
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
            retired_client_lanes: AtomicU64::new(0),
            completion_persistence: Arc::new(CompletionPersistenceState::default()),
        }))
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
        &self,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
        connection: BadfsServer,
    ) -> Result<(), CxlAuthorityError> {
        if !self.serving_admission_open() {
            return Err(CxlAuthorityError::AdmissionClosed);
        }
        if lane_role != ServingLaneRole::CLIENT_FS {
            return Err(CxlAuthorityError::UnsupportedLaneRole);
        }
        self.register_active_lane(
            lane_id,
            lane_role,
            session_generation,
            lane_generation,
            LaneDispatcher::ClientFs(CxlFsDispatcher::new(connection)),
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
            LaneDispatcher::AuthorityInternal(dispatcher),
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
            LaneDispatcher::RecoveryControl(dispatcher),
        )
    }

    fn register_active_lane(
        &self,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
        dispatcher: LaneDispatcher,
    ) -> Result<(), CxlAuthorityError> {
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
        lanes.push(Arc::new(ActiveLane {
            lane_id,
            lane,
            dispatcher,
            busy: AtomicBool::new(false),
            clean_retire_requested: AtomicBool::new(false),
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
                Ok(true) => retired = retired.saturating_add(1),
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

    pub fn spawn_progress(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let authority = Arc::clone(self);
        tokio::spawn(async move { authority.progress_forever().await })
    }

    async fn progress_forever(self: Arc<Self>) {
        loop {
            let lanes = self
                .lanes
                .read()
                .map(|lanes| lanes.clone())
                .unwrap_or_default();
            let mut made_progress = false;
            for active in lanes {
                if active.lane.lane_role() != ServingLaneRole::RECOVERY_CONTROL
                    && !self.serving_admission_open()
                {
                    continue;
                }
                if active
                    .busy
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    continue;
                }
                let permit = match Arc::clone(&self.dispatch_permits).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        active.busy.store(false, Ordering::Release);
                        break;
                    }
                };
                let poll_started = Instant::now();
                match active.lane.poll_request() {
                    Ok(Some(pending)) => {
                        active
                            .successful_request_poll_ns
                            .fetch_add(elapsed_ns(poll_started), Ordering::Relaxed);
                        made_progress = true;
                        self.sqe_polled.fetch_add(1, Ordering::Relaxed);
                        active.sqe_consumed.fetch_add(1, Ordering::Relaxed);
                        let dequeued = Instant::now();
                        let completed = Arc::clone(&self.completed);
                        let rejected = Arc::clone(&self.rejected);
                        let completion_persistence = Arc::clone(&self.completion_persistence);
                        tokio::spawn(async move {
                            let _permit = permit;
                            active
                                .authority_queue_wait_ns
                                .fetch_add(elapsed_ns(dequeued), Ordering::Relaxed);
                            let dispatch_started = Instant::now();
                            match active
                                .dispatcher
                                .dispatch(pending.sqe.opcode, &pending.body)
                                .await
                            {
                                Ok(response) => {
                                    active
                                        .dispatcher_backend_ns
                                        .fetch_add(elapsed_ns(dispatch_started), Ordering::Relaxed);
                                    let publication_wait_started = Instant::now();
                                    let _publication = acquire_completion_publication(Arc::clone(
                                        &completion_persistence,
                                    ))
                                    .await;
                                    active.completion_publication_wait_ns.fetch_add(
                                        elapsed_ns(publication_wait_started),
                                        Ordering::Relaxed,
                                    );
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
                                    if completion_published {
                                        active.cqe_publish_ns.fetch_add(
                                            elapsed_ns(publish_started),
                                            Ordering::Relaxed,
                                        );
                                        active.cqe_published.fetch_add(1, Ordering::Relaxed);
                                        completed.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        if clean_release {
                                            active
                                                .clean_retire_requested
                                                .store(false, Ordering::Release);
                                        }
                                        rejected.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Err(_) => {
                                    active
                                        .dispatcher_backend_ns
                                        .fetch_add(elapsed_ns(dispatch_started), Ordering::Relaxed);
                                    let publication_wait_started = Instant::now();
                                    let _publication = acquire_completion_publication(Arc::clone(
                                        &completion_persistence,
                                    ))
                                    .await;
                                    active.completion_publication_wait_ns.fetch_add(
                                        elapsed_ns(publication_wait_started),
                                        Ordering::Relaxed,
                                    );
                                    let publish_started = Instant::now();
                                    let _completion_published = active
                                        .lane
                                        .complete(
                                            &pending,
                                            CompletionDisposition::Rejected,
                                            libc::EPROTO,
                                            -1,
                                            &[],
                                        )
                                        .is_ok();
                                    active
                                        .cqe_publish_ns
                                        .fetch_add(elapsed_ns(publish_started), Ordering::Relaxed);
                                    active.cqe_published.fetch_add(1, Ordering::Relaxed);
                                    rejected.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            active.busy.store(false, Ordering::Release);
                        });
                    }
                    Ok(None) => {
                        drop(permit);
                        active.busy.store(false, Ordering::Release);
                    }
                    Err(_) => {
                        drop(permit);
                        self.rejected.fetch_add(1, Ordering::Relaxed);
                        active.busy.store(false, Ordering::Release);
                    }
                }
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
        }
    }

    fn serving_admission_open(&self) -> bool {
        self.local_gate_state.load(Ordering::Acquire) == ServingGateState::Serving as u64
    }

    fn durable_gate(&self) -> Result<&CxlServingGate, CxlAuthorityError> {
        self.gate.as_ref().ok_or(CxlAuthorityError::AdmissionClosed)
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
