use std::convert::{TryFrom, TryInto};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::abi::{
    AbiError, CompletionDisposition, ServingCqe, ServingSqe, SERVING_CQE_BYTES, SERVING_SQE_BYTES,
};
use crate::serving_transport::bootstrap::ServingLaneRole;
use crate::serving_transport::clean_restart::{CleanRestartAuthorization, CleanStopCertificate};
use crate::serving_transport::direct_ofd::{
    initialize_table as initialize_direct_ofd_pin_table,
    publish_provisional as publish_provisional_direct_ofd_pin,
    scan_active as scan_active_direct_ofd_pins, table_idle as direct_ofd_pin_table_idle,
    table_pristine as direct_ofd_pin_table_pristine,
    table_sequence as direct_ofd_pin_table_sequence, transition as transition_direct_ofd_pin,
    DirectOfdPinSnapshot, DirectOfdPinState, DirectOfdPinToken,
};
use crate::serving_transport::direct_write::initialize_lane as initialize_direct_write_lane;
use crate::serving_transport::gate::{ServingGateSnapshot, ServingGateState};
use crate::serving_transport::internal::FileId;
use crate::serving_transport::layout::{LaneLayout, ServingRegionLayout};

const REGION_STATE: u64 = 0;
const REGION_MAGIC: u64 = 8;
const REGION_FORMAT_GENERATION: u64 = 16;
const REGION_LAYOUT_DIGEST: u64 = 24;
const REGION_LENGTH: u64 = 32;
const REGION_MAX_CLIENTS: u64 = 40;
const REGION_DEPTH: u64 = 48;
const REGION_MAGIC_VALUE: u64 = 0x3154_5250_5652_534c; // "LSRVPRT1"
const INITIALIZING: u64 = 1;
const READY: u64 = 2;
const RETIRING: u64 = 3;
const RETIRED: u64 = 4;

const LANE_STATE: u64 = 0;
const LANE_SESSION_GENERATION: u64 = 8;
const LANE_GENERATION: u64 = 16;
const LANE_ROLE: u64 = 24;
const DIRECT_READER_INACTIVE: u64 = 0;
const DIRECT_READER_ENTERING: u64 = u64::MAX;

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ServingTransportError {
    Io,
    Abi,
    InvalidLayout,
    GenerationMismatch,
    SubmissionQueueFull,
    CompletionQueueFull,
    RequestTooLarge,
    ResponseTooLarge,
    Protocol,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LaneCursorMode {
    LegacyShared,
    Owned,
}

impl LaneCursorMode {
    pub fn from_env() -> Result<Self, ServingTransportError> {
        match crate::env_compat::var("LEGOFS_SERVING_CURSOR_MODE") {
            Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
                "legacy_shared" | "legacy" => Ok(Self::LegacyShared),
                "owned" => Ok(Self::Owned),
                _ => Err(ServingTransportError::Protocol),
            },
            Err(std::env::VarError::NotPresent) => Ok(Self::Owned),
            Err(std::env::VarError::NotUnicode(_)) => Err(ServingTransportError::Protocol),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LegacyShared => "legacy_shared",
            Self::Owned => "owned",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneLocalAccessSnapshot {
    pub submit_calls: u64,
    pub completion_polls: u64,
    pub request_polls: u64,
    pub completions: u64,
    pub ready_loads: u64,
    pub peer_publication_loads: u64,
    pub self_cursor_shared_loads: u64,
    pub capacity_refreshes: u64,
    pub shared_identity_rereads: u64,
}

#[derive(Debug, Default)]
struct LaneLocalAccessCounters {
    submit_calls: AtomicU64,
    completion_polls: AtomicU64,
    request_polls: AtomicU64,
    completions: AtomicU64,
    ready_loads: AtomicU64,
    peer_publication_loads: AtomicU64,
    self_cursor_shared_loads: AtomicU64,
    capacity_refreshes: AtomicU64,
    shared_identity_rereads: AtomicU64,
}

impl LaneLocalAccessCounters {
    fn snapshot(&self) -> LaneLocalAccessSnapshot {
        LaneLocalAccessSnapshot {
            submit_calls: self.submit_calls.load(Ordering::Relaxed),
            completion_polls: self.completion_polls.load(Ordering::Relaxed),
            request_polls: self.request_polls.load(Ordering::Relaxed),
            completions: self.completions.load(Ordering::Relaxed),
            ready_loads: self.ready_loads.load(Ordering::Relaxed),
            peer_publication_loads: self.peer_publication_loads.load(Ordering::Relaxed),
            self_cursor_shared_loads: self.self_cursor_shared_loads.load(Ordering::Relaxed),
            capacity_refreshes: self.capacity_refreshes.load(Ordering::Relaxed),
            shared_identity_rereads: self.shared_identity_rereads.load(Ordering::Relaxed),
        }
    }
}

impl fmt::Display for ServingTransportError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "serving transport error: {:?}", self)
    }
}

impl std::error::Error for ServingTransportError {}

impl From<std::io::Error> for ServingTransportError {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}

impl From<AbiError> for ServingTransportError {
    fn from(_: AbiError) -> Self {
        Self::Abi
    }
}

#[derive(Debug)]
pub struct ServingRegionOwner {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    format_generation: u32,
    layout_digest: u64,
    clean_successor: bool,
}

impl ServingRegionOwner {
    pub fn initialize(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        format_generation: u32,
        layout_digest: u64,
    ) -> Result<Self, ServingTransportError> {
        if format_generation == 0 || layout_digest == 0 {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let state = layout.catalog_offset + REGION_STATE;
        mapping
            .compare_exchange_u64(state, 0, INITIALIZING, Ordering::AcqRel, Ordering::Acquire)?
            .map_err(|_| ServingTransportError::Protocol)?;
        for (offset, value) in [
            (REGION_MAGIC, REGION_MAGIC_VALUE),
            (REGION_FORMAT_GENERATION, u64::from(format_generation)),
            (REGION_LAYOUT_DIGEST, layout_digest),
            (REGION_LENGTH, layout.region_length),
            (REGION_MAX_CLIENTS, u64::from(layout.max_clients)),
            (REGION_DEPTH, u64::from(layout.depth)),
        ] {
            mapping.store_u64(layout.catalog_offset + offset, value, Ordering::Relaxed)?;
        }
        mapping.store_u64(state, READY, Ordering::Release)?;
        Ok(Self {
            mapping,
            layout,
            format_generation,
            layout_digest,
            clean_successor: false,
        })
    }

    /// Open an existing catalog only after the caller has validated the clean
    /// restart authorization and advanced the shared Gate to RECOVERING.
    pub fn open_clean_successor(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        format_generation: u32,
        layout_digest: u64,
        certificate: CleanStopCertificate,
        authorization: CleanRestartAuthorization,
        recovering_gate: ServingGateSnapshot,
    ) -> Result<Self, ServingTransportError> {
        authorization
            .validate_for(&certificate, certificate.closed_gate)
            .map_err(|_| ServingTransportError::GenerationMismatch)?;
        if recovering_gate.state != ServingGateState::Recovering
            || recovering_gate.authority_id != certificate.closed_gate.authority_id
            || recovering_gate.format_generation != format_generation
            || recovering_gate.layout_digest != layout_digest
            || recovering_gate.serving_incarnation != authorization.target_serving_incarnation
            || recovering_gate.publication_generation
                != authorization.target_recovering_gate_generation
            || recovering_gate.controller_term != authorization.controller_term
            || recovering_gate.controller_token != authorization.controller_token
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        validate_region_catalog(&mapping, layout, format_generation, layout_digest)?;
        Ok(Self {
            mapping,
            layout,
            format_generation,
            layout_digest,
            clean_successor: true,
        })
    }

    pub fn initialize_lane(
        &self,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<(), ServingTransportError> {
        if !lane_role.is_valid()
            || !self.layout.lane_accepts_role(lane_id, lane_role)
            || session_generation == 0
            || lane_generation == 0
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let lane = self.layout.lane(lane_id)?;
        if self.clean_successor {
            let state = self
                .mapping
                .load_u64(lane.descriptor_offset + LANE_STATE, Ordering::Acquire)?;
            if state == 0 {
                if !lane_is_pristine(&self.mapping, lane)? {
                    return Err(ServingTransportError::GenerationMismatch);
                }
            } else {
                if (state != READY && state != RETIRED)
                    || !lane_sequences_balanced(&self.mapping, lane)?
                    || !persistence_handoff_idle(&self.mapping, lane)?
                    || self
                        .mapping
                        .load_u64(lane.descriptor_offset + LANE_ROLE, Ordering::Acquire)?
                        != u64::from(lane_role.abi_value())
                    || self.mapping.load_u64(
                        lane.descriptor_offset + LANE_SESSION_GENERATION,
                        Ordering::Acquire,
                    )? == session_generation
                    || self
                        .mapping
                        .load_u64(lane.descriptor_offset + LANE_GENERATION, Ordering::Acquire)?
                        == lane_generation
                {
                    return Err(ServingTransportError::GenerationMismatch);
                }
            }
            self.mapping
                .compare_exchange_u64(
                    lane.descriptor_offset + LANE_STATE,
                    state,
                    INITIALIZING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )?
                .map_err(|_| ServingTransportError::Protocol)?;
            self.mapping
                .store_u64(lane.client_ready_offset, 0, Ordering::Release)?;
            self.mapping
                .store_u64(lane.server_ready_offset, 0, Ordering::Release)?;
        } else {
            self.mapping
                .compare_exchange_u64(
                    lane.descriptor_offset + LANE_STATE,
                    0,
                    INITIALIZING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )?
                .map_err(|_| ServingTransportError::Protocol)?;
        }
        for offset in [
            lane.sq_producer_offset,
            lane.sq_consumer_offset,
            lane.cq_producer_offset,
            lane.cq_consumer_offset,
            lane.client_ready_offset,
            lane.direct_reader_active_offset,
            lane.direct_mutation_handoff_offset,
            lane.direct_reader_grace_offset,
            lane.persist_request_generation_offset,
            lane.persist_release_generation_offset,
            lane.server_ready_offset,
            lane.persist_grant_generation_offset,
            lane.authority_sqe_consumed_evidence_offset,
            lane.authority_cqe_published_evidence_offset,
            lane.authority_queue_wait_ns_offset,
            lane.successful_request_poll_ns_offset,
            lane.dispatcher_backend_ns_offset,
            lane.completion_publication_wait_ns_offset,
            lane.cqe_publish_ns_offset,
        ] {
            self.mapping.store_u64(offset, 0, Ordering::Relaxed)?;
        }
        initialize_direct_ofd_pin_table(
            &self.mapping,
            lane,
            self.format_generation,
            self.layout_digest,
            session_generation,
            lane_generation,
        )?;
        initialize_direct_write_lane(
            &self.mapping,
            self.layout,
            lane_id,
            self.format_generation,
            session_generation,
            lane_generation,
        )
        .map_err(|_| ServingTransportError::Protocol)?;
        self.mapping.store_u64(
            lane.descriptor_offset + LANE_SESSION_GENERATION,
            session_generation,
            Ordering::Relaxed,
        )?;
        self.mapping.store_u64(
            lane.descriptor_offset + LANE_GENERATION,
            lane_generation,
            Ordering::Relaxed,
        )?;
        self.mapping.store_u64(
            lane.descriptor_offset + LANE_ROLE,
            u64::from(lane_role.abi_value()),
            Ordering::Relaxed,
        )?;
        self.mapping
            .store_u64(lane.server_ready_offset, READY, Ordering::Release)?;
        self.mapping.store_u64(
            lane.descriptor_offset + LANE_STATE,
            READY,
            Ordering::Release,
        )?;
        Ok(())
    }

    /// Permanently retire one cleanly released lane without making it
    /// reusable. The caller supplies semantic clean-release proof; this
    /// method independently requires exact identity and a twice-observed,
    /// balanced SQ/CQ cut. Any race after RETIRING remains fail-closed.
    pub fn retire_lane(
        &self,
        lane_id: u32,
        lane_role: ServingLaneRole,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<bool, ServingTransportError> {
        if !self.layout.lane_accepts_role(lane_id, lane_role) {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let lane = self.layout.lane(lane_id)?;
        if self.mapping.load_u64(
            lane.descriptor_offset + LANE_SESSION_GENERATION,
            Ordering::Acquire,
        )? != session_generation
            || self
                .mapping
                .load_u64(lane.descriptor_offset + LANE_GENERATION, Ordering::Acquire)?
                != lane_generation
            || self
                .mapping
                .load_u64(lane.descriptor_offset + LANE_ROLE, Ordering::Acquire)?
                != u64::from(lane_role.abi_value())
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        if !lane_sequences_balanced(&self.mapping, lane)? {
            return Ok(false);
        }
        if !persistence_handoff_idle(&self.mapping, lane)? {
            return Ok(false);
        }
        if self
            .mapping
            .load_u64(lane.direct_reader_active_offset, Ordering::Acquire)?
            != DIRECT_READER_INACTIVE
        {
            return Ok(false);
        }
        if self
            .mapping
            .load_u64(lane.direct_mutation_handoff_offset, Ordering::Acquire)?
            != 0
        {
            return Ok(false);
        }
        if !direct_ofd_pin_table_idle(
            &self.mapping,
            lane,
            self.format_generation,
            self.layout_digest,
        )? {
            return Ok(false);
        }
        self.mapping
            .compare_exchange_u64(
                lane.descriptor_offset + LANE_STATE,
                READY,
                RETIRING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .map_err(|_| ServingTransportError::Protocol)?;
        if !lane_sequences_balanced(&self.mapping, lane)? {
            return Err(ServingTransportError::Protocol);
        }
        if !persistence_handoff_idle(&self.mapping, lane)? {
            return Err(ServingTransportError::Protocol);
        }
        if self
            .mapping
            .load_u64(lane.direct_reader_active_offset, Ordering::Acquire)?
            != DIRECT_READER_INACTIVE
        {
            return Err(ServingTransportError::Protocol);
        }
        if self
            .mapping
            .load_u64(lane.direct_mutation_handoff_offset, Ordering::Acquire)?
            != 0
        {
            return Err(ServingTransportError::Protocol);
        }
        if !direct_ofd_pin_table_idle(
            &self.mapping,
            lane,
            self.format_generation,
            self.layout_digest,
        )? {
            return Err(ServingTransportError::Protocol);
        }
        self.mapping
            .store_u64(lane.server_ready_offset, RETIRED, Ordering::Release)?;
        self.mapping.store_u64(
            lane.descriptor_offset + LANE_STATE,
            RETIRED,
            Ordering::Release,
        )?;
        Ok(true)
    }

    pub fn format_generation(&self) -> u32 {
        self.format_generation
    }

    pub fn layout_digest(&self) -> u64 {
        self.layout_digest
    }
}

#[derive(Debug)]
pub struct ClientLane {
    mapping: Arc<FabricRegionMapping>,
    region: ServingRegionLayout,
    layout: LaneLayout,
    format_generation: u32,
    layout_digest: u64,
    session_generation: u64,
    lane_generation: u64,
    lane_role: ServingLaneRole,
    cursor_mode: LaneCursorMode,
    legacy_producer: Mutex<()>,
    legacy_consumer: Mutex<()>,
    owned: Mutex<ClientOwnedCursorState>,
    direct_readers: Mutex<DirectReaderState>,
    direct_ofd_pin_writer: Mutex<()>,
    persistence_handoff: Mutex<()>,
    local_access: LaneLocalAccessCounters,
}

/// One lane-local read-side admission.  Entering is published before the
/// first Gate or metadata-reference load.  The authority may reclaim runtime
/// publication storage only after every captured lane becomes inactive; a
/// timeout is never a substitute for that observation.
#[derive(Debug)]
pub struct DirectMetadataReadAdmission<'a> {
    lane: &'a ClientLane,
    active: bool,
}

impl DirectMetadataReadAdmission<'_> {
    /// Transfer one server-published mutation-lease handoff into this active
    /// read epoch. The server increments before publishing the CQ; clearing
    /// after reader admission means a revoker must observe either protection.
    /// Repeated calls are harmless for local apply-backpressure retries.
    pub fn accept_direct_mutation_handoff(&self) -> Result<bool, ServingTransportError> {
        loop {
            let current = self.lane.mapping.load_u64(
                self.lane.layout.direct_mutation_handoff_offset,
                Ordering::Acquire,
            )?;
            if current == 0 {
                return Ok(false);
            }
            match self.lane.mapping.compare_exchange_u64(
                self.lane.layout.direct_mutation_handoff_offset,
                current,
                current - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )? {
                Ok(_) => return Ok(true),
                Err(_) => continue,
            }
        }
    }

    pub fn capture(&self, grace_sequence: u64) -> Result<(), ServingTransportError> {
        self.lane.capture_direct_reader_grace(grace_sequence)
    }

    pub fn captured_grace_sequence(&self) -> Result<u64, ServingTransportError> {
        let state = self
            .lane
            .direct_readers
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.references == 0 || state.captured_grace == 0 {
            return Err(ServingTransportError::Protocol);
        }
        Ok(state.captured_grace)
    }

    /// Convert this transient read-side critical section into one OFD-owned
    /// authority epoch. The returned token is intentionally non-Copy and must
    /// be consumed by the last OFD close.
    pub fn persist(mut self) -> Result<DirectReadEpochToken, ServingTransportError> {
        let state = self
            .lane
            .direct_readers
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.references == 0 || state.captured_grace == 0 {
            return Err(ServingTransportError::Protocol);
        }
        let token = DirectReadEpochToken {
            session_generation: self.lane.session_generation,
            lane_generation: self.lane.lane_generation,
            captured_grace: state.captured_grace,
        };
        drop(state);
        self.active = false;
        Ok(token)
    }
}

impl Drop for DirectMetadataReadAdmission<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.lane.release_direct_reader_reference();
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct DirectReadEpochToken {
    session_generation: u64,
    lane_generation: u64,
    captured_grace: u64,
}

#[derive(Debug)]
pub struct AuthorityLane {
    mapping: Arc<FabricRegionMapping>,
    region: ServingRegionLayout,
    layout: LaneLayout,
    format_generation: u32,
    layout_digest: u64,
    session_generation: u64,
    lane_generation: u64,
    lane_role: ServingLaneRole,
    cursor_mode: LaneCursorMode,
    legacy_consumer: Mutex<()>,
    legacy_producer: Mutex<()>,
    owned: Mutex<AuthorityOwnedCursorState>,
    persistence_handoff: Mutex<()>,
    local_access: LaneLocalAccessCounters,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct SubmittedIdentity {
    absolute_sequence: u64,
    request_id: u64,
    op_id: u64,
}

#[derive(Debug)]
struct ClientOwnedCursorState {
    next_sq_sequence: u64,
    next_cq_sequence: u64,
    submitted: Vec<Option<SubmittedIdentity>>,
}

#[derive(Debug, Default)]
struct DirectReaderState {
    references: u64,
    captured_grace: u64,
}

#[derive(Debug)]
struct AuthorityOwnedCursorState {
    client_ready_seen: bool,
    next_sq_sequence: u64,
    next_cq_sequence: u64,
    cached_cq_consumed: u64,
    reserved_sequence: Option<u64>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PendingRequest {
    pub sqe: ServingSqe,
    pub absolute_sequence: u64,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CompletionEnvelope {
    pub cqe: ServingCqe,
    pub absolute_sequence: u64,
    pub response: Vec<u8>,
}

/// End-to-end positions from the two independently owned lane headers.
///
/// The client writes `sq_produced` and `cq_consumed`; the authority writes
/// `sq_consumed` and `cq_produced`.  Capturing all four after the caller has
/// quiesced the lane proves that requests crossed the shared-region ABI and
/// that every consumed request received a consumed completion.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneSequenceSnapshot {
    pub sq_produced: u64,
    pub sq_consumed: u64,
    pub cq_produced: u64,
    pub cq_consumed: u64,
}

/// The three independently owned publication words of one lane-local
/// persistence handoff. They are sampled release -> grant -> request so an
/// observed grant is ordered after the request that authorized it.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PersistenceHandoffSnapshot {
    pub request_generation: u64,
    pub release_generation: u64,
    pub grant_generation: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PersistenceHandoffPhase {
    Idle(u64),
    Requested(u64),
    Granted(u64),
}

impl PersistenceHandoffSnapshot {
    pub fn phase(self) -> Result<PersistenceHandoffPhase, ServingTransportError> {
        if self.request_generation == self.release_generation
            && self.release_generation == self.grant_generation
        {
            return Ok(PersistenceHandoffPhase::Idle(self.request_generation));
        }
        let next = self
            .release_generation
            .checked_add(1)
            .ok_or(ServingTransportError::Protocol)?;
        if self.request_generation == next && self.grant_generation == self.release_generation {
            return Ok(PersistenceHandoffPhase::Requested(next));
        }
        if self.request_generation == next && self.grant_generation == next {
            return Ok(PersistenceHandoffPhase::Granted(next));
        }
        Err(ServingTransportError::Protocol)
    }
}

/// Authority-owned counters accumulated in process-local atomics and published
/// once at the lane's clean owner-release boundary. The shared header therefore
/// receives no diagnostic writes on individual serving operations.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneAuthorityTimingSnapshot {
    pub sqe_consumed: u64,
    pub cqe_published: u64,
    pub authority_queue_wait_ns: u64,
    pub successful_request_poll_ns: u64,
    pub dispatcher_backend_ns: u64,
    pub completion_publication_wait_ns: u64,
    pub cqe_publish_ns: u64,
}

impl ClientLane {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        region: ServingRegionLayout,
        lane_id: u32,
        lane_role: ServingLaneRole,
        format_generation: u32,
        layout_digest: u64,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<Self, ServingTransportError> {
        Self::open_with_cursor_mode(
            mapping,
            region,
            lane_id,
            lane_role,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
            LaneCursorMode::from_env()?,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_with_cursor_mode(
        mapping: Arc<FabricRegionMapping>,
        region: ServingRegionLayout,
        lane_id: u32,
        lane_role: ServingLaneRole,
        format_generation: u32,
        layout_digest: u64,
        session_generation: u64,
        lane_generation: u64,
        cursor_mode: LaneCursorMode,
    ) -> Result<Self, ServingTransportError> {
        let layout = validate_open(
            &mapping,
            region,
            lane_id,
            lane_role,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
        )?;
        let sequences = load_sequence_snapshot(&mapping, layout)?;
        if cursor_mode == LaneCursorMode::Owned && !sequences_fully_quiescent(sequences) {
            return Err(ServingTransportError::Protocol);
        }
        if !persistence_handoff_idle(&mapping, layout)? {
            return Err(ServingTransportError::Protocol);
        }
        let depth =
            usize::try_from(layout.depth).map_err(|_| ServingTransportError::InvalidLayout)?;
        let result = Self {
            mapping,
            region,
            layout,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
            lane_role,
            cursor_mode,
            legacy_producer: Mutex::new(()),
            legacy_consumer: Mutex::new(()),
            owned: Mutex::new(ClientOwnedCursorState {
                next_sq_sequence: sequences.sq_produced,
                next_cq_sequence: sequences.cq_consumed,
                submitted: vec![None; depth],
            }),
            direct_readers: Mutex::new(DirectReaderState::default()),
            direct_ofd_pin_writer: Mutex::new(()),
            persistence_handoff: Mutex::new(()),
            local_access: LaneLocalAccessCounters::default(),
        };
        if result
            .mapping
            .load_u64(result.layout.server_ready_offset, Ordering::Acquire)?
            != READY
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        result
            .mapping
            .store_u64(result.layout.client_ready_offset, READY, Ordering::Release)?;
        Ok(result)
    }

    pub const fn cursor_mode(&self) -> LaneCursorMode {
        self.cursor_mode
    }

    pub fn local_access_snapshot(&self) -> LaneLocalAccessSnapshot {
        self.local_access.snapshot()
    }

    pub fn mapping(&self) -> &FabricRegionMapping {
        &self.mapping
    }

    pub fn mapping_arc(&self) -> Arc<FabricRegionMapping> {
        Arc::clone(&self.mapping)
    }

    pub const fn region_layout(&self) -> ServingRegionLayout {
        self.region
    }

    /// Publish read admission before any Gate or metadata reference is loaded.
    /// The caller must keep the returned guard alive through the final
    /// RootAnchor and Gate revalidation.
    pub fn enter_direct_metadata_read(
        &self,
    ) -> Result<DirectMetadataReadAdmission<'_>, ServingTransportError> {
        // Reject retired-generation handles before touching a successor's
        // reader slot. Admission is still revalidated after publication below.
        self.validate_direct_reader_identity()?;
        let mut state = self
            .direct_readers
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.references == 0 {
            self.mapping
                .compare_exchange_u64(
                    self.layout.direct_reader_active_offset,
                    DIRECT_READER_INACTIVE,
                    DIRECT_READER_ENTERING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )?
                .map_err(|_| ServingTransportError::Protocol)?;
            state.captured_grace = 0;
        }
        state.references = state
            .references
            .checked_add(1)
            .ok_or(ServingTransportError::Protocol)?;
        drop(state);
        let admission = DirectMetadataReadAdmission {
            lane: self,
            active: true,
        };
        if let Err(error) = self.validate_direct_reader_identity() {
            drop(admission);
            return Err(error);
        }
        Ok(admission)
    }

    fn validate_direct_reader_identity(&self) -> Result<(), ServingTransportError> {
        if self.mapping.load_u64(
            self.layout.descriptor_offset + LANE_STATE,
            Ordering::Acquire,
        )? != READY
            || self.mapping.load_u64(
                self.layout.descriptor_offset + LANE_SESSION_GENERATION,
                Ordering::Acquire,
            )? != self.session_generation
            || self.mapping.load_u64(
                self.layout.descriptor_offset + LANE_GENERATION,
                Ordering::Acquire,
            )? != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        Ok(())
    }

    fn capture_direct_reader_grace(
        &self,
        grace_sequence: u64,
    ) -> Result<(), ServingTransportError> {
        if grace_sequence == 0 || grace_sequence == DIRECT_READER_ENTERING {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let mut state = self
            .direct_readers
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.references == 0 {
            return Err(ServingTransportError::Protocol);
        }
        let captured = if state.captured_grace == 0 {
            grace_sequence
        } else {
            state.captured_grace.min(grace_sequence)
        };
        self.mapping.store_u64(
            self.layout.direct_reader_grace_offset,
            captured,
            Ordering::Release,
        )?;
        state.captured_grace = captured;
        Ok(())
    }

    fn release_direct_reader_reference(&self) -> Result<(), ServingTransportError> {
        let mut state = self
            .direct_readers
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        state.references = state
            .references
            .checked_sub(1)
            .ok_or(ServingTransportError::Protocol)?;
        if state.references == 0 {
            state.captured_grace = 0;
            self.mapping
                .store_u64(self.layout.direct_reader_grace_offset, 0, Ordering::Relaxed)?;
            self.mapping.store_u64(
                self.layout.direct_reader_active_offset,
                DIRECT_READER_INACTIVE,
                Ordering::Release,
            )?;
        }
        Ok(())
    }

    pub fn release_direct_read_epoch(
        &self,
        token: DirectReadEpochToken,
    ) -> Result<(), ServingTransportError> {
        if token.session_generation != self.session_generation
            || token.lane_generation != self.lane_generation
            || token.captured_grace == 0
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        self.release_direct_reader_reference()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_provisional_direct_ofd_pin(
        &self,
        owner: u64,
        ofd_id: u64,
        file: FileId,
        metadata_segment_generation: u64,
        layout_generation: u64,
        server_epoch: u64,
        layout_epoch: u64,
        captured_grace_sequence: u64,
    ) -> Result<Option<DirectOfdPinToken>, ServingTransportError> {
        let _writer = self
            .direct_ofd_pin_writer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        Ok(publish_provisional_direct_ofd_pin(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
            owner,
            ofd_id,
            file,
            metadata_segment_generation,
            layout_generation,
            server_epoch,
            layout_epoch,
            captured_grace_sequence,
            0,
        )?)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_provisional_direct_created_ofd_pin(
        &self,
        owner: u64,
        ofd_id: u64,
        file: FileId,
        mutation_lane_id: u32,
        mutation_lease_generation: u64,
        create_record_sequence: u64,
        server_epoch: u64,
        layout_epoch: u64,
        captured_grace_sequence: u64,
    ) -> Result<Option<DirectOfdPinToken>, ServingTransportError> {
        let _writer = self
            .direct_ofd_pin_writer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        Ok(publish_provisional_direct_ofd_pin(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
            owner,
            ofd_id,
            file,
            mutation_lease_generation,
            create_record_sequence
                .checked_add(1)
                .ok_or(ServingTransportError::Protocol)?,
            server_epoch,
            layout_epoch,
            captured_grace_sequence,
            u64::from(mutation_lane_id) + 1,
        )?)
    }

    pub fn commit_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<DirectOfdPinToken, ServingTransportError> {
        let _writer = self
            .direct_ofd_pin_writer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        Ok(transition_direct_ofd_pin(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
            token,
            DirectOfdPinState::Provisional,
            DirectOfdPinState::Live,
        )?)
    }

    pub fn abort_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<(), ServingTransportError> {
        let _writer = self
            .direct_ofd_pin_writer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        transition_direct_ofd_pin(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
            token,
            DirectOfdPinState::Provisional,
            DirectOfdPinState::Released,
        )?;
        Ok(())
    }

    pub fn release_direct_ofd_pin(
        &self,
        token: DirectOfdPinToken,
    ) -> Result<(), ServingTransportError> {
        let _writer = self
            .direct_ofd_pin_writer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        transition_direct_ofd_pin(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
            token,
            DirectOfdPinState::Live,
            DirectOfdPinState::Released,
        )?;
        Ok(())
    }

    pub fn direct_metadata_reader_state(&self) -> Result<(u64, u64), ServingTransportError> {
        Ok((
            self.mapping
                .load_u64(self.layout.direct_reader_active_offset, Ordering::Acquire)?,
            self.mapping
                .load_u64(self.layout.direct_reader_grace_offset, Ordering::Acquire)?,
        ))
    }

    pub fn format_generation(&self) -> u32 {
        self.format_generation
    }

    pub fn session_generation(&self) -> u64 {
        self.session_generation
    }

    pub fn lane_generation(&self) -> u64 {
        self.lane_generation
    }

    pub fn lane_id(&self) -> u32 {
        self.layout.lane_id
    }

    pub fn lane_role(&self) -> ServingLaneRole {
        self.lane_role
    }

    /// Read both writer headers while the lane is quiescent. Acquire loads
    /// pair with the release publication of SQEs, CQEs, and consumed tails.
    pub fn sequence_snapshot(&self) -> Result<LaneSequenceSnapshot, ServingTransportError> {
        Ok(LaneSequenceSnapshot {
            sq_produced: self
                .mapping
                .load_u64(self.layout.sq_producer_offset, Ordering::Acquire)?,
            sq_consumed: self
                .mapping
                .load_u64(self.layout.sq_consumer_offset, Ordering::Acquire)?,
            cq_produced: self
                .mapping
                .load_u64(self.layout.cq_producer_offset, Ordering::Acquire)?,
            cq_consumed: self
                .mapping
                .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?,
        })
    }

    pub fn persistence_handoff_snapshot(
        &self,
    ) -> Result<PersistenceHandoffSnapshot, ServingTransportError> {
        self.validate_live_identity()?;
        let snapshot = load_persistence_handoff_snapshot(&self.mapping, self.layout)?;
        snapshot.phase()?;
        Ok(snapshot)
    }

    /// Request the next exact persistence generation. Process-local
    /// application admission is closed by the caller before this method; the
    /// balanced-cursor check is the final shared-lane precondition.
    pub fn request_persistence_handoff(&self) -> Result<u64, ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(ServingTransportError::Protocol);
        }
        let _guard = self
            .persistence_handoff
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.validate_live_identity()?;
        if !sequences_fully_quiescent(load_sequence_snapshot(&self.mapping, self.layout)?) {
            return Err(ServingTransportError::Protocol);
        }
        let current =
            match load_persistence_handoff_snapshot(&self.mapping, self.layout)?.phase()? {
                PersistenceHandoffPhase::Idle(generation) => generation,
                _ => return Err(ServingTransportError::Protocol),
            };
        let next = current
            .checked_add(1)
            .ok_or(ServingTransportError::Protocol)?;
        self.mapping.store_u64(
            self.layout.persist_request_generation_offset,
            next,
            Ordering::Release,
        )?;
        self.validate_live_identity()?;
        Ok(next)
    }

    pub fn observe_persistence_grant(
        &self,
        generation: u64,
    ) -> Result<bool, ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS || generation == 0 {
            return Err(ServingTransportError::Protocol);
        }
        let _guard = self
            .persistence_handoff
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.validate_live_identity()?;
        match load_persistence_handoff_snapshot(&self.mapping, self.layout)?.phase()? {
            PersistenceHandoffPhase::Requested(observed) if observed == generation => Ok(false),
            PersistenceHandoffPhase::Granted(observed) if observed == generation => Ok(true),
            _ => Err(ServingTransportError::Protocol),
        }
    }

    pub fn release_persistence_handoff(
        &self,
        generation: u64,
    ) -> Result<(), ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS || generation == 0 {
            return Err(ServingTransportError::Protocol);
        }
        let _guard = self
            .persistence_handoff
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.validate_live_identity()?;
        if !sequences_fully_quiescent(load_sequence_snapshot(&self.mapping, self.layout)?) {
            return Err(ServingTransportError::Protocol);
        }
        match load_persistence_handoff_snapshot(&self.mapping, self.layout)?.phase()? {
            PersistenceHandoffPhase::Granted(observed) if observed == generation => {}
            _ => return Err(ServingTransportError::Protocol),
        }
        self.mapping.store_u64(
            self.layout.persist_release_generation_offset,
            generation,
            Ordering::Release,
        )?;
        self.validate_live_identity()?;
        Ok(())
    }

    /// Validate current registration before lease-authorized payload access.
    /// This identity check does not itself grant a data lease.
    pub fn validate_live_identity(&self) -> Result<(), ServingTransportError> {
        validate_live_lane_identity(
            &self.mapping,
            self.region,
            self.layout,
            self.lane_role,
            self.format_generation,
            self.layout_digest,
            self.session_generation,
            self.lane_generation,
        )
    }

    pub fn authority_timing_snapshot(
        &self,
    ) -> Result<LaneAuthorityTimingSnapshot, ServingTransportError> {
        Ok(LaneAuthorityTimingSnapshot {
            sqe_consumed: self.mapping.load_u64(
                self.layout.authority_sqe_consumed_evidence_offset,
                Ordering::Acquire,
            )?,
            cqe_published: self.mapping.load_u64(
                self.layout.authority_cqe_published_evidence_offset,
                Ordering::Acquire,
            )?,
            authority_queue_wait_ns: self.mapping.load_u64(
                self.layout.authority_queue_wait_ns_offset,
                Ordering::Acquire,
            )?,
            successful_request_poll_ns: self.mapping.load_u64(
                self.layout.successful_request_poll_ns_offset,
                Ordering::Acquire,
            )?,
            dispatcher_backend_ns: self
                .mapping
                .load_u64(self.layout.dispatcher_backend_ns_offset, Ordering::Acquire)?,
            completion_publication_wait_ns: self.mapping.load_u64(
                self.layout.completion_publication_wait_ns_offset,
                Ordering::Acquire,
            )?,
            cqe_publish_ns: self
                .mapping
                .load_u64(self.layout.cqe_publish_ns_offset, Ordering::Acquire)?,
        })
    }

    pub fn submit(&self, sqe: ServingSqe, body: &[u8]) -> Result<u64, ServingTransportError> {
        self.local_access
            .submit_calls
            .fetch_add(1, Ordering::Relaxed);
        match self.cursor_mode {
            LaneCursorMode::LegacyShared => self.submit_legacy_shared(sqe, body),
            LaneCursorMode::Owned => self.submit_owned(sqe, body),
        }
    }

    fn submit_legacy_shared(
        &self,
        sqe: ServingSqe,
        body: &[u8],
    ) -> Result<u64, ServingTransportError> {
        let _guard = self
            .legacy_producer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if body.len() != sqe.body_len as usize
            || body.len() > crate::serving_transport::layout::REQUEST_CELL_BYTES
        {
            return Err(ServingTransportError::RequestTooLarge);
        }
        self.validate_sqe(&sqe)?;
        self.local_access
            .self_cursor_shared_loads
            .fetch_add(2, Ordering::Relaxed);
        let head = self
            .mapping
            .load_u64(self.layout.sq_producer_offset, Ordering::Relaxed)?;
        let completed = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
        let outstanding = head
            .checked_sub(completed)
            .ok_or(ServingTransportError::Protocol)?;
        if outstanding >= u64::from(self.layout.depth) {
            return Err(ServingTransportError::SubmissionQueueFull);
        }
        self.mapping
            .write(self.layout.request_cell_offset(head)?, body)?;
        self.mapping
            .write(self.layout.sqe_offset(head)?, &sqe.encode_le()?)?;
        self.mapping.store_u64(
            self.layout.sq_producer_offset,
            head.checked_add(1).ok_or(ServingTransportError::Protocol)?,
            Ordering::Release,
        )?;
        Ok(head)
    }

    fn submit_owned(&self, sqe: ServingSqe, body: &[u8]) -> Result<u64, ServingTransportError> {
        if body.len() != sqe.body_len as usize
            || body.len() > crate::serving_transport::layout::REQUEST_CELL_BYTES
        {
            return Err(ServingTransportError::RequestTooLarge);
        }
        self.validate_sqe(&sqe)?;
        let mut state = self
            .owned
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        let head = state.next_sq_sequence;
        let outstanding = head
            .checked_sub(state.next_cq_sequence)
            .ok_or(ServingTransportError::Protocol)?;
        if outstanding >= u64::from(self.layout.depth) {
            return Err(ServingTransportError::SubmissionQueueFull);
        }
        let slot = usize::try_from(head % u64::from(self.layout.depth))
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.submitted.get(slot).and_then(Option::as_ref).is_some() {
            return Err(ServingTransportError::Protocol);
        }
        let next = head.checked_add(1).ok_or(ServingTransportError::Protocol)?;
        self.mapping
            .write(self.layout.request_cell_offset(head)?, body)?;
        self.mapping
            .write(self.layout.sqe_offset(head)?, &sqe.encode_le()?)?;
        state.submitted[slot] = Some(SubmittedIdentity {
            absolute_sequence: head,
            request_id: sqe.request_id,
            op_id: sqe.op_id,
        });
        if let Err(error) =
            self.mapping
                .store_u64(self.layout.sq_producer_offset, next, Ordering::Release)
        {
            state.submitted[slot] = None;
            return Err(error.into());
        }
        state.next_sq_sequence = next;
        Ok(head)
    }

    pub fn poll_completion(&self) -> Result<Option<CompletionEnvelope>, ServingTransportError> {
        self.local_access
            .completion_polls
            .fetch_add(1, Ordering::Relaxed);
        match self.cursor_mode {
            LaneCursorMode::LegacyShared => self.poll_completion_legacy_shared(),
            LaneCursorMode::Owned => self.poll_completion_owned(),
        }
    }

    fn poll_completion_legacy_shared(
        &self,
    ) -> Result<Option<CompletionEnvelope>, ServingTransportError> {
        let _guard = self
            .legacy_consumer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.local_access
            .self_cursor_shared_loads
            .fetch_add(1, Ordering::Relaxed);
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let tail = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Relaxed)?;
        let head = self
            .mapping
            .load_u64(self.layout.cq_producer_offset, Ordering::Acquire)?;
        if tail == head {
            return Ok(None);
        }
        if tail > head || head - tail > u64::from(self.layout.depth) {
            return Err(ServingTransportError::Protocol);
        }
        let cqe_bytes = self
            .mapping
            .read(self.layout.cqe_offset(tail)?, SERVING_CQE_BYTES)?;
        let cqe = ServingCqe::decode_le(
            &cqe_bytes
                .try_into()
                .map_err(|_| ServingTransportError::Protocol)?,
        )?;
        if cqe.session_generation != self.session_generation
            || cqe.lane_generation != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        self.local_access
            .shared_identity_rereads
            .fetch_add(1, Ordering::Relaxed);
        let sqe_bytes = self
            .mapping
            .read(self.layout.sqe_offset(tail)?, SERVING_SQE_BYTES)?;
        let sqe = ServingSqe::decode_le(
            &sqe_bytes
                .try_into()
                .map_err(|_| ServingTransportError::Protocol)?,
        )?;
        if cqe.request_id != sqe.request_id || cqe.op_id != sqe.op_id {
            return Err(ServingTransportError::Protocol);
        }
        let response = self.mapping.read(
            self.layout.response_cell_offset(tail)?,
            cqe.response_len as usize,
        )?;
        self.mapping.store_u64(
            self.layout.cq_consumer_offset,
            tail.checked_add(1).ok_or(ServingTransportError::Protocol)?,
            Ordering::Release,
        )?;
        Ok(Some(CompletionEnvelope {
            cqe,
            absolute_sequence: tail,
            response,
        }))
    }

    fn poll_completion_owned(&self) -> Result<Option<CompletionEnvelope>, ServingTransportError> {
        let mut state = self
            .owned
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        let tail = state.next_cq_sequence;
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let head = self
            .mapping
            .load_u64(self.layout.cq_producer_offset, Ordering::Acquire)?;
        if tail == head {
            return Ok(None);
        }
        if tail > head || head - tail > u64::from(self.layout.depth) {
            return Err(ServingTransportError::Protocol);
        }
        let slot = usize::try_from(tail % u64::from(self.layout.depth))
            .map_err(|_| ServingTransportError::Protocol)?;
        let identity = state
            .submitted
            .get(slot)
            .and_then(|identity| *identity)
            .ok_or(ServingTransportError::Protocol)?;
        if identity.absolute_sequence != tail {
            return Err(ServingTransportError::Protocol);
        }
        let cqe_bytes = self
            .mapping
            .read(self.layout.cqe_offset(tail)?, SERVING_CQE_BYTES)?;
        let cqe = ServingCqe::decode_le(
            &cqe_bytes
                .try_into()
                .map_err(|_| ServingTransportError::Protocol)?,
        )?;
        if cqe.session_generation != self.session_generation
            || cqe.lane_generation != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        if cqe.request_id != identity.request_id || cqe.op_id != identity.op_id {
            return Err(ServingTransportError::Protocol);
        }
        let response = self.mapping.read(
            self.layout.response_cell_offset(tail)?,
            cqe.response_len as usize,
        )?;
        let next = tail.checked_add(1).ok_or(ServingTransportError::Protocol)?;
        self.mapping
            .store_u64(self.layout.cq_consumer_offset, next, Ordering::Release)?;
        state.submitted[slot] = None;
        state.next_cq_sequence = next;
        Ok(Some(CompletionEnvelope {
            cqe,
            absolute_sequence: tail,
            response,
        }))
    }

    fn validate_sqe(&self, sqe: &ServingSqe) -> Result<(), ServingTransportError> {
        sqe.validate()?;
        if sqe.format_generation != self.format_generation
            || sqe.session_generation != self.session_generation
            || sqe.lane_generation != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        Ok(())
    }
}

impl AuthorityLane {
    pub fn direct_ofd_pin_table_sequence(&self) -> Result<u64, ServingTransportError> {
        Ok(direct_ofd_pin_table_sequence(&self.mapping, self.layout)?)
    }

    pub fn direct_ofd_pin_snapshot(&self) -> Result<DirectOfdPinSnapshot, ServingTransportError> {
        Ok(scan_active_direct_ofd_pins(
            &self.mapping,
            self.layout,
            self.format_generation,
            self.layout_digest,
        )?)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        region: ServingRegionLayout,
        lane_id: u32,
        lane_role: ServingLaneRole,
        format_generation: u32,
        layout_digest: u64,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<Self, ServingTransportError> {
        Self::open_with_cursor_mode(
            mapping,
            region,
            lane_id,
            lane_role,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
            LaneCursorMode::from_env()?,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_with_cursor_mode(
        mapping: Arc<FabricRegionMapping>,
        region: ServingRegionLayout,
        lane_id: u32,
        lane_role: ServingLaneRole,
        format_generation: u32,
        layout_digest: u64,
        session_generation: u64,
        lane_generation: u64,
        cursor_mode: LaneCursorMode,
    ) -> Result<Self, ServingTransportError> {
        let layout = validate_open(
            &mapping,
            region,
            lane_id,
            lane_role,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
        )?;
        let sequences = load_sequence_snapshot(&mapping, layout)?;
        if cursor_mode == LaneCursorMode::Owned && !sequences_fully_quiescent(sequences) {
            return Err(ServingTransportError::Protocol);
        }
        if !persistence_handoff_idle(&mapping, layout)? {
            return Err(ServingTransportError::Protocol);
        }
        Ok(Self {
            mapping,
            region,
            layout,
            format_generation,
            layout_digest,
            session_generation,
            lane_generation,
            lane_role,
            cursor_mode,
            legacy_consumer: Mutex::new(()),
            legacy_producer: Mutex::new(()),
            owned: Mutex::new(AuthorityOwnedCursorState {
                client_ready_seen: false,
                next_sq_sequence: sequences.sq_consumed,
                next_cq_sequence: sequences.cq_produced,
                cached_cq_consumed: sequences.cq_consumed,
                reserved_sequence: None,
            }),
            persistence_handoff: Mutex::new(()),
            local_access: LaneLocalAccessCounters::default(),
        })
    }

    pub const fn cursor_mode(&self) -> LaneCursorMode {
        self.cursor_mode
    }

    pub fn local_access_snapshot(&self) -> LaneLocalAccessSnapshot {
        self.local_access.snapshot()
    }

    pub fn mapping(&self) -> &FabricRegionMapping {
        &self.mapping
    }

    pub fn lane_role(&self) -> ServingLaneRole {
        self.lane_role
    }

    pub fn lane_id(&self) -> u32 {
        self.layout.lane_id
    }

    pub fn session_generation(&self) -> u64 {
        self.session_generation
    }

    pub fn lane_generation(&self) -> u64 {
        self.lane_generation
    }

    pub fn sequence_snapshot(&self) -> Result<LaneSequenceSnapshot, ServingTransportError> {
        Ok(LaneSequenceSnapshot {
            sq_produced: self
                .mapping
                .load_u64(self.layout.sq_producer_offset, Ordering::Acquire)?,
            sq_consumed: self
                .mapping
                .load_u64(self.layout.sq_consumer_offset, Ordering::Acquire)?,
            cq_produced: self
                .mapping
                .load_u64(self.layout.cq_producer_offset, Ordering::Acquire)?,
            cq_consumed: self
                .mapping
                .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?,
        })
    }

    pub fn observe_persistence_handoff(
        &self,
    ) -> Result<PersistenceHandoffPhase, ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(ServingTransportError::Protocol);
        }
        self.validate_live_identity()?;
        load_persistence_handoff_snapshot(&self.mapping, self.layout)?.phase()
    }

    /// One-word steady-state probe used after an empty SQ poll. A changed
    /// value is never acted upon directly: the authority must then call
    /// `observe_persistence_handoff`, which revalidates the complete identity
    /// and three-word state before granting anything.
    pub fn probe_persistence_request_generation(&self) -> Result<u64, ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(ServingTransportError::Protocol);
        }
        Ok(self.mapping.load_u64(
            self.layout.persist_request_generation_offset,
            Ordering::Acquire,
        )?)
    }

    /// One-word probe used only while this authority has already granted the
    /// lane. Equality triggers a full validated observation before serving is
    /// resumed.
    pub fn probe_persistence_release_generation(&self) -> Result<u64, ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS {
            return Err(ServingTransportError::Protocol);
        }
        Ok(self.mapping.load_u64(
            self.layout.persist_release_generation_offset,
            Ordering::Acquire,
        )?)
    }

    pub fn grant_persistence_handoff(&self, generation: u64) -> Result<(), ServingTransportError> {
        if self.lane_role != ServingLaneRole::CLIENT_FS || generation == 0 {
            return Err(ServingTransportError::Protocol);
        }
        let _guard = self
            .persistence_handoff
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.validate_live_identity()?;
        if !sequences_fully_quiescent(load_sequence_snapshot(&self.mapping, self.layout)?) {
            return Err(ServingTransportError::Protocol);
        }
        match load_persistence_handoff_snapshot(&self.mapping, self.layout)?.phase()? {
            PersistenceHandoffPhase::Requested(observed) if observed == generation => {}
            _ => return Err(ServingTransportError::Protocol),
        }
        self.mapping.store_u64(
            self.layout.persist_grant_generation_offset,
            generation,
            Ordering::Release,
        )?;
        self.validate_live_identity()?;
        Ok(())
    }

    fn validate_live_identity(&self) -> Result<(), ServingTransportError> {
        validate_live_lane_identity(
            &self.mapping,
            self.region,
            self.layout,
            self.lane_role,
            self.format_generation,
            self.layout_digest,
            self.session_generation,
            self.lane_generation,
        )
    }

    pub fn publish_timing_evidence(
        &self,
        snapshot: LaneAuthorityTimingSnapshot,
    ) -> Result<(), ServingTransportError> {
        for (offset, value) in [
            (
                self.layout.authority_sqe_consumed_evidence_offset,
                snapshot.sqe_consumed,
            ),
            (
                self.layout.authority_cqe_published_evidence_offset,
                snapshot.cqe_published,
            ),
            (
                self.layout.authority_queue_wait_ns_offset,
                snapshot.authority_queue_wait_ns,
            ),
            (
                self.layout.successful_request_poll_ns_offset,
                snapshot.successful_request_poll_ns,
            ),
            (
                self.layout.dispatcher_backend_ns_offset,
                snapshot.dispatcher_backend_ns,
            ),
            (
                self.layout.completion_publication_wait_ns_offset,
                snapshot.completion_publication_wait_ns,
            ),
            (self.layout.cqe_publish_ns_offset, snapshot.cqe_publish_ns),
        ] {
            self.mapping.store_u64(offset, value, Ordering::Relaxed)?;
        }
        Ok(())
    }

    pub fn poll_request(&self) -> Result<Option<PendingRequest>, ServingTransportError> {
        self.local_access
            .request_polls
            .fetch_add(1, Ordering::Relaxed);
        match self.cursor_mode {
            LaneCursorMode::LegacyShared => self.poll_request_legacy_shared(),
            LaneCursorMode::Owned => self.poll_request_owned(),
        }
    }

    /// Release only the authority-local reservation created by
    /// [`poll_request`] without consuming the SQE or publishing a CQE.  The
    /// authority scheduler uses this when its ordinary dispatch pool is full
    /// and the lane head is not a dependency-progress command.  No shared
    /// producer/consumer word advances, so the same request remains the next
    /// request observed after capacity becomes available.
    pub fn defer_request(&self, pending: &PendingRequest) -> Result<(), ServingTransportError> {
        match self.cursor_mode {
            LaneCursorMode::LegacyShared => {
                let _guard = self
                    .legacy_consumer
                    .lock()
                    .map_err(|_| ServingTransportError::Protocol)?;
                let tail = self
                    .mapping
                    .load_u64(self.layout.sq_consumer_offset, Ordering::Relaxed)?;
                if tail != pending.absolute_sequence {
                    return Err(ServingTransportError::Protocol);
                }
            }
            LaneCursorMode::Owned => {
                let mut state = self
                    .owned
                    .lock()
                    .map_err(|_| ServingTransportError::Protocol)?;
                if state.reserved_sequence != Some(pending.absolute_sequence)
                    || state.next_sq_sequence != pending.absolute_sequence
                    || state.next_cq_sequence != pending.absolute_sequence
                {
                    return Err(ServingTransportError::Protocol);
                }
                state.reserved_sequence = None;
            }
        }
        Ok(())
    }

    fn poll_request_legacy_shared(&self) -> Result<Option<PendingRequest>, ServingTransportError> {
        let _guard = self
            .legacy_consumer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        self.local_access
            .ready_loads
            .fetch_add(1, Ordering::Relaxed);
        if self
            .mapping
            .load_u64(self.layout.client_ready_offset, Ordering::Acquire)?
            != READY
        {
            return Ok(None);
        }
        self.local_access
            .self_cursor_shared_loads
            .fetch_add(2, Ordering::Relaxed);
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let tail = self
            .mapping
            .load_u64(self.layout.sq_consumer_offset, Ordering::Relaxed)?;
        let head = self
            .mapping
            .load_u64(self.layout.sq_producer_offset, Ordering::Acquire)?;
        if tail == head {
            return Ok(None);
        }
        if tail > head || head - tail > u64::from(self.layout.depth) {
            return Err(ServingTransportError::Protocol);
        }
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let cq_head = self
            .mapping
            .load_u64(self.layout.cq_producer_offset, Ordering::Relaxed)?;
        let cq_tail = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
        if cq_head
            .checked_sub(cq_tail)
            .ok_or(ServingTransportError::Protocol)?
            >= u64::from(self.layout.depth)
        {
            return Err(ServingTransportError::CompletionQueueFull);
        }
        let bytes = self
            .mapping
            .read(self.layout.sqe_offset(tail)?, SERVING_SQE_BYTES)?;
        let sqe = ServingSqe::decode_le(
            &bytes
                .try_into()
                .map_err(|_| ServingTransportError::Protocol)?,
        )?;
        if sqe.format_generation != self.format_generation
            || sqe.session_generation != self.session_generation
            || sqe.lane_generation != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let body = self.mapping.read(
            self.layout.request_cell_offset(tail)?,
            sqe.body_len as usize,
        )?;
        Ok(Some(PendingRequest {
            sqe,
            absolute_sequence: tail,
            body,
        }))
    }

    fn poll_request_owned(&self) -> Result<Option<PendingRequest>, ServingTransportError> {
        let mut state = self
            .owned
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.reserved_sequence.is_some() {
            return Ok(None);
        }
        if !state.client_ready_seen {
            self.local_access
                .ready_loads
                .fetch_add(1, Ordering::Relaxed);
            if self
                .mapping
                .load_u64(self.layout.client_ready_offset, Ordering::Acquire)?
                != READY
            {
                return Ok(None);
            }
            state.client_ready_seen = true;
        }
        let tail = state.next_sq_sequence;
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let head = self
            .mapping
            .load_u64(self.layout.sq_producer_offset, Ordering::Acquire)?;
        if tail == head {
            return Ok(None);
        }
        if tail > head || head - tail > u64::from(self.layout.depth) {
            return Err(ServingTransportError::Protocol);
        }
        let cq_outstanding = state
            .next_cq_sequence
            .checked_sub(state.cached_cq_consumed)
            .ok_or(ServingTransportError::Protocol)?;
        if cq_outstanding >= u64::from(self.layout.depth) {
            self.local_access
                .capacity_refreshes
                .fetch_add(1, Ordering::Relaxed);
            self.local_access
                .peer_publication_loads
                .fetch_add(1, Ordering::Relaxed);
            let consumed = self
                .mapping
                .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
            if consumed < state.cached_cq_consumed || consumed > state.next_cq_sequence {
                return Err(ServingTransportError::Protocol);
            }
            state.cached_cq_consumed = consumed;
            if state.next_cq_sequence - consumed >= u64::from(self.layout.depth) {
                return Err(ServingTransportError::CompletionQueueFull);
            }
        }
        if state.next_cq_sequence != tail {
            return Err(ServingTransportError::Protocol);
        }
        let bytes = self
            .mapping
            .read(self.layout.sqe_offset(tail)?, SERVING_SQE_BYTES)?;
        let sqe = ServingSqe::decode_le(
            &bytes
                .try_into()
                .map_err(|_| ServingTransportError::Protocol)?,
        )?;
        if sqe.format_generation != self.format_generation
            || sqe.session_generation != self.session_generation
            || sqe.lane_generation != self.lane_generation
        {
            return Err(ServingTransportError::GenerationMismatch);
        }
        let body = self.mapping.read(
            self.layout.request_cell_offset(tail)?,
            sqe.body_len as usize,
        )?;
        state.reserved_sequence = Some(tail);
        Ok(Some(PendingRequest {
            sqe,
            absolute_sequence: tail,
            body,
        }))
    }

    pub fn complete(
        &self,
        pending: &PendingRequest,
        disposition: CompletionDisposition,
        errno: i32,
        result: i64,
        response: &[u8],
    ) -> Result<(), ServingTransportError> {
        self.local_access
            .completions
            .fetch_add(1, Ordering::Relaxed);
        match self.cursor_mode {
            LaneCursorMode::LegacyShared => {
                self.complete_legacy_shared(pending, disposition, errno, result, response)
            }
            LaneCursorMode::Owned => {
                self.complete_owned(pending, disposition, errno, result, response)
            }
        }
    }

    fn complete_legacy_shared(
        &self,
        pending: &PendingRequest,
        disposition: CompletionDisposition,
        errno: i32,
        result: i64,
        response: &[u8],
    ) -> Result<(), ServingTransportError> {
        let _guard = self
            .legacy_producer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if response.len() > pending.sqe.response_capacity as usize
            || response.len() > crate::serving_transport::layout::RESPONSE_CELL_BYTES
        {
            return Err(ServingTransportError::ResponseTooLarge);
        }
        self.local_access
            .self_cursor_shared_loads
            .fetch_add(2, Ordering::Relaxed);
        self.local_access
            .peer_publication_loads
            .fetch_add(1, Ordering::Relaxed);
        let tail = self
            .mapping
            .load_u64(self.layout.sq_consumer_offset, Ordering::Relaxed)?;
        if tail != pending.absolute_sequence {
            return Err(ServingTransportError::Protocol);
        }
        let cq_head = self
            .mapping
            .load_u64(self.layout.cq_producer_offset, Ordering::Relaxed)?;
        let cq_tail = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
        if cq_head
            .checked_sub(cq_tail)
            .ok_or(ServingTransportError::Protocol)?
            >= u64::from(self.layout.depth)
        {
            return Err(ServingTransportError::CompletionQueueFull);
        }
        if cq_head != pending.absolute_sequence {
            return Err(ServingTransportError::Protocol);
        }
        let cqe = ServingCqe {
            disposition,
            flags: 0,
            errno,
            session_generation: self.session_generation,
            lane_generation: self.lane_generation,
            request_id: pending.sqe.request_id,
            op_id: pending.sqe.op_id,
            result,
            response_len: response.len() as u32,
        };
        self.mapping
            .write(self.layout.response_cell_offset(cq_head)?, response)?;
        self.mapping
            .write(self.layout.cqe_offset(cq_head)?, &cqe.encode_le()?)?;
        self.mapping.store_u64(
            self.layout.cq_producer_offset,
            cq_head
                .checked_add(1)
                .ok_or(ServingTransportError::Protocol)?,
            Ordering::Release,
        )?;
        self.mapping.store_u64(
            self.layout.sq_consumer_offset,
            tail.checked_add(1).ok_or(ServingTransportError::Protocol)?,
            Ordering::Release,
        )?;
        Ok(())
    }

    fn complete_owned(
        &self,
        pending: &PendingRequest,
        disposition: CompletionDisposition,
        errno: i32,
        result: i64,
        response: &[u8],
    ) -> Result<(), ServingTransportError> {
        if response.len() > pending.sqe.response_capacity as usize
            || response.len() > crate::serving_transport::layout::RESPONSE_CELL_BYTES
        {
            return Err(ServingTransportError::ResponseTooLarge);
        }
        let mut state = self
            .owned
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if state.reserved_sequence != Some(pending.absolute_sequence)
            || state.next_sq_sequence != pending.absolute_sequence
            || state.next_cq_sequence != pending.absolute_sequence
        {
            return Err(ServingTransportError::Protocol);
        }
        let sequence = pending.absolute_sequence;
        let next = sequence
            .checked_add(1)
            .ok_or(ServingTransportError::Protocol)?;
        let cqe = ServingCqe {
            disposition,
            flags: 0,
            errno,
            session_generation: self.session_generation,
            lane_generation: self.lane_generation,
            request_id: pending.sqe.request_id,
            op_id: pending.sqe.op_id,
            result,
            response_len: response.len() as u32,
        };
        self.mapping
            .write(self.layout.response_cell_offset(sequence)?, response)?;
        self.mapping
            .write(self.layout.cqe_offset(sequence)?, &cqe.encode_le()?)?;
        self.mapping
            .store_u64(self.layout.cq_producer_offset, next, Ordering::Release)?;
        self.mapping
            .store_u64(self.layout.sq_consumer_offset, next, Ordering::Release)?;
        state.next_sq_sequence = next;
        state.next_cq_sequence = next;
        state.reserved_sequence = None;
        Ok(())
    }

    /// Report whether the client has consumed the completion for one exact
    /// request sequence.  The single-authority compatibility profile uses
    /// this as a quiescence edge before another request may enter a foreground
    /// persistence fence: once the client advances this counter, its reads of
    /// the CQE and response body have already completed.
    pub fn completion_consumed(
        &self,
        absolute_sequence: u64,
    ) -> Result<bool, ServingTransportError> {
        let expected = absolute_sequence
            .checked_add(1)
            .ok_or(ServingTransportError::Protocol)?;
        let consumed = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
        if consumed < absolute_sequence || consumed > expected {
            return Err(ServingTransportError::Protocol);
        }
        Ok(consumed == expected)
    }

    /// Whether every completion published on this lane has been consumed.
    /// A physical persistence admission samples this only after preventing
    /// new completion publishers, which makes the empty observation stable
    /// for the duration of the persistence provider call.
    pub fn completion_queue_empty(&self) -> Result<bool, ServingTransportError> {
        let produced = self
            .mapping
            .load_u64(self.layout.cq_producer_offset, Ordering::Acquire)?;
        let consumed = self
            .mapping
            .load_u64(self.layout.cq_consumer_offset, Ordering::Acquire)?;
        if consumed > produced
            || produced
                .checked_sub(consumed)
                .ok_or(ServingTransportError::Protocol)?
                > u64::from(self.layout.depth)
        {
            return Err(ServingTransportError::Protocol);
        }
        Ok(consumed == produced)
    }
}

fn lane_sequences_balanced(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> Result<bool, ServingTransportError> {
    let sq_produced = mapping.load_u64(lane.sq_producer_offset, Ordering::Acquire)?;
    let sq_consumed = mapping.load_u64(lane.sq_consumer_offset, Ordering::Acquire)?;
    let cq_produced = mapping.load_u64(lane.cq_producer_offset, Ordering::Acquire)?;
    let cq_consumed = mapping.load_u64(lane.cq_consumer_offset, Ordering::Acquire)?;
    Ok(sq_produced == sq_consumed && sq_consumed == cq_produced && cq_produced == cq_consumed)
}

fn load_persistence_handoff_snapshot(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> Result<PersistenceHandoffSnapshot, ServingTransportError> {
    // Request brackets the independently owned release/grant words. A client
    // that starts the next generation while this sample is in progress is
    // detected instead of manufacturing an impossible mixed cut.
    for _ in 0..4 {
        let request_before =
            mapping.load_u64(lane.persist_request_generation_offset, Ordering::Acquire)?;
        let release_generation =
            mapping.load_u64(lane.persist_release_generation_offset, Ordering::Acquire)?;
        let grant_generation =
            mapping.load_u64(lane.persist_grant_generation_offset, Ordering::Acquire)?;
        let request_after =
            mapping.load_u64(lane.persist_request_generation_offset, Ordering::Acquire)?;
        if request_before == request_after {
            return Ok(PersistenceHandoffSnapshot {
                request_generation: request_after,
                release_generation,
                grant_generation,
            });
        }
    }
    Err(ServingTransportError::Protocol)
}

fn persistence_handoff_idle(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> Result<bool, ServingTransportError> {
    Ok(matches!(
        load_persistence_handoff_snapshot(mapping, lane)?.phase()?,
        PersistenceHandoffPhase::Idle(_)
    ))
}

fn load_sequence_snapshot(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> Result<LaneSequenceSnapshot, ServingTransportError> {
    Ok(LaneSequenceSnapshot {
        sq_produced: mapping.load_u64(lane.sq_producer_offset, Ordering::Acquire)?,
        sq_consumed: mapping.load_u64(lane.sq_consumer_offset, Ordering::Acquire)?,
        cq_produced: mapping.load_u64(lane.cq_producer_offset, Ordering::Acquire)?,
        cq_consumed: mapping.load_u64(lane.cq_consumer_offset, Ordering::Acquire)?,
    })
}

fn sequences_fully_quiescent(snapshot: LaneSequenceSnapshot) -> bool {
    snapshot.sq_produced == snapshot.sq_consumed
        && snapshot.sq_consumed == snapshot.cq_produced
        && snapshot.cq_produced == snapshot.cq_consumed
}

fn lane_is_pristine(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> Result<bool, ServingTransportError> {
    for offset in [
        lane.descriptor_offset + LANE_SESSION_GENERATION,
        lane.descriptor_offset + LANE_GENERATION,
        lane.descriptor_offset + LANE_ROLE,
        lane.sq_producer_offset,
        lane.sq_consumer_offset,
        lane.cq_producer_offset,
        lane.cq_consumer_offset,
        lane.client_ready_offset,
        lane.direct_reader_active_offset,
        lane.direct_mutation_handoff_offset,
        lane.direct_reader_grace_offset,
        lane.persist_request_generation_offset,
        lane.persist_release_generation_offset,
        lane.server_ready_offset,
        lane.persist_grant_generation_offset,
        lane.authority_sqe_consumed_evidence_offset,
        lane.authority_cqe_published_evidence_offset,
        lane.authority_queue_wait_ns_offset,
        lane.successful_request_poll_ns_offset,
        lane.dispatcher_backend_ns_offset,
        lane.completion_publication_wait_ns_offset,
        lane.cqe_publish_ns_offset,
    ] {
        if mapping.load_u64(offset, Ordering::Acquire)? != 0 {
            return Ok(false);
        }
    }
    direct_ofd_pin_table_pristine(mapping, lane).map_err(Into::into)
}

fn validate_open(
    mapping: &FabricRegionMapping,
    region: ServingRegionLayout,
    lane_id: u32,
    lane_role: ServingLaneRole,
    format_generation: u32,
    layout_digest: u64,
    session_generation: u64,
    lane_generation: u64,
) -> Result<LaneLayout, ServingTransportError> {
    if !region.lane_accepts_role(lane_id, lane_role) {
        return Err(ServingTransportError::GenerationMismatch);
    }
    validate_region_catalog(mapping, region, format_generation, layout_digest)?;
    let lane = region.lane(lane_id)?;
    if mapping.load_u64(lane.descriptor_offset + LANE_STATE, Ordering::Acquire)? != READY
        || mapping.load_u64(
            lane.descriptor_offset + LANE_SESSION_GENERATION,
            Ordering::Relaxed,
        )? != session_generation
        || mapping.load_u64(lane.descriptor_offset + LANE_GENERATION, Ordering::Relaxed)?
            != lane_generation
        || mapping.load_u64(lane.descriptor_offset + LANE_ROLE, Ordering::Relaxed)?
            != u64::from(lane_role.abi_value())
    {
        return Err(ServingTransportError::GenerationMismatch);
    }
    Ok(lane)
}

#[allow(clippy::too_many_arguments)]
fn validate_live_lane_identity(
    mapping: &FabricRegionMapping,
    region: ServingRegionLayout,
    lane: LaneLayout,
    lane_role: ServingLaneRole,
    format_generation: u32,
    layout_digest: u64,
    session_generation: u64,
    lane_generation: u64,
) -> Result<(), ServingTransportError> {
    validate_region_catalog(mapping, region, format_generation, layout_digest)?;
    if mapping.load_u64(lane.descriptor_offset + LANE_STATE, Ordering::Acquire)? != READY
        || mapping.load_u64(
            lane.descriptor_offset + LANE_SESSION_GENERATION,
            Ordering::Acquire,
        )? != session_generation
        || mapping.load_u64(lane.descriptor_offset + LANE_GENERATION, Ordering::Acquire)?
            != lane_generation
        || mapping.load_u64(lane.descriptor_offset + LANE_ROLE, Ordering::Acquire)?
            != u64::from(lane_role.abi_value())
    {
        return Err(ServingTransportError::GenerationMismatch);
    }
    Ok(())
}

fn validate_region_catalog(
    mapping: &FabricRegionMapping,
    region: ServingRegionLayout,
    format_generation: u32,
    layout_digest: u64,
) -> Result<(), ServingTransportError> {
    if format_generation == 0
        || layout_digest == 0
        || mapping.load_u64(region.catalog_offset + REGION_STATE, Ordering::Acquire)? != READY
        || mapping.load_u64(region.catalog_offset + REGION_MAGIC, Ordering::Relaxed)?
            != REGION_MAGIC_VALUE
        || mapping.load_u64(
            region.catalog_offset + REGION_FORMAT_GENERATION,
            Ordering::Relaxed,
        )? != u64::from(format_generation)
        || mapping.load_u64(
            region.catalog_offset + REGION_LAYOUT_DIGEST,
            Ordering::Relaxed,
        )? != layout_digest
        || mapping.load_u64(region.catalog_offset + REGION_LENGTH, Ordering::Relaxed)?
            != region.region_length
        || mapping.load_u64(
            region.catalog_offset + REGION_MAX_CLIENTS,
            Ordering::Relaxed,
        )? != u64::from(region.max_clients)
        || mapping.load_u64(region.catalog_offset + REGION_DEPTH, Ordering::Relaxed)?
            != u64::from(region.depth)
    {
        return Err(ServingTransportError::GenerationMismatch);
    }
    Ok(())
}
