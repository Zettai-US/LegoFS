use std::convert::TryInto;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::abi::{
    AbiError, CompletionDisposition, ServingCqe, ServingSqe, SERVING_CQE_BYTES, SERVING_SQE_BYTES,
};
use crate::serving_transport::bootstrap::ServingLaneRole;
use crate::serving_transport::clean_restart::{CleanRestartAuthorization, CleanStopCertificate};
use crate::serving_transport::gate::{ServingGateSnapshot, ServingGateState};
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
            lane.server_ready_offset,
            lane.authority_sqe_consumed_evidence_offset,
            lane.authority_cqe_published_evidence_offset,
            lane.authority_queue_wait_ns_offset,
            lane.dispatcher_backend_ns_offset,
            lane.cqe_publish_ns_offset,
        ] {
            self.mapping.store_u64(offset, 0, Ordering::Relaxed)?;
        }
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
    layout: LaneLayout,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
    lane_role: ServingLaneRole,
    producer: Mutex<()>,
    consumer: Mutex<()>,
}

#[derive(Debug)]
pub struct AuthorityLane {
    mapping: Arc<FabricRegionMapping>,
    layout: LaneLayout,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
    lane_role: ServingLaneRole,
    consumer: Mutex<()>,
    producer: Mutex<()>,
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

/// Authority-owned counters published once at the lane's clean owner-release
/// boundary. Keeping them in distinct cache lines avoids adding diagnostic
/// traffic to each serving operation.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneAuthorityTimingSnapshot {
    pub sqe_consumed: u64,
    pub cqe_published: u64,
    pub authority_queue_wait_ns: u64,
    pub dispatcher_backend_ns: u64,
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
        let result = Self {
            mapping,
            layout,
            format_generation,
            session_generation,
            lane_generation,
            lane_role,
            producer: Mutex::new(()),
            consumer: Mutex::new(()),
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

    pub fn mapping(&self) -> &FabricRegionMapping {
        &self.mapping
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
            dispatcher_backend_ns: self
                .mapping
                .load_u64(self.layout.dispatcher_backend_ns_offset, Ordering::Acquire)?,
            cqe_publish_ns: self
                .mapping
                .load_u64(self.layout.cqe_publish_ns_offset, Ordering::Acquire)?,
        })
    }

    pub fn submit(&self, sqe: ServingSqe, body: &[u8]) -> Result<u64, ServingTransportError> {
        let _guard = self
            .producer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if body.len() != sqe.body_len as usize
            || body.len() > crate::serving_transport::layout::REQUEST_CELL_BYTES
        {
            return Err(ServingTransportError::RequestTooLarge);
        }
        self.validate_sqe(&sqe)?;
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

    pub fn poll_completion(&self) -> Result<Option<CompletionEnvelope>, ServingTransportError> {
        let _guard = self
            .consumer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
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
        Ok(Self {
            mapping,
            layout,
            format_generation,
            session_generation,
            lane_generation,
            lane_role,
            consumer: Mutex::new(()),
            producer: Mutex::new(()),
        })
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
                self.layout.dispatcher_backend_ns_offset,
                snapshot.dispatcher_backend_ns,
            ),
            (self.layout.cqe_publish_ns_offset, snapshot.cqe_publish_ns),
        ] {
            self.mapping.store_u64(offset, value, Ordering::Relaxed)?;
        }
        Ok(())
    }

    pub fn poll_request(&self) -> Result<Option<PendingRequest>, ServingTransportError> {
        let _guard = self
            .consumer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if self
            .mapping
            .load_u64(self.layout.client_ready_offset, Ordering::Acquire)?
            != READY
        {
            return Ok(None);
        }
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

    pub fn complete(
        &self,
        pending: &PendingRequest,
        disposition: CompletionDisposition,
        errno: i32,
        result: i64,
        response: &[u8],
    ) -> Result<(), ServingTransportError> {
        let _guard = self
            .producer
            .lock()
            .map_err(|_| ServingTransportError::Protocol)?;
        if response.len() > pending.sqe.response_capacity as usize
            || response.len() > crate::serving_transport::layout::RESPONSE_CELL_BYTES
        {
            return Err(ServingTransportError::ResponseTooLarge);
        }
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
        lane.server_ready_offset,
        lane.authority_sqe_consumed_evidence_offset,
        lane.authority_cqe_published_evidence_offset,
        lane.authority_queue_wait_ns_offset,
        lane.dispatcher_backend_ns_offset,
        lane.cqe_publish_ns_offset,
    ] {
        if mapping.load_u64(offset, Ordering::Acquire)? != 0 {
            return Ok(false);
        }
    }
    Ok(true)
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
