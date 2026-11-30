//! Reusable per-serving-lane PGAS publication ring for ordinary file writes.
//!
//! The producer owns V, immutable records and persistence proofs. The file
//! authority owns A, D and reclaim. A slot can be reused only after reclaim
//! passes its exact absolute sequence; observation count and elapsed time do
//! not grant credit.

use std::convert::{TryFrom, TryInto};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::Digest;

use crate::fabric::fabric_checksum;
use crate::fabric_mapping::FabricRegionMapping;
use crate::lifecycle::{
    LifecycleDirectGrant, LifecycleDirtySpan, LogicalRange, PayloadPublicationIdentity,
};
use crate::serving_transport::direct_mutation::{
    direct_write_delta_digest, DirectMutationError, DirectWriteDeltaBody, DirectWriteDisposition,
    DirectWriteProofCell, DIRECT_WRITE_DELTA_BODY_BYTES, DIRECT_WRITE_PROOF_BYTES,
};
use crate::serving_transport::direct_ofd::{DirectOfdPinState, DirectOfdPinToken};
use crate::serving_transport::internal::{TxId, TxnRef, TXN_MARKER_BYTES};
use crate::serving_transport::layout::{
    DirectWriteLaneLayout, ServingRegionLayout, DIRECT_WRITE_RING_RECORD_BYTES,
};

const HEADER_MAGIC: u64 = 0x3147_4e49_5257_4442; // "BDWRING1"
const HEADER_VERSION: u32 = 1;
const RECORD_MAGIC: u64 = 0x3144_5243_4552_5744; // "DWRECRD1"
const RECORD_VERSION: u32 = 1;
const PIN_CAPABILITY_MAGIC: u64 = 0x3150_4143_4e49_5044; // "DPINCAP1"
const HEADER_BYTES: usize = 64;
const VISIBLE_CURSOR_OFFSET: u64 = 64;
const PROOF_CURSOR_OFFSET: u64 = 128;
const APPLIED_CURSOR_OFFSET: u64 = 0;
const DURABLE_CURSOR_OFFSET: u64 = 64;
const RECLAIM_CURSOR_OFFSET: u64 = 128;
const FAILED_SEQUENCE_OFFSET: u64 = 192;
const RECORD_BODY_OFFSET: usize = 128;
const RECORD_CHECKSUM_OFFSET: usize = DIRECT_WRITE_RING_RECORD_BYTES as usize - 8;

/// One coherent observation of the independently owned ring cursors. The
/// writer owns V/proof and the authority owns A/D/reclaim/failure.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectWriteRingSnapshot {
    pub visible: u64,
    pub proof: u64,
    pub applied: u64,
    pub durable: u64,
    pub reclaim: u64,
    pub failed_sequence: u64,
}

impl DirectWriteRingSnapshot {
    pub const fn is_clean(self) -> bool {
        self.failed_sequence == 0
            && self.proof <= self.visible
            && self.visible == self.applied
            && self.applied == self.durable
            && self.durable == self.reclaim
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWritePinCapability {
    pub slot_index: u32,
    pub slot_generation: u64,
}

impl DirectWritePinCapability {
    pub fn encode(self) -> Result<[u8; 32], DirectMutationError> {
        if self.slot_generation == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let mut bytes = [0u8; 32];
        put_u64(&mut bytes, 0, PIN_CAPABILITY_MAGIC);
        put_u32(&mut bytes, 8, self.slot_index);
        put_u64(&mut bytes, 16, self.slot_generation);
        let checksum = fabric_checksum(&bytes[..24]);
        put_u64(&mut bytes, 24, checksum);
        Ok(bytes)
    }

    pub fn decode(bytes: [u8; 32]) -> Result<Self, DirectMutationError> {
        if read_u64(&bytes, 0) != PIN_CAPABILITY_MAGIC
            || bytes[12..16].iter().any(|byte| *byte != 0)
            || read_u64(&bytes, 24) != fabric_checksum(&bytes[..24])
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let result = Self {
            slot_index: read_u32(&bytes, 8),
            slot_generation: read_u64(&bytes, 16),
        };
        if result.slot_generation == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWriteRingRecord {
    pub sequence: u64,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub cred_uid: u32,
    pub cred_gid: u32,
    pub body: DirectWriteDeltaBody,
}

impl DirectWriteRingRecord {
    fn encode(self) -> Result<[u8; DIRECT_WRITE_RING_RECORD_BYTES as usize], DirectMutationError> {
        self.validate()?;
        let body = self.body.encode()?;
        let mut bytes = [0u8; DIRECT_WRITE_RING_RECORD_BYTES as usize];
        put_u64(&mut bytes, 0, RECORD_MAGIC);
        put_u32(&mut bytes, 8, RECORD_VERSION);
        put_u64(&mut bytes, 16, self.sequence);
        put_u64(&mut bytes, 24, self.session_generation);
        put_u64(&mut bytes, 32, self.lane_generation);
        put_u32(&mut bytes, 40, DIRECT_WRITE_DELTA_BODY_BYTES as u32);
        put_u32(&mut bytes, 80, self.cred_uid);
        put_u32(&mut bytes, 84, self.cred_gid);
        let body_digest: [u8; 32] = sha2::Sha256::digest(&body).into();
        bytes[48..80].copy_from_slice(&body_digest);
        bytes[RECORD_BODY_OFFSET..RECORD_BODY_OFFSET + body.len()].copy_from_slice(&body);
        let checksum = fabric_checksum(&bytes[..RECORD_CHECKSUM_OFFSET]);
        put_u64(&mut bytes, RECORD_CHECKSUM_OFFSET, checksum);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_WRITE_RING_RECORD_BYTES as usize
            || read_u64(bytes, 0) != RECORD_MAGIC
            || read_u32(bytes, 8) != RECORD_VERSION
            || bytes[12..16].iter().any(|byte| *byte != 0)
            || read_u32(bytes, 40) as usize != DIRECT_WRITE_DELTA_BODY_BYTES
            || bytes[44..48].iter().any(|byte| *byte != 0)
            || bytes[88..RECORD_BODY_OFFSET].iter().any(|byte| *byte != 0)
            || bytes[RECORD_BODY_OFFSET + DIRECT_WRITE_DELTA_BODY_BYTES..RECORD_CHECKSUM_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
            || read_u64(bytes, RECORD_CHECKSUM_OFFSET)
                != fabric_checksum(&bytes[..RECORD_CHECKSUM_OFFSET])
        {
            return Err(DirectMutationError::Malformed);
        }
        let body_bytes =
            &bytes[RECORD_BODY_OFFSET..RECORD_BODY_OFFSET + DIRECT_WRITE_DELTA_BODY_BYTES];
        let body_digest: [u8; 32] = sha2::Sha256::digest(body_bytes).into();
        if bytes[48..80] != body_digest {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            sequence: read_u64(bytes, 16),
            session_generation: read_u64(bytes, 24),
            lane_generation: read_u64(bytes, 32),
            cred_uid: read_u32(bytes, 80),
            cred_gid: read_u32(bytes, 84),
            body: DirectWriteDeltaBody::decode(body_bytes)?,
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> Result<(), DirectMutationError> {
        self.body.validate()?;
        let expected_txid = TxId {
            coordinator_authority: self.body.file.home_authority,
            coordinator_generation: self.body.file.home_generation,
            sequence: self
                .sequence
                .checked_add(1)
                .ok_or(DirectMutationError::InvalidIdentity)?,
        };
        let expected_digest = direct_write_delta_digest(
            self.body.file,
            self.body.owner,
            self.body.ofd_id,
            self.body.ofd_token,
            self.body.arena_lease,
            self.body.file_range,
            self.body.dirty_span,
            self.body.new_file_size,
            self.body.zero_initialized,
            self.body.writer_persisted,
            expected_txid,
            self.lane_generation,
        );
        if self.session_generation == 0
            || self.lane_generation == 0
            || self.body.marker.authority != self.body.file.home_authority
            || self.body.marker.format_generation != self.body.file.home_generation
            || self.body.marker.segment_generation != self.lane_generation
            || self.body.marker.marker_offset
                != (self.sequence
                    % u64::from(crate::serving_transport::layout::DIRECT_WRITE_RING_DEPTH))
                    * TXN_MARKER_BYTES
            || self.body.marker.txid != expected_txid
            || self.body.marker.digest != expected_digest
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        DirectWritePinCapability::decode(self.body.ofd_token)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWriteRingPublication {
    pub lane_id: u32,
    pub lane_generation: u64,
    pub record_sequence: u64,
}

impl DirectWriteRingPublication {
    pub fn payload_identity(self) -> PayloadPublicationIdentity {
        PayloadPublicationIdentity::DirectWriteRing {
            lane_id: self.lane_id,
            lane_generation: self.lane_generation,
            record_sequence: self.record_sequence,
        }
    }
}

pub fn initialize_lane(
    mapping: &FabricRegionMapping,
    layout: ServingRegionLayout,
    lane_id: u32,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
) -> Result<(), DirectMutationError> {
    if format_generation == 0 || session_generation == 0 || lane_generation == 0 {
        return Err(DirectMutationError::InvalidIdentity);
    }
    let lane = layout
        .direct_write_lane(lane_id)
        .map_err(|_| DirectMutationError::Malformed)?;
    let lane_length = usize::try_from(layout.direct_write_lane_stride)
        .map_err(|_| DirectMutationError::Capacity)?;
    mapping
        .zero(lane.producer_control_offset, lane_length)
        .map_err(|_| DirectMutationError::Malformed)?;
    let header = encode_header(
        lane_id,
        format_generation,
        session_generation,
        lane_generation,
        layout.layout_digest(),
    );
    mapping
        .write(lane.producer_control_offset, &header)
        .and_then(|_| mapping.write(lane.authority_control_offset + 256, &header))
        .map_err(|_| DirectMutationError::Malformed)?;
    Ok(())
}

#[derive(Debug)]
pub struct DirectWriteRingProducer {
    mapping: Arc<FabricRegionMapping>,
    lane: DirectWriteLaneLayout,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
    next_sequence: Mutex<u64>,
}

impl DirectWriteRingProducer {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        lane_id: u32,
        format_generation: u32,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<Self, DirectMutationError> {
        let lane = layout
            .direct_write_lane(lane_id)
            .map_err(|_| DirectMutationError::Malformed)?;
        validate_header(
            &mapping,
            lane.producer_control_offset,
            lane_id,
            format_generation,
            session_generation,
            lane_generation,
            layout.layout_digest(),
        )?;
        let visible = mapping
            .load_u64(
                lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(Self {
            mapping,
            lane,
            format_generation,
            session_generation,
            lane_generation,
            next_sequence: Mutex::new(visible),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        &self,
        pin: DirectOfdPinToken,
        cred_uid: u32,
        cred_gid: u32,
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        new_file_size: u64,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<DirectWriteRingPublication, DirectMutationError> {
        if pin.lane_id != self.lane.lane_id
            || pin.record.state != DirectOfdPinState::Live
            || pin.record.session_generation != self.session_generation
            || pin.record.lane_generation != self.lane_generation
            || pin.record.file.home_generation != self.format_generation
            || pin.record.owner != grant.lease.owner
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let reclaim = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + RECLAIM_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if *next != visible || visible < reclaim || visible - reclaim >= u64::from(self.lane.depth)
        {
            return Err(DirectMutationError::Capacity);
        }
        let sequence = visible;
        let capability = DirectWritePinCapability {
            slot_index: pin.slot_index,
            slot_generation: pin.record.slot_generation,
        }
        .encode()?;
        let txid = TxId {
            coordinator_authority: pin.record.file.home_authority,
            coordinator_generation: pin.record.file.home_generation,
            sequence: sequence
                .checked_add(1)
                .ok_or(DirectMutationError::InvalidIdentity)?,
        };
        let digest = direct_write_delta_digest(
            pin.record.file,
            pin.record.owner,
            pin.record.ofd_id,
            capability,
            grant.lease,
            file_range,
            dirty_span,
            new_file_size,
            zero_initialized,
            writer_persisted,
            txid,
            self.lane_generation,
        );
        let body = DirectWriteDeltaBody {
            file: pin.record.file,
            owner: pin.record.owner,
            ofd_id: pin.record.ofd_id,
            ofd_token: capability,
            arena_lease: grant.lease,
            file_range,
            dirty_span,
            new_file_size,
            zero_initialized,
            writer_persisted,
            marker: TxnRef {
                authority: pin.record.file.home_authority,
                format_generation: pin.record.file.home_generation,
                segment_generation: self.lane_generation,
                marker_offset: (sequence % u64::from(self.lane.depth)) * TXN_MARKER_BYTES,
                txid,
                digest,
            },
        };
        let record = DirectWriteRingRecord {
            sequence,
            session_generation: self.session_generation,
            lane_generation: self.lane_generation,
            cred_uid,
            cred_gid,
            body,
        };
        self.mapping
            .zero(
                self.lane
                    .proof_offset(sequence)
                    .map_err(|_| DirectMutationError::Malformed)?,
                DIRECT_WRITE_PROOF_BYTES,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(
                self.lane
                    .record_offset(sequence)
                    .map_err(|_| DirectMutationError::Malformed)?,
                &record.encode()?,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let published = sequence
            .checked_add(1)
            .ok_or(DirectMutationError::InvalidTransition)?;
        self.mapping
            .store_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                published,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = published;
        Ok(DirectWriteRingPublication {
            lane_id: self.lane.lane_id,
            lane_generation: self.lane_generation,
            record_sequence: sequence,
        })
    }

    pub fn publication_applied(
        &self,
        publication: DirectWriteRingPublication,
    ) -> Result<bool, DirectMutationError> {
        self.validate_publication(publication)?;
        let failed = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + FAILED_SEQUENCE_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if failed != 0 && failed - 1 <= publication.record_sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + APPLIED_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?
            > publication.record_sequence)
    }

    pub fn has_capacity(&self, required: u64) -> Result<bool, DirectMutationError> {
        if required == 0 || required > u64::from(self.lane.depth) {
            return Ok(false);
        }
        let failed = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + FAILED_SEQUENCE_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if failed != 0 {
            return Err(DirectMutationError::InvalidTransition);
        }
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let reclaim = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + RECLAIM_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(visible >= reclaim && visible - reclaim <= u64::from(self.lane.depth) - required)
    }

    pub const fn capacity(&self) -> u64 {
        self.lane.depth as u64
    }

    pub fn snapshot(&self) -> Result<DirectWriteRingSnapshot, DirectMutationError> {
        load_snapshot(&self.mapping, self.lane)
    }

    pub fn publish_proof(&self, proof: DirectWriteProofCell) -> Result<u64, DirectMutationError> {
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let reclaim = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + RECLAIM_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if proof.record_sequence < reclaim || proof.record_sequence >= visible {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .write(
                self.lane
                    .proof_offset(proof.record_sequence)
                    .map_err(|_| DirectMutationError::Malformed)?,
                &proof.encode_le()?,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let cursor_offset = self.lane.producer_control_offset + PROOF_CURSOR_OFFSET;
        let mut cursor = self
            .mapping
            .load_u64(cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        // Reclaimed records already have authority completion evidence. Their
        // proof cells may have been reused, so they cannot be scanned to catch
        // P up after a run of authority-completed writes. Start at the captured
        // reclaim cut; never skip an outstanding proof at or beyond that cut.
        cursor = cursor.max(reclaim);
        while cursor < visible {
            let bytes = self
                .mapping
                .read(
                    self.lane
                        .proof_offset(cursor)
                        .map_err(|_| DirectMutationError::Malformed)?,
                    DIRECT_WRITE_PROOF_BYTES,
                )
                .map_err(|_| DirectMutationError::Malformed)?;
            match DirectWriteProofCell::decode_le(&bytes) {
                Ok(cell) if cell.record_sequence == cursor => cursor += 1,
                _ => match DirectWriteDisposition::decode_le(&bytes, cursor) {
                    Ok(DirectWriteDisposition::ProofNotRequired) => cursor += 1,
                    _ => break,
                },
            }
        }
        self.mapping
            .store_u64(cursor_offset, cursor, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(cursor)
    }

    fn validate_publication(
        &self,
        publication: DirectWriteRingPublication,
    ) -> Result<(), DirectMutationError> {
        if publication.lane_id != self.lane.lane_id
            || publication.lane_generation != self.lane_generation
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        Ok(())
    }

    pub fn write_disposition_at(
        &self,
        publication: DirectWriteRingPublication,
    ) -> Result<Option<DirectWriteDisposition>, DirectMutationError> {
        self.validate_publication(publication)?;
        let authority_completed = || {
            self.mapping
                .load_u64(
                    self.lane.authority_control_offset + DURABLE_CURSOR_OFFSET,
                    Ordering::Acquire,
                )
                .map(|durable| durable > publication.record_sequence)
                .map_err(|_| DirectMutationError::Malformed)
        };
        // Authority completion permits slot reuse independently of when the
        // host worker dequeues its receipt. D is the completion certificate;
        // a recycled disposition cell no longer describes this publication.
        if authority_completed()? {
            return Ok(Some(DirectWriteDisposition::ProofNotRequired));
        }
        let applied = self
            .mapping
            .load_u64(
                self.lane.authority_control_offset + APPLIED_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied <= publication.record_sequence {
            return Ok(None);
        }
        let disposition = self
            .mapping
            .read(
                self.lane
                    .proof_offset(publication.record_sequence)
                    .map_err(|_| DirectMutationError::Malformed)?,
                DIRECT_WRITE_PROOF_BYTES,
            )
            .map_err(|_| DirectMutationError::Malformed)
            .and_then(|bytes| {
                DirectWriteDisposition::decode_le(&bytes, publication.record_sequence)
            });
        // D may have advanced and the producer reused this cell during the
        // read. Recheck the real completion cut before interpreting its bytes.
        if authority_completed()? {
            return Ok(Some(DirectWriteDisposition::ProofNotRequired));
        }
        disposition.map(Some)
    }
}

pub struct DirectWriteRingConsumer {
    mapping: Arc<FabricRegionMapping>,
    lane: DirectWriteLaneLayout,
    session_generation: u64,
    lane_generation: u64,
}

impl DirectWriteRingConsumer {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        lane_id: u32,
        format_generation: u32,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<Self, DirectMutationError> {
        let lane = layout
            .direct_write_lane(lane_id)
            .map_err(|_| DirectMutationError::Malformed)?;
        validate_header(
            &mapping,
            lane.authority_control_offset + 256,
            lane_id,
            format_generation,
            session_generation,
            lane_generation,
            layout.layout_digest(),
        )?;
        Ok(Self {
            mapping,
            lane,
            session_generation,
            lane_generation,
        })
    }

    pub fn visible_prefix(
        &self,
        limit: usize,
    ) -> Result<Vec<DirectWriteRingRecord>, DirectMutationError> {
        let mut applied = self.applied_cursor()?;
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if visible < applied || visible - applied > u64::from(self.lane.depth) {
            return Err(DirectMutationError::InvalidTransition);
        }
        let mut result = Vec::with_capacity(limit.min((visible - applied) as usize));
        while applied < visible && result.len() < limit {
            let bytes = self
                .mapping
                .read(
                    self.lane
                        .record_offset(applied)
                        .map_err(|_| DirectMutationError::Malformed)?,
                    DIRECT_WRITE_RING_RECORD_BYTES as usize,
                )
                .map_err(|_| DirectMutationError::Malformed)?;
            let record = DirectWriteRingRecord::decode(&bytes)?;
            if record.sequence != applied
                || record.session_generation != self.session_generation
                || record.lane_generation != self.lane_generation
            {
                return Err(DirectMutationError::InvalidIdentity);
            }
            result.push(record);
            applied += 1;
        }
        Ok(result)
    }

    pub fn failed_sequence(&self) -> Result<u64, DirectMutationError> {
        self.mapping
            .load_u64(
                self.lane.authority_control_offset + FAILED_SEQUENCE_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn record_at(&self, sequence: u64) -> Result<DirectWriteRingRecord, DirectMutationError> {
        let durable = self.durable_cursor()?;
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence < durable || sequence >= visible {
            return Err(DirectMutationError::InvalidTransition);
        }
        let bytes = self
            .mapping
            .read(
                self.lane
                    .record_offset(sequence)
                    .map_err(|_| DirectMutationError::Malformed)?,
                DIRECT_WRITE_RING_RECORD_BYTES as usize,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let record = DirectWriteRingRecord::decode(&bytes)?;
        if record.sequence != sequence
            || record.session_generation != self.session_generation
            || record.lane_generation != self.lane_generation
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        Ok(record)
    }

    pub fn mark_applied(
        &self,
        expected: u64,
        next: u64,
        disposition: DirectWriteDisposition,
    ) -> Result<(), DirectMutationError> {
        if next <= expected {
            return Err(DirectMutationError::InvalidTransition);
        }
        let current = self.applied_cursor()?;
        let visible = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + VISIBLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if current != expected || next > visible {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .write(
                self.lane
                    .proof_offset(expected)
                    .map_err(|_| DirectMutationError::Malformed)?,
                &disposition.encode_le(expected),
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                self.lane.authority_control_offset + APPLIED_CURSOR_OFFSET,
                next,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn advance_authority_durable(&self) -> Result<u64, DirectMutationError> {
        let applied = self.applied_cursor()?;
        let mut durable = self.durable_cursor()?;
        while durable < applied {
            let bytes = self
                .mapping
                .read(
                    self.lane
                        .proof_offset(durable)
                        .map_err(|_| DirectMutationError::Malformed)?,
                    DIRECT_WRITE_PROOF_BYTES,
                )
                .map_err(|_| DirectMutationError::Malformed)?;
            match DirectWriteDisposition::decode_le(&bytes, durable) {
                Ok(DirectWriteDisposition::ProofNotRequired) => {
                    self.mark_durable(durable, durable + 1)?;
                    durable += 1;
                }
                _ => break,
            }
        }
        Ok(durable)
    }

    pub fn proof_prefix(
        &self,
        limit: usize,
    ) -> Result<Vec<DirectWriteProofCell>, DirectMutationError> {
        let mut durable = self.durable_cursor()?;
        let applied = self.applied_cursor()?;
        let proofs = self
            .mapping
            .load_u64(
                self.lane.producer_control_offset + PROOF_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied < durable {
            return Err(DirectMutationError::InvalidTransition);
        }
        // Authority-completed records do not require a producer proof. D can
        // therefore lead P until the producer next publishes a required proof.
        // An empty proof prefix is not a contradictory completion state.
        let end = applied.min(proofs).max(durable);
        let mut result = Vec::with_capacity(limit.min((end - durable) as usize));
        while durable < end && result.len() < limit {
            let bytes = self
                .mapping
                .read(
                    self.lane
                        .proof_offset(durable)
                        .map_err(|_| DirectMutationError::Malformed)?,
                    DIRECT_WRITE_PROOF_BYTES,
                )
                .map_err(|_| DirectMutationError::Malformed)?;
            // P covers both real proofs and authority-completed dispositions.
            // Return the real-proof prefix before this boundary; the consumer
            // advances D across the disposition only after applying that prefix.
            if matches!(
                DirectWriteDisposition::decode_le(&bytes, durable),
                Ok(DirectWriteDisposition::ProofNotRequired)
            ) {
                break;
            }
            let proof = DirectWriteProofCell::decode_le(&bytes)?;
            if proof.record_sequence != durable {
                return Err(DirectMutationError::InvalidIdentity);
            }
            result.push(proof);
            durable += 1;
        }
        Ok(result)
    }

    pub fn mark_durable(&self, expected: u64, next: u64) -> Result<(), DirectMutationError> {
        if next <= expected || self.durable_cursor()? != expected || next > self.applied_cursor()? {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.authority_control_offset + DURABLE_CURSOR_OFFSET,
                next,
                Ordering::Release,
            )
            .and_then(|_| {
                self.mapping.store_u64(
                    self.lane.authority_control_offset + RECLAIM_CURSOR_OFFSET,
                    next,
                    Ordering::Release,
                )
            })
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn fail_at(&self, sequence: u64) -> Result<(), DirectMutationError> {
        self.mapping
            .store_u64(
                self.lane.authority_control_offset + FAILED_SEQUENCE_OFFSET,
                sequence
                    .checked_add(1)
                    .ok_or(DirectMutationError::InvalidTransition)?,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn applied_cursor(&self) -> Result<u64, DirectMutationError> {
        self.mapping
            .load_u64(
                self.lane.authority_control_offset + APPLIED_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn durable_cursor(&self) -> Result<u64, DirectMutationError> {
        self.mapping
            .load_u64(
                self.lane.authority_control_offset + DURABLE_CURSOR_OFFSET,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)
    }

    pub fn is_idle(&self) -> Result<bool, DirectMutationError> {
        Ok(load_snapshot(&self.mapping, self.lane)?.is_clean())
    }
}

fn load_snapshot(
    mapping: &FabricRegionMapping,
    lane: DirectWriteLaneLayout,
) -> Result<DirectWriteRingSnapshot, DirectMutationError> {
    let load = |offset| {
        mapping
            .load_u64(offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)
    };
    // Sample producer-owned cursors last. If V advances during the sample,
    // the snapshot can look conservatively non-clean but cannot manufacture
    // a clean state for an in-flight publication.
    let failed_sequence = load(lane.authority_control_offset + FAILED_SEQUENCE_OFFSET)?;
    let reclaim = load(lane.authority_control_offset + RECLAIM_CURSOR_OFFSET)?;
    let durable = load(lane.authority_control_offset + DURABLE_CURSOR_OFFSET)?;
    let applied = load(lane.authority_control_offset + APPLIED_CURSOR_OFFSET)?;
    let proof = load(lane.producer_control_offset + PROOF_CURSOR_OFFSET)?;
    let visible = load(lane.producer_control_offset + VISIBLE_CURSOR_OFFSET)?;
    Ok(DirectWriteRingSnapshot {
        visible,
        proof,
        applied,
        durable,
        reclaim,
        failed_sequence,
    })
}

fn encode_header(
    lane_id: u32,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
    layout_digest: u64,
) -> [u8; HEADER_BYTES] {
    let mut bytes = [0u8; HEADER_BYTES];
    put_u64(&mut bytes, 0, HEADER_MAGIC);
    put_u32(&mut bytes, 8, HEADER_VERSION);
    put_u32(&mut bytes, 12, lane_id);
    put_u32(&mut bytes, 16, format_generation);
    put_u64(&mut bytes, 24, session_generation);
    put_u64(&mut bytes, 32, lane_generation);
    put_u64(&mut bytes, 40, layout_digest);
    let checksum = fabric_checksum(&bytes[..56]);
    put_u64(&mut bytes, 56, checksum);
    bytes
}

#[allow(clippy::too_many_arguments)]
fn validate_header(
    mapping: &FabricRegionMapping,
    offset: u64,
    lane_id: u32,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
    layout_digest: u64,
) -> Result<(), DirectMutationError> {
    let bytes = mapping
        .read(offset, HEADER_BYTES)
        .map_err(|_| DirectMutationError::Malformed)?;
    if bytes
        != encode_header(
            lane_id,
            format_generation,
            session_generation,
            lane_generation,
            layout_digest,
        )
    {
        return Err(DirectMutationError::InvalidIdentity);
    }
    Ok(())
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use super::*;
    use crate::fabric::FabricRegionId;
    use crate::fabric_mapping::FabricMapAccess;
    use crate::lifecycle::{LifecycleLease, LifecyclePhysicalRef};
    use crate::serving_transport::bootstrap::ServingLaneRole;
    use crate::serving_transport::direct_ofd::DirectOfdPinRecord;
    use crate::serving_transport::internal::FileId;
    use crate::serving_transport::lane::ServingRegionOwner;
    use crate::serving_transport::layout::{DEFAULT_LANE_DEPTH, DIRECT_WRITE_RING_DEPTH};

    fn pin(slot_generation: u64) -> DirectOfdPinToken {
        DirectOfdPinToken {
            lane_id: 0,
            slot_index: 3,
            record: DirectOfdPinRecord {
                record_sequence: 2,
                slot_generation,
                state: DirectOfdPinState::Live,
                session_generation: 11,
                lane_generation: 13,
                owner: 17,
                ofd_id: 19,
                file: FileId {
                    home_authority: 0,
                    home_generation: 3,
                    local_ino: 23,
                },
                metadata_segment_generation: 5,
                layout_generation: 7,
                server_epoch: 9,
                layout_epoch: 11,
                captured_grace_sequence: 2,
                direct_create_lane_id_plus_one: 0,
            },
        }
    }

    fn grant(sequence: u64) -> LifecycleDirectGrant {
        LifecycleDirectGrant {
            lease: LifecycleLease {
                op_id: sequence + 1,
                owner: 17,
                file_id: u64::MAX,
                range: LogicalRange {
                    start: 0,
                    length: 4096,
                },
                extent_id: sequence + 31,
                extent_generation: 1,
                lease_epoch: 1,
                prepared_layout_epoch: 1,
            },
            region_id: FabricRegionId::from_u128(29),
            mapping_offset: 4096,
            mapping_length: 4096,
            data_length: 4096,
            data_offset: 0,
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: sequence + 41,
                block_index: 0,
            },
        }
    }

    #[test]
    fn reusable_ring_requires_a_and_d_before_slot_reuse() {
        let path = std::env::temp_dir().join(format!(
            "legofs-direct-write-ring-{}-{}",
            std::process::id(),
            rand::random::<u64>()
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
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        ServingRegionOwner::initialize(Arc::clone(&mapping), layout, 3, layout.layout_digest())
            .unwrap()
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 11, 13)
            .unwrap();
        let producer =
            DirectWriteRingProducer::open(Arc::clone(&mapping), layout, 0, 3, 11, 13).unwrap();
        let consumer =
            DirectWriteRingConsumer::open(Arc::clone(&mapping), layout, 0, 3, 11, 13).unwrap();

        for sequence in 0..u64::from(DIRECT_WRITE_RING_DEPTH) * 2 + 3 {
            let publication = producer
                .publish(
                    pin(5),
                    0,
                    0,
                    grant(sequence),
                    LogicalRange {
                        start: 0,
                        length: 4096,
                    },
                    LifecycleDirtySpan {
                        offset: 0,
                        length: 4096,
                    },
                    4096,
                    false,
                    false,
                )
                .unwrap();
            assert_eq!(publication.record_sequence, sequence);
            assert!(!producer.publication_applied(publication).unwrap());
            let records = consumer.visible_prefix(1).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].sequence, sequence);
            assert_eq!(
                DirectWritePinCapability::decode(records[0].body.ofd_token).unwrap(),
                DirectWritePinCapability {
                    slot_index: 3,
                    slot_generation: 5,
                }
            );
            let disposition = if sequence <= u64::from(DIRECT_WRITE_RING_DEPTH) || sequence % 3 == 0
            {
                DirectWriteDisposition::ProofNotRequired
            } else {
                DirectWriteDisposition::WriterProofRequired
            };
            consumer
                .mark_applied(sequence, sequence + 1, disposition)
                .unwrap();
            assert!(producer.publication_applied(publication).unwrap());
            assert_eq!(
                producer.write_disposition_at(publication).unwrap(),
                Some(disposition)
            );
            if sequence == 0 {
                let offset = producer.lane.proof_offset(sequence).unwrap();
                mapping
                    .write(offset, &disposition.encode_le(sequence + 1))
                    .unwrap();
                // A alone cannot excuse an invalid identity in the cell.
                assert!(producer.write_disposition_at(publication).is_err());
                mapping
                    .write(offset, &disposition.encode_le(sequence))
                    .unwrap();
            }
            match disposition {
                DirectWriteDisposition::ProofNotRequired => {
                    assert_eq!(consumer.advance_authority_durable().unwrap(), sequence + 1);
                    assert!(consumer.proof_prefix(1).unwrap().is_empty());
                }
                DirectWriteDisposition::WriterProofRequired => {
                    assert_eq!(consumer.durable_cursor().unwrap(), sequence);
                    assert!(consumer.proof_prefix(1).unwrap().is_empty());
                    producer
                        .publish_proof(DirectWriteProofCell {
                            record_sequence: sequence,
                            provider_generation: 7,
                            completion_sequence: sequence + 1,
                            evidence_digest: [0x5a; 32],
                        })
                        .unwrap();
                    assert_eq!(consumer.proof_prefix(1).unwrap().len(), 1);
                    consumer.mark_durable(sequence, sequence + 1).unwrap();
                }
            }
            if sequence == u64::from(DIRECT_WRITE_RING_DEPTH) {
                // A delayed host worker can still own the receipt for sequence
                // zero after authority-completed writes have reused its cell.
                // Real D already covers it; the recycled cell is not evidence
                // that the original publication failed or still needs a proof.
                assert_eq!(
                    producer
                        .write_disposition_at(DirectWriteRingPublication {
                            lane_id: publication.lane_id,
                            lane_generation: publication.lane_generation,
                            record_sequence: 0,
                        })
                        .unwrap(),
                    Some(DirectWriteDisposition::ProofNotRequired),
                );
                assert!(producer
                    .write_disposition_at(DirectWriteRingPublication {
                        lane_id: publication.lane_id,
                        lane_generation: publication.lane_generation + 1,
                        record_sequence: 0,
                    })
                    .is_err());
            }
        }
        assert_eq!(
            consumer.durable_cursor().unwrap(),
            u64::from(DIRECT_WRITE_RING_DEPTH) * 2 + 3
        );
        // A producer proof prefix may include an authority-completed record
        // behind a writer-required record. Consume that boundary in order.
        let base = consumer.durable_cursor().unwrap();
        for index in 0..3 {
            let sequence = base + index;
            producer
                .publish(
                    pin(5),
                    0,
                    0,
                    grant(sequence),
                    LogicalRange {
                        start: 0,
                        length: 4096,
                    },
                    LifecycleDirtySpan {
                        offset: 0,
                        length: 4096,
                    },
                    4096,
                    false,
                    false,
                )
                .unwrap();
            consumer
                .mark_applied(
                    sequence,
                    sequence + 1,
                    if index == 1 {
                        DirectWriteDisposition::ProofNotRequired
                    } else {
                        DirectWriteDisposition::WriterProofRequired
                    },
                )
                .unwrap();
        }
        producer
            .publish_proof(DirectWriteProofCell {
                record_sequence: base,
                provider_generation: 7,
                completion_sequence: base + 1,
                evidence_digest: [3; 32],
            })
            .unwrap();
        let prefix = consumer.proof_prefix(32).unwrap();
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix[0].record_sequence, base);
        consumer.mark_durable(base, base + 1).unwrap();
        assert_eq!(consumer.advance_authority_durable().unwrap(), base + 2);
        assert!(consumer.proof_prefix(32).unwrap().is_empty());
        producer
            .publish_proof(DirectWriteProofCell {
                record_sequence: base + 2,
                provider_generation: 7,
                completion_sequence: base + 3,
                evidence_digest: [3; 32],
            })
            .unwrap();
        assert_eq!(
            consumer.proof_prefix(32).unwrap()[0].record_sequence,
            base + 2
        );
        consumer.mark_durable(base + 2, base + 3).unwrap();
        drop(consumer);
        drop(producer);
        drop(mapping);
        std::fs::remove_file(path).unwrap();
    }
}
