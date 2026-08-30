use std::io;

use serde::{Deserialize, Serialize};

use crate::fabric::fabric_checksum;
use crate::fs_ops::FS_OP_CODEC_VERSION;
use crate::serving_transport::abi::{SERVING_CQE_BYTES, SERVING_SQE_BYTES};

pub const DEFAULT_LANE_DEPTH: u32 = 64;
pub const REQUEST_CELL_BYTES: usize = 8 * 1024;
pub const RESPONSE_CELL_BYTES: usize = 64 * 1024;
pub const TXN_MARKER_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
pub const TXN_DURABLE_JOURNAL_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_AUTHORITY_LANES: u32 = 4;
const AUTHORITY_INTERNAL_LANES: u32 = MAX_AUTHORITY_LANES * MAX_AUTHORITY_LANES;
const RECOVERY_CONTROL_LANES: u32 = MAX_AUTHORITY_LANES;
const ROLE_SEPARATED_CONTROL_LANES: u32 = AUTHORITY_INTERNAL_LANES + RECOVERY_CONTROL_LANES;
const CATALOG_FIXED_BYTES: u64 = 4096;
const LANE_DESCRIPTOR_BYTES: u64 = 64;
const WRITER_HEADER_BYTES: u64 = 4096;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneLayout {
    pub lane_id: u32,
    pub descriptor_offset: u64,
    pub client_writer_offset: u64,
    pub client_writer_length: u64,
    pub sq_producer_offset: u64,
    pub cq_consumer_offset: u64,
    pub client_ready_offset: u64,
    pub sq_entries_offset: u64,
    pub request_cells_offset: u64,
    pub authority_writer_offset: u64,
    pub authority_writer_length: u64,
    pub sq_consumer_offset: u64,
    pub cq_producer_offset: u64,
    pub server_ready_offset: u64,
    pub authority_sqe_consumed_evidence_offset: u64,
    pub authority_cqe_published_evidence_offset: u64,
    pub authority_queue_wait_ns_offset: u64,
    pub dispatcher_backend_ns_offset: u64,
    pub cqe_publish_ns_offset: u64,
    pub cq_entries_offset: u64,
    pub response_cells_offset: u64,
    pub depth: u32,
}

impl LaneLayout {
    pub fn sqe_offset(self, absolute_sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.sq_entries_offset,
            absolute_sequence,
            self.depth,
            SERVING_SQE_BYTES as u64,
        )
    }

    pub fn cqe_offset(self, absolute_sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.cq_entries_offset,
            absolute_sequence,
            self.depth,
            SERVING_CQE_BYTES as u64,
        )
    }

    pub fn request_cell_offset(self, absolute_sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.request_cells_offset,
            absolute_sequence,
            self.depth,
            REQUEST_CELL_BYTES as u64,
        )
    }

    pub fn response_cell_offset(self, absolute_sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.response_cells_offset,
            absolute_sequence,
            self.depth,
            RESPONSE_CELL_BYTES as u64,
        )
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct ServingRegionLayout {
    pub region_offset: u64,
    pub region_length: u64,
    pub gate_offset: u64,
    pub gate_length: u64,
    pub clean_restart_offset: u64,
    pub clean_restart_length: u64,
    pub catalog_offset: u64,
    pub catalog_length: u64,
    pub max_clients: u32,
    pub depth: u32,
    pub protection_granularity: u64,
    pub lane_stride: u64,
    pub request_cell_bytes: usize,
    pub response_cell_bytes: usize,
    pub marker_segment_offset: u64,
    pub marker_segment_length: u64,
    pub txn_journal_offset: u64,
    pub txn_journal_length: u64,
    pub data_pool_offset: u64,
    pub data_pool_length: u64,
}

impl ServingRegionLayout {
    pub fn new(
        authority_partition_offset: u64,
        authority_partition_length: u64,
        max_clients: u32,
        depth: u32,
        protection_granularity: u64,
    ) -> io::Result<Self> {
        if max_clients == 0
            || depth < 2
            || !depth.is_power_of_two()
            || protection_granularity < 4096
            || !protection_granularity.is_power_of_two()
            || !authority_partition_offset.is_multiple_of(protection_granularity)
            || !authority_partition_length.is_multiple_of(protection_granularity)
        {
            return Err(invalid("invalid serving region geometry"));
        }
        let gate_offset = authority_partition_offset;
        let gate_length = protection_granularity;
        let clean_restart_offset = gate_offset
            .checked_add(gate_length)
            .ok_or_else(|| invalid("serving Gate range overflow"))?;
        // Two independently persisted generations each for the clean-stop
        // certificate and its successor authorization. Each slot owns one
        // complete protection unit, so a torn update cannot destroy the last
        // accepted generation of the other slot.
        let clean_restart_length = protection_granularity
            .checked_mul(4)
            .ok_or_else(|| invalid("clean restart range overflow"))?;
        let catalog_offset = clean_restart_offset
            .checked_add(clean_restart_length)
            .ok_or_else(|| invalid("clean restart range overflow"))?;
        let control_length = gate_length
            .checked_add(clean_restart_length)
            .ok_or_else(|| invalid("serving control ranges overflow"))?;

        let catalog_raw = CATALOG_FIXED_BYTES
            .checked_add(u64::from(max_clients) * LANE_DESCRIPTOR_BYTES)
            .ok_or_else(|| invalid("serving catalog overflow"))?;
        let catalog_length = align_up(catalog_raw, protection_granularity)?;

        let sq_bytes = u64::from(depth)
            .checked_mul(SERVING_SQE_BYTES as u64)
            .ok_or_else(|| invalid("serving SQ overflow"))?;
        let request_bytes = u64::from(depth)
            .checked_mul(REQUEST_CELL_BYTES as u64)
            .ok_or_else(|| invalid("serving request cells overflow"))?;
        let client_raw = WRITER_HEADER_BYTES
            .checked_add(sq_bytes)
            .and_then(|value| value.checked_add(request_bytes))
            .ok_or_else(|| invalid("serving client range overflow"))?;
        let client_length = align_up(client_raw, protection_granularity)?;

        let cq_bytes = u64::from(depth)
            .checked_mul(SERVING_CQE_BYTES as u64)
            .ok_or_else(|| invalid("serving CQ overflow"))?;
        let response_bytes = u64::from(depth)
            .checked_mul(RESPONSE_CELL_BYTES as u64)
            .ok_or_else(|| invalid("serving response cells overflow"))?;
        let authority_raw = WRITER_HEADER_BYTES
            .checked_add(cq_bytes)
            .and_then(|value| value.checked_add(response_bytes))
            .ok_or_else(|| invalid("serving authority range overflow"))?;
        let authority_length = align_up(authority_raw, protection_granularity)?;
        let lane_stride = client_length
            .checked_add(authority_length)
            .ok_or_else(|| invalid("serving lane stride overflow"))?;
        let transport_length = control_length
            .checked_add(catalog_length)
            .ok_or_else(|| invalid("serving catalog range overflow"))?
            .checked_add(
                lane_stride
                    .checked_mul(u64::from(max_clients))
                    .ok_or_else(|| invalid("serving lanes overflow"))?,
            )
            .ok_or_else(|| invalid("serving region overflow"))?;
        let marker_segment_length = align_up(TXN_MARKER_SEGMENT_BYTES, protection_granularity)?;
        let txn_journal_length = align_up(TXN_DURABLE_JOURNAL_BYTES, protection_granularity)?;
        let region_length = transport_length
            .checked_add(marker_segment_length)
            .and_then(|value| value.checked_add(txn_journal_length))
            .ok_or_else(|| invalid("serving durable-prefix overflow"))?;
        if region_length >= authority_partition_length {
            return Err(invalid("serving prefix leaves no lifecycle data pool"));
        }
        let marker_segment_offset = authority_partition_offset
            .checked_add(transport_length)
            .ok_or_else(|| invalid("serving marker segment offset overflow"))?;
        let txn_journal_offset = marker_segment_offset
            .checked_add(marker_segment_length)
            .ok_or_else(|| invalid("serving journal offset overflow"))?;
        let data_pool_offset = authority_partition_offset
            .checked_add(region_length)
            .ok_or_else(|| invalid("serving data pool offset overflow"))?;
        let data_pool_length = authority_partition_length - region_length;
        Ok(Self {
            region_offset: authority_partition_offset,
            region_length,
            gate_offset,
            gate_length,
            clean_restart_offset,
            clean_restart_length,
            catalog_offset,
            catalog_length,
            max_clients,
            depth,
            protection_granularity,
            lane_stride,
            request_cell_bytes: REQUEST_CELL_BYTES,
            response_cell_bytes: RESPONSE_CELL_BYTES,
            marker_segment_offset,
            marker_segment_length,
            txn_journal_offset,
            txn_journal_length,
            data_pool_offset,
            data_pool_length,
        })
    }

    pub fn lane(self, lane_id: u32) -> io::Result<LaneLayout> {
        if lane_id >= self.max_clients {
            return Err(invalid("serving lane id is out of range"));
        }
        let descriptor_offset = self
            .catalog_offset
            .checked_add(CATALOG_FIXED_BYTES)
            .and_then(|value| value.checked_add(u64::from(lane_id) * LANE_DESCRIPTOR_BYTES))
            .ok_or_else(|| invalid("serving lane descriptor overflow"))?;
        let client_writer_offset = self
            .catalog_offset
            .checked_add(self.catalog_length)
            .and_then(|value| value.checked_add(u64::from(lane_id) * self.lane_stride))
            .ok_or_else(|| invalid("serving lane offset overflow"))?;
        let sq_entries_offset = client_writer_offset + WRITER_HEADER_BYTES;
        let request_cells_offset = sq_entries_offset
            .checked_add(u64::from(self.depth) * SERVING_SQE_BYTES as u64)
            .ok_or_else(|| invalid("serving request offset overflow"))?;
        let authority_writer_offset = client_writer_offset
            .checked_add(self.client_writer_length())
            .ok_or_else(|| invalid("serving authority offset overflow"))?;
        let cq_entries_offset = authority_writer_offset + WRITER_HEADER_BYTES;
        let response_cells_offset = cq_entries_offset
            .checked_add(u64::from(self.depth) * SERVING_CQE_BYTES as u64)
            .ok_or_else(|| invalid("serving response offset overflow"))?;
        Ok(LaneLayout {
            lane_id,
            descriptor_offset,
            client_writer_offset,
            client_writer_length: self.client_writer_length(),
            sq_producer_offset: client_writer_offset,
            cq_consumer_offset: client_writer_offset + 64,
            client_ready_offset: client_writer_offset + 128,
            sq_entries_offset,
            request_cells_offset,
            authority_writer_offset,
            authority_writer_length: self.authority_writer_length(),
            sq_consumer_offset: authority_writer_offset,
            cq_producer_offset: authority_writer_offset + 64,
            server_ready_offset: authority_writer_offset + 128,
            authority_sqe_consumed_evidence_offset: authority_writer_offset + 256,
            authority_cqe_published_evidence_offset: authority_writer_offset + 320,
            authority_queue_wait_ns_offset: authority_writer_offset + 384,
            dispatcher_backend_ns_offset: authority_writer_offset + 448,
            cqe_publish_ns_offset: authority_writer_offset + 512,
            cq_entries_offset,
            response_cells_offset,
            depth: self.depth,
        })
    }

    /// Number of lanes that may be assigned by the client bootstrap registrar.
    /// Small unit-test layouts retain all lanes for clients; production layouts
    /// reserve a fixed upper suffix for authority and recovery writers.
    pub fn client_lane_count(self) -> u32 {
        Self::client_lane_count_for(self.max_clients)
    }

    pub fn client_lane_count_for(max_lanes: u32) -> u32 {
        max_lanes
            .checked_sub(ROLE_SEPARATED_CONTROL_LANES)
            .filter(|count| *count != 0)
            .unwrap_or(max_lanes)
    }

    pub fn authority_internal_lane_id(
        self,
        source_authority: u32,
        destination_authority: u32,
    ) -> io::Result<u32> {
        if self.max_clients <= ROLE_SEPARATED_CONTROL_LANES
            || source_authority >= MAX_AUTHORITY_LANES
            || destination_authority >= MAX_AUTHORITY_LANES
            || source_authority == destination_authority
        {
            return Err(invalid("authority lane identity is out of range"));
        }
        self.client_lane_count()
            .checked_add(source_authority * MAX_AUTHORITY_LANES + destination_authority)
            .filter(|lane| *lane < self.recovery_control_lane_base())
            .ok_or_else(|| invalid("authority lane identity overflow"))
    }

    pub fn recovery_control_lane_id(self, authority: u32) -> io::Result<u32> {
        if self.max_clients <= ROLE_SEPARATED_CONTROL_LANES || authority >= MAX_AUTHORITY_LANES {
            return Err(invalid("recovery lane identity is out of range"));
        }
        self.recovery_control_lane_base()
            .checked_add(authority)
            .filter(|lane| *lane < self.max_clients)
            .ok_or_else(|| invalid("recovery lane identity overflow"))
    }

    pub fn lane_accepts_role(
        self,
        lane_id: u32,
        role: crate::serving_transport::bootstrap::ServingLaneRole,
    ) -> bool {
        if lane_id >= self.max_clients {
            return false;
        }
        if self.max_clients <= ROLE_SEPARATED_CONTROL_LANES {
            return role == crate::serving_transport::bootstrap::ServingLaneRole::CLIENT_FS;
        }
        if lane_id < self.client_lane_count() {
            role == crate::serving_transport::bootstrap::ServingLaneRole::CLIENT_FS
        } else if lane_id < self.recovery_control_lane_base() {
            role == crate::serving_transport::bootstrap::ServingLaneRole::AUTHORITY_INTERNAL
        } else {
            role == crate::serving_transport::bootstrap::ServingLaneRole::RECOVERY_CONTROL
        }
    }

    fn recovery_control_lane_base(self) -> u32 {
        self.client_lane_count() + AUTHORITY_INTERNAL_LANES
    }

    pub fn layout_digest(self) -> u64 {
        let mut encoded = Vec::with_capacity(128);
        encoded.extend_from_slice(b"legofs-serving-transport-v6-cxl-clean-restart");
        encoded.extend_from_slice(b"bincode-1.3.3-fixint-le-reject-trailing");
        encoded.extend_from_slice(&FS_OP_CODEC_VERSION.to_le_bytes());
        for value in [
            self.region_offset,
            self.region_length,
            self.gate_offset,
            self.gate_length,
            self.clean_restart_offset,
            self.clean_restart_length,
            self.catalog_offset,
            self.catalog_length,
            u64::from(self.max_clients),
            u64::from(self.depth),
            self.protection_granularity,
            self.lane_stride,
            self.request_cell_bytes as u64,
            self.response_cell_bytes as u64,
            self.marker_segment_offset,
            self.marker_segment_length,
            self.txn_journal_offset,
            self.txn_journal_length,
            self.data_pool_offset,
            self.data_pool_length,
        ] {
            encoded.extend_from_slice(&value.to_le_bytes());
        }
        fabric_checksum(&encoded)
    }

    fn client_writer_length(self) -> u64 {
        let raw = WRITER_HEADER_BYTES
            + u64::from(self.depth) * SERVING_SQE_BYTES as u64
            + u64::from(self.depth) * REQUEST_CELL_BYTES as u64;
        align_up(raw, self.protection_granularity).unwrap()
    }

    fn authority_writer_length(self) -> u64 {
        self.lane_stride - self.client_writer_length()
    }
}

fn slot_offset(base: u64, sequence: u64, depth: u32, stride: u64) -> io::Result<u64> {
    let slot = sequence & (u64::from(depth) - 1);
    base.checked_add(
        slot.checked_mul(stride)
            .ok_or_else(|| invalid("slot overflow"))?,
    )
    .ok_or_else(|| invalid("slot overflow"))
}

fn align_up(value: u64, alignment: u64) -> io::Result<u64> {
    value
        .checked_add(alignment - 1)
        .map(|value| value & !(alignment - 1))
        .ok_or_else(|| invalid("alignment overflow"))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
