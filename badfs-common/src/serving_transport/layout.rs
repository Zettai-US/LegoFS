use std::convert::TryFrom;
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
// The native 64-GiB profile can publish several hundred thousand immutable
// file-layout records during one IO500 run.  A 256-MiB segment leaves only
// about 58 MiB for layouts after mutation arenas, dentries, and inodes, which
// turns a capacity event into authoritative-open serialization.  Keep the
// proportional 1/16 sizing for smaller regions while allowing large regions
// to retain the complete metadata working set.
pub const DIRECT_METADATA_SEGMENT_MAX_BYTES: u64 = 1024 * 1024 * 1024;
pub const DIRECT_METADATA_SEGMENT_MIN_BYTES: u64 = 16 * 1024 * 1024;
// One 64-file mutation lease needs at least a create and a final
// FileVersion/release record per file before retirement can advance. Keep the
// minimum independent of a provider's larger protection granule.
pub const DIRECT_MUTATION_LANE_MIN_BYTES: u64 = 256 * 1024;
pub const DIRECT_MUTATION_ARENAS_PER_CLIENT: u32 = 8;
pub const DIRECT_WRITE_RING_DEPTH: u32 = 64;
pub const DIRECT_WRITE_RING_RECORD_BYTES: u64 = 512;
pub const DIRECT_WRITE_RING_PROOF_BYTES: u64 = 128;
pub const DIRECT_WRITE_RING_ALIGNMENT: u64 = 4096;
const DIRECT_MUTATION_RUNTIME_BASE_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_AUTHORITY_LANES: u32 = 4;
const AUTHORITY_INTERNAL_LANES: u32 = MAX_AUTHORITY_LANES * MAX_AUTHORITY_LANES;
const RECOVERY_CONTROL_LANES: u32 = MAX_AUTHORITY_LANES;
const ROLE_SEPARATED_CONTROL_LANES: u32 = AUTHORITY_INTERNAL_LANES + RECOVERY_CONTROL_LANES;
const CATALOG_FIXED_BYTES: u64 = 4096;
const LANE_DESCRIPTOR_BYTES: u64 = 64;
const WRITER_HEADER_BYTES: u64 = 4096;
const LANE_CACHE_COLOR_BYTES: u64 = 64;
// The authority header uses words through byte 519.  Fifty-six cache-line
// colors therefore fit in the reserved 4-KiB header page, and the production
// 44-lane CLIENT_FS namespace receives a unique color per lane.  Coloring the
// rings and cells along with the hot words prevents a protection-granularity
// lane stride from mapping every corresponding field to one cache set.
const LANE_CACHE_COLOR_SLOTS: u32 = 56;
const MAX_LANE_CACHE_COLOR_OFFSET: u64 =
    (LANE_CACHE_COLOR_SLOTS as u64 - 1) * LANE_CACHE_COLOR_BYTES;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct LaneLayout {
    pub lane_id: u32,
    pub descriptor_offset: u64,
    pub client_writer_offset: u64,
    pub client_writer_length: u64,
    pub sq_producer_offset: u64,
    pub cq_consumer_offset: u64,
    pub client_ready_offset: u64,
    pub direct_reader_active_offset: u64,
    pub direct_mutation_handoff_offset: u64,
    pub direct_reader_grace_offset: u64,
    pub direct_ofd_pin_header_offset: u64,
    pub direct_ofd_pin_records_offset: u64,
    pub persist_request_generation_offset: u64,
    pub persist_release_generation_offset: u64,
    pub sq_entries_offset: u64,
    pub request_cells_offset: u64,
    pub authority_writer_offset: u64,
    pub authority_writer_length: u64,
    pub sq_consumer_offset: u64,
    pub cq_producer_offset: u64,
    pub server_ready_offset: u64,
    pub persist_grant_generation_offset: u64,
    pub authority_sqe_consumed_evidence_offset: u64,
    pub authority_cqe_published_evidence_offset: u64,
    pub authority_queue_wait_ns_offset: u64,
    pub successful_request_poll_ns_offset: u64,
    pub dispatcher_backend_ns_offset: u64,
    pub completion_publication_wait_ns_offset: u64,
    pub cqe_publish_ns_offset: u64,
    pub cq_entries_offset: u64,
    pub response_cells_offset: u64,
    pub depth: u32,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectWriteLaneLayout {
    pub lane_id: u32,
    pub producer_control_offset: u64,
    pub records_offset: u64,
    pub proofs_offset: u64,
    pub authority_control_offset: u64,
    pub depth: u32,
}

impl DirectWriteLaneLayout {
    pub fn record_offset(self, sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.records_offset,
            sequence,
            self.depth,
            DIRECT_WRITE_RING_RECORD_BYTES,
        )
    }

    pub fn proof_offset(self, sequence: u64) -> io::Result<u64> {
        slot_offset(
            self.proofs_offset,
            sequence,
            self.depth,
            DIRECT_WRITE_RING_PROOF_BYTES,
        )
    }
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
    pub metadata_segment_offset: u64,
    pub metadata_segment_length: u64,
    pub metadata_anchor_offset: u64,
    pub metadata_anchor_length: u64,
    pub direct_directory_catalog_offset: u64,
    pub direct_directory_catalog_length: u64,
    pub direct_mutation_arena_offset: u64,
    pub direct_mutation_arena_length: u64,
    pub direct_durable_cursor_offset: u64,
    pub direct_durable_cursor_length: u64,
    pub direct_write_ring_offset: u64,
    pub direct_write_ring_length: u64,
    pub direct_write_lane_stride: u64,
    pub metadata_dentry_offset: u64,
    pub metadata_dentry_length: u64,
    pub metadata_inode_offset: u64,
    pub metadata_inode_length: u64,
    pub metadata_layout_offset: u64,
    pub metadata_layout_length: u64,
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
            .checked_add(MAX_LANE_CACHE_COLOR_OFFSET)
            .and_then(|value| value.checked_add(sq_bytes))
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
            .checked_add(MAX_LANE_CACHE_COLOR_OFFSET)
            .and_then(|value| value.checked_add(cq_bytes))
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
        let prefix_without_metadata = transport_length
            .checked_add(marker_segment_length)
            .and_then(|value| value.checked_add(txn_journal_length))
            .ok_or_else(|| invalid("serving durable-prefix overflow"))?;
        if prefix_without_metadata >= authority_partition_length {
            return Err(invalid("serving prefix leaves no lifecycle data pool"));
        }
        let marker_segment_offset = authority_partition_offset
            .checked_add(transport_length)
            .ok_or_else(|| invalid("serving marker segment offset overflow"))?;
        let txn_journal_offset = marker_segment_offset
            .checked_add(marker_segment_length)
            .ok_or_else(|| invalid("serving journal offset overflow"))?;
        let metadata_segment_offset = txn_journal_offset
            .checked_add(txn_journal_length)
            .ok_or_else(|| invalid("direct metadata offset overflow"))?;
        let desired_metadata_length = (authority_partition_length / 16).clamp(
            DIRECT_METADATA_SEGMENT_MIN_BYTES,
            DIRECT_METADATA_SEGMENT_MAX_BYTES,
        );
        let metadata_segment_length = align_down(desired_metadata_length, protection_granularity)?;
        if metadata_segment_length < protection_granularity.saturating_mul(4)
            || prefix_without_metadata
                .checked_add(metadata_segment_length)
                .filter(|length| *length < authority_partition_length)
                .is_none()
        {
            return Err(invalid(
                "direct metadata segment leaves no lifecycle data pool",
            ));
        }
        let metadata_anchor_offset = metadata_segment_offset;
        let metadata_anchor_length = protection_granularity;
        let metadata_payload_length = metadata_segment_length - metadata_anchor_length;
        // Direct-mutation publication is page-owner separated: the authority
        // owns the directory catalog and D/R cursors. Mutation arenas are a
        // bounded PGAS resource pool independent of transport lanes; one
        // process may hold live files in several directories concurrently.
        // Use up to eight arenas per client lane while reserving at least half
        // of the metadata payload for ordinary dentry/inode/layout records.
        let direct_directory_catalog_offset = metadata_anchor_offset
            .checked_add(metadata_anchor_length)
            .ok_or_else(|| invalid("direct directory catalog offset overflow"))?;
        let direct_directory_catalog_length =
            align_up(DIRECT_MUTATION_LANE_MIN_BYTES, protection_granularity)?;
        let direct_mutation_lane_stride =
            align_up(DIRECT_MUTATION_LANE_MIN_BYTES, protection_granularity)?;
        let client_lane_count = Self::client_lane_count_for(max_clients);
        let target_mutation_lanes = client_lane_count
            .checked_mul(DIRECT_MUTATION_ARENAS_PER_CLIENT)
            .ok_or_else(|| invalid("direct mutation lane target overflow"))?;
        // More ordinary metadata capacity must not silently multiply the
        // fixed pool of mutation arenas.  The original 256-MiB segment
        // already budgeted 128 MiB for those arenas; retain that bound and
        // give additional capacity to immutable dentry/inode/layout state.
        let direct_runtime_budget = (metadata_payload_length / 2)
            .min(DIRECT_MUTATION_RUNTIME_BASE_BYTES.saturating_sub(protection_granularity) / 2);
        let direct_write_records_length = align_up(
            u64::from(DIRECT_WRITE_RING_DEPTH)
                .checked_mul(DIRECT_WRITE_RING_RECORD_BYTES)
                .ok_or_else(|| invalid("direct write record range overflow"))?,
            DIRECT_WRITE_RING_ALIGNMENT,
        )?;
        let direct_write_proofs_length = align_up(
            u64::from(DIRECT_WRITE_RING_DEPTH)
                .checked_mul(DIRECT_WRITE_RING_PROOF_BYTES)
                .ok_or_else(|| invalid("direct write proof range overflow"))?,
            DIRECT_WRITE_RING_ALIGNMENT,
        )?;
        let direct_write_lane_stride = DIRECT_WRITE_RING_ALIGNMENT
            .checked_add(direct_write_records_length)
            .and_then(|value| value.checked_add(direct_write_proofs_length))
            .and_then(|value| value.checked_add(DIRECT_WRITE_RING_ALIGNMENT))
            .ok_or_else(|| invalid("direct write lane stride overflow"))?;
        let direct_write_ring_length = align_up(
            direct_write_lane_stride
                .checked_mul(u64::from(max_clients))
                .ok_or_else(|| invalid("direct write ring range overflow"))?,
            protection_granularity,
        )?;
        let available_arena_budget = direct_runtime_budget
            .checked_sub(direct_directory_catalog_length)
            .and_then(|value| value.checked_sub(direct_write_ring_length))
            .ok_or_else(|| invalid("direct mutation catalog exceeds runtime budget"))?;
        let mut direct_mutation_lane_count = target_mutation_lanes.min(
            u32::try_from(available_arena_budget / direct_mutation_lane_stride)
                .map_err(|_| invalid("direct mutation lane capacity overflow"))?,
        );
        while direct_mutation_lane_count >= client_lane_count {
            let arena_bytes = direct_mutation_lane_stride
                .checked_mul(u64::from(direct_mutation_lane_count))
                .ok_or_else(|| invalid("direct mutation arena overflow"))?;
            let cursor_bytes = align_up(
                u64::from(direct_mutation_lane_count)
                    .checked_mul(64)
                    .ok_or_else(|| invalid("direct durable cursor overflow"))?
                    .max(4096),
                protection_granularity,
            )?;
            if direct_directory_catalog_length
                .checked_add(arena_bytes)
                .and_then(|bytes| bytes.checked_add(cursor_bytes))
                .and_then(|bytes| bytes.checked_add(direct_write_ring_length))
                .is_some_and(|bytes| bytes <= direct_runtime_budget)
            {
                break;
            }
            direct_mutation_lane_count -= 1;
        }
        if direct_mutation_lane_count < client_lane_count {
            return Err(invalid(
                "direct mutation runtime budget cannot cover client lanes",
            ));
        }
        let direct_mutation_arena_offset = direct_directory_catalog_offset
            .checked_add(direct_directory_catalog_length)
            .ok_or_else(|| invalid("direct mutation arena offset overflow"))?;
        let direct_mutation_arena_length = direct_mutation_lane_stride
            .checked_mul(u64::from(direct_mutation_lane_count))
            .ok_or_else(|| invalid("direct mutation arena overflow"))?;
        let direct_durable_cursor_offset = direct_mutation_arena_offset
            .checked_add(direct_mutation_arena_length)
            .ok_or_else(|| invalid("direct durable cursor offset overflow"))?;
        let direct_durable_cursor_raw = u64::from(direct_mutation_lane_count)
            .checked_mul(64)
            .ok_or_else(|| invalid("direct durable cursor overflow"))?;
        let direct_durable_cursor_length =
            align_up(direct_durable_cursor_raw.max(4096), protection_granularity)?;
        let direct_write_ring_offset = direct_durable_cursor_offset
            .checked_add(direct_durable_cursor_length)
            .ok_or_else(|| invalid("direct write ring offset overflow"))?;
        let direct_runtime_length = direct_directory_catalog_length
            .checked_add(direct_mutation_arena_length)
            .and_then(|length| length.checked_add(direct_durable_cursor_length))
            .and_then(|length| length.checked_add(direct_write_ring_length))
            .ok_or_else(|| invalid("direct mutation runtime ranges overflow"))?;
        let ordinary_metadata_payload_length = metadata_payload_length
            .checked_sub(direct_runtime_length)
            .filter(|length| *length >= protection_granularity.saturating_mul(3))
            .ok_or_else(|| invalid("direct mutation ranges leave insufficient metadata"))?;
        // Namespace keys, inode/file-version state, and immutable file-layout
        // records are independent runtime objects. Keep them in disjoint
        // protection-granularity ranges so a layout writer never shares a
        // page with the stat-only hot path.
        let metadata_dentry_length =
            align_down(ordinary_metadata_payload_length / 3, protection_granularity)?;
        let metadata_inode_length =
            align_down(ordinary_metadata_payload_length / 3, protection_granularity)?;
        let metadata_layout_length = ordinary_metadata_payload_length
            .checked_sub(metadata_dentry_length)
            .and_then(|remaining| remaining.checked_sub(metadata_inode_length))
            .ok_or_else(|| invalid("direct metadata subrange overflow"))?;
        if metadata_dentry_length == 0 || metadata_inode_length == 0 || metadata_layout_length == 0
        {
            return Err(invalid("direct metadata subranges are empty"));
        }
        let metadata_dentry_offset = direct_write_ring_offset
            .checked_add(direct_write_ring_length)
            .ok_or_else(|| invalid("direct metadata dentry offset overflow"))?;
        let metadata_inode_offset = metadata_dentry_offset
            .checked_add(metadata_dentry_length)
            .ok_or_else(|| invalid("direct metadata inode offset overflow"))?;
        let metadata_layout_offset = metadata_inode_offset
            .checked_add(metadata_inode_length)
            .ok_or_else(|| invalid("direct metadata layout offset overflow"))?;
        let region_length = prefix_without_metadata
            .checked_add(metadata_segment_length)
            .ok_or_else(|| invalid("direct metadata prefix overflow"))?;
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
            metadata_segment_offset,
            metadata_segment_length,
            metadata_anchor_offset,
            metadata_anchor_length,
            direct_directory_catalog_offset,
            direct_directory_catalog_length,
            direct_mutation_arena_offset,
            direct_mutation_arena_length,
            direct_durable_cursor_offset,
            direct_durable_cursor_length,
            direct_write_ring_offset,
            direct_write_ring_length,
            direct_write_lane_stride,
            metadata_dentry_offset,
            metadata_dentry_length,
            metadata_inode_offset,
            metadata_inode_length,
            metadata_layout_offset,
            metadata_layout_length,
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
        let cache_color = lane_cache_color(lane_id);
        let client_header_offset = client_writer_offset
            .checked_add(cache_color)
            .ok_or_else(|| invalid("serving client header offset overflow"))?;
        let sq_entries_offset = client_writer_offset
            .checked_add(WRITER_HEADER_BYTES)
            .and_then(|value| value.checked_add(cache_color))
            .ok_or_else(|| invalid("serving SQ offset overflow"))?;
        let request_cells_offset = sq_entries_offset
            .checked_add(u64::from(self.depth) * SERVING_SQE_BYTES as u64)
            .ok_or_else(|| invalid("serving request offset overflow"))?;
        let authority_writer_offset = client_writer_offset
            .checked_add(self.client_writer_length())
            .ok_or_else(|| invalid("serving authority offset overflow"))?;
        let authority_header_offset = authority_writer_offset
            .checked_add(cache_color)
            .ok_or_else(|| invalid("serving authority header offset overflow"))?;
        let cq_entries_offset = authority_writer_offset
            .checked_add(WRITER_HEADER_BYTES)
            .and_then(|value| value.checked_add(cache_color))
            .ok_or_else(|| invalid("serving CQ offset overflow"))?;
        let response_cells_offset = cq_entries_offset
            .checked_add(u64::from(self.depth) * SERVING_CQE_BYTES as u64)
            .ok_or_else(|| invalid("serving response offset overflow"))?;
        Ok(LaneLayout {
            lane_id,
            descriptor_offset,
            client_writer_offset,
            client_writer_length: self.client_writer_length(),
            sq_producer_offset: client_header_offset,
            cq_consumer_offset: client_header_offset + 64,
            client_ready_offset: client_header_offset + 128,
            direct_reader_active_offset: client_header_offset + 192,
            direct_mutation_handoff_offset: client_header_offset + 200,
            direct_reader_grace_offset: client_header_offset + 256,
            direct_ofd_pin_header_offset: client_header_offset + 448,
            direct_ofd_pin_records_offset: client_header_offset + 512,
            persist_request_generation_offset: client_header_offset + 320,
            persist_release_generation_offset: client_header_offset + 384,
            sq_entries_offset,
            request_cells_offset,
            authority_writer_offset,
            authority_writer_length: self.authority_writer_length(),
            sq_consumer_offset: authority_header_offset,
            cq_producer_offset: authority_header_offset + 64,
            server_ready_offset: authority_header_offset + 128,
            persist_grant_generation_offset: authority_header_offset + 192,
            authority_sqe_consumed_evidence_offset: authority_header_offset + 256,
            authority_cqe_published_evidence_offset: authority_header_offset + 320,
            authority_queue_wait_ns_offset: authority_header_offset + 384,
            successful_request_poll_ns_offset: authority_header_offset + 392,
            dispatcher_backend_ns_offset: authority_header_offset + 448,
            completion_publication_wait_ns_offset: authority_header_offset + 456,
            cqe_publish_ns_offset: authority_header_offset + 512,
            cq_entries_offset,
            response_cells_offset,
            depth: self.depth,
        })
    }

    pub fn direct_write_lane(self, lane_id: u32) -> io::Result<DirectWriteLaneLayout> {
        if lane_id >= self.max_clients {
            return Err(invalid("direct write lane id is out of range"));
        }
        let producer_control_offset = self
            .direct_write_ring_offset
            .checked_add(u64::from(lane_id) * self.direct_write_lane_stride)
            .ok_or_else(|| invalid("direct write lane offset overflow"))?;
        let records_offset = producer_control_offset
            .checked_add(DIRECT_WRITE_RING_ALIGNMENT)
            .ok_or_else(|| invalid("direct write record offset overflow"))?;
        let records_length = align_up(
            u64::from(DIRECT_WRITE_RING_DEPTH) * DIRECT_WRITE_RING_RECORD_BYTES,
            DIRECT_WRITE_RING_ALIGNMENT,
        )?;
        let proofs_offset = records_offset
            .checked_add(records_length)
            .ok_or_else(|| invalid("direct write proof offset overflow"))?;
        let proofs_length = align_up(
            u64::from(DIRECT_WRITE_RING_DEPTH) * DIRECT_WRITE_RING_PROOF_BYTES,
            DIRECT_WRITE_RING_ALIGNMENT,
        )?;
        let authority_control_offset = proofs_offset
            .checked_add(proofs_length)
            .ok_or_else(|| invalid("direct write authority offset overflow"))?;
        Ok(DirectWriteLaneLayout {
            lane_id,
            producer_control_offset,
            records_offset,
            proofs_offset,
            authority_control_offset,
            depth: DIRECT_WRITE_RING_DEPTH,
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
        encoded.extend_from_slice(b"legofs-serving-transport-v15-mutation-arena-pool");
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
            self.metadata_segment_offset,
            self.metadata_segment_length,
            self.metadata_anchor_offset,
            self.metadata_anchor_length,
            self.direct_directory_catalog_offset,
            self.direct_directory_catalog_length,
            self.direct_mutation_arena_offset,
            self.direct_mutation_arena_length,
            self.direct_durable_cursor_offset,
            self.direct_durable_cursor_length,
            self.direct_write_ring_offset,
            self.direct_write_ring_length,
            self.direct_write_lane_stride,
            self.metadata_dentry_offset,
            self.metadata_dentry_length,
            self.metadata_inode_offset,
            self.metadata_inode_length,
            self.metadata_layout_offset,
            self.metadata_layout_length,
            self.data_pool_offset,
            self.data_pool_length,
        ] {
            encoded.extend_from_slice(&value.to_le_bytes());
        }
        let lane_zero = self
            .lane(0)
            .expect("validated serving layout always contains lane zero");
        for value in [
            lane_zero.persist_request_generation_offset,
            lane_zero.persist_release_generation_offset,
            lane_zero.persist_grant_generation_offset,
            lane_zero.direct_ofd_pin_header_offset,
            lane_zero.direct_ofd_pin_records_offset,
        ] {
            encoded.extend_from_slice(&value.to_le_bytes());
        }
        fabric_checksum(&encoded)
    }

    fn client_writer_length(self) -> u64 {
        let raw = WRITER_HEADER_BYTES
            + MAX_LANE_CACHE_COLOR_OFFSET
            + u64::from(self.depth) * SERVING_SQE_BYTES as u64
            + u64::from(self.depth) * REQUEST_CELL_BYTES as u64;
        align_up(raw, self.protection_granularity).unwrap()
    }

    fn authority_writer_length(self) -> u64 {
        self.lane_stride - self.client_writer_length()
    }
}

fn lane_cache_color(lane_id: u32) -> u64 {
    u64::from(lane_id % LANE_CACHE_COLOR_SLOTS) * LANE_CACHE_COLOR_BYTES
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

fn align_down(value: u64, alignment: u64) -> io::Result<u64> {
    if alignment == 0 || !alignment.is_power_of_two() {
        return Err(invalid("invalid alignment"));
    }
    Ok(value & !(alignment - 1))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
