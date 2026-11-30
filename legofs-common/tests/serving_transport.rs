use std::collections::{HashMap, HashSet};
use std::convert::TryInto;
use std::fs::OpenOptions;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use legofs_common::fabric::fabric_checksum;
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::lifecycle::{
    LifecyclePhysicalRef, LifecyclePublicationGrant, LifecycleReadSnapshotEntry, LogicalRange,
};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::metadata::metadata_storage::{
    MetadataDentryAfterImage, MetadataPublicationBatch, MetadataPublicationSink,
};
use legofs_common::serving_transport::abi::{
    CompletionDisposition, ServingCqe, ServingSqe, SERVING_CQE_BYTES, SERVING_SQE_BYTES,
};
use legofs_common::serving_transport::bootstrap::{
    decode_bootstrap_request, decode_bootstrap_response, encode_bootstrap_request,
    encode_bootstrap_response, ServingBootstrapRequest, ServingBootstrapResponse, ServingLaneRole,
};
use legofs_common::serving_transport::direct_metadata::{
    dentry_key_digest, inode_record_offset, CxlDirectMetadataReader, CxlDirectMetadataStore,
    DirectDentryCell, DirectDentryRef, DirectDentryState, DirectDentryTarget,
    DirectFileLayoutEntry, DirectFileLayoutResolver, DirectFileLayoutRoot,
    DirectFileLayoutSnapshot, DirectFileOpenOutcome, DirectInodeRecord,
    DirectMetadataFallbackReason, DirectMetadataHint, DirectMetadataMutation,
    DirectMetadataReadOutcome, DirectMetadataRootSnapshot, DirectMetadataRootState,
    DirectPathComponent, DirectStatMetadata, DIRECT_FILE_LAYOUT_ENTRY_BYTES,
    DIRECT_FILE_LAYOUT_ROOT_BYTES, DIRECT_METADATA_DENTRY_BYTES, DIRECT_METADATA_INODE_BYTES,
};
use legofs_common::serving_transport::direct_mutation::DirectMutationGeometry;
use legofs_common::serving_transport::direct_ofd::{
    scan_active as scan_active_direct_ofd_pins, DirectOfdPinRecord, DirectOfdPinState,
    DirectOfdPinTableHeader, DIRECT_OFD_PIN_HEADER_BYTES, DIRECT_OFD_PIN_RECORD_BYTES,
    DIRECT_OFD_PIN_SLOTS,
};
use legofs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use legofs_common::serving_transport::internal::{DentryKey, FileId};
use legofs_common::serving_transport::lane::{
    AuthorityLane, ClientLane, LaneAuthorityTimingSnapshot, LaneCursorMode, LaneSequenceSnapshot,
    PersistenceHandoffPhase, PersistenceHandoffSnapshot, ServingRegionOwner, ServingTransportError,
};
use legofs_common::serving_transport::layout::{
    ServingRegionLayout, DEFAULT_LANE_DEPTH, DIRECT_METADATA_SEGMENT_MAX_BYTES, REQUEST_CELL_BYTES,
    RESPONSE_CELL_BYTES, TXN_DURABLE_JOURNAL_BYTES,
};

struct Fixture {
    path: std::path::PathBuf,
    layout: ServingRegionLayout,
    owner: ServingRegionOwner,
    client: ClientLane,
    authority: AuthorityLane,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::new_with_mode(name, LaneCursorMode::Owned)
    }

    fn new_with_mode(name: &str, cursor_mode: LaneCursorMode) -> Self {
        let path = std::env::temp_dir().join(format!(
            "legofs-serving-{}-{}-{}",
            name,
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

        let owner_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let owner = ServingRegionOwner::initialize(owner_mapping, layout, 3, 0x1122_3344).unwrap();
        owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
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
        let authority_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let client = ClientLane::open_with_cursor_mode(
            client_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
            cursor_mode,
        )
        .unwrap();
        let authority = AuthorityLane::open_with_cursor_mode(
            authority_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
            cursor_mode,
        )
        .unwrap();
        Self {
            path,
            layout,
            owner,
            client,
            authority,
        }
    }
}

#[test]
fn owned_cursor_fast_path_reads_only_peer_publication_words() {
    let fixture = Fixture::new("owned-cursor-accesses");
    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    let pending = fixture.authority.poll_request().unwrap().unwrap();
    fixture
        .authority
        .complete(&pending, CompletionDisposition::Completed, 0, 2, b"ok")
        .unwrap();
    fixture.client.poll_completion().unwrap().unwrap();

    let client = fixture.client.local_access_snapshot();
    assert_eq!(client.submit_calls, 1);
    assert_eq!(client.completion_polls, 1);
    assert_eq!(client.completions, 0);
    assert_eq!(client.peer_publication_loads, 1);
    assert_eq!(client.self_cursor_shared_loads, 0);
    assert_eq!(client.capacity_refreshes, 0);
    assert_eq!(client.shared_identity_rereads, 0);

    let authority = fixture.authority.local_access_snapshot();
    assert_eq!(authority.request_polls, 1);
    assert_eq!(authority.completions, 1);
    assert_eq!(authority.ready_loads, 1);
    assert_eq!(authority.peer_publication_loads, 1);
    assert_eq!(authority.self_cursor_shared_loads, 0);
    assert_eq!(authority.capacity_refreshes, 0);
}

#[test]
fn deferred_request_remains_the_next_request_in_both_cursor_modes() {
    for mode in [LaneCursorMode::Owned, LaneCursorMode::LegacyShared] {
        let fixture = Fixture::new_with_mode("deferred-request", mode);
        fixture.client.submit(request(1, 101, 3), b"req").unwrap();
        let first = fixture.authority.poll_request().unwrap().unwrap();
        fixture.authority.defer_request(&first).unwrap();
        let replayed = fixture.authority.poll_request().unwrap().unwrap();
        assert_eq!(replayed, first);
        fixture
            .authority
            .complete(&replayed, CompletionDisposition::Completed, 0, 2, b"ok")
            .unwrap();
        assert!(fixture.client.poll_completion().unwrap().is_some());
    }
}

#[test]
fn persistence_handoff_uses_owned_words_and_exact_generations() {
    let fixture = Fixture::new("persistence-handoff");
    assert_eq!(
        fixture.client.persistence_handoff_snapshot().unwrap(),
        PersistenceHandoffSnapshot::default()
    );
    assert_eq!(
        fixture.authority.observe_persistence_handoff().unwrap(),
        PersistenceHandoffPhase::Idle(0)
    );

    let generation = fixture.client.request_persistence_handoff().unwrap();
    assert_eq!(generation, 1);
    assert_eq!(
        fixture.authority.observe_persistence_handoff().unwrap(),
        PersistenceHandoffPhase::Requested(1)
    );
    assert_eq!(fixture.client.observe_persistence_grant(1).unwrap(), false);
    assert_eq!(
        fixture.client.request_persistence_handoff(),
        Err(ServingTransportError::Protocol)
    );
    assert_eq!(
        fixture.client.release_persistence_handoff(1),
        Err(ServingTransportError::Protocol)
    );
    assert_eq!(
        fixture.authority.grant_persistence_handoff(2),
        Err(ServingTransportError::Protocol)
    );

    fixture
        .authority
        .grant_persistence_handoff(generation)
        .unwrap();
    assert!(fixture.client.observe_persistence_grant(1).unwrap());
    assert_eq!(
        fixture.authority.grant_persistence_handoff(1),
        Err(ServingTransportError::Protocol)
    );
    fixture
        .client
        .release_persistence_handoff(generation)
        .unwrap();
    assert_eq!(
        fixture.authority.observe_persistence_handoff().unwrap(),
        PersistenceHandoffPhase::Idle(1)
    );
    assert_eq!(
        fixture.client.release_persistence_handoff(1),
        Err(ServingTransportError::Protocol)
    );
}

#[test]
fn persistence_handoff_cannot_start_or_grant_with_unbalanced_sq_cq() {
    let fixture = Fixture::new("persistence-handoff-unbalanced");
    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    assert_eq!(
        fixture.client.request_persistence_handoff(),
        Err(ServingTransportError::Protocol)
    );
    let pending = fixture.authority.poll_request().unwrap().unwrap();
    fixture
        .authority
        .complete(&pending, CompletionDisposition::Completed, 0, 2, b"ok")
        .unwrap();
    fixture.client.poll_completion().unwrap().unwrap();

    let generation = fixture.client.request_persistence_handoff().unwrap();
    fixture
        .client
        .mapping()
        .store_u64(
            fixture.layout.lane(0).unwrap().sq_producer_offset,
            2,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    assert_eq!(
        fixture.authority.grant_persistence_handoff(generation),
        Err(ServingTransportError::Protocol)
    );
}

#[test]
fn persistence_handoff_rejects_malformed_wrap_and_stale_identity() {
    for malformed in [
        PersistenceHandoffSnapshot {
            request_generation: 2,
            release_generation: 0,
            grant_generation: 0,
        },
        PersistenceHandoffSnapshot {
            request_generation: 0,
            release_generation: 0,
            grant_generation: 1,
        },
        PersistenceHandoffSnapshot {
            request_generation: 0,
            release_generation: 1,
            grant_generation: 0,
        },
    ] {
        assert_eq!(malformed.phase(), Err(ServingTransportError::Protocol));
    }

    let wrap = Fixture::new("persistence-handoff-wrap");
    let lane = wrap.layout.lane(0).unwrap();
    for offset in [
        lane.persist_request_generation_offset,
        lane.persist_release_generation_offset,
        lane.persist_grant_generation_offset,
    ] {
        wrap.client
            .mapping()
            .store_u64(offset, u64::MAX, std::sync::atomic::Ordering::Release)
            .unwrap();
    }
    assert_eq!(
        wrap.client.request_persistence_handoff(),
        Err(ServingTransportError::Protocol)
    );

    let stale = Fixture::new("persistence-handoff-stale");
    let lane = stale.layout.lane(0).unwrap();
    stale
        .client
        .mapping()
        .store_u64(
            lane.descriptor_offset + 8,
            8,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    assert_eq!(
        stale.client.request_persistence_handoff(),
        Err(ServingTransportError::GenerationMismatch)
    );
    assert_eq!(
        stale.authority.observe_persistence_handoff(),
        Err(ServingTransportError::GenerationMismatch)
    );
}

#[test]
fn persistence_handoff_rejects_non_client_fs_lane_roles() {
    let path = std::env::temp_dir().join(format!(
        "legofs-serving-persistence-role-{}-{}",
        std::process::id(),
        rand::random::<u64>()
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
    let owner =
        ServingRegionOwner::initialize(mapping(), layout, 3, layout.layout_digest()).unwrap();
    let lane_id = layout.client_lane_count();
    owner
        .initialize_lane(lane_id, ServingLaneRole::AUTHORITY_INTERNAL, 17, 19)
        .unwrap();
    let client = ClientLane::open(
        mapping(),
        layout,
        lane_id,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        layout.layout_digest(),
        17,
        19,
    )
    .unwrap();
    let authority = AuthorityLane::open(
        mapping(),
        layout,
        lane_id,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        layout.layout_digest(),
        17,
        19,
    )
    .unwrap();
    assert_eq!(
        client.request_persistence_handoff(),
        Err(ServingTransportError::Protocol)
    );
    assert_eq!(
        authority.observe_persistence_handoff(),
        Err(ServingTransportError::Protocol)
    );
    drop(authority);
    drop(client);
    drop(owner);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn legacy_cursor_profile_preserves_and_counts_redundant_shared_reads() {
    let fixture = Fixture::new_with_mode("legacy-cursor-accesses", LaneCursorMode::LegacyShared);
    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    let pending = fixture.authority.poll_request().unwrap().unwrap();
    fixture
        .authority
        .complete(&pending, CompletionDisposition::Completed, 0, 2, b"ok")
        .unwrap();
    fixture.client.poll_completion().unwrap().unwrap();

    let client = fixture.client.local_access_snapshot();
    assert_eq!(client.self_cursor_shared_loads, 3);
    assert_eq!(client.shared_identity_rereads, 1);
    let authority = fixture.authority.local_access_snapshot();
    assert_eq!(authority.ready_loads, 1);
    assert_eq!(authority.self_cursor_shared_loads, 4);
    assert_eq!(authority.peer_publication_loads, 3);
}

#[test]
fn owned_cursor_rejects_non_quiescent_same_generation_attach() {
    let fixture = Fixture::new("owned-non-quiescent-attach");
    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    assert_eq!(
        ClientLane::open_with_cursor_mode(
            Arc::new(
                FabricRegionMapping::open(
                    &fixture.path,
                    fixture.layout.region_offset,
                    fixture.layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            ),
            fixture.layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
            LaneCursorMode::Owned,
        )
        .unwrap_err(),
        ServingTransportError::Protocol
    );
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn request(request_id: u64, op_id: u64, body_len: u32) -> ServingSqe {
    ServingSqe {
        opcode: 17,
        flags: 0,
        format_generation: 3,
        session_generation: 7,
        lane_generation: 9,
        request_id,
        op_id,
        body_len,
        response_capacity: RESPONSE_CELL_BYTES as u32,
    }
}

#[test]
fn abi_is_fixed_width_little_endian_and_rejects_corruption() {
    assert_eq!(SERVING_SQE_BYTES, 64);
    assert_eq!(SERVING_CQE_BYTES, 64);
    let sqe = request(0x0102_0304_0506_0708, 0x1112_1314_1516_1718, 3901);
    let encoded = sqe.encode_le().unwrap();
    assert_eq!(&encoded[32..40], &[8, 7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(ServingSqe::decode_le(&encoded).unwrap(), sqe);

    let mut malformed = encoded;
    malformed[63] ^= 0x80;
    assert!(ServingSqe::decode_le(&malformed).is_err());
    let mut oversized = sqe;
    oversized.body_len = REQUEST_CELL_BYTES as u32 + 1;
    assert!(oversized.encode_le().is_err());

    let cqe = ServingCqe {
        disposition: CompletionDisposition::Completed,
        flags: 0,
        errno: 0,
        session_generation: 7,
        lane_generation: 9,
        request_id: sqe.request_id,
        op_id: sqe.op_id,
        result: 3901,
        response_len: 4,
    };
    let encoded = cqe.encode_le().unwrap();
    assert_eq!(ServingCqe::decode_le(&encoded).unwrap(), cqe);
}

#[test]
fn layout_separates_writers_and_reserves_data_pool_after_serving_prefix() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        10,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    assert_eq!(layout.depth, 64);
    assert_eq!(layout.request_cell_bytes, 8 * 1024);
    assert_eq!(layout.response_cell_bytes, 64 * 1024);
    assert_eq!(layout.region_offset, 0);
    assert_eq!(layout.gate_offset, layout.region_offset);
    assert_eq!(layout.gate_length, layout.protection_granularity);
    assert_eq!(
        layout.clean_restart_offset,
        layout.gate_offset + layout.gate_length
    );
    assert_eq!(
        layout.clean_restart_length,
        4 * layout.protection_granularity
    );
    assert_eq!(
        layout.catalog_offset,
        layout.clean_restart_offset + layout.clean_restart_length
    );
    assert_eq!(layout.data_pool_offset, layout.region_length);
    assert_eq!(
        layout.data_pool_length,
        64 * 1024 * 1024 * 1024 - layout.region_length
    );
    assert_eq!(layout.region_length % (2 * 1024 * 1024), 0);
    assert_eq!(
        layout.marker_segment_offset + layout.marker_segment_length,
        layout.txn_journal_offset
    );
    assert_eq!(layout.txn_journal_length, TXN_DURABLE_JOURNAL_BYTES);
    assert_eq!(
        layout.txn_journal_offset + layout.txn_journal_length,
        layout.metadata_segment_offset
    );
    assert_eq!(
        layout.metadata_segment_length,
        DIRECT_METADATA_SEGMENT_MAX_BYTES
    );
    assert_eq!(
        layout.metadata_anchor_offset,
        layout.metadata_segment_offset
    );
    assert_eq!(layout.metadata_anchor_length, layout.protection_granularity);
    assert_eq!(
        layout.direct_directory_catalog_offset,
        layout.metadata_anchor_offset + layout.metadata_anchor_length
    );
    assert_eq!(
        layout.direct_mutation_arena_offset,
        layout.direct_directory_catalog_offset + layout.direct_directory_catalog_length
    );
    assert_eq!(
        layout.direct_durable_cursor_offset,
        layout.direct_mutation_arena_offset + layout.direct_mutation_arena_length
    );
    assert_eq!(
        layout.metadata_dentry_offset,
        layout.direct_write_ring_offset + layout.direct_write_ring_length
    );
    assert_eq!(
        layout.direct_write_ring_offset,
        layout.direct_durable_cursor_offset + layout.direct_durable_cursor_length
    );
    assert_eq!(
        layout.metadata_segment_offset + layout.metadata_segment_length,
        layout.data_pool_offset
    );
    assert!(
        layout.metadata_dentry_offset
            >= layout.metadata_anchor_offset + layout.metadata_anchor_length
    );
    assert!(
        layout.metadata_dentry_offset + layout.metadata_dentry_length
            <= layout.metadata_inode_offset
    );
    assert_eq!(
        layout.metadata_inode_offset + layout.metadata_inode_length,
        layout.metadata_layout_offset
    );
    assert_eq!(
        layout.metadata_layout_offset + layout.metadata_layout_length,
        layout.data_pool_offset
    );
    assert_eq!(layout.txn_journal_offset % (2 * 1024 * 1024), 0);

    let mutation = DirectMutationGeometry::new(layout).unwrap();
    assert!(mutation.lane_count > layout.client_lane_count());
    assert_eq!(mutation.lane_stride, layout.protection_granularity);
    for lane_id in 0..mutation.lane_count {
        let lane = mutation.lane(lane_id).unwrap();
        assert_eq!(lane.lane.offset % layout.protection_granularity, 0);
        assert_eq!(lane.capacity(), 1632);
    }

    let mut incompatible = layout;
    incompatible.txn_journal_length -= 2 * 1024 * 1024;
    assert_ne!(layout.layout_digest(), incompatible.layout_digest());
    let mut overlapping_control = layout;
    overlapping_control.clean_restart_offset = overlapping_control.gate_offset;
    assert_ne!(layout.layout_digest(), overlapping_control.layout_digest());

    let mut ranges = Vec::new();
    for lane_id in 0..10 {
        let lane = layout.lane(lane_id).unwrap();
        assert!(
            lane.client_writer_offset + lane.client_writer_length <= lane.authority_writer_offset
        );
        ranges.push((lane.client_writer_offset, lane.client_writer_length));
        ranges.push((lane.authority_writer_offset, lane.authority_writer_length));
    }
    ranges.sort_unstable();
    for pair in ranges.windows(2) {
        assert!(pair[0].0 + pair[0].1 <= pair[1].0);
    }
}

#[test]
fn persistence_handoff_words_are_cacheline_disjoint_and_writer_owned() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        64,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    assert_ne!(layout.layout_digest(), 0);
    for lane_id in 0..layout.client_lane_count() {
        let lane = layout.lane(lane_id).unwrap();
        let offsets = [
            lane.persist_request_generation_offset,
            lane.persist_release_generation_offset,
            lane.persist_grant_generation_offset,
        ];
        for left in 0..offsets.len() {
            for right in left + 1..offsets.len() {
                assert_ne!(offsets[left] / 64, offsets[right] / 64);
            }
        }
        assert!(lane.persist_request_generation_offset >= lane.client_writer_offset);
        assert!(lane.persist_release_generation_offset + 8 <= lane.client_writer_offset + 4096);
        assert!(lane.persist_grant_generation_offset >= lane.authority_writer_offset);
        assert!(lane.persist_grant_generation_offset + 8 <= lane.authority_writer_offset + 4096);
    }
}

#[test]
fn production_client_lanes_cache_color_corresponding_transport_fields() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        64,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    let mut sq_producer_colors = HashSet::new();
    let mut cq_producer_colors = HashSet::new();
    let mut sq_entry_colors = HashSet::new();
    let mut response_cell_colors = HashSet::new();

    for lane_id in 0..layout.client_lane_count() {
        let lane = layout.lane(lane_id).unwrap();
        assert!(
            sq_producer_colors.insert((lane.sq_producer_offset - lane.client_writer_offset) / 64)
        );
        assert!(cq_producer_colors
            .insert((lane.cq_producer_offset - lane.authority_writer_offset) / 64));
        assert!(sq_entry_colors.insert((lane.sq_entries_offset - lane.client_writer_offset) / 64));
        assert!(response_cell_colors
            .insert((lane.response_cells_offset - lane.authority_writer_offset) / 64));
        assert!(
            lane.request_cell_offset(u64::from(layout.depth - 1))
                .unwrap()
                + REQUEST_CELL_BYTES as u64
                <= lane.client_writer_offset + lane.client_writer_length
        );
        assert!(
            lane.response_cell_offset(u64::from(layout.depth - 1))
                .unwrap()
                + RESPONSE_CELL_BYTES as u64
                <= lane.authority_writer_offset + lane.authority_writer_length
        );
    }

    assert_eq!(
        sq_producer_colors.len(),
        layout.client_lane_count() as usize
    );
    assert_eq!(
        cq_producer_colors.len(),
        layout.client_lane_count() as usize
    );
    assert_eq!(sq_entry_colors.len(), layout.client_lane_count() as usize);
    assert_eq!(
        response_cell_colors.len(),
        layout.client_lane_count() as usize
    );
}

#[test]
fn production_layout_reserves_disjoint_role_namespaces() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        64,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    assert_eq!(layout.client_lane_count(), 44);
    assert!(layout.lane_accepts_role(43, ServingLaneRole::CLIENT_FS));
    assert!(!layout.lane_accepts_role(44, ServingLaneRole::CLIENT_FS));

    let zero_to_one = layout.authority_internal_lane_id(0, 1).unwrap();
    let one_to_zero = layout.authority_internal_lane_id(1, 0).unwrap();
    assert_ne!(zero_to_one, one_to_zero);
    assert!(layout.lane_accepts_role(zero_to_one, ServingLaneRole::AUTHORITY_INTERNAL));
    assert!(layout.lane_accepts_role(one_to_zero, ServingLaneRole::AUTHORITY_INTERNAL));
    assert!(!layout.lane_accepts_role(zero_to_one, ServingLaneRole::CLIENT_FS));

    let recovery = layout.recovery_control_lane_id(0).unwrap();
    assert!(layout.lane_accepts_role(recovery, ServingLaneRole::RECOVERY_CONTROL));
    assert!(!layout.lane_accepts_role(recovery, ServingLaneRole::AUTHORITY_INTERNAL));
    assert!(layout.authority_internal_lane_id(0, 0).is_err());
    assert!(layout.authority_internal_lane_id(4, 0).is_err());
    assert_eq!(
        layout.marker_segment_offset + layout.marker_segment_length,
        layout.txn_journal_offset
    );
    assert_eq!(
        layout.txn_journal_offset + layout.txn_journal_length,
        layout.metadata_segment_offset
    );
}

#[test]
fn direct_metadata_records_are_fixed_width_little_endian_and_range_bound() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        10,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    let root = FileId {
        home_authority: 0,
        home_generation: 10,
        local_ino: 1,
    };
    let child = FileId {
        home_authority: 0,
        home_generation: 10,
        local_ino: 2,
    };
    let snapshot = DirectMetadataRootSnapshot {
        namespace_fingerprint: None,
        authority_id: 0,
        format_generation: 10,
        layout_digest: layout.layout_digest(),
        segment_generation: 1,
        publication_sequence: 2,
        grace_sequence: 1,
        root_file_id: root,
        dentry_capacity: layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES,
        inode_capacity: layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES,
        state: DirectMetadataRootState::Ready,
    };
    let encoded = snapshot.encode_le().unwrap();
    assert_eq!(encoded.len(), 128, "legacy root ABI must stay unchanged");
    let namespace = DirectMetadataRootSnapshot {
        namespace_fingerprint: Some([7; 32]),
        ..snapshot
    };
    let encoded_namespace = namespace.encode_le().unwrap();
    assert_eq!(encoded_namespace.len(), 192);
    assert_eq!(
        DirectMetadataRootSnapshot::decode_le(&encoded_namespace).unwrap(),
        namespace
    );
    assert!(DirectMetadataRootSnapshot::decode_le(&encoded_namespace[..128]).is_err());
    for offset in 0..encoded_namespace.len() {
        let mut corrupt = encoded_namespace.clone();
        corrupt[offset] ^= 1;
        assert!(DirectMetadataRootSnapshot::decode_le(&corrupt).is_err());
    }

    assert_eq!(&encoded[16..20], &0u32.to_le_bytes());
    assert_eq!(
        DirectMetadataRootSnapshot::decode_le(&encoded).unwrap(),
        snapshot
    );
    let mut corrupt = encoded;
    corrupt[80] ^= 1;
    assert!(DirectMetadataRootSnapshot::decode_le(&corrupt).is_err());

    let dentry = DirectDentryCell {
        segment_generation: 1,
        cell_generation: 1,
        parent: root,
        child,
        key_digest: dentry_key_digest(root, b"file").unwrap(),
        state: DirectDentryState::Present,
    };
    let encoded = dentry.encode_le().unwrap();
    assert_eq!(DirectDentryCell::decode_le(&encoded).unwrap(), dentry);
    let mut corrupt = encoded;
    corrupt[127] ^= 1;
    assert!(DirectDentryCell::decode_le(&corrupt).is_err());

    let inode_offset = inode_record_offset(layout, child.local_ino).unwrap();
    let inode = DirectInodeRecord {
        file_id: child,
        version: 7,
        metadata: DirectStatMetadata {
            mode: libc::S_IFREG as u32 | 0o644,
            uid: 1,
            gid: 2,
            nlink: 1,
            size: 3901,
            blocks: 8,
            atime: 3,
            mtime: 4,
            ctime: 5,
        },
        file_version_ref: inode_offset + 64,
        layout_root: 0,
    };
    let encoded = inode.encode_le().unwrap();
    assert_eq!(
        DirectInodeRecord::decode_le(&encoded, inode_offset).unwrap(),
        inode
    );

    let hint = DirectMetadataHint {
        authority_id: 0,
        format_generation: 10,
        segment_generation: 1,
        components: vec![DirectDentryRef {
            offset: layout.metadata_dentry_offset,
        }],
    };
    hint.validate(layout).unwrap();
    let mut outside = hint.clone();
    outside.components[0].offset = layout.metadata_inode_offset;
    assert!(outside.validate(layout).is_err());
    assert!(inode_record_offset(layout, 0).is_err());
    assert!(inode_record_offset(
        layout,
        layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES + 1
    )
    .is_err());
}

#[test]
fn direct_file_layout_records_are_fixed_width_immutable_and_range_bound() {
    let layout = ServingRegionLayout::new(
        0,
        64 * 1024 * 1024 * 1024,
        10,
        DEFAULT_LANE_DEPTH,
        2 * 1024 * 1024,
    )
    .unwrap();
    let file_id = FileId {
        home_authority: 0,
        home_generation: 12,
        local_ino: 7,
    };
    let entries_offset = layout.metadata_layout_offset + DIRECT_FILE_LAYOUT_ROOT_BYTES;
    let root = DirectFileLayoutRoot {
        segment_generation: 3,
        layout_generation: 9,
        file_id,
        server_epoch: 4,
        layout_epoch: 11,
        range_length: 4096,
        entry_count: 1,
        entries_offset,
    };
    let encoded_root = root.encode_le().unwrap();
    assert_eq!(
        DirectFileLayoutRoot::decode_le(&encoded_root).unwrap(),
        root
    );
    let mut corrupt_root = encoded_root;
    corrupt_root[DIRECT_FILE_LAYOUT_ROOT_BYTES as usize - 1] = 1;
    assert!(DirectFileLayoutRoot::decode_le(&corrupt_root).is_err());

    let entry = DirectFileLayoutEntry {
        segment_generation: 3,
        layout_generation: 9,
        file_id,
        entry_index: 0,
        entry_count: 1,
        entry: LifecycleReadSnapshotEntry {
            range: LogicalRange::new(0, 4096).unwrap(),
            extent_id: 19,
            extent_generation: 5,
            layout_epoch: 11,
            mapping_offset: 2 * 1024 * 1024,
            mapping_length: 2 * 1024 * 1024,
            data_length: 4096,
            data_offset: 8192,
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: 19,
                block_index: 0,
            },
            checksum: 0,
            publication: Some(LifecyclePublicationGrant {
                mapping_offset: 4096,
                mapping_length: 2 * 1024 * 1024,
                descriptor_offset: 8192,
            }),
        },
    };
    let encoded_entry = entry.encode_le().unwrap();
    assert_eq!(encoded_entry.len(), DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize);
    assert_eq!(
        DirectFileLayoutEntry::decode_le(&encoded_entry).unwrap(),
        entry
    );
    let mut corrupt_entry = encoded_entry;
    corrupt_entry[255] = 1;
    assert!(DirectFileLayoutEntry::decode_le(&corrupt_entry).is_err());

    let mut outside = root;
    outside.entries_offset = layout.metadata_layout_offset + layout.metadata_layout_length;
    // The record codec proves its identity and shape; the mapped-reader must
    // additionally reject refs outside the negotiated layout subrange.
    assert!(outside.encode_le().is_ok());
}

fn local_file_id(local_ino: u64) -> FileId {
    FileId {
        home_authority: 0,
        home_generation: 3,
        local_ino,
    }
}

fn local_metadata(local_ino: u64, mode: u32, size: usize) -> Metadata {
    Metadata {
        ino: local_ino,
        home_authority: None,
        home_generation: 0,
        mode,
        uid: 1000,
        gid: 1001,
        nlink: 1,
        size,
        atime: 11,
        mtime: 12,
        ctime: 13,
        symlink_target: None,
    }
}

#[derive(Debug)]
struct FixedLayoutResolver {
    file: FileId,
    metadata: Metadata,
    snapshot: DirectFileLayoutSnapshot,
}

#[derive(Debug)]
struct GatedLayoutResolver {
    ready: AtomicBool,
    file: FileId,
    metadata: Metadata,
    snapshot: DirectFileLayoutSnapshot,
}

#[derive(Debug, Default)]
struct MissingLayoutResolver {
    attempts: AtomicU64,
}

impl DirectFileLayoutResolver for MissingLayoutResolver {
    fn durable_metadata_lsn(&self) -> u64 {
        u64::MAX
    }

    fn resolve_layout(
        &self,
        _file: FileId,
        _metadata: &Metadata,
    ) -> std::io::Result<Option<DirectFileLayoutSnapshot>> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }
}

impl DirectFileLayoutResolver for GatedLayoutResolver {
    fn durable_metadata_lsn(&self) -> u64 {
        u64::from(self.ready.load(Ordering::Acquire))
    }

    fn resolve_layout(
        &self,
        file: FileId,
        metadata: &Metadata,
    ) -> std::io::Result<Option<DirectFileLayoutSnapshot>> {
        Ok(
            (self.ready.load(Ordering::Acquire) && file == self.file && metadata == &self.metadata)
                .then(|| self.snapshot.clone()),
        )
    }
}

impl DirectFileLayoutResolver for FixedLayoutResolver {
    fn durable_metadata_lsn(&self) -> u64 {
        u64::MAX
    }

    fn resolve_layout(
        &self,
        file: FileId,
        metadata: &Metadata,
    ) -> std::io::Result<Option<DirectFileLayoutSnapshot>> {
        Ok((file == self.file && metadata == &self.metadata).then(|| self.snapshot.clone()))
    }
}

fn initialize_direct_metadata(
    fixture: &Fixture,
) -> (
    CxlServingGate,
    CxlDirectMetadataStore,
    CxlDirectMetadataReader,
    DirectMetadataHint,
) {
    let publisher_mapping = Arc::new(
        FabricRegionMapping::open(
            &fixture.path,
            fixture.layout.region_offset,
            fixture.layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let gate = CxlServingGate::initialize_genesis(
        Arc::clone(&publisher_mapping),
        fixture.layout,
        0,
        3,
        1,
        1,
        1,
    )
    .unwrap();
    let closed = gate.current().unwrap();
    gate.transition(closed, ServingGateState::Serving, 1)
        .unwrap();
    let store = CxlDirectMetadataStore::initialize(
        publisher_mapping,
        fixture.layout,
        0,
        3,
        1,
        local_file_id(1),
    )
    .unwrap();
    let components = vec![
        DirectPathComponent {
            parent: local_file_id(1),
            name: b"dir".to_vec(),
            child: local_file_id(2),
            child_metadata: None,
            layout_root: 0,
        },
        DirectPathComponent {
            parent: local_file_id(2),
            name: b"file".to_vec(),
            child: local_file_id(3),
            child_metadata: Some(local_metadata(3, libc::S_IFREG as u32 | 0o640, 3901)),
            layout_root: 0x55,
        },
    ];
    let hint = store.register_path(&components).unwrap().unwrap();
    let reader =
        CxlDirectMetadataReader::open(fixture.client.mapping_arc(), fixture.layout, 0, 3).unwrap();
    (gate, store, reader, hint)
}

#[test]
fn direct_metadata_reader_hits_and_tombstones_under_stable_root() {
    let fixture = Fixture::new("direct-metadata-reader-hit");
    let (_gate, store, reader, hint) = initialize_direct_metadata(&fixture);

    let hit = reader.read(&fixture.client, "/dir/file", &hint).unwrap();
    assert_eq!(
        hit,
        DirectMetadataReadOutcome::Hit(local_metadata(3, libc::S_IFREG as u32 | 0o640, 3901))
    );
    assert_eq!(reader.read_cold(&fixture.client, "/dir/file").unwrap(), hit);
    assert_eq!(
        reader.read_cold(&fixture.client, "/dir/missing").unwrap(),
        DirectMetadataReadOutcome::NotFound
    );
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
    assert_eq!(store.audit().unwrap().registered_hints, 1);

    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key: DentryKey::new(local_file_id(2), b"file").unwrap(),
            target: DirectDentryTarget::Tombstone,
        }])
        .unwrap();
    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::NotFound
    );
    assert_eq!(
        reader.read_cold(&fixture.client, "/dir/file").unwrap(),
        DirectMetadataReadOutcome::NotFound
    );
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
}

#[test]
fn direct_metadata_root_descriptor_is_immutable_and_unrelated_reads_need_no_retry() {
    let fixture = Fixture::new("direct-metadata-root-atomic-cut");
    let (_gate, store, reader, hint) = initialize_direct_metadata(&fixture);
    let descriptor_offset = fixture.layout.metadata_anchor_offset + 64;
    let descriptor = fixture
        .client
        .mapping()
        .read(descriptor_offset, 128)
        .unwrap();
    let root = store.root_snapshot().unwrap();
    let other = local_file_id(4);
    let offset = inode_record_offset(fixture.layout, other.local_ino).unwrap();
    let mut metadata = Metadata::new_file(0o640, 1000, 1000, 20);
    metadata.ino = other.local_ino;
    // Pause a publisher logically after preparing an unrelated future inode.
    // Its old even root remains available for any duration, without OS progress.
    let future = DirectInodeRecord {
        file_id: other,
        version: root.publication_sequence + 2,
        metadata: DirectStatMetadata::from_metadata(&metadata).unwrap(),
        file_version_ref: offset + 64,
        layout_root: 0,
    };
    fixture
        .client
        .mapping()
        .write(offset, &future.encode_le().unwrap())
        .unwrap();
    assert!(matches!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Hit(_)
    ));
    assert_eq!(reader.audit().unstable_read_retries, 0);
    store
        .publish_batch(&[DirectMetadataMutation::Inode {
            file: other,
            metadata,
            layout_root: 0,
        }])
        .unwrap();
    assert_eq!(
        fixture
            .client
            .mapping()
            .read(descriptor_offset, 128)
            .unwrap(),
        descriptor
    );
    assert_eq!(
        fixture
            .client
            .mapping()
            .load_u64(
                fixture.layout.metadata_anchor_offset,
                std::sync::atomic::Ordering::Acquire
            )
            .unwrap(),
        root.publication_sequence + 2
    );
    assert!(matches!(
        reader.read_cold(&fixture.client, "/dir/file").unwrap(),
        DirectMetadataReadOutcome::Hit(_)
    ));
    assert_eq!(reader.audit().unstable_read_retries, 0);
    assert_eq!(store.audit().unwrap().root_odd_ns, 0);
    store.disable().unwrap();
    assert_eq!(
        reader.read_cold(&fixture.client, "/dir/file").unwrap(),
        DirectMetadataReadOutcome::Fallback(
            DirectMetadataFallbackReason::RootUnavailableOrIncompatible
        )
    );
    assert_eq!(reader.audit().unstable_read_retries, 0);
    assert!(store
        .publish_batch(&[DirectMetadataMutation::Inode {
            file: other,
            metadata: Metadata::new_file(0o600, 1000, 1000, 21),
            layout_root: 0,
        }])
        .is_err());
}

#[test]
fn direct_metadata_reader_rejects_future_dentry_before_root_commit() {
    let fixture = Fixture::new("direct-metadata-reader-future-dentry");
    let (_gate, store, reader, hint) = initialize_direct_metadata(&fixture);
    let root = store.root_snapshot().unwrap();
    let offset = hint.components.last().unwrap().offset;
    let bytes = fixture
        .client
        .mapping()
        .read(offset, DIRECT_METADATA_DENTRY_BYTES as usize)
        .unwrap();
    let mut cell = DirectDentryCell::decode_le(&bytes).unwrap();
    cell.cell_generation = root.publication_sequence + 2;
    fixture
        .client
        .mapping()
        .write(offset, &cell.encode_le().unwrap())
        .unwrap();

    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::SnapshotChanged)
    );
    let audit = reader.audit();
    assert!(audit.unstable_snapshot_changed > 0);
    assert_eq!(audit.unstable_read_exhaustions, 1);
    assert_eq!(audit.unstable_read_recoveries, 0);
}

#[test]
fn direct_metadata_reader_rejects_future_inode_before_root_commit() {
    let fixture = Fixture::new("direct-metadata-reader-future-inode");
    let (_gate, store, reader, hint) = initialize_direct_metadata(&fixture);
    let root = store.root_snapshot().unwrap();
    let offset = inode_record_offset(fixture.layout, local_file_id(3).local_ino).unwrap();
    let bytes = fixture
        .client
        .mapping()
        .read(offset, DIRECT_METADATA_INODE_BYTES as usize)
        .unwrap();
    let mut inode = DirectInodeRecord::decode_le(&bytes, offset).unwrap();
    inode.version = root.publication_sequence + 2;
    fixture
        .client
        .mapping()
        .write(offset, &inode.encode_le().unwrap())
        .unwrap();

    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::InodeInvalid)
    );
    let audit = reader.audit();
    assert!(audit.unstable_inode_decode > 0);
    assert_eq!(audit.unstable_read_exhaustions, 1);
    assert_eq!(audit.unstable_read_recoveries, 0);
}

#[test]
fn cold_direct_metadata_resolves_bounded_hash_collisions() {
    let fixture = Fixture::new("direct-metadata-reader-collision");
    let (_gate, store, reader, _hint) = initialize_direct_metadata(&fixture);
    let capacity = fixture.layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES;
    let mut starts = HashMap::<u64, Vec<u8>>::new();
    let mut collision = None;
    for index in 0..10_000u64 {
        let name = format!("collision-{index}").into_bytes();
        let digest = dentry_key_digest(local_file_id(1), &name).unwrap();
        let start = u64::from_le_bytes(digest[..8].try_into().unwrap()) % capacity;
        if let Some(first) = starts.insert(start, name.clone()) {
            collision = Some((first, name));
            break;
        }
    }
    let (first_name, second_name) = collision.expect("test names did not collide");
    let first_metadata = local_metadata(100, libc::S_IFREG as u32 | 0o640, 1);
    let second_metadata = local_metadata(101, libc::S_IFREG as u32 | 0o600, 2);
    let first_hint = store
        .register_path(&[DirectPathComponent {
            parent: local_file_id(1),
            name: first_name.clone(),
            child: local_file_id(100),
            child_metadata: Some(first_metadata.clone()),
            layout_root: 0,
        }])
        .unwrap()
        .unwrap();
    let second_hint = store
        .register_path(&[DirectPathComponent {
            parent: local_file_id(1),
            name: second_name.clone(),
            child: local_file_id(101),
            child_metadata: Some(second_metadata.clone()),
            layout_root: 0,
        }])
        .unwrap()
        .unwrap();
    assert_ne!(first_hint.components[0], second_hint.components[0]);

    let first_path = format!("/{}", String::from_utf8(first_name).unwrap());
    let second_path = format!("/{}", String::from_utf8(second_name).unwrap());
    assert_eq!(
        reader.read_cold(&fixture.client, &first_path).unwrap(),
        DirectMetadataReadOutcome::Hit(first_metadata)
    );
    assert_eq!(
        reader.read_cold(&fixture.client, &second_path).unwrap(),
        DirectMetadataReadOutcome::Hit(second_metadata)
    );
}

#[test]
fn direct_metadata_reader_fails_closed_for_stale_corrupt_or_unstable_state() {
    let fixture = Fixture::new("direct-metadata-reader-fail-closed");
    let (gate, store, reader, hint) = initialize_direct_metadata(&fixture);

    let mut stale = hint.clone();
    stale.segment_generation += 1;
    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &stale).unwrap(),
        DirectMetadataReadOutcome::Fallback(
            DirectMetadataFallbackReason::RootUnavailableOrIncompatible
        )
    );

    let first_offset = hint.components[0].offset;
    let wrong_parent = DirectDentryCell {
        segment_generation: hint.segment_generation,
        cell_generation: 99,
        parent: local_file_id(9),
        child: local_file_id(2),
        key_digest: dentry_key_digest(local_file_id(9), b"dir").unwrap(),
        state: DirectDentryState::Present,
    };
    fixture
        .client
        .mapping()
        .write(first_offset, &wrong_parent.encode_le().unwrap())
        .unwrap();
    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::SnapshotChanged)
    );
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );

    let current = gate.current().unwrap();
    gate.transition(current, ServingGateState::AdmissionClosed, 1)
        .unwrap();
    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::GateUnavailable)
    );

    let root = store.root_snapshot().unwrap();
    fixture
        .client
        .mapping()
        .store_u64(
            fixture.layout.metadata_anchor_offset,
            root.publication_sequence + 1,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    assert_eq!(
        reader.read(&fixture.client, "/dir/file", &hint).unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::GateUnavailable)
    );
    assert_eq!(
        reader.read_cold(&fixture.client, "relative/path").unwrap(),
        DirectMetadataReadOutcome::Fallback(DirectMetadataFallbackReason::PathUnsupported)
    );
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
}

#[test]
fn direct_metadata_read_admission_is_lane_owned_and_blocks_retirement() {
    let fixture = Fixture::new("direct-metadata-reader-admission");
    let lane = fixture.layout.lane(0).unwrap();
    fixture
        .client
        .mapping()
        .store_u64(
            lane.direct_mutation_handoff_offset,
            1,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    assert!(!fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    {
        let admission = fixture.client.enter_direct_metadata_read().unwrap();
        assert!(admission.accept_direct_mutation_handoff().unwrap());
        assert_eq!(
            fixture
                .client
                .mapping()
                .load_u64(
                    lane.direct_mutation_handoff_offset,
                    std::sync::atomic::Ordering::Acquire,
                )
                .unwrap(),
            0
        );
        assert_eq!(
            fixture.client.direct_metadata_reader_state().unwrap(),
            (u64::MAX, 0)
        );
        admission.capture(17).unwrap();
        assert_eq!(
            fixture.client.direct_metadata_reader_state().unwrap(),
            (u64::MAX, 17)
        );
        assert!(!fixture
            .owner
            .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
            .unwrap());
    }
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
    assert!(fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
}

#[test]
fn direct_ofd_pin_replaces_long_qsbr_epoch_and_releases_exact_slot() {
    let fixture = Fixture::new("direct-ofd-pin-lifetime");
    let admission = fixture.client.enter_direct_metadata_read().unwrap();
    admission.capture(7).unwrap();
    let provisional = fixture
        .client
        .publish_provisional_direct_ofd_pin(41, 73, local_file_id(9), 5, 11, 13, 17, 7)
        .unwrap()
        .unwrap();
    assert_eq!(provisional.record.state, DirectOfdPinState::Provisional);
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (u64::MAX, 7)
    );

    // The provisional pin takes over lifetime protection before the short
    // metadata admission exits.
    drop(admission);
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
    assert!(!fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    let live = fixture.client.commit_direct_ofd_pin(provisional).unwrap();
    assert!(!fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    let lane = fixture.layout.lane(0).unwrap();
    let active =
        scan_active_direct_ofd_pins(fixture.client.mapping(), lane, 3, 0x1122_3344).unwrap();
    assert_eq!(active.active, vec![live]);
    fixture.client.release_direct_ofd_pin(live).unwrap();
    assert!(
        scan_active_direct_ofd_pins(fixture.client.mapping(), lane, 3, 0x1122_3344,)
            .unwrap()
            .active
            .is_empty()
    );
    assert!(fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
}

#[test]
fn direct_ofd_pin_header_and_record_are_fixed_width_little_endian() {
    let header = DirectOfdPinTableHeader {
        format_generation: 0x0102_0304,
        lane_id: 0x0506_0708,
        session_generation: 0x1112_1314_1516_1718,
        lane_generation: 0x2122_2324_2526_2728,
        layout_digest: 0x3132_3334_3536_3738,
        table_sequence: 0x4244,
    };
    let encoded_header = header.encode_le().unwrap();
    assert_eq!(encoded_header.len(), DIRECT_OFD_PIN_HEADER_BYTES);
    assert_eq!(
        &encoded_header[16..20],
        &header.format_generation.to_le_bytes()
    );
    assert_eq!(&encoded_header[20..24], &header.lane_id.to_le_bytes());
    assert_eq!(
        &encoded_header[24..32],
        &header.session_generation.to_le_bytes()
    );
    assert_eq!(
        &encoded_header[32..40],
        &header.lane_generation.to_le_bytes()
    );
    assert_eq!(&encoded_header[40..48], &header.layout_digest.to_le_bytes());
    assert_eq!(
        &encoded_header[48..56],
        &header.table_sequence.to_le_bytes()
    );
    assert_eq!(
        DirectOfdPinTableHeader::decode_le(&encoded_header).unwrap(),
        header
    );

    let record = DirectOfdPinRecord {
        record_sequence: 0x5254,
        slot_generation: 0x6162_6364_6566_6768,
        state: DirectOfdPinState::Live,
        session_generation: header.session_generation,
        lane_generation: header.lane_generation,
        owner: 0x7172_7374_7576_7778,
        ofd_id: 0x8182_8384_8586_8788,
        file: FileId {
            home_authority: 0x9192_9394,
            home_generation: 0xa1a2_a3a4,
            local_ino: 0xb1b2_b3b4_b5b6_b7b8,
        },
        metadata_segment_generation: 0xc1c2_c3c4_c5c6_c7c8,
        layout_generation: 0xd1d2_d3d4_d5d6_d7d8,
        server_epoch: 0xe1e2_e3e4_e5e6_e7e8,
        layout_epoch: 0xf1f2_f3f4_f5f6_f7f8,
        captured_grace_sequence: 0x0103_0507_090b_0d0f,
        direct_create_lane_id_plus_one: 0,
    };
    let encoded_record = record.encode_le().unwrap();
    assert_eq!(encoded_record.len(), DIRECT_OFD_PIN_RECORD_BYTES);
    assert_eq!(&encoded_record[0..8], &record.record_sequence.to_le_bytes());
    assert_eq!(
        &encoded_record[8..16],
        &record.slot_generation.to_le_bytes()
    );
    assert_eq!(
        &encoded_record[16..24],
        &(record.state as u64).to_le_bytes()
    );
    assert_eq!(
        &encoded_record[24..32],
        &record.session_generation.to_le_bytes()
    );
    assert_eq!(
        &encoded_record[32..40],
        &record.lane_generation.to_le_bytes()
    );
    assert_eq!(&encoded_record[40..48], &record.owner.to_le_bytes());
    assert_eq!(&encoded_record[48..56], &record.ofd_id.to_le_bytes());
    assert_eq!(
        &encoded_record[56..60],
        &record.file.home_authority.to_le_bytes()
    );
    assert_eq!(
        &encoded_record[60..64],
        &record.file.home_generation.to_le_bytes()
    );
    assert_eq!(
        &encoded_record[64..72],
        &record.file.local_ino.to_le_bytes()
    );
    assert_eq!(
        DirectOfdPinRecord::decode_le(&encoded_record).unwrap(),
        record
    );
    let direct_created = DirectOfdPinRecord {
        metadata_segment_generation: 37,
        layout_generation: 42,
        direct_create_lane_id_plus_one: 4,
        ..record
    };
    assert_eq!(
        DirectOfdPinRecord::decode_le(&direct_created.encode_le().unwrap())
            .unwrap()
            .direct_create_dependency()
            .unwrap(),
        Some(
            legofs_common::serving_transport::direct_ofd::DirectOfdCreateDependency {
                lane_id: 3,
                lease_generation: 37,
                record_sequence: 41,
            }
        )
    );

    let mut corrupt_header = encoded_header;
    corrupt_header[40] ^= 1;
    assert!(DirectOfdPinTableHeader::decode_le(&corrupt_header).is_err());

    let mut corrupt_record = encoded_record;
    corrupt_record[80] ^= 1;
    assert!(DirectOfdPinRecord::decode_le(&corrupt_record).is_err());

    // Recompute the checksum after installing an unknown state so this checks
    // state decoding, rather than merely exercising checksum rejection.
    let mut unknown_state = encoded_record;
    unknown_state[16..24].copy_from_slice(&99u64.to_le_bytes());
    let mut checked = [0u8; 104];
    checked[0..8].copy_from_slice(&unknown_state[8..16]);
    checked[8..96].copy_from_slice(&unknown_state[24..112]);
    checked[96..104].copy_from_slice(&unknown_state[120..128]);
    unknown_state[112..120].copy_from_slice(&fabric_checksum(&checked).to_le_bytes());
    assert!(DirectOfdPinRecord::decode_le(&unknown_state).is_err());
}

#[test]
fn direct_ofd_pin_geometry_occupies_only_reserved_client_header_bytes() {
    for protection_granularity in [4096, 64 * 1024] {
        // 76 lanes exercise all 56 cache colors even after production role
        // separation. Constructing the layout performs no backing allocation.
        let layout = ServingRegionLayout::new(
            0,
            2 * 1024 * 1024 * 1024,
            76,
            DEFAULT_LANE_DEPTH,
            protection_granularity,
        )
        .unwrap();
        let mut cache_colors = HashSet::new();
        for lane_id in 0..layout.max_clients {
            let lane = layout.lane(lane_id).unwrap();
            let cache_color = lane.sq_producer_offset - lane.client_writer_offset;
            cache_colors.insert(cache_color);
            assert_eq!(
                lane.direct_ofd_pin_header_offset,
                lane.persist_release_generation_offset + 64
            );
            assert_eq!(
                lane.direct_ofd_pin_records_offset,
                lane.direct_ofd_pin_header_offset + DIRECT_OFD_PIN_HEADER_BYTES as u64
            );
            assert_eq!(
                lane.direct_ofd_pin_records_offset
                    + u64::from(DIRECT_OFD_PIN_SLOTS) * DIRECT_OFD_PIN_RECORD_BYTES as u64,
                lane.sq_entries_offset
            );
            assert_eq!(
                lane.sq_entries_offset - lane.direct_ofd_pin_header_offset,
                3648
            );
            assert!(
                lane.sq_entries_offset <= lane.client_writer_offset + lane.client_writer_length
            );
        }
        assert_eq!(cache_colors.len(), 56);
        assert_eq!(cache_colors.iter().copied().min(), Some(0));
        assert_eq!(cache_colors.iter().copied().max(), Some(55 * 64));
    }
}

#[test]
fn direct_ofd_pin_table_is_bounded_and_reuse_cannot_aba_old_token() {
    let fixture = Fixture::new("direct-ofd-pin-capacity");
    let mut live = Vec::new();
    for slot in 0..DIRECT_OFD_PIN_SLOTS {
        let provisional = fixture
            .client
            .publish_provisional_direct_ofd_pin(
                41,
                u64::from(slot) + 1,
                local_file_id(u64::from(slot) + 10),
                5,
                11,
                13,
                17,
                7,
            )
            .unwrap()
            .unwrap();
        live.push(fixture.client.commit_direct_ofd_pin(provisional).unwrap());
    }
    assert!(fixture
        .client
        .publish_provisional_direct_ofd_pin(41, 999, local_file_id(999), 5, 11, 13, 17, 7)
        .unwrap()
        .is_none());

    let old = live.remove(0);
    fixture.client.release_direct_ofd_pin(old).unwrap();
    let replacement = fixture
        .client
        .publish_provisional_direct_ofd_pin(41, 1000, local_file_id(1000), 5, 11, 13, 17, 7)
        .unwrap()
        .unwrap();
    assert_eq!(replacement.slot_index, old.slot_index);
    assert_eq!(
        replacement.record.slot_generation,
        old.record.slot_generation + 1
    );
    assert!(fixture.client.release_direct_ofd_pin(old).is_err());
    fixture.client.abort_direct_ofd_pin(replacement).unwrap();
    for token in live {
        fixture.client.release_direct_ofd_pin(token).unwrap();
    }

    let lane = fixture.layout.lane(0).unwrap();
    assert_eq!(
        lane.direct_ofd_pin_records_offset
            + u64::from(DIRECT_OFD_PIN_SLOTS) * DIRECT_OFD_PIN_RECORD_BYTES as u64,
        lane.sq_entries_offset
    );
}

#[test]
fn direct_read_epoch_is_reference_counted_until_last_ofd_token_release() {
    let fixture = Fixture::new("direct-read-epoch-refcount");
    let first = fixture.client.enter_direct_metadata_read().unwrap();
    first.capture(17).unwrap();
    let first = first.persist().unwrap();

    let second = fixture.client.enter_direct_metadata_read().unwrap();
    second.capture(19).unwrap();
    let second = second.persist().unwrap();
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (u64::MAX, 17)
    );
    assert!(!fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());

    fixture.client.release_direct_read_epoch(first).unwrap();
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (u64::MAX, 17)
    );
    fixture.client.release_direct_read_epoch(second).unwrap();
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
}

#[test]
fn direct_ro_open_loads_immutable_layout_and_retains_epoch_without_command() {
    let fixture = Fixture::new("direct-ro-open-layout");
    let (_gate, store, reader, _) = initialize_direct_metadata(&fixture);
    let file_id = local_file_id(40);
    let metadata = local_metadata(40, libc::S_IFREG as u32 | 0o640, 3901);
    let range = LogicalRange::new(0, 4096).unwrap();
    let snapshot_entry = LifecycleReadSnapshotEntry {
        range,
        extent_id: 77,
        extent_generation: 5,
        layout_epoch: 12,
        mapping_offset: 2 * 1024 * 1024,
        mapping_length: 2 * 1024 * 1024,
        data_length: 4096,
        data_offset: 4096,
        physical: LifecyclePhysicalRef::LegacyWindow {
            window_id: 77,
            block_index: 0,
        },
        checksum: 0,
        publication: Some(LifecyclePublicationGrant {
            mapping_offset: 4096,
            mapping_length: 2 * 1024 * 1024,
            descriptor_offset: 8192,
        }),
    };
    store
        .publish_batch(&[
            DirectMetadataMutation::InodeWithLayout {
                file: file_id,
                metadata: metadata.clone(),
                layout: Some(DirectFileLayoutSnapshot {
                    file_id,
                    server_epoch: 9,
                    layout_epoch: 12,
                    range_length: 4096,
                    entries: vec![snapshot_entry],
                }),
            },
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(local_file_id(1), b"open").unwrap(),
                target: DirectDentryTarget::Present(file_id),
            },
        ])
        .unwrap();

    let view = match reader.read_open_cold(&fixture.client, "/open").unwrap() {
        DirectFileOpenOutcome::Hit(view) => view,
        other => panic!("unexpected direct open result: {:?}", other),
    };
    assert_eq!(view.metadata, metadata);
    assert_eq!(view.file_id, file_id);
    assert_eq!(view.range_length, 4096);
    assert_eq!(view.entries, vec![snapshot_entry]);
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (u64::MAX, 1)
    );
    fixture
        .client
        .release_direct_read_epoch(view.epoch)
        .unwrap();
    assert_eq!(
        fixture.client.direct_metadata_reader_state().unwrap(),
        (0, 0)
    );
}

#[test]
fn empty_files_at_one_epoch_share_one_immutable_layout_root() {
    let fixture = Fixture::new("direct-empty-layout-sharing");
    let (_gate, store, reader, _) = initialize_direct_metadata(&fixture);
    let first = local_file_id(40);
    let second = local_file_id(41);
    let first_metadata = local_metadata(40, libc::S_IFREG as u32 | 0o640, 0);
    let second_metadata = local_metadata(41, libc::S_IFREG as u32 | 0o640, 0);
    let empty = |file_id| DirectFileLayoutSnapshot {
        file_id,
        server_epoch: 9,
        layout_epoch: 12,
        range_length: 0,
        entries: Vec::new(),
    };
    store
        .publish_batch(&[
            DirectMetadataMutation::InodeWithLayout {
                file: first,
                metadata: first_metadata.clone(),
                layout: Some(empty(first)),
            },
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(local_file_id(1), b"empty-a").unwrap(),
                target: DirectDentryTarget::Present(first),
            },
            DirectMetadataMutation::InodeWithLayout {
                file: second,
                metadata: second_metadata.clone(),
                layout: Some(empty(second)),
            },
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(local_file_id(1), b"empty-b").unwrap(),
                target: DirectDentryTarget::Present(second),
            },
        ])
        .unwrap();

    let audit = store.audit().unwrap();
    assert_eq!(audit.layout_roots, 1);
    assert_eq!(audit.layout_entries, 0);
    assert_eq!(audit.layout_bytes_used, DIRECT_FILE_LAYOUT_ROOT_BYTES);
    for (path, file_id, metadata) in [
        ("/empty-a", first, first_metadata),
        ("/empty-b", second, second_metadata),
    ] {
        let view = match reader.read_open_cold(&fixture.client, path).unwrap() {
            DirectFileOpenOutcome::Hit(view) => view,
            other => panic!("unexpected direct open result: {:?}", other),
        };
        assert_eq!(view.file_id, file_id);
        assert_eq!(view.metadata, metadata);
        assert_eq!(view.server_epoch, 9);
        assert_eq!(view.layout_epoch, 12);
        assert_eq!(view.range_length, 0);
        assert!(view.entries.is_empty());
        fixture
            .client
            .release_direct_read_epoch(view.epoch)
            .unwrap();
    }
}

#[test]
fn layout_enrichment_waits_for_explicit_demand_and_publishes_one_batch() {
    let fixture = Fixture::new("direct-layout-demand-enrichment");
    let (_gate, store, reader, _) = initialize_direct_metadata(&fixture);
    let store = Arc::new(store);
    let file_id = local_file_id(40);
    let metadata = local_metadata(40, libc::S_IFREG as u32 | 0o640, 3901);
    let mut created = metadata.clone();
    created.size = 0;
    let range = LogicalRange::new(0, 4096).unwrap();
    let snapshot_entry = LifecycleReadSnapshotEntry {
        range,
        extent_id: 77,
        extent_generation: 5,
        layout_epoch: 12,
        mapping_offset: 2 * 1024 * 1024,
        mapping_length: 2 * 1024 * 1024,
        data_length: 4096,
        data_offset: 4096,
        physical: LifecyclePhysicalRef::LegacyWindow {
            window_id: 77,
            block_index: 0,
        },
        checksum: 0,
        publication: Some(LifecyclePublicationGrant {
            mapping_offset: 4096,
            mapping_length: 2 * 1024 * 1024,
            descriptor_offset: 8192,
        }),
    };
    let snapshot = DirectFileLayoutSnapshot {
        file_id,
        server_epoch: 9,
        layout_epoch: 12,
        range_length: 4096,
        entries: vec![snapshot_entry],
    };
    store
        .install_layout_resolver(Arc::new(FixedLayoutResolver {
            file: file_id,
            metadata: metadata.clone(),
            snapshot: snapshot.clone(),
        }))
        .unwrap();
    store
        .publish_after_images(&MetadataPublicationBatch {
            metadata_lsn: 0,
            dentries: vec![MetadataDentryAfterImage {
                path: "/async".to_owned(),
                parent: local_metadata(1, libc::S_IFDIR as u32 | 0o755, 0),
                name: b"async".to_vec(),
                child: Some(created.clone()),
            }],
            inodes: vec![created],
        })
        .unwrap();
    store
        .publish_after_images(&MetadataPublicationBatch {
            metadata_lsn: 0,
            dentries: Vec::new(),
            inodes: vec![metadata.clone()],
        })
        .unwrap();

    assert_eq!(store.audit().unwrap().layout_publish_completions, 0);
    assert!(matches!(
        reader.read_open_cold(&fixture.client, "/async").unwrap(),
        DirectFileOpenOutcome::Fallback
    ));
    store.publish_pending_layouts().unwrap();

    let audit = store.audit().unwrap();
    assert_eq!(audit.layout_jobs_enqueued, 2);
    assert_eq!(audit.layout_jobs_dropped, 0);
    assert_eq!(audit.layout_jobs_coalesced, 1);
    assert_eq!(audit.layout_job_batches, 1);
    assert_eq!(audit.layout_jobs_resolved, 1);
    assert_eq!(audit.layout_jobs_stale, 0);
    assert_eq!(audit.layout_publish_completions, 1);
    assert_eq!(audit.layout_publish_failures, 0);

    let view = match reader.read_open_cold(&fixture.client, "/async").unwrap() {
        DirectFileOpenOutcome::Hit(view) => view,
        other => panic!("unexpected direct open result: {:?}", other),
    };
    assert_eq!(view.metadata, metadata);
    assert_eq!(view.entries, snapshot.entries);
    fixture
        .client
        .release_direct_read_epoch(view.epoch)
        .unwrap();
}

#[test]
fn layout_worker_parks_visible_job_until_durable_progress_event() {
    let fixture = Fixture::new("direct-layout-durable-event");
    let (_gate, store, reader, _) = initialize_direct_metadata(&fixture);
    let store = Arc::new(store);
    let file_id = local_file_id(43);
    let metadata = local_metadata(43, libc::S_IFREG as u32 | 0o640, 3901);
    let range = LogicalRange::new(0, 4096).unwrap();
    let snapshot_entry = LifecycleReadSnapshotEntry {
        range,
        extent_id: 79,
        extent_generation: 5,
        layout_epoch: 13,
        mapping_offset: 2 * 1024 * 1024,
        mapping_length: 2 * 1024 * 1024,
        data_length: 4096,
        data_offset: 4096,
        physical: LifecyclePhysicalRef::LegacyWindow {
            window_id: 79,
            block_index: 0,
        },
        checksum: 0,
        publication: Some(LifecyclePublicationGrant {
            mapping_offset: 4096,
            mapping_length: 2 * 1024 * 1024,
            descriptor_offset: 8192,
        }),
    };
    let resolver = Arc::new(GatedLayoutResolver {
        ready: AtomicBool::new(false),
        file: file_id,
        metadata: metadata.clone(),
        snapshot: DirectFileLayoutSnapshot {
            file_id,
            server_epoch: 9,
            layout_epoch: 13,
            range_length: 4096,
            entries: vec![snapshot_entry],
        },
    });
    store.install_layout_resolver(resolver.clone()).unwrap();
    let worker = store.spawn_layout_publisher().unwrap();
    store
        .publish_after_images(&MetadataPublicationBatch {
            metadata_lsn: 1,
            dentries: vec![MetadataDentryAfterImage {
                path: "/durable-event".to_owned(),
                parent: local_metadata(1, libc::S_IFDIR as u32 | 0o755, 0),
                name: b"durable-event".to_vec(),
                child: Some(metadata.clone()),
            }],
            inodes: vec![metadata.clone()],
        })
        .unwrap();

    let visible = store.audit().unwrap();
    assert_eq!(visible.layout_jobs_resolved, 0);
    assert_eq!(visible.layout_jobs_without_layout, 0);
    assert_eq!(visible.layout_publish_completions, 0);
    assert!(matches!(
        reader
            .read_open_cold(&fixture.client, "/durable-event")
            .unwrap(),
        DirectFileOpenOutcome::Fallback
    ));

    resolver.ready.store(true, Ordering::Release);
    store.notify_layout_progress().unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while store.audit().unwrap().layout_publish_completions == 0 {
        assert!(
            Instant::now() < deadline,
            "layout worker did not consume D event"
        );
        std::thread::yield_now();
    }
    let view = match reader
        .read_open_cold(&fixture.client, "/durable-event")
        .unwrap()
    {
        DirectFileOpenOutcome::Hit(view) => view,
        other => panic!("unexpected direct open result: {:?}", other),
    };
    assert_eq!(view.entries, vec![snapshot_entry]);
    fixture
        .client
        .release_direct_read_epoch(view.epoch)
        .unwrap();
    assert_eq!(store.audit().unwrap().layout_worker_runs, 1);

    drop(store);
    worker.join().unwrap();
}

#[test]
fn durable_missing_layout_is_consumed_once_instead_of_retried_on_later_progress() {
    let fixture = Fixture::new("direct-layout-durable-missing");
    let (_gate, store, _reader, _) = initialize_direct_metadata(&fixture);
    let store = Arc::new(store);
    let resolver = Arc::new(MissingLayoutResolver::default());
    store.install_layout_resolver(resolver.clone()).unwrap();
    let worker = store.spawn_layout_publisher().unwrap();
    let metadata = local_metadata(44, libc::S_IFREG as u32 | 0o640, 3901);
    store
        .publish_after_images(&MetadataPublicationBatch {
            metadata_lsn: 1,
            dentries: Vec::new(),
            inodes: vec![metadata],
        })
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(1);
    // Resolution and classification update separate audit critical sections.
    // Only the classification counter proves the missing-layout path completed.
    while store.audit().unwrap().layout_jobs_without_layout == 0 {
        assert!(Instant::now() < deadline, "layout worker did not run");
        std::thread::yield_now();
    }
    let first = store.audit().unwrap();
    assert_eq!(first.layout_jobs_resolved, 1);
    assert_eq!(first.layout_jobs_without_layout, 1);
    assert_eq!(resolver.attempts.load(Ordering::Relaxed), 1);

    store.notify_layout_progress().unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while store.audit().unwrap().layout_worker_runs == first.layout_worker_runs {
        assert!(
            Instant::now() < deadline,
            "layout worker did not consume later D event"
        );
        std::thread::yield_now();
    }
    assert_eq!(store.audit().unwrap().layout_jobs_resolved, 1);
    assert_eq!(resolver.attempts.load(Ordering::Relaxed), 1);

    drop(store);
    worker.join().unwrap();
    // The run counter marks entry, not completion. Joining prevents a late
    // redundant resolve from escaping the assertion above.
    assert_eq!(resolver.attempts.load(Ordering::Relaxed), 1);
}

#[test]
fn stale_layout_enrichment_cannot_overwrite_a_newer_inode() {
    let fixture = Fixture::new("direct-layout-stale-enrichment");
    let (_gate, store, reader, _) = initialize_direct_metadata(&fixture);
    let file_id = local_file_id(41);
    let old = local_metadata(41, libc::S_IFREG as u32 | 0o640, 3901);
    let mut current = old.clone();
    current.size = 4096;
    current.mtime += 1;
    current.ctime += 1;
    let range = LogicalRange::new(0, 4096).unwrap();
    store
        .publish_batch(&[
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(local_file_id(1), b"stale").unwrap(),
                target: DirectDentryTarget::Present(file_id),
            },
            DirectMetadataMutation::Inode {
                file: file_id,
                metadata: old.clone(),
                layout_root: 0,
            },
        ])
        .unwrap();
    store
        .publish_batch(&[DirectMetadataMutation::Inode {
            file: file_id,
            metadata: current.clone(),
            layout_root: 0,
        }])
        .unwrap();
    store
        .publish_batch(&[DirectMetadataMutation::InodeLayoutIfCurrent {
            file: file_id,
            metadata: old,
            layout: DirectFileLayoutSnapshot {
                file_id,
                server_epoch: 9,
                layout_epoch: 12,
                range_length: 4096,
                entries: vec![LifecycleReadSnapshotEntry {
                    range,
                    extent_id: 78,
                    extent_generation: 5,
                    layout_epoch: 12,
                    mapping_offset: 2 * 1024 * 1024,
                    mapping_length: 2 * 1024 * 1024,
                    data_length: 4096,
                    data_offset: 4096,
                    physical: LifecyclePhysicalRef::LegacyWindow {
                        window_id: 78,
                        block_index: 0,
                    },
                    checksum: 0,
                    publication: Some(LifecyclePublicationGrant {
                        mapping_offset: 4096,
                        mapping_length: 2 * 1024 * 1024,
                        descriptor_offset: 8192,
                    }),
                }],
            },
        }])
        .unwrap();

    assert_eq!(store.audit().unwrap().layout_jobs_stale, 1);
    assert_eq!(
        reader.read_cold(&fixture.client, "/stale").unwrap(),
        DirectMetadataReadOutcome::Hit(current)
    );
    assert!(matches!(
        reader.read_open_cold(&fixture.client, "/stale").unwrap(),
        DirectFileOpenOutcome::Fallback
    ));
}

#[test]
fn two_authorities_exchange_frames_only_on_directed_cxl_lanes() {
    let path = std::env::temp_dir().join(format!(
        "legofs-authority-mesh-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let partition_length = 256 * 1024 * 1024;
    let left_layout =
        ServingRegionLayout::new(0, partition_length, 24, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let right_layout = ServingRegionLayout::new(
        partition_length,
        partition_length,
        24,
        DEFAULT_LANE_DEPTH,
        4096,
    )
    .unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(partition_length * 2).unwrap();
    drop(file);

    let left_mapping = Arc::new(
        FabricRegionMapping::open(
            &path,
            left_layout.region_offset,
            left_layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let right_mapping = Arc::new(
        FabricRegionMapping::open(
            &path,
            right_layout.region_offset,
            right_layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let left_owner = ServingRegionOwner::initialize(
        Arc::clone(&left_mapping),
        left_layout,
        3,
        left_layout.layout_digest(),
    )
    .unwrap();
    let right_owner = ServingRegionOwner::initialize(
        Arc::clone(&right_mapping),
        right_layout,
        3,
        right_layout.layout_digest(),
    )
    .unwrap();
    let zero_to_one = right_layout.authority_internal_lane_id(0, 1).unwrap();
    let one_to_zero = left_layout.authority_internal_lane_id(1, 0).unwrap();
    right_owner
        .initialize_lane(zero_to_one, ServingLaneRole::AUTHORITY_INTERNAL, 11, 13)
        .unwrap();
    left_owner
        .initialize_lane(one_to_zero, ServingLaneRole::AUTHORITY_INTERNAL, 11, 17)
        .unwrap();

    let zero_client = ClientLane::open(
        Arc::clone(&right_mapping),
        right_layout,
        zero_to_one,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        right_layout.layout_digest(),
        11,
        13,
    )
    .unwrap();
    let one_authority = AuthorityLane::open(
        Arc::clone(&right_mapping),
        right_layout,
        zero_to_one,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        right_layout.layout_digest(),
        11,
        13,
    )
    .unwrap();
    let one_client = ClientLane::open(
        Arc::clone(&left_mapping),
        left_layout,
        one_to_zero,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        left_layout.layout_digest(),
        11,
        17,
    )
    .unwrap();
    let zero_authority = AuthorityLane::open(
        Arc::clone(&left_mapping),
        left_layout,
        one_to_zero,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        left_layout.layout_digest(),
        11,
        17,
    )
    .unwrap();

    for (client, authority, request_id, op_id, body) in [
        (
            &zero_client,
            &one_authority,
            1,
            101,
            b"prepare-0-1".as_slice(),
        ),
        (
            &one_client,
            &zero_authority,
            2,
            102,
            b"prepare-1-0".as_slice(),
        ),
    ] {
        client
            .submit(
                ServingSqe {
                    opcode: 1,
                    flags: 0,
                    format_generation: 3,
                    session_generation: 11,
                    lane_generation: if request_id == 1 { 13 } else { 17 },
                    request_id,
                    op_id,
                    body_len: body.len() as u32,
                    response_capacity: RESPONSE_CELL_BYTES as u32,
                },
                body,
            )
            .unwrap();
        let pending = authority.poll_request().unwrap().unwrap();
        assert_eq!(pending.body, body);
        authority
            .complete(&pending, CompletionDisposition::Completed, 0, 0, b"receipt")
            .unwrap();
        let completion = client.poll_completion().unwrap().unwrap();
        assert_eq!(completion.response, b"receipt");
        assert_eq!(
            client.sequence_snapshot().unwrap(),
            LaneSequenceSnapshot {
                sq_produced: 1,
                sq_consumed: 1,
                cq_produced: 1,
                cq_consumed: 1,
            }
        );
    }
    drop((left_owner, right_owner));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn shared_atomic_access_is_aligned_range_checked_and_visible_between_mappings() {
    let fixture = Fixture::new("atomic");
    let offset = fixture.layout.lane(0).unwrap().sq_producer_offset;
    fixture
        .client
        .mapping()
        .store_u64(offset, 41, std::sync::atomic::Ordering::Release)
        .unwrap();
    assert_eq!(
        fixture
            .authority
            .mapping()
            .load_u64(offset, std::sync::atomic::Ordering::Acquire)
            .unwrap(),
        41
    );
    assert!(fixture
        .client
        .mapping()
        .load_u64(offset + 1, std::sync::atomic::Ordering::Acquire)
        .is_err());
    assert!(fixture
        .client
        .mapping()
        .load_u64(
            fixture.layout.region_length,
            std::sync::atomic::Ordering::Acquire
        )
        .is_err());
}

#[test]
fn lane_wraps_and_does_not_reuse_request_cell_before_cq_consumption() {
    let fixture = Fixture::new("wrap");
    for sequence in 0..DEFAULT_LANE_DEPTH {
        let body = [sequence as u8; 31];
        fixture
            .client
            .submit(
                request(sequence as u64 + 1, 1000 + sequence as u64, 31),
                &body,
            )
            .unwrap();
    }
    assert_eq!(
        fixture
            .client
            .submit(request(100, 2000, 1), &[1])
            .unwrap_err(),
        ServingTransportError::SubmissionQueueFull
    );

    for sequence in 0..DEFAULT_LANE_DEPTH {
        let pending = fixture.authority.poll_request().unwrap().unwrap();
        assert_eq!(pending.absolute_sequence, sequence as u64);
        assert_eq!(pending.body, vec![sequence as u8; 31]);
        fixture
            .authority
            .complete(
                &pending,
                CompletionDisposition::Completed,
                0,
                31,
                &[sequence as u8; 3],
            )
            .unwrap();
    }
    assert_eq!(
        fixture
            .client
            .submit(request(100, 2000, 1), &[1])
            .unwrap_err(),
        ServingTransportError::SubmissionQueueFull
    );
    for sequence in 0..DEFAULT_LANE_DEPTH {
        let completion = fixture.client.poll_completion().unwrap().unwrap();
        assert_eq!(completion.absolute_sequence, sequence as u64);
        assert_eq!(completion.response, vec![sequence as u8; 3]);
    }
    assert_eq!(
        fixture.client.submit(request(100, 2000, 1), &[1]).unwrap(),
        DEFAULT_LANE_DEPTH as u64
    );
}

#[test]
fn quiescent_lane_snapshot_proves_both_sides_advanced() {
    let fixture = Fixture::new("sequence-snapshot");
    assert_eq!(
        fixture.client.sequence_snapshot().unwrap(),
        LaneSequenceSnapshot::default()
    );

    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    assert_eq!(
        fixture.client.sequence_snapshot().unwrap(),
        LaneSequenceSnapshot {
            sq_produced: 1,
            sq_consumed: 0,
            cq_produced: 0,
            cq_consumed: 0,
        }
    );

    let pending = fixture.authority.poll_request().unwrap().unwrap();
    fixture
        .authority
        .complete(&pending, CompletionDisposition::Completed, 0, 2, b"ok")
        .unwrap();
    assert_eq!(
        fixture.client.sequence_snapshot().unwrap(),
        LaneSequenceSnapshot {
            sq_produced: 1,
            sq_consumed: 1,
            cq_produced: 1,
            cq_consumed: 0,
        }
    );

    fixture.client.poll_completion().unwrap().unwrap();
    assert_eq!(
        fixture.client.sequence_snapshot().unwrap(),
        LaneSequenceSnapshot {
            sq_produced: 1,
            sq_consumed: 1,
            cq_produced: 1,
            cq_consumed: 1,
        }
    );
}

#[test]
fn clean_retirement_waits_for_cq_consumption_and_never_reuses_the_lane() {
    let fixture = Fixture::new("clean-retirement");
    fixture.client.submit(request(1, 101, 3), b"req").unwrap();
    let pending = fixture.authority.poll_request().unwrap().unwrap();
    fixture
        .authority
        .complete(&pending, CompletionDisposition::Completed, 0, 2, b"ok")
        .unwrap();
    assert!(!fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());

    fixture.client.poll_completion().unwrap().unwrap();
    assert!(fixture
        .owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    assert_eq!(
        fixture
            .owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 8, 10),
        Err(ServingTransportError::Protocol)
    );
    assert_eq!(
        ClientLane::open(
            Arc::new(
                FabricRegionMapping::open(
                    &fixture.path,
                    fixture.layout.region_offset,
                    fixture.layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap()
            ),
            fixture.layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
        )
        .unwrap_err(),
        ServingTransportError::GenerationMismatch
    );
}

#[test]
fn authority_timing_evidence_is_published_in_authority_owned_header() {
    let fixture = Fixture::new("timing-evidence");
    let expected = LaneAuthorityTimingSnapshot {
        sqe_consumed: 11,
        cqe_published: 10,
        authority_queue_wait_ns: 101,
        successful_request_poll_ns: 151,
        dispatcher_backend_ns: 202,
        completion_publication_wait_ns: 252,
        cqe_publish_ns: 303,
    };
    fixture.authority.publish_timing_evidence(expected).unwrap();
    assert_eq!(
        fixture.client.authority_timing_snapshot().unwrap(),
        expected
    );
}

#[test]
fn authority_checks_cq_credit_before_consuming_sq_and_generations_fail_closed() {
    // This corruption injection overwrites the authority-owned shared cursor
    // behind the authority's back, so exercise the retained legacy A/B path.
    // The owned path proves capacity at its local reservation boundary and
    // validates the shared cut at attach/retire instead.
    let fixture = Fixture::new_with_mode("credit", LaneCursorMode::LegacyShared);
    fixture.client.submit(request(1, 2, 1), &[9]).unwrap();
    let lane = fixture.layout.lane(0).unwrap();
    fixture
        .authority
        .mapping()
        .store_u64(
            lane.cq_producer_offset,
            DEFAULT_LANE_DEPTH as u64,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    assert_eq!(
        fixture.authority.poll_request().unwrap_err(),
        ServingTransportError::CompletionQueueFull
    );
    assert_eq!(
        fixture
            .authority
            .mapping()
            .load_u64(
                lane.sq_consumer_offset,
                std::sync::atomic::Ordering::Acquire
            )
            .unwrap(),
        0
    );

    assert_eq!(
        ClientLane::open(
            Arc::new(
                FabricRegionMapping::open(
                    &fixture.path,
                    fixture.layout.region_offset,
                    fixture.layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap()
            ),
            fixture.layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            10,
        )
        .unwrap_err(),
        ServingTransportError::GenerationMismatch
    );
    assert_eq!(
        ClientLane::open(
            Arc::new(
                FabricRegionMapping::open(
                    &fixture.path,
                    fixture.layout.region_offset,
                    fixture.layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap()
            ),
            fixture.layout,
            0,
            ServingLaneRole::AUTHORITY_INTERNAL,
            3,
            0x1122_3344,
            7,
            9,
        )
        .unwrap_err(),
        ServingTransportError::GenerationMismatch
    );
}

#[test]
fn bootstrap_codec_is_bounded_and_binds_identity_region_and_layout() {
    use legofs_common::fabric::{
        FabricCapabilities, FabricEndpoint, FabricKind, FabricRegionId, FabricSession,
        FABRIC_PROTOCOL_VERSION,
    };
    let fixture = Fixture::new("bootstrap");
    let region_id = FabricRegionId::derive_from_local_path(&fixture.path).unwrap();
    let request = ServingBootstrapRequest {
        requested_authority: 0,
        lane_role: ServingLaneRole::CLIENT_FS,
        endpoint_id: 1,
        process_id: 99,
        exec_incarnation: 1234,
        format_generation: 3,
        layout_digest: fixture.layout.layout_digest(),
        region_id,
        endpoint: FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner: 77,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![region_id],
            capabilities: FabricCapabilities::SHARED_REGION,
        },
    };
    let encoded = encode_bootstrap_request(&request).unwrap();
    assert_eq!(decode_bootstrap_request(&encoded).unwrap(), request);
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(decode_bootstrap_request(&trailing).is_err());

    let session = FabricSession {
        session_id: 5,
        client_owner: 77,
        server_owner: 0,
        protocol_version: FABRIC_PROTOCOL_VERSION,
        server_epoch: 1,
        kind: FabricKind::Cxl,
        selected_region: Some(region_id),
        capabilities: FabricCapabilities::SHARED_REGION,
        region_size: fixture.layout.region_length,
        trusted_local_path: None,
        lease_epoch: 1,
        client_partition: None,
        server_partition: None,
        staging_slot_size: 0,
    };
    let response = ServingBootstrapResponse::accepted(
        session,
        fixture.layout,
        1,
        ServingLaneRole::CLIENT_FS,
        3,
        7,
        9,
    );
    let encoded = encode_bootstrap_response(&response).unwrap();
    assert_eq!(decode_bootstrap_response(&encoded).unwrap(), response);
}

fn namespace_publisher(
    fixture: &Fixture,
    authority: u32,
    manifest: &legofs_common::namespace::NamespaceManifest,
) -> (
    CxlServingGate,
    CxlDirectMetadataStore,
    CxlDirectMetadataReader,
) {
    let mapping = fixture.client.mapping_arc();
    let gate =
        CxlServingGate::initialize_genesis(mapping.clone(), fixture.layout, authority, 3, 1, 1, 1)
            .unwrap();
    gate.transition(gate.current().unwrap(), ServingGateState::Serving, 1)
        .unwrap();
    let store = CxlDirectMetadataStore::initialize_namespace(
        mapping.clone(),
        fixture.layout,
        authority,
        1,
        manifest.clone(),
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(mapping, fixture.layout, authority, 3).unwrap();
    (gate, store, reader)
}

#[test]
fn namespace_direct_component_and_inode_use_distinct_authorities() {
    use legofs_common::namespace::NamespaceManifest;
    use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
    let manifest = NamespaceManifest::new([7; 16], 3, &[0, 1]).unwrap();
    let names = Fixture::new("namespace-names");
    let home = Fixture::new("namespace-home");
    let (_ng, store, reader) = namespace_publisher(&names, 0, &manifest);
    let (_hg, inode_store, inode_reader) = namespace_publisher(&home, 1, &manifest);
    let parent = FileId {
        home_authority: 1,
        home_generation: 3,
        local_ino: 10,
    };
    let child = FileId {
        home_authority: 1,
        home_generation: 3,
        local_ino: 11,
    };
    let name = (0..100)
        .map(|n| format!("child-{n}"))
        .find(|n| manifest.route(parent, n.as_bytes()).unwrap().authority == 0)
        .unwrap();
    let key = DentryKey::new(parent, name.as_bytes()).unwrap();
    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key: key.clone(),
            target: DirectDentryTarget::Present(child),
        }])
        .unwrap();
    let mut metadata = local_metadata(11, libc::S_IFREG as u32 | 0o640, 127);
    metadata.home_authority = Some(1);
    metadata.home_generation = 3;
    inode_store
        .publish_batch(&[DirectMetadataMutation::Inode {
            file: child,
            metadata,
            layout_root: 0,
        }])
        .unwrap();
    assert_eq!(
        reader
            .lookup_component(&names.client, &manifest, parent, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Hit(child)
    );
    let record = match inode_reader
        .read_namespace_inode(&home.client, &manifest, child)
        .unwrap()
    {
        DirectNamespaceRead::Hit(record) => record,
        other => panic!("unexpected inode outcome: {:?}", other),
    };
    assert_eq!(record.file_id, child);
    assert_eq!(reader.audit().inode_record_loads, 0);
    assert_eq!(inode_reader.audit().dentry_cell_loads, 0);
    assert!(reader
        .read_namespace_inode(&names.client, &manifest, child)
        .is_err());
    assert!(reader
        .lookup_component(&home.client, &manifest, parent, name.as_bytes())
        .is_err());
    let foreign = NamespaceManifest::new([8; 16], 3, &[0, 1]).unwrap();
    assert_eq!(
        reader
            .lookup_component(&names.client, &foreign, parent, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
    assert!(matches!(
        reader.read_cold(&names.client, "/anything").unwrap(),
        DirectMetadataReadOutcome::Fallback(_)
    ));
    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key,
            target: DirectDentryTarget::Tombstone,
        }])
        .unwrap();
    assert_eq!(
        reader
            .lookup_component(&names.client, &manifest, parent, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::NotFound
    );
    assert_eq!(names.client.direct_metadata_reader_state().unwrap(), (0, 0));
}

#[test]
fn namespace_direct_publication_rejects_wrong_owner_and_future_cut() {
    use legofs_common::namespace::NamespaceManifest;
    use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
    let manifest = NamespaceManifest::new([7; 16], 3, &[0, 1]).unwrap();
    let fixture = Fixture::new("namespace-cut");
    let (gate, store, reader) = namespace_publisher(&fixture, 0, &manifest);
    let parent = manifest.root();
    let child = local_file_id(2);
    let names: Vec<_> = (0..100).map(|n| format!("file-{n}")).collect();
    let owned = names
        .iter()
        .find(|n| manifest.route(parent, n.as_bytes()).unwrap().authority == 0)
        .unwrap();
    let other = names
        .iter()
        .find(|n| manifest.route(parent, n.as_bytes()).unwrap().authority == 1)
        .unwrap();
    let root_offset = fixture.layout.metadata_anchor_offset;
    let sequence = fixture
        .client
        .mapping()
        .load_u64(root_offset, Ordering::Acquire)
        .unwrap();
    assert!(store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key: DentryKey::new(parent, other.as_bytes()).unwrap(),
            target: DirectDentryTarget::Present(child)
        }])
        .is_err());
    assert_eq!(
        fixture
            .client
            .mapping()
            .load_u64(root_offset, Ordering::Acquire)
            .unwrap(),
        sequence
    );
    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key: DentryKey::new(parent, owned.as_bytes()).unwrap(),
            target: DirectDentryTarget::Present(child),
        }])
        .unwrap();
    let published = fixture
        .client
        .mapping()
        .load_u64(root_offset, Ordering::Acquire)
        .unwrap();
    fixture
        .client
        .mapping()
        .store_u64(root_offset, sequence, Ordering::Release)
        .unwrap();
    assert_eq!(
        reader
            .lookup_component(&fixture.client, &manifest, parent, owned.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
    assert_eq!(reader.audit().unstable_read_retries, 0);
    fixture
        .client
        .mapping()
        .store_u64(root_offset, published, Ordering::Release)
        .unwrap();
    assert_eq!(
        reader
            .lookup_component(&fixture.client, &manifest, parent, owned.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Hit(child)
    );
    // Closing the gate cannot turn the existing dentry into a valid miss.
    gate.transition(
        gate.current().unwrap(),
        ServingGateState::AdmissionClosed,
        1,
    )
    .unwrap();
    assert_eq!(
        reader
            .lookup_component(&fixture.client, &manifest, parent, owned.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
}

#[test]
fn namespace_rebuild_publishes_recovered_identity_index_only_before_serving() {
    use legofs_common::namespace::{
        DentryUpdate, InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal,
        NamespaceManifest,
    };
    use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
    let fixture = Fixture::new("namespace-rebuild");
    let manifest = NamespaceManifest::new([7; 16], 3, &[0, 1]).unwrap();
    let root = manifest.root();
    let child = FileId {
        home_authority: 1,
        home_generation: 3,
        local_ino: 2,
    };
    let name = (0..100)
        .map(|n| format!("recovered-{n}"))
        .find(|n| manifest.route(root, n.as_bytes()).unwrap().authority == 0)
        .unwrap();
    let wal = fixture.path.with_extension("namespace.wal");
    let mut journal = NamespaceJournal::create_new(&wal, manifest.clone(), 0).unwrap();
    let mut metadata = Metadata::new_dir(0o755, 0, 0, 0);
    metadata.ino = root.local_ino;
    metadata.home_authority = Some(0);
    metadata.home_generation = 3;
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![DentryUpdate {
                after_is_directory: false,
                modified_at: 1,
                parent: root,
                name: name.as_bytes().to_vec(),
                expected_version: None,
                after: Some(child),
            }],
            inodes: vec![InodeUpdate {
                file: root,
                expected_version: None,
                after: Some(NamespaceInode {
                    symlink_target: None,
                    metadata,
                    parent: Some(root),
                    control_epoch: 1,
                }),
            }],
        })
        .unwrap();
    drop(journal);
    let recovered = NamespaceJournal::open(&wal, manifest.clone(), 0).unwrap();
    let mapping = fixture.client.mapping_arc();
    let gate =
        CxlServingGate::initialize_genesis(mapping.clone(), fixture.layout, 0, 3, 1, 1, 1).unwrap();
    let mut store = CxlDirectMetadataStore::initialize_namespace(
        mapping.clone(),
        fixture.layout,
        0,
        1,
        manifest.clone(),
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(mapping, fixture.layout, 0, 3).unwrap();
    store.rebuild_namespace(recovered.state().unwrap()).unwrap();
    assert_eq!(
        reader
            .lookup_component(&fixture.client, &manifest, root, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
    gate.transition(gate.current().unwrap(), ServingGateState::Serving, 1)
        .unwrap();
    assert_eq!(
        reader
            .lookup_component(&fixture.client, &manifest, root, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Hit(child)
    );
    assert!(matches!(
        reader
            .read_namespace_inode(&fixture.client, &manifest, root)
            .unwrap(),
        DirectNamespaceRead::Hit(_)
    ));
    assert!(store.rebuild_namespace(recovered.state().unwrap()).is_err());
    gate.transition(
        gate.current().unwrap(),
        ServingGateState::AdmissionClosed,
        1,
    )
    .unwrap();
    assert!(store.rebuild_namespace(recovered.state().unwrap()).is_err());
    drop(recovered);
    std::fs::remove_file(wal).unwrap();
}

#[test]
fn namespace_rebuild_failure_disables_runtime_publication() {
    use legofs_common::namespace::{
        InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceManifest, NamespaceShard,
    };
    use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
    let fixture = Fixture::new("namespace-rebuild-failure");
    let manifest = NamespaceManifest::new([7; 16], 3, &[0]).unwrap();
    let mut shard = NamespaceShard::new(manifest.clone(), 0).unwrap();
    let root = manifest.root();
    let too_large = fixture.layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES + 1;
    let mut updates = Vec::new();
    for (file, is_root) in [
        (root, true),
        (
            FileId {
                local_ino: too_large,
                ..root
            },
            false,
        ),
    ] {
        let mut metadata = if is_root {
            Metadata::new_dir(0o755, 0, 0, 0)
        } else {
            Metadata::new_file(0o644, 0, 0, 0)
        };
        metadata.ino = file.local_ino;
        metadata.home_authority = Some(0);
        metadata.home_generation = 3;
        updates.push(InodeUpdate {
            file,
            expected_version: None,
            after: Some(NamespaceInode {
                symlink_target: None,
                metadata,
                parent: is_root.then_some(root),
                control_epoch: 1,
            }),
        });
    }
    shard
        .replay(
            1,
            &NamespaceBatch {
                control: None,
                truncate: None,
                dentries: vec![],
                inodes: updates,
            },
        )
        .unwrap();
    let mapping = fixture.client.mapping_arc();
    let gate =
        CxlServingGate::initialize_genesis(mapping.clone(), fixture.layout, 0, 3, 1, 1, 1).unwrap();
    let mut store = CxlDirectMetadataStore::initialize_namespace(
        mapping.clone(),
        fixture.layout,
        0,
        1,
        manifest.clone(),
    )
    .unwrap();
    assert!(store.rebuild_namespace(&shard).is_err());
    let reader = CxlDirectMetadataReader::open(mapping, fixture.layout, 0, 3).unwrap();
    // Even a mistaken later gate transition must not expose a failed rebuild.
    gate.transition(gate.current().unwrap(), ServingGateState::Serving, 1)
        .unwrap();
    assert_eq!(
        reader
            .read_namespace_inode(&fixture.client, &manifest, root)
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
}
