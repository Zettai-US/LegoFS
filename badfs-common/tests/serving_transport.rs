use std::fs::OpenOptions;
use std::sync::Arc;

use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::serving_transport::abi::{
    CompletionDisposition, ServingCqe, ServingSqe, SERVING_CQE_BYTES, SERVING_SQE_BYTES,
};
use badfs_common::serving_transport::bootstrap::{
    decode_bootstrap_request, decode_bootstrap_response, encode_bootstrap_request,
    encode_bootstrap_response, ServingBootstrapRequest, ServingBootstrapResponse, ServingLaneRole,
};
use badfs_common::serving_transport::lane::{
    AuthorityLane, ClientLane, LaneAuthorityTimingSnapshot, LaneSequenceSnapshot,
    ServingRegionOwner, ServingTransportError,
};
use badfs_common::serving_transport::layout::{
    ServingRegionLayout, DEFAULT_LANE_DEPTH, REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES,
    TXN_DURABLE_JOURNAL_BYTES,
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
        let client = ClientLane::open(
            client_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
        )
        .unwrap();
        let authority = AuthorityLane::open(
            authority_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            0x1122_3344,
            7,
            9,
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
        layout.data_pool_offset
    );
    assert_eq!(layout.txn_journal_offset % (2 * 1024 * 1024), 0);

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
        layout.data_pool_offset
    );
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
        dispatcher_backend_ns: 202,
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
    let fixture = Fixture::new("credit");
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
    use badfs_common::fabric::{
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
