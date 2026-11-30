use std::fs::OpenOptions;
use std::sync::Arc;
use std::time::Duration;

use legofs_common::cred::Cred;
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::serving_transport::abi::ServingSqe;
use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::clean_restart::{
    CleanDurablePrefixCut, CleanRestartAuthorization, CleanStopCertificate, CxlCleanRestartStore,
};
use legofs_common::serving_transport::durable_journal::CxlDurableJournal;
use legofs_common::serving_transport::gate::ServingGateState;
use legofs_common::serving_transport::internal::{
    decode_internal, encode_internal, AuthorityInternalOp, AuthorityInternalResponse, FileId,
    MarkerSegmentDescriptor, TxId,
};
use legofs_common::serving_transport::lane::ClientLane;
use legofs_common::serving_transport::layout::{
    ServingRegionLayout, DEFAULT_LANE_DEPTH, RESPONSE_CELL_BYTES,
};
use legofs_common::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain,
};
use legofs_server::authority_transaction::AuthorityTransactionStore;
use legofs_server::cxl_serving::CxlServingAuthority;
use legofs_server::internal_dispatcher::AuthorityInternalDispatcher;
use legofs_server::{BackendKind, LegofsServer, ServerConfig};

#[test]
fn transport_only_authority_opens_client_lanes_with_a_runtime_gate() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-transport-only-{}-{}",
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
    let authority = CxlServingAuthority::initialize_transport_only(
        Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        1,
        0,
        1,
        1,
        1,
        2,
    )
    .unwrap();
    assert_eq!(
        authority.serving_gate_snapshot().unwrap().state,
        ServingGateState::AdmissionClosed
    );
    authority.publish_genesis_serving().unwrap();
    authority
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            7,
            9,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .unwrap();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn transport_only_quiesces_completions_only_at_range_persist_boundaries() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-transport-quiescence-{}-{}",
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
    let authority = CxlServingAuthority::initialize_transport_only(
        Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        1,
        0,
        1,
        1,
        1,
        2,
    )
    .unwrap();
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    authority.publish_genesis_serving().unwrap();
    for lane_id in 0..2 {
        authority
            .register_lane(
                lane_id,
                ServingLaneRole::CLIENT_FS,
                7 + u64::from(lane_id),
                9 + u64::from(lane_id),
                server.for_connection_for_test(),
            )
            .unwrap();
    }
    let progress = authority.spawn_progress();
    let open_lane = |lane_id: u32| {
        ClientLane::open(
            Arc::new(
                FabricRegionMapping::open(
                    &path,
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            ),
            layout,
            lane_id,
            ServingLaneRole::CLIENT_FS,
            1,
            layout.layout_digest(),
            7 + u64::from(lane_id),
            9 + u64::from(lane_id),
        )
        .unwrap()
    };
    let lane0 = open_lane(0);
    let lane1 = open_lane(1);
    let submit_read = |lane: &ClientLane, lane_id: u32, request_id: u64| {
        let op = FsOp::ReadMetadata {
            path: "/".to_owned(),
        };
        let body = encode_op(&op).unwrap();
        lane.submit(
            ServingSqe {
                opcode: op.opcode(),
                flags: 0,
                format_generation: 1,
                session_generation: 7 + u64::from(lane_id),
                lane_generation: 9 + u64::from(lane_id),
                request_id,
                op_id: 1 << 63 | request_id,
                body_len: body.len() as u32,
                response_capacity: RESPONSE_CELL_BYTES as u32,
            },
            &body,
        )
        .unwrap();
    };
    submit_read(&lane0, 0, 1);
    submit_read(&lane1, 1, 2);

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if lane0.sequence_snapshot().unwrap().cq_produced == 1
                && lane1.sequence_snapshot().unwrap().cq_produced == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(lane0.poll_completion().unwrap().is_some());
    let second = lane1.poll_completion().unwrap().unwrap();
    assert!(matches!(
        decode_response(&second.response).unwrap(),
        FsResponse::MetadataOption(Some(_))
    ));

    // Leave one already-published completion outstanding. A physical
    // persistence entrant must close new publication, wait for this client
    // consumption edge, and keep later completions unpublished until its
    // provider guard is dropped.
    submit_read(&lane0, 0, 3);
    tokio::time::timeout(Duration::from_secs(2), async {
        while lane0.sequence_snapshot().unwrap().cq_produced != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let admission = authority.range_persist_admission();
    let (acquired_tx, acquired_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let persistence = std::thread::spawn(move || {
        let guard = admission.enter().unwrap();
        acquired_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        drop(guard);
    });
    assert!(matches!(
        acquired_rx.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(lane0.poll_completion().unwrap().is_some());
    acquired_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    submit_read(&lane1, 1, 4);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(lane1.sequence_snapshot().unwrap().cq_produced, 1);
    release_tx.send(()).unwrap();

    let fourth = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(completion) = lane1.poll_completion().unwrap() {
                break completion;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        decode_response(&fourth.response).unwrap(),
        FsResponse::MetadataOption(Some(_))
    ));
    persistence.join().unwrap();
    progress.abort();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn persistence_handoff_waits_for_lane_drain_and_does_not_stop_peer_lane() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-persistence-handoff-{}-{}",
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
    let authority =
        CxlServingAuthority::initialize_transport_only(open_mapping(), layout, 1, 0, 1, 1, 1, 2)
            .unwrap();
    authority.publish_genesis_serving().unwrap();
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    for lane_id in 0..2 {
        authority
            .register_lane(
                lane_id,
                ServingLaneRole::CLIENT_FS,
                7 + u64::from(lane_id),
                9 + u64::from(lane_id),
                server.for_connection_for_test(),
            )
            .unwrap();
    }
    let open_lane = |lane_id: u32| {
        ClientLane::open(
            open_mapping(),
            layout,
            lane_id,
            ServingLaneRole::CLIENT_FS,
            1,
            layout.layout_digest(),
            7 + u64::from(lane_id),
            9 + u64::from(lane_id),
        )
        .unwrap()
    };
    let lane0 = open_lane(0);
    let lane1 = open_lane(1);
    let submit_read = |lane: &ClientLane, lane_id: u32, request_id: u64| {
        let operation = FsOp::ReadMetadata {
            path: "/".to_owned(),
        };
        let body = encode_op(&operation).unwrap();
        lane.submit(
            ServingSqe {
                opcode: operation.opcode(),
                flags: 0,
                format_generation: 1,
                session_generation: 7 + u64::from(lane_id),
                lane_generation: 9 + u64::from(lane_id),
                request_id,
                op_id: 1 << 63 | request_id,
                body_len: body.len() as u32,
                response_capacity: RESPONSE_CELL_BYTES as u32,
            },
            &body,
        )
        .unwrap();
    };

    // Deliberately forge the request word while one SQE is outstanding. This
    // models a racing/misbehaving client and proves the authority never turns
    // busy or unbalanced state into a grant.
    submit_read(&lane0, 0, 1);
    lane0
        .mapping()
        .store_u64(
            layout.lane(0).unwrap().persist_request_generation_offset,
            1,
            std::sync::atomic::Ordering::Release,
        )
        .unwrap();
    let progress = authority.spawn_progress();
    tokio::time::timeout(Duration::from_secs(2), async {
        while lane0.sequence_snapshot().unwrap().cq_produced != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!lane0.observe_persistence_grant(1).unwrap());
    assert!(lane0.poll_completion().unwrap().is_some());

    tokio::time::timeout(Duration::from_secs(2), async {
        while !lane0.observe_persistence_grant(1).unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // A granted lane is not polled, while a peer lane continues normally.
    submit_read(&lane1, 1, 2);
    let peer_completion = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(completion) = lane1.poll_completion().unwrap() {
                break completion;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        decode_response(&peer_completion.response).unwrap(),
        FsResponse::MetadataOption(Some(_))
    ));

    lane0.release_persistence_handoff(1).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while authority.counters().handoff_releases != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    submit_read(&lane0, 0, 3);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if lane0.poll_completion().unwrap().is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let counters = authority.counters();
    assert_eq!(counters.handoff_requests, 1);
    assert_eq!(counters.handoff_grants, 1);
    assert_eq!(counters.handoff_releases, 1);
    assert!(counters.handoff_drain_wait_ns > 0);
    assert_eq!(counters.rejected, 0);

    progress.abort();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn fixed_authority_progress_dispatches_a_shared_region_request() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-authority-{}-{}",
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
    let authority = CxlServingAuthority::initialize_genesis(
        Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        1,
        0,
        5,
        7,
        11,
        2,
    )
    .unwrap();
    assert_eq!(
        authority.serving_gate_snapshot().unwrap().state,
        ServingGateState::AdmissionClosed
    );
    assert!(matches!(
        authority.register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            7,
            9,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        ),
        Err(legofs_server::cxl_serving::CxlAuthorityError::AdmissionClosed)
    ));
    let serving = authority.publish_genesis_serving().unwrap();
    assert_eq!(serving.state, ServingGateState::Serving);
    assert!(authority
        .register_lane(
            1,
            ServingLaneRole::AUTHORITY_INTERNAL,
            8,
            10,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .is_err());
    authority
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            7,
            9,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .unwrap();
    let progress = authority.spawn_progress();
    let client_lane = ClientLane::open(
        Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        1,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let op = FsOp::CreateMetadata {
        cred: Cred::root(),
        path: "/progress".to_owned(),
        metadata: Metadata::new_file(0o644, 0, 0, 1),
    };
    let body = encode_op(&op).unwrap();
    client_lane
        .submit(
            ServingSqe {
                opcode: op.opcode(),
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
    let completion = loop {
        if let Some(completion) = client_lane.poll_completion().unwrap() {
            break completion;
        }
        tokio::task::yield_now().await;
    };
    assert!(matches!(
        decode_response(&completion.response).unwrap(),
        FsResponse::MetadataResult(Ok(_))
    ));
    let release = FsOp::ReleaseOwner {
        owner: 17,
        never_mapped_arena_op_ids: Vec::new(),
    };
    let body = encode_op(&release).unwrap();
    client_lane
        .submit(
            ServingSqe {
                opcode: release.opcode(),
                flags: 0,
                format_generation: 1,
                session_generation: 7,
                lane_generation: 9,
                request_id: 2,
                op_id: 1 << 63 | 2,
                body_len: body.len() as u32,
                response_capacity: RESPONSE_CELL_BYTES as u32,
            },
            &body,
        )
        .unwrap();
    let completion = loop {
        if let Some(completion) = client_lane.poll_completion().unwrap() {
            break completion;
        }
        tokio::task::yield_now().await;
    };
    assert!(matches!(
        decode_response(&completion.response).unwrap(),
        FsResponse::Unit(Ok(()))
    ));
    assert_eq!(authority.retire_clean_client_lanes().unwrap(), (1, 0));
    let closed = authority.close_serving_admission().unwrap();
    assert_eq!(closed.state, ServingGateState::AdmissionClosed);
    let quiescence = authority.clean_quiescence().unwrap();
    assert_eq!(quiescence.retired_client_lanes, 1);
    assert_eq!(quiescence.active_client_lanes, 0);
    assert_eq!(quiescence.busy_non_recovery_lanes, 0);
    assert_eq!(quiescence.unbalanced_non_recovery_lanes, 0);
    let restart_mapping = Arc::new(
        FabricRegionMapping::open(
            &path,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let restart_store =
        CxlCleanRestartStore::open(Arc::clone(&restart_mapping), layout, 0, 1).unwrap();
    let certificate = CleanStopCertificate::seal(
        closed,
        RecoveryCheckpoint {
            identity: RecoveryControlIdentity {
                authority: 0,
                serving_incarnation: 5,
            },
            data_domain: RecoveryDataDomain::Lifecycle,
            metadata_lsn: 1,
            data_lsn: 0,
            lifecycle_lsn: 1,
        },
        CleanDurablePrefixCut {
            log_stream_generation: 1,
            durable_seq: 0,
            anchor_generation: 1,
            digest: [0x5a; 32],
        },
        1,
        0,
        7,
        11,
        1,
    )
    .unwrap();
    restart_store.persist_certificate(certificate).unwrap();
    let authorization = CleanRestartAuthorization::seal(
        &certificate,
        6,
        closed.publication_generation + 2,
        8,
        13,
        1,
        17,
    )
    .unwrap();
    restart_store.persist_authorization(authorization).unwrap();
    let stopped = authority.publish_clean_stopped(closed).unwrap();
    assert_eq!(stopped.state, ServingGateState::CleanStopped);
    assert!(authority
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            8,
            10,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .is_err());
    let successor =
        CxlServingAuthority::open_clean_successor(restart_mapping, layout, 1, 0, 6, 8, 13, 2)
            .unwrap();
    assert_eq!(
        successor.serving_gate_snapshot().unwrap().state,
        ServingGateState::Recovering
    );
    successor.publish_recovered_successor().unwrap();
    successor
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            8,
            10,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .unwrap();
    // A clean successor must also admit a descriptor that was never used by
    // the old authority. It is safe only when the complete descriptor/header
    // state is still pristine zero.
    successor
        .register_lane(
            1,
            ServingLaneRole::CLIENT_FS,
            9,
            11,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .unwrap();
    assert_eq!(authority.counters().completed, 2);
    progress.abort();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn authority_internal_lane_executes_durable_prepare_and_commit() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-internal-authority-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let layout =
        ServingRegionLayout::new(0, 256 * 1024 * 1024, 24, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(256 * 1024 * 1024).unwrap();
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
    let authority =
        CxlServingAuthority::initialize_genesis(Arc::clone(&mapping), layout, 3, 1, 7, 11, 13, 2)
            .unwrap();
    let journal = CxlDurableJournal::open(
        Arc::clone(&mapping),
        layout.txn_journal_offset,
        layout.txn_journal_length,
        1,
        3,
        5,
    )
    .unwrap();
    let participant_journals = std::collections::BTreeMap::from([(1, journal.reader())]);
    let store = Arc::new(
        AuthorityTransactionStore::open(
            1,
            3,
            5,
            7,
            MarkerSegmentDescriptor {
                authority: 1,
                format_generation: 3,
                segment_generation: 5,
                region_offset: layout.marker_segment_offset,
                length: layout.marker_segment_length,
            },
            Some(Arc::clone(&mapping)),
            journal,
            participant_journals,
        )
        .unwrap(),
    );
    let lane_id = layout.authority_internal_lane_id(0, 1).unwrap();
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    authority
        .register_internal_lane(
            lane_id,
            11,
            13,
            AuthorityInternalDispatcher::new(Arc::clone(&store), server.clone()),
        )
        .unwrap();
    authority.publish_genesis_serving().unwrap();
    let progress = authority.spawn_progress();
    let client = ClientLane::open(
        Arc::clone(&mapping),
        layout,
        lane_id,
        ServingLaneRole::AUTHORITY_INTERNAL,
        3,
        layout.layout_digest(),
        11,
        13,
    )
    .unwrap();
    let txid = TxId {
        coordinator_authority: 0,
        coordinator_generation: 2,
        sequence: 3,
    };
    let digest = [0x5a; 32];
    let prepare = AuthorityInternalOp::Prepare {
        txid,
        participant_authority: 1,
        participants: vec![1],
        origin_serving_incarnation: 7,
        mutation_digest: digest,
        namespace_intent: None,
        coordinator_marker: None,
        namespace_publication: None,
        cred: None,
    };
    let prepared = submit_internal(&client, &prepare, 1).await;
    let prepared = match prepared {
        AuthorityInternalResponse::Prepared(Ok(prepared)) => prepared,
        response => panic!("unexpected PREPARE response: {response:?}"),
    };
    let commit = AuthorityInternalOp::Commit {
        txid,
        mutation_digest: digest,
        dependencies: vec![prepared.receipt],
    };
    assert_eq!(
        submit_internal(&client, &commit, 2).await,
        AuthorityInternalResponse::Unit(Ok(()))
    );
    assert_eq!(store.durable_prefix(), 2);
    assert_eq!(authority.counters().completed, 2);
    assert_eq!(
        client.sequence_snapshot().unwrap().sq_produced,
        client.sequence_snapshot().unwrap().cq_consumed
    );
    progress.abort();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn authority_progress_transfers_unlinked_cxl_pin_into_open_set_by_file_id() {
    let region_path = std::env::temp_dir().join(format!(
        "legofs-cxl-ofd-reap-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let data_dir = region_path.with_extension("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let layout =
        ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&region_path)
        .unwrap();
    file.set_len(layout.region_length).unwrap();
    drop(file);

    let authority = CxlServingAuthority::initialize_transport_only(
        Arc::new(
            FabricRegionMapping::open(
                &region_path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        1,
        0,
        1,
        1,
        1,
        2,
    )
    .unwrap();
    authority.publish_genesis_serving().unwrap();
    let mut config = ServerConfig::memory_for_test();
    config.backend_kind = BackendKind::Memory;
    config.data_dir = Some(data_dir.clone());
    config.lifecycle_blob = true;
    config.lifecycle_trace_path = Some(data_dir.join("lifecycle-trace.jsonl"));
    config.lifecycle_run_id = "cxl-ofd-reap".to_owned();
    config.wal_enabled = true;
    let server = LegofsServer::new(&config);
    authority
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            7,
            9,
            server.for_connection_for_test(),
        )
        .unwrap();
    let progress = authority.spawn_progress();
    let lane = ClientLane::open(
        Arc::new(
            FabricRegionMapping::open(
                &region_path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        ),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        1,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();

    let created = submit_fs(
        &lane,
        FsOp::CreateMetadata {
            cred: Cred::root(),
            path: "/pinned".to_owned(),
            metadata: Metadata::new_file(0o644, 0, 0, 1),
        },
        1,
        1,
        7,
        9,
    )
    .await;
    let metadata = match created {
        FsResponse::MetadataResult(Ok(metadata)) => metadata,
        other => panic!("unexpected create response: {other:?}"),
    };
    let file = FileId {
        home_authority: 0,
        home_generation: 1,
        local_ino: metadata.ino,
    };
    let provisional = lane
        .publish_provisional_direct_ofd_pin(41, 73, file, 1, 1, 1, 1, 1)
        .unwrap()
        .unwrap();
    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::MaterializeDirectOfdPin {
                owner: provisional.record.owner,
                ofd_id: provisional.record.ofd_id,
                file: provisional.record.file,
                lane_id: provisional.lane_id,
                slot_index: provisional.slot_index,
                slot_generation: provisional.record.slot_generation,
            },
            2,
            1,
            7,
            9,
        )
        .await,
        FsResponse::Unit(Err(_))
    ));
    let live = lane.commit_direct_ofd_pin(provisional).unwrap();

    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::RemoveMetadata {
                cred: Cred::root(),
                path: "/pinned".to_owned(),
                exhausted_direct_mutation: None,
            },
            3,
            1,
            7,
            9,
        )
        .await,
        FsResponse::Unit(Ok(()))
    ));
    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::ReadMetadataByInode {
                file_id: file.local_ino,
            },
            4,
            1,
            7,
            9,
        )
        .await,
        FsResponse::MetadataOption(Some(metadata)) if metadata.nlink == 0
    ));

    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::MaterializeDirectOfdPin {
                owner: live.record.owner,
                ofd_id: live.record.ofd_id,
                file: live.record.file,
                lane_id: live.lane_id,
                slot_index: live.slot_index,
                slot_generation: live.record.slot_generation,
            },
            5,
            1,
            7,
            9,
        )
        .await,
        FsResponse::Unit(Ok(()))
    ));

    lane.release_direct_ofd_pin(live).unwrap();
    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::ReadMetadataByInode {
                file_id: file.local_ino,
            },
            6,
            1,
            7,
            9,
        )
        .await,
        FsResponse::MetadataOption(Some(metadata)) if metadata.nlink == 0
    ));
    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::ClosePath {
                cred: Cred::root(),
                owner: live.record.owner,
                ofd_id: live.record.ofd_id,
                path: "/pinned".to_owned(),
                file_id: Some(file.local_ino),
            },
            7,
            1,
            7,
            9,
        )
        .await,
        FsResponse::Unit(Ok(()))
    ));
    assert!(matches!(
        submit_fs(
            &lane,
            FsOp::ReadMetadataByInode {
                file_id: file.local_ino,
            },
            8,
            1,
            7,
            9,
        )
        .await,
        FsResponse::MetadataOption(None)
    ));

    progress.abort();
    drop(server);
    let _ = std::fs::remove_file(region_path);
    let _ = std::fs::remove_dir_all(data_dir);
}

async fn submit_internal(
    lane: &ClientLane,
    operation: &AuthorityInternalOp,
    sequence: u64,
) -> AuthorityInternalResponse {
    let body = encode_internal(operation).unwrap();
    lane.submit(
        ServingSqe {
            opcode: operation.opcode(),
            flags: 0,
            format_generation: 3,
            session_generation: 11,
            lane_generation: 13,
            request_id: sequence,
            op_id: (1 << 63) | sequence,
            body_len: body.len() as u32,
            response_capacity: RESPONSE_CELL_BYTES as u32,
        },
        &body,
    )
    .unwrap();
    loop {
        if let Some(completion) = lane.poll_completion().unwrap() {
            return decode_internal(&completion.response).unwrap();
        }
        tokio::task::yield_now().await;
    }
}

async fn submit_fs(
    lane: &ClientLane,
    operation: FsOp,
    sequence: u64,
    format_generation: u32,
    session_generation: u64,
    lane_generation: u64,
) -> FsResponse {
    let body = encode_op(&operation).unwrap();
    lane.submit(
        ServingSqe {
            opcode: operation.opcode(),
            flags: 0,
            format_generation,
            session_generation,
            lane_generation,
            request_id: sequence,
            op_id: (1 << 63) | sequence,
            body_len: body.len() as u32,
            response_capacity: RESPONSE_CELL_BYTES as u32,
        },
        &body,
    )
    .unwrap();
    loop {
        if let Some(completion) = lane.poll_completion().unwrap() {
            return decode_response(&completion.response).unwrap();
        }
        tokio::task::yield_now().await;
    }
}
