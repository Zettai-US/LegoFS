use std::fs::OpenOptions;
use std::sync::Arc;

use legofs_client::cxl_serving::{CxlServingClient, ServingCallError, ServingClient};
use legofs_common::cred::Cred;
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::fs_ops::{decode_op, encode_response, opcode, FsOp, FsResponse};
use legofs_common::lifecycle::{
    ExtentLifecycleState, LifecycleAudit, LifecycleAuditExtentStatesPage, LifecyclePhysicalRef,
    LifecyclePublicationGrant, LifecycleReadSnapshotEntry, LogicalRange,
    LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::rpc::LegofsService;
use legofs_common::serving_transport::abi::CompletionDisposition;
use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataReader, CxlDirectMetadataStore, DirectDentryTarget, DirectFileLayoutSnapshot,
    DirectMetadataFallbackReason, DirectMetadataMutation, DirectPathComponent,
    DirectPinnedFileOpenOutcome,
};
use legofs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use legofs_common::serving_transport::internal::{DentryKey, FileId};
use legofs_common::serving_transport::lane::{AuthorityLane, ClientLane, ServingRegionOwner};
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use legofs_server::cxl_serving::CxlServingAuthority;
use legofs_server::dispatcher::CxlFsDispatcher;
use legofs_server::{LegofsServer, ServerConfig};

const DIRECT_FORMAT_GENERATION: u32 = 10;

#[tokio::test]
async fn concurrent_large_directory_walks_use_distinct_bounded_snapshots() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-directory-pages-{}-{}",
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
    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        1,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let client_lane = ClientLane::open(
        Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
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
    let authority_lane = AuthorityLane::open(
        owner_mapping,
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        1,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    LegofsService::create_metadata(
        server.clone(),
        tarpc::context::Context::current(),
        Cred::root(),
        "/large".into(),
        Metadata::new_dir(0o755, 0, 0, 1),
    )
    .await
    .unwrap();
    for index in 0..2500 {
        LegofsService::create_metadata(
            server.clone(),
            tarpc::context::Context::current(),
            Cred::root(),
            format!("/large/file-with-a-long-name-{index:05}"),
            Metadata::new_file(0o644, 0, 0, 1),
        )
        .await
        .unwrap();
    }
    let expected = LegofsService::read_dirents(
        server.clone(),
        tarpc::context::Context::current(),
        "/large".into(),
    )
    .await;
    let pages = expected
        .data
        .len()
        .div_ceil(legofs_common::fs_ops::DIRECTORY_PAGE_BYTES);
    assert!(pages > 1);
    let dispatcher = CxlFsDispatcher::new(server);
    let progress = tokio::spawn(async move {
        for _ in 0..2 * pages {
            let pending = loop {
                if let Some(pending) = authority_lane.poll_request().unwrap() {
                    break pending;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(pending.sqe.opcode, opcode::READ_DIRENTS_PAGE);
            let response = dispatcher
                .dispatch(pending.sqe.opcode, &pending.body)
                .await
                .unwrap();
            authority_lane
                .complete(&pending, CompletionDisposition::Completed, 0, 0, &response)
                .unwrap();
        }
    });
    let client = CxlServingClient::from_lane(client_lane);
    let (first, second) = tokio::join!(
        client.read_dirents("/large".into()),
        client.read_dirents("/large".into())
    );
    assert_eq!(first.unwrap().data, expected.data);
    assert_eq!(second.unwrap().data, expected.data);
    progress.await.unwrap();
    assert_eq!(client.counters().sqe_submitted, (2 * pages) as u64);
    assert_eq!(client.counters().cqe_consumed, (2 * pages) as u64);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn client_call_crosses_shared_lane_and_legacy_only_call_fails_closed_without_tcp() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-client-{}-{}",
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
    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        1,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let client_lane = ClientLane::open(
        Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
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
    let authority_lane = AuthorityLane::open(
        owner_mapping,
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        1,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let dispatcher = CxlFsDispatcher::new(LegofsServer::new(&ServerConfig::memory_for_test()));
    let progress = tokio::spawn(async move {
        for _ in 0..2 {
            let pending = loop {
                if let Some(pending) = authority_lane.poll_request().unwrap() {
                    break pending;
                }
                tokio::task::yield_now().await;
            };
            let response = dispatcher
                .dispatch(pending.sqe.opcode, &pending.body)
                .await
                .unwrap();
            authority_lane
                .complete(&pending, CompletionDisposition::Completed, 0, 0, &response)
                .unwrap();
        }
    });
    let client = Arc::new(CxlServingClient::from_lane(client_lane));
    let created = client
        .call(FsOp::CreateMetadata {
            cred: Cred::root(),
            path: "/file".to_owned(),
            metadata: Metadata::new_file(0o644, 0, 0, 1),
        })
        .await
        .unwrap();
    assert!(matches!(created, FsResponse::MetadataResult(Ok(_))));
    let read = client
        .call(FsOp::ReadMetadata {
            path: "/file".to_owned(),
        })
        .await
        .unwrap();
    assert!(matches!(read, FsResponse::MetadataOption(Some(_))));
    progress.await.unwrap();
    let counters = client.counters();
    assert_eq!(counters.sqe_submitted, 2);
    assert_eq!(counters.cqe_consumed, 2);
    let evidence = client.evidence(0).unwrap();
    assert_eq!(evidence.authority_id, 0);
    assert_eq!(evidence.lane_id, 0);
    assert_eq!(evidence.sqe_submitted, 2);
    assert_eq!(evidence.cqe_consumed, 2);
    assert_eq!(evidence.shared_sequences.sq_produced, 2);
    assert_eq!(evidence.shared_sequences.sq_consumed, 2);
    assert_eq!(evidence.shared_sequences.cq_produced, 2);
    assert_eq!(evidence.shared_sequences.cq_consumed, 2);
    assert_eq!(evidence.dispatches_by_opcode.get(&1), Some(&1));
    assert_eq!(evidence.dispatches_by_opcode.get(&2), Some(&1));
    assert_eq!(evidence.transport_fallbacks_after_cxl_ready, 0);

    // Historical layout/block/staging methods are deliberately absent from
    // the CXL product vocabulary.  Accidentally reaching one must fail before
    // publishing another SQE; it must never select the legacy tarpc adapter.
    let serving = ServingClient::Cxl(Arc::clone(&client));
    assert_eq!(
        serving
            .ensure_file_layout(tarpc::context::Context::current(), "/file".to_owned())
            .await
            .unwrap_err(),
        ServingCallError::Unsupported
    );
    let rejected = client.evidence(0).unwrap();
    assert_eq!(rejected.sqe_submitted, 2);
    assert_eq!(rejected.cqe_consumed, 2);
    assert_eq!(rejected.unsupported_serving_calls_after_cxl_ready, 1);
    assert_eq!(rejected.filesystem_tcp_requests_after_cxl_ready, 0);
    assert_eq!(rejected.legacy_tarpc_calls_after_cxl_ready, 0);
    assert_eq!(rejected.blob_tcp_bytes_after_cxl_ready, 0);
    assert_eq!(rejected.transport_fallbacks_after_cxl_ready, 0);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn lifecycle_audit_summary_is_atomic_and_full_audit_reassembles_bounded_pages() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-audit-pages-{}-{}",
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
    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        1,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let client_lane = ClientLane::open(
        Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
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
    let authority_lane = AuthorityLane::open(
        owner_mapping,
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        1,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let total = LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS as usize + 1;
    let progress = tokio::spawn(async move {
        for step in 0..4 {
            let pending = loop {
                if let Some(pending) = authority_lane.poll_request().unwrap() {
                    break pending;
                }
                tokio::task::yield_now().await;
            };
            let operation = decode_op(&pending.body).unwrap();
            let response = match (step, operation) {
                (0 | 1, FsOp::LifecycleAuditSummary) => {
                    let mut audit = LifecycleAudit::default();
                    audit.audit_snapshot_id = 18 + step;
                    audit.server_epoch = 7;
                    audit.layout_epoch = 11;
                    audit.namespace_epoch = 13;
                    audit.metadata_lsn = 17;
                    FsResponse::LifecycleAuditResult(Ok(audit))
                }
                (
                    2,
                    FsOp::LifecycleAuditExtentStatesPage {
                        audit_snapshot_id: 19,
                        after_extent_id: None,
                        limit: LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
                    },
                ) => FsResponse::LifecycleAuditExtentStatesPageResult(Ok(
                    LifecycleAuditExtentStatesPage {
                        audit_snapshot_id: 19,
                        server_epoch: 7,
                        layout_epoch: 11,
                        namespace_epoch: 13,
                        metadata_lsn: 17,
                        total_extent_states: total,
                        extent_states: (1..=u64::from(LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS))
                            .map(|extent_id| (extent_id, ExtentLifecycleState::Free))
                            .collect(),
                        next_after_extent_id: Some(u64::from(LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS)),
                    },
                )),
                (
                    3,
                    FsOp::LifecycleAuditExtentStatesPage {
                        audit_snapshot_id: 19,
                        after_extent_id: Some(after),
                        limit: LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS,
                    },
                ) if after == u64::from(LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS) => {
                    FsResponse::LifecycleAuditExtentStatesPageResult(Ok(
                        LifecycleAuditExtentStatesPage {
                            audit_snapshot_id: 19,
                            server_epoch: 7,
                            layout_epoch: 11,
                            namespace_epoch: 13,
                            metadata_lsn: 17,
                            total_extent_states: total,
                            extent_states: std::iter::once((
                                after + 1,
                                ExtentLifecycleState::Published,
                            ))
                            .collect(),
                            next_after_extent_id: None,
                        },
                    ))
                }
                unexpected => panic!("unexpected audit request: {:?}", unexpected),
            };
            let response = encode_response(&response).unwrap();
            authority_lane
                .complete(&pending, CompletionDisposition::Completed, 0, 0, &response)
                .unwrap();
        }
    });

    let client = Arc::new(CxlServingClient::from_lane(client_lane));
    let serving = ServingClient::Cxl(Arc::clone(&client));
    let summary = serving
        .lifecycle_audit_summary(tarpc::context::Context::current())
        .await
        .unwrap()
        .unwrap();
    assert!(summary.extent_states.is_empty());
    let audit = serving
        .lifecycle_audit(tarpc::context::Context::current())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(audit.extent_states.len(), total);
    assert_eq!(
        audit.extent_states.get(&(total as u64)),
        Some(&ExtentLifecycleState::Published)
    );
    progress.await.unwrap();
    let evidence = client.evidence(0).unwrap();
    assert_eq!(evidence.sqe_submitted, 4);
    assert_eq!(evidence.cqe_consumed, 4);
    assert_eq!(
        evidence
            .dispatches_by_opcode
            .get(&opcode::LIFECYCLE_AUDIT_SUMMARY),
        Some(&2)
    );
    assert_eq!(
        evidence
            .dispatches_by_opcode
            .get(&opcode::LIFECYCLE_AUDIT_EXTENT_STATES_PAGE),
        Some(&2)
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn cold_direct_metadata_elides_all_commands_and_observes_unlink() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-direct-metadata-client-{}-{}",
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

    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let gate = CxlServingGate::initialize_genesis(
        Arc::clone(&owner_mapping),
        layout,
        0,
        DIRECT_FORMAT_GENERATION,
        11,
        13,
        17,
    )
    .unwrap();
    let closed = gate.current().unwrap();
    gate.transition(closed, ServingGateState::Serving, 11)
        .unwrap();
    let root = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 1,
    };
    let child = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 2,
    };
    let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
    metadata.ino = child.local_ino;
    let store = CxlDirectMetadataStore::initialize(
        Arc::clone(&owner_mapping),
        layout,
        0,
        DIRECT_FORMAT_GENERATION,
        11,
        root,
    )
    .unwrap();
    store
        .register_path(&[DirectPathComponent {
            parent: root,
            name: b"file".to_vec(),
            child,
            child_metadata: Some(metadata.clone()),
            layout_root: 0,
        }])
        .unwrap()
        .unwrap();

    let client_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let client_lane = ClientLane::open(
        Arc::clone(&client_mapping),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let reader =
        CxlDirectMetadataReader::open(client_mapping, layout, 0, DIRECT_FORMAT_GENERATION).unwrap();
    let client = CxlServingClient::from_lane_with_direct_metadata_for_test(
        client_lane,
        reader,
        layout.metadata_dentry_length as usize / 128,
    );

    assert_eq!(
        client.read_metadata("/file".to_owned()).await.unwrap(),
        Some(metadata.clone())
    );
    assert_eq!(client.counters().sqe_submitted, 0);
    assert_eq!(
        client.read_metadata("/file".to_owned()).await.unwrap(),
        Some(metadata)
    );
    assert_eq!(client.counters().sqe_submitted, 0);

    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key: DentryKey::new(root, b"file").unwrap(),
            target: DirectDentryTarget::Tombstone,
        }])
        .unwrap();
    assert_eq!(
        client.read_metadata("/file".to_owned()).await.unwrap(),
        None
    );
    assert_eq!(client.counters().sqe_submitted, 0);

    let evidence = client.evidence(0).unwrap();
    assert!(evidence.direct_metadata_capability);
    assert_eq!(evidence.direct_metadata_attempts, 3);
    assert_eq!(evidence.direct_metadata_no_hint, 3);
    assert_eq!(evidence.direct_metadata_cold_attempts, 3);
    assert_eq!(evidence.direct_metadata_cold_hits, 2);
    assert_eq!(evidence.direct_metadata_cold_not_found_hits, 1);
    assert_eq!(evidence.direct_metadata_cold_fallbacks, 0);
    assert_eq!(evidence.direct_metadata_fallback_commands, 0);
    assert!(evidence.direct_metadata_fallback_reasons.is_empty());
    assert_eq!(evidence.direct_metadata_hits, 2);
    assert_eq!(evidence.direct_metadata_not_found_hits, 1);
    assert_eq!(evidence.direct_metadata_commands_elided, 3);
    assert_eq!(evidence.dispatches_by_opcode.get(&2), None);
    assert_eq!(evidence.filesystem_tcp_requests_after_cxl_ready, 0);

    let authority_lane = AuthorityLane::open(
        Arc::clone(&owner_mapping),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let current = gate.current().unwrap();
    gate.transition(current, ServingGateState::AdmissionClosed, 11)
        .unwrap();
    let progress = tokio::spawn(async move {
        let pending = loop {
            if let Some(pending) = authority_lane.poll_request().unwrap() {
                break pending;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(pending.sqe.opcode, opcode::READ_METADATA);
        let response = encode_response(&FsResponse::MetadataOption(None)).unwrap();
        authority_lane
            .complete(&pending, CompletionDisposition::Completed, 0, 0, &response)
            .unwrap();
    });
    assert_eq!(
        client.read_metadata("/file".to_owned()).await.unwrap(),
        None
    );
    progress.await.unwrap();
    let fallback = client.evidence(0).unwrap();
    assert_eq!(fallback.direct_metadata_cold_fallbacks, 1);
    assert_eq!(fallback.direct_metadata_fallback_commands, 1);
    assert_eq!(
        fallback
            .direct_metadata_fallback_reasons
            .get(DirectMetadataFallbackReason::GateUnavailable.as_str()),
        Some(&1)
    );
    assert_eq!(fallback.dispatches_by_opcode.get(&2), Some(&1));
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn direct_ro_open_and_ofd_pin_release_publish_no_sqe() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-direct-open-client-{}-{}",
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

    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let gate = CxlServingGate::initialize_genesis(
        Arc::clone(&owner_mapping),
        layout,
        0,
        DIRECT_FORMAT_GENERATION,
        11,
        13,
        17,
    )
    .unwrap();
    let closed = gate.current().unwrap();
    gate.transition(closed, ServingGateState::Serving, 11)
        .unwrap();

    let root = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 1,
    };
    let child = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 2,
    };
    let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
    metadata.ino = child.local_ino;
    metadata.size = 3901;
    let entry = LifecycleReadSnapshotEntry {
        range: LogicalRange::new(0, 4096).unwrap(),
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
    let store = CxlDirectMetadataStore::initialize(
        Arc::clone(&owner_mapping),
        layout,
        0,
        DIRECT_FORMAT_GENERATION,
        11,
        root,
    )
    .unwrap();
    store
        .publish_batch(&[
            DirectMetadataMutation::InodeWithLayout {
                file: child,
                metadata: metadata.clone(),
                layout: Some(DirectFileLayoutSnapshot {
                    file_id: child,
                    server_epoch: 9,
                    layout_epoch: 12,
                    range_length: 4096,
                    entries: vec![entry],
                }),
            },
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(root, b"file").unwrap(),
                target: DirectDentryTarget::Present(child),
            },
        ])
        .unwrap();

    let client_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let client_lane = ClientLane::open(
        Arc::clone(&client_mapping),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let reader =
        CxlDirectMetadataReader::open(client_mapping, layout, 0, DIRECT_FORMAT_GENERATION).unwrap();
    let client = Arc::new(CxlServingClient::from_lane_with_direct_metadata_for_test(
        client_lane,
        reader,
        layout.metadata_dentry_length as usize / 128,
    ));
    let serving = ServingClient::Cxl(Arc::clone(&client));

    let provisional = match serving
        .direct_open_ro("/file".to_owned(), 41, 73)
        .await
        .unwrap()
    {
        DirectPinnedFileOpenOutcome::Hit(view) => {
            assert_eq!(view.proof.metadata, metadata);
            assert_eq!(view.proof.entries, vec![entry]);
            view.pin
        }
        other => panic!("unexpected direct open outcome: {:?}", other),
    };
    assert_eq!(client.counters().sqe_submitted, 0);
    assert!(!owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    let live = serving.commit_direct_ofd_pin(provisional).unwrap();
    assert!(!owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());
    serving.release_direct_ofd_pin(live).unwrap();
    assert_eq!(client.counters().sqe_submitted, 0);
    assert!(owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap());

    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn live_direct_ofd_pin_materializes_by_file_id_on_same_cxl_lane() {
    let path = std::env::temp_dir().join(format!(
        "legofs-cxl-direct-pin-materialize-{}-{}",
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

    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let authority = CxlServingAuthority::initialize_transport_only(
        Arc::clone(&owner_mapping),
        layout,
        DIRECT_FORMAT_GENERATION,
        0,
        11,
        13,
        17,
        2,
    )
    .unwrap();
    authority.publish_genesis_serving().unwrap();

    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    let metadata = LegofsService::create_metadata(
        server.clone(),
        tarpc::context::Context::current(),
        Cred::root(),
        "/file".to_owned(),
        Metadata::new_file(0o644, 0, 0, 1),
    )
    .await
    .unwrap();
    let root = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 1,
    };
    let child = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: metadata.ino,
    };
    let store = Arc::new(
        CxlDirectMetadataStore::initialize(
            Arc::clone(&owner_mapping),
            layout,
            0,
            DIRECT_FORMAT_GENERATION,
            11,
            root,
        )
        .unwrap(),
    );
    server
        .install_direct_metadata_store_for_integration(Arc::clone(&store))
        .unwrap();
    store
        .publish_batch(&[
            DirectMetadataMutation::InodeWithLayout {
                file: child,
                metadata: metadata.clone(),
                layout: Some(DirectFileLayoutSnapshot {
                    file_id: child,
                    server_epoch: 9,
                    layout_epoch: 12,
                    range_length: 4096,
                    entries: vec![LifecycleReadSnapshotEntry {
                        range: LogicalRange::new(0, 4096).unwrap(),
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
                    }],
                }),
            },
            DirectMetadataMutation::Dentry {
                key: DentryKey::new(root, b"file").unwrap(),
                target: DirectDentryTarget::Present(child),
            },
        ])
        .unwrap();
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

    let client_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let lane = ClientLane::open(
        Arc::clone(&client_mapping),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let reader =
        CxlDirectMetadataReader::open(client_mapping, layout, 0, DIRECT_FORMAT_GENERATION).unwrap();
    let cxl = Arc::new(CxlServingClient::from_lane_with_direct_metadata_for_test(
        lane,
        reader,
        layout.metadata_dentry_length as usize / 128,
    ));
    let serving = ServingClient::Cxl(Arc::clone(&cxl));
    let provisional = match serving
        .direct_open_ro("/file".to_owned(), 41, 73)
        .await
        .unwrap()
    {
        DirectPinnedFileOpenOutcome::Hit(view) => view.pin,
        other => panic!("unexpected direct open outcome: {:?}", other),
    };
    assert_eq!(cxl.counters().sqe_submitted, 0);
    let live = serving.commit_direct_ofd_pin(provisional).unwrap();
    serving
        .materialize_direct_ofd_pin(live)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cxl.counters().sqe_submitted, 1);
    serving.release_direct_ofd_pin(live).unwrap();
    serving
        .lock_acquire_by_inode(
            tarpc::context::Context::current(),
            Cred::root(),
            41,
            73,
            child.local_ino,
            legofs_common::locks::LockKind::Shared,
            legofs_common::locks::LockScope::Whole,
            true,
        )
        .await
        .unwrap()
        .unwrap();
    serving
        .close_path(
            tarpc::context::Context::current(),
            Cred::root(),
            41,
            73,
            "/file".to_owned(),
            Some(child.local_ino),
        )
        .await
        .unwrap()
        .unwrap();
    let evidence = cxl.evidence(0).unwrap();
    assert_eq!(evidence.dispatches_by_opcode.get(&66), Some(&1));
    assert_eq!(evidence.transport_fallbacks_after_cxl_ready, 0);

    progress.abort();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn identity_namespace_client_reads_components_without_commands_or_fallback() {
    use legofs_common::serving_transport::direct_metadata::DirectNamespaceRead;
    let path = std::env::temp_dir().join(format!(
        "legofs-namespace-client-{}-{}",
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

    let owner_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner = ServingRegionOwner::initialize(
        Arc::clone(&owner_mapping),
        layout,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
        .unwrap();
    let gate = CxlServingGate::initialize_genesis(
        Arc::clone(&owner_mapping),
        layout,
        0,
        DIRECT_FORMAT_GENERATION,
        11,
        13,
        17,
    )
    .unwrap();
    let closed = gate.current().unwrap();
    gate.transition(closed, ServingGateState::Serving, 11)
        .unwrap();
    let root = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 1,
    };
    let child = FileId {
        home_authority: 0,
        home_generation: DIRECT_FORMAT_GENERATION,
        local_ino: 2,
    };
    let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
    metadata.ino = child.local_ino;
    metadata.home_authority = Some(0);
    metadata.home_generation = DIRECT_FORMAT_GENERATION;
    let manifest =
        legofs_common::namespace::NamespaceManifest::new([7; 16], DIRECT_FORMAT_GENERATION, &[0, 1])
            .unwrap();
    let parent = FileId {
        home_authority: 1,
        ..root
    };
    let name = (0..100)
        .map(|n| format!("child-{n}"))
        .find(|n| manifest.route(parent, n.as_bytes()).unwrap().authority == 0)
        .unwrap();
    let store = CxlDirectMetadataStore::initialize_namespace(
        owner_mapping.clone(),
        layout,
        0,
        11,
        manifest.clone(),
    )
    .unwrap();
    let key = DentryKey::new(parent, name.as_bytes()).unwrap();
    store
        .publish_batch(&[
            DirectMetadataMutation::Dentry {
                key: key.clone(),
                target: DirectDentryTarget::Present(child),
            },
            DirectMetadataMutation::Inode {
                file: child,
                metadata: metadata.clone(),
                layout_root: 0,
            },
        ])
        .unwrap();

    let client_mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let client_lane = ClientLane::open(
        Arc::clone(&client_mapping),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        DIRECT_FORMAT_GENERATION,
        layout.layout_digest(),
        7,
        9,
    )
    .unwrap();
    let reader =
        CxlDirectMetadataReader::open(client_mapping, layout, 0, DIRECT_FORMAT_GENERATION).unwrap();
    let client = CxlServingClient::from_lane_with_direct_metadata_for_test(
        client_lane,
        reader,
        layout.metadata_dentry_length as usize / 128,
    );

    assert_eq!(
        client
            .read_namespace_component(&manifest, parent, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::Hit(child)
    );
    assert!(matches!(
        client.read_namespace_inode(&manifest, child).unwrap(),
        DirectNamespaceRead::Hit(_)
    ));
    store
        .publish_batch(&[DirectMetadataMutation::Dentry {
            key,
            target: DirectDentryTarget::Tombstone,
        }])
        .unwrap();
    assert_eq!(
        client
            .read_namespace_component(&manifest, parent, name.as_bytes())
            .unwrap(),
        DirectNamespaceRead::NotFound
    );
    let counters = client.counters();
    assert_eq!(counters.sqe_submitted, 0);
    assert_eq!(counters.cqe_consumed, 0);
    drop(client);
    drop(store);
    drop(gate);
    drop(owner);
    drop(owner_mapping);
    std::fs::remove_file(path).unwrap();
}
