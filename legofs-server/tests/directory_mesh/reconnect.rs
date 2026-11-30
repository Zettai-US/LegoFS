use super::*;
use legofs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
use legofs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataReader, DirectNamespaceRead,
};
use legofs_common::serving_transport::{
    abi::ServingSqe,
    bootstrap::ServingLaneRole,
    clean_restart::{
        CleanDurablePrefixCut, CleanRestartAuthorization, CleanStopCertificate,
        CxlCleanRestartStore,
    },
    lane::ClientLane,
    layout::RESPONSE_CELL_BYTES,
    recovery::{RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain},
};
use legofs_common::{
    cred::Cred,
    namespace::{NamespaceOp, NamespaceReply},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_source_reconnects_only_to_its_authorized_clean_successor() {
    let mut fixture = Fixture::new(2).await;
    let mesh = fixture.meshes[0].clone();
    let root = fixture.manifest.root();
    fixture.services[0]
        .distribute_directory_view(root, &mesh)
        .await
        .unwrap();
    let handle = fixture.services[0].directory_view(root).unwrap().handle;
    let name = (0..100)
        .map(|n| format!("retained-{n}").into_bytes())
        .find(|name| fixture.manifest.route(root, name).unwrap().authority == 1)
        .unwrap();
    let NamespaceReply::Entry { file: retained, .. } = fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: handle.clone(),
            name: name.clone(),
            cred: Cred::root(),
            mode: 0o640,
        })
        .unwrap()
    else {
        panic!("create must return identity")
    };
    assert!(mesh.reconnect_peer(1).await.is_err());
    let quiesced = mesh.quiesce_peer(1).await.unwrap();
    assert_eq!(mesh.quiesce_peer(1).await.unwrap(), quiesced);
    let install = AuthorityInternalOp::DirectoryInstall {
        view: fixture.services[0].directory_view(root).unwrap(),
    };
    assert!(mesh.call(1, &install).await.is_err());
    assert!(mesh.reconnect_peer(1).await.is_err()); // no certificate/authorization
    let layout =
        ServingRegionLayout::new(PARTITION, PARTITION, LANES, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(
            fixture.directory.join("region"),
            PARTITION,
            PARTITION,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let old = fixture._authorities[1].clone();
    // A real released CLIENT_FS lane supplies the existing clean-stop contract.
    old.register_lane(
        0,
        ServingLaneRole::CLIENT_FS,
        71,
        73,
        LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
    )
    .unwrap();
    let client = ClientLane::open(
        mapping.clone(),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout.layout_digest(),
        71,
        73,
    )
    .unwrap();
    let release = FsOp::ReleaseOwner {
        owner: 1,
        never_mapped_arena_op_ids: vec![],
    };
    let body = encode_op(&release).unwrap();
    client
        .submit(
            ServingSqe {
                opcode: release.opcode(),
                flags: 0,
                format_generation: 3,
                session_generation: 71,
                lane_generation: 73,
                request_id: 1,
                op_id: 1u64 << 63 | 1,
                body_len: body.len() as u32,
                response_capacity: RESPONSE_CELL_BYTES as u32,
            },
            &body,
        )
        .unwrap();
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(c) = client.poll_completion().unwrap() {
                break c;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        decode_response(&response.response).unwrap(),
        FsResponse::Unit(Ok(()))
    ));
    // CQ publication precedes release of the dispatcher's busy guard. Observe
    // exact retirement, not an assumed synchronous server tail after CQ receipt.
    let retired = tokio::time::timeout(Duration::from_secs(5), async {
        let mut retired = 0;
        loop {
            let (completed, remaining) = old.retire_clean_client_lanes().unwrap();
            retired += completed;
            if remaining == 0 {
                break retired;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(retired, 1);
    let closed = old.close_serving_admission().unwrap();
    assert!(old.clean_quiescence().unwrap().is_clean());
    let records = CxlCleanRestartStore::open(mapping.clone(), layout, 1, 3).unwrap();
    // Fixture checkpoint: this test proves lane reconnection, not persistence of
    // filesystem payload or production namespace checkpoint construction.
    let certificate = CleanStopCertificate::seal(
        closed,
        RecoveryCheckpoint {
            identity: RecoveryControlIdentity {
                authority: 1,
                serving_incarnation: quiesced.serving_incarnation,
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
        closed.controller_term,
        closed.controller_token,
        1,
    )
    .unwrap();
    records.persist_certificate(certificate).unwrap();
    let target = serving_incarnation(CLUSTER + 1, 1);
    let authorization = CleanRestartAuthorization::seal(
        &certificate,
        target,
        closed.publication_generation + 2,
        closed.controller_term + 1,
        closed.controller_token + 1,
        1,
        17,
    )
    .unwrap();
    records.persist_authorization(authorization).unwrap();
    old.publish_clean_stopped(closed).unwrap();
    let worker = fixture.workers.pop().unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let successor = CxlServingAuthority::open_clean_successor(
        mapping.clone(),
        layout,
        3,
        1,
        target,
        authorization.controller_term,
        authorization.controller_token,
        1,
    )
    .unwrap();
    assert!(mesh.reconnect_peer(1).await.is_err()); // Recovering is not Serving.
    let journal = CxlDurableJournal::open(
        mapping.clone(),
        layout.txn_journal_offset,
        layout.txn_journal_length,
        1,
        3,
        1,
    )
    .unwrap();
    let mut readers = mesh.durable_journal_readers(3, 1).unwrap();
    readers.extend(fixture.meshes[1].durable_journal_readers(3, 1).unwrap());
    readers.insert(1, journal.reader());
    let store = Arc::new(
        AuthorityTransactionStore::open(
            1,
            3,
            1,
            target,
            MarkerSegmentDescriptor {
                authority: 1,
                format_generation: 3,
                segment_generation: 1,
                region_offset: layout.marker_segment_offset,
                length: layout.marker_segment_length,
            },
            Some(mapping.clone()),
            journal,
            readers,
        )
        .unwrap(),
    );
    fixture._authorities[1] = successor.clone();
    drop(old);
    drop(fixture.services.remove(1));
    let mut namespace = NamespaceJournal::open(
        &fixture.directory.join("namespace-1.wal"),
        fixture.manifest.clone(),
        1,
    )
    .unwrap();
    let before = mapping.read(layout.metadata_anchor_offset, 256).unwrap();
    let payload_sentinel = [0x6du8; 64];
    mapping
        .write(layout.data_pool_offset, &payload_sentinel)
        .unwrap();
    let foreign = NamespaceManifest::new([9; 16], 3, &[0, 1]).unwrap();
    assert!(CxlDirectMetadataStore::open_namespace_successor(
        mapping.clone(),
        layout,
        1,
        foreign,
        &mut namespace
    )
    .is_err());
    assert_eq!(
        mapping.read(layout.metadata_anchor_offset, 256).unwrap(),
        before
    );
    // Inject an admitted-reader witness; recovery must not mutate the root.
    let active = layout.lane(0).unwrap().direct_reader_active_offset;
    mapping
        .store_u64(active, 1, std::sync::atomic::Ordering::Release)
        .unwrap();
    assert!(CxlDirectMetadataStore::open_namespace_successor(
        mapping.clone(),
        layout,
        1,
        fixture.manifest.clone(),
        &mut namespace,
    )
    .is_err());
    assert_eq!(
        mapping.read(layout.metadata_anchor_offset, 256).unwrap(),
        before
    );
    mapping
        .store_u64(active, 0, std::sync::atomic::Ordering::Release)
        .unwrap();
    let publisher = CxlDirectMetadataStore::open_namespace_successor(
        mapping.clone(),
        layout,
        1,
        fixture.manifest.clone(),
        &mut namespace,
    )
    .unwrap();
    assert_eq!(
        publisher.root_snapshot().unwrap().segment_generation,
        target
    );
    assert_eq!(
        mapping.read(layout.data_pool_offset, 64).unwrap(),
        payload_sentinel
    );
    // The production assembly entry also resumes an interrupted/prepared
    // publisher under the same WAL lock before attaching transaction recovery.
    drop(publisher);
    let service = Arc::new(
        NamespaceAuthority::from_journal(namespace, mapping.clone(), layout, target).unwrap(),
    );
    assert_eq!(
        mapping.read(layout.data_pool_offset, 64).unwrap(),
        payload_sentinel
    );
    service
        .attach_directory_transactions(store.clone())
        .unwrap();
    fixture.services.insert(1, service.clone());
    let lane_id = layout.authority_internal_lane_id(0, 1).unwrap();
    successor
        .register_internal_lane(
            lane_id,
            CLUSTER + 1,
            lane_generation(CLUSTER + 1, lane_id),
            AuthorityInternalDispatcher::new_namespace_for_peer(store.clone(), service.clone(), 0)
                .unwrap(),
        )
        .unwrap();
    successor.publish_recovered_successor().unwrap();
    fixture.workers.push(successor.spawn_progress());
    // Old connection remains closed even after the replacement is Serving.
    assert!(mesh.call(1, &install).await.is_err());
    mesh.reconnect_peer(1).await.unwrap();
    assert_eq!(mesh.serving_incarnation(1).unwrap(), target);
    assert!(mesh.reconnect_peer(1).await.is_err()); // no repeated authorization consumption
    for connector in mesh.spawn_connectors() {
        connector.await.unwrap();
    }
    assert!(matches!(
        mesh.call(1, &install).await.unwrap(),
        AuthorityInternalResponse::Unit(Ok(()))
    ));
    let NamespaceReply::Entry { file, .. } = service
        .execute(NamespaceOp::Lookup {
            directory: handle,
            name: name.clone(),
            cred: Cred::root(),
        })
        .unwrap()
    else {
        panic!("recovered lookup must retain identity")
    };
    assert_eq!(file, retained);
    successor
        .register_lane(
            0,
            ServingLaneRole::CLIENT_FS,
            81,
            83,
            LegofsServer::new(&ServerConfig::memory_for_test()).for_connection_for_test(),
        )
        .unwrap();
    let new_client = ClientLane::open(
        mapping.clone(),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout.layout_digest(),
        81,
        83,
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(mapping.clone(), layout, 1, 3).unwrap();
    assert_eq!(
        reader
            .lookup_component(&new_client, &fixture.manifest, root, &name)
            .unwrap(),
        DirectNamespaceRead::Hit(retained)
    );
    let active_reader = new_client.enter_direct_metadata_read().unwrap();
    assert_eq!(
        reader
            .lookup_component(&client, &fixture.manifest, root, &name)
            .unwrap(),
        DirectNamespaceRead::Unavailable
    );
    assert_ne!(
        mapping
            .load_u64(active, std::sync::atomic::Ordering::Acquire)
            .unwrap(),
        0
    );
    drop(active_reader);
    assert!(
        matches!(reader.read_namespace_inode(&new_client, &fixture.manifest, retained).unwrap(), DirectNamespaceRead::Hit(record) if record.file_id == retained)
    );
    let prepared = mesh
        .call(
            1,
            &AuthorityInternalOp::DirectoryPrepare {
                intent: fixture.intent(),
            },
        )
        .await
        .unwrap();
    let AuthorityInternalResponse::Prepared(Ok(prepared)) = prepared else {
        panic!("successor must prepare on the new lane")
    };
    mesh.read_marker(prepared.marker).unwrap();
    assert_eq!(mesh.counters(), (3, 3));
    fixture.stores[1] = store;
    fixture._authorities[1] = successor;
    drop((records, client, new_client, reader, service));
    fixture.close().await;
}
