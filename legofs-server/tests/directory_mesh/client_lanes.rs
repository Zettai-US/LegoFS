use super::*;
use legofs_common::serving_transport::{
    abi::{CompletionDisposition, ServingSqe},
    bootstrap::ServingLaneRole,
    lane::{ClientLane, CompletionEnvelope},
    layout::RESPONSE_CELL_BYTES,
};
use legofs_common::{
    cred::Cred,
    fs_ops::{decode_response, encode_op, FsOp, FsResponse},
    namespace::{NamespaceOp, NamespaceReply},
    observation::ObserverHandle,
};

async fn call(lane: &ClientLane, id: u64, op: FsOp) -> CompletionEnvelope {
    let body = encode_op(&op).unwrap();
    lane.submit(
        ServingSqe {
            opcode: op.opcode(),
            flags: 0,
            format_generation: 3,
            session_generation: 71,
            lane_generation: 73,
            request_id: id,
            op_id: (1u64 << 63) | id,
            body_len: body.len() as u32,
            response_capacity: RESPONSE_CELL_BYTES as u32,
        },
        &body,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(completion) = lane.poll_completion().unwrap() {
                return completion;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_client_lane_uses_authority_progress_without_legacy_backend() {
    let fixture = Fixture::new(2).await;
    let authority = &fixture._authorities[1];
    fixture.services[0]
        .distribute_directory_view(fixture.manifest.root(), &fixture.meshes[0])
        .await
        .unwrap();
    assert!(authority
        .register_namespace_lane(
            0,
            71,
            73,
            1,
            73,
            fixture.services[0].clone(),
            ObserverHandle::off()
        )
        .is_err());
    let layout =
        ServingRegionLayout::new(PARTITION, PARTITION, LANES, DEFAULT_LANE_DEPTH, 4096).unwrap();
    // Identical numeric layout and authority identity in another mapping cannot
    // be attached to this service's publication root.
    let foreign_path = fixture.directory.join("foreign-region");
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&foreign_path)
        .unwrap()
        .set_len(PARTITION * 2)
        .unwrap();
    let foreign_mapping = Arc::new(
        FabricRegionMapping::open(
            &foreign_path,
            PARTITION,
            PARTITION,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let foreign_authority = CxlServingAuthority::initialize_transport_only(
        foreign_mapping,
        layout,
        3,
        1,
        serving_incarnation(CLUSTER, 1),
        1,
        1,
        1,
    )
    .unwrap();
    foreign_authority.publish_genesis_serving().unwrap();
    assert!(foreign_authority
        .register_namespace_lane(
            0,
            71,
            73,
            1,
            73,
            fixture.services[1].clone(),
            ObserverHandle::off()
        )
        .is_err());
    let internal_lane = layout.authority_internal_lane_id(0, 1).unwrap();
    let internal = AuthorityInternalDispatcher::new_namespace_for_peer(
        fixture.stores[1].clone(),
        fixture.services[1].clone(),
        0,
    )
    .unwrap();
    assert!(foreign_authority
        .register_internal_lane(
            internal_lane,
            CLUSTER,
            lane_generation(CLUSTER, internal_lane),
            internal
        )
        .is_err());
    authority
        .register_namespace_lane(
            0,
            71,
            73,
            1,
            73,
            fixture.services[1].clone(),
            ObserverHandle::off(),
        )
        .unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(
            fixture.directory.join("region"),
            PARTITION,
            PARTITION,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let lane = ClientLane::open(
        mapping,
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout.layout_digest(),
        71,
        73,
    )
    .unwrap();
    let directory = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap()
        .handle;
    let name = (0..100)
        .map(|n| format!("client-{n}").into_bytes())
        .find(|name| {
            fixture
                .manifest
                .route(directory.file(), name)
                .unwrap()
                .authority
                == 1
        })
        .unwrap();
    let created = call(
        &lane,
        1,
        FsOp::Namespace(NamespaceOp::CreateFile {
            directory: directory.clone(),
            name: name.clone(),
            cred: Cred::root(),
            mode: 0o640,
        }),
    )
    .await;
    assert_eq!(created.cqe.disposition, CompletionDisposition::Completed);
    let FsResponse::NamespaceResult(Ok(NamespaceReply::Entry { file, .. })) =
        decode_response(&created.response).unwrap()
    else {
        panic!("identity create failed")
    };
    assert_eq!(file.home_authority, 1);
    let rejected = call(
        &lane,
        2,
        FsOp::CreateMetadata {
            cred: Cred::root(),
            path: "/legacy".into(),
            metadata: Metadata::new_file(0o644, 0, 0, 0),
        },
    )
    .await;
    assert_ne!(rejected.cqe.disposition, CompletionDisposition::Completed);
    let found = call(
        &lane,
        3,
        FsOp::Namespace(NamespaceOp::Lookup {
            directory,
            name,
            cred: Cred::root(),
        }),
    )
    .await;
    assert!(
        matches!(decode_response(&found.response).unwrap(), FsResponse::NamespaceResult(Ok(NamespaceReply::Entry { file: read, .. })) if read == file)
    );
    let cursors = lane.sequence_snapshot().unwrap();
    assert_eq!(
        (
            cursors.sq_produced,
            cursors.sq_consumed,
            cursors.cq_produced,
            cursors.cq_consumed
        ),
        (3, 3, 3, 3)
    );
    drop((lane, foreign_authority));
    fixture.close().await;
}
