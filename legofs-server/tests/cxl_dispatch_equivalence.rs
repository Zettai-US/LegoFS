use legofs_common::cred::Cred;
use legofs_common::error::Error;
use legofs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
use legofs_common::locks::{LockKind, LockScope};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::rpc::LegofsService;
use legofs_server::dispatcher::{CxlFsDispatcher, DispatchError};
use legofs_server::{LegofsServer, ServerConfig};
use tarpc::context::Context;

async fn dispatch(dispatcher: &CxlFsDispatcher, op: FsOp) -> FsResponse {
    let opcode = op.opcode();
    let body = encode_op(&op).unwrap();
    let response = dispatcher.dispatch(opcode, &body).await.unwrap();
    decode_response(&response).unwrap()
}

fn metadata_json(metadata: &Metadata) -> serde_json::Value {
    serde_json::to_value(metadata).unwrap()
}

#[tokio::test]
async fn large_directory_transfer_preserves_one_snapshot_across_fixed_cells() {
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    LegofsService::create_metadata(
        server.clone(),
        Context::current(),
        Cred::root(),
        "/large".into(),
        Metadata::new_dir(0o755, 0, 0, 1),
    )
    .await
    .unwrap();
    for index in 0..2500 {
        LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            format!("/large/file-with-a-long-name-{index:05}"),
            Metadata::new_file(0o644, 0, 0, 1),
        )
        .await
        .unwrap();
    }
    let expected =
        LegofsService::read_dirents(server.clone(), Context::current(), "/large".into()).await;
    assert!(expected.data.len() > legofs_common::serving_transport::layout::RESPONSE_CELL_BYTES);
    let dispatcher = CxlFsDispatcher::new(server.clone());
    let old = FsOp::ReadDirents {
        father_path: "/large".into(),
    };
    assert_eq!(
        dispatcher
            .dispatch(old.opcode(), &encode_op(&old).unwrap())
            .await,
        Err(DispatchError::ResponseTooLarge)
    );
    let mut actual = Vec::new();
    let mut snapshot_id = 0;
    let mut pages = 0;
    loop {
        let result = dispatch(
            &dispatcher,
            FsOp::ReadDirentsPage {
                father_path: "/large".into(),
                snapshot_id,
                offset: actual.len() as u64,
            },
        )
        .await;
        let FsResponse::DirectoryPageResult(Ok(page)) = result else {
            panic!("directory page")
        };
        assert_eq!(page.offset, actual.len() as u64);
        assert_eq!(page.total_bytes, expected.data.len() as u64);
        if snapshot_id != 0 {
            assert_eq!(snapshot_id, page.snapshot_id);
        }
        snapshot_id = page.snapshot_id;
        actual.extend_from_slice(&page.bytes);
        pages += 1;
        if pages == 1 {
            LegofsService::remove_metadata(
                server.clone(),
                Context::current(),
                Cred::root(),
                "/large/file-with-a-long-name-02499".into(),
            )
            .await
            .unwrap();
            LegofsService::create_metadata(
                server.clone(),
                Context::current(),
                Cred::root(),
                "/large/added-after-capture".into(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
            let foreign = CxlFsDispatcher::new(server.clone());
            assert!(matches!(
                dispatch(
                    &foreign,
                    FsOp::ReadDirentsPage {
                        father_path: "/large".into(),
                        snapshot_id,
                        offset: actual.len() as u64,
                    }
                )
                .await,
                FsResponse::DirectoryPageResult(Err(Error::Invalid))
            ));
        }
        if actual.len() as u64 == page.total_bytes {
            break;
        }
    }
    assert!(pages > 1);
    assert_eq!(actual, expected.data);
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::ReadDirentsPage {
                father_path: "/large".into(),
                snapshot_id,
                offset: actual.len() as u64,
            }
        )
        .await,
        FsResponse::DirectoryPageResult(Err(Error::Invalid))
    ));
}

#[tokio::test]
async fn namespace_results_match_direct_handler_without_a_socket() {
    let direct = LegofsServer::new(&ServerConfig::memory_for_test());
    let candidate_server = LegofsServer::new(&ServerConfig::memory_for_test());
    let dispatcher = CxlFsDispatcher::new(candidate_server.clone());
    let cred = Cred::root();
    let directory = Metadata::new_dir(0o755, 0, 0, 1);
    let file = Metadata::new_file(0o644, 0, 0, 1);

    let direct_dir = LegofsService::create_metadata(
        direct.clone(),
        Context::current(),
        cred.clone(),
        "/d".to_owned(),
        directory.clone(),
    )
    .await
    .unwrap();
    let cxl_dir = dispatch(
        &dispatcher,
        FsOp::CreateMetadata {
            cred: cred.clone(),
            path: "/d".to_owned(),
            metadata: directory,
        },
    )
    .await;
    let cxl_dir = match cxl_dir {
        FsResponse::MetadataResult(result) => result.unwrap(),
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(metadata_json(&direct_dir), metadata_json(&cxl_dir));

    let direct_file = LegofsService::create_metadata(
        direct.clone(),
        Context::current(),
        cred.clone(),
        "/d/f".to_owned(),
        file.clone(),
    )
    .await
    .unwrap();
    let cxl_file = match dispatch(
        &dispatcher,
        FsOp::CreateMetadata {
            cred: cred.clone(),
            path: "/d/f".to_owned(),
            metadata: file,
        },
    )
    .await
    {
        FsResponse::MetadataResult(result) => result.unwrap(),
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(metadata_json(&direct_file), metadata_json(&cxl_file));

    let direct_read =
        LegofsService::read_metadata(direct.clone(), Context::current(), "/d/f".to_owned()).await;
    let cxl_read = match dispatch(
        &dispatcher,
        FsOp::ReadMetadata {
            path: "/d/f".to_owned(),
        },
    )
    .await
    {
        FsResponse::MetadataOption(value) => value,
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(
        direct_read.as_ref().map(metadata_json),
        cxl_read.as_ref().map(metadata_json)
    );

    let direct_rename = LegofsService::rename(
        direct.clone(),
        Context::current(),
        cred.clone(),
        "/d/f".to_owned(),
        "/d/g".to_owned(),
        0,
    )
    .await;
    let cxl_rename = match dispatch(
        &dispatcher,
        FsOp::Rename {
            cred: cred.clone(),
            from: "/d/f".to_owned(),
            to: "/d/g".to_owned(),
            flags: 0,
            source_authority: 0,
            destination_authority: 0,
        },
    )
    .await
    {
        FsResponse::Unit(value) => value,
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(format!("{:?}", direct_rename), format!("{:?}", cxl_rename));

    let direct_dirents =
        LegofsService::read_dirents(direct.clone(), Context::current(), "/d".to_owned()).await;
    let cxl_dirents = match dispatch(
        &dispatcher,
        FsOp::ReadDirents {
            father_path: "/d".to_owned(),
        },
    )
    .await
    {
        FsResponse::Blob(value) => value,
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(direct_dirents.data, cxl_dirents.data);

    let direct_remove =
        LegofsService::remove_metadata(direct, Context::current(), cred.clone(), "/d/g".to_owned())
            .await;
    let cxl_remove = match dispatch(
        &dispatcher,
        FsOp::RemoveMetadata {
            cred,
            path: "/d/g".to_owned(),
            exhausted_direct_mutation: None,
        },
    )
    .await
    {
        FsResponse::Unit(value) => value,
        other => panic!("unexpected response: {:?}", other),
    };
    assert_eq!(format!("{:?}", direct_remove), format!("{:?}", cxl_remove));
}

#[tokio::test]
async fn malformed_trailing_and_opcode_mismatch_fail_before_execution() {
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    let dispatcher = CxlFsDispatcher::new(server.clone());
    let op = FsOp::CreateMetadata {
        cred: Cred::root(),
        path: "/must-not-exist".to_owned(),
        metadata: Metadata::new_file(0o600, 0, 0, 1),
    };
    let mut trailing = encode_op(&op).unwrap();
    trailing.push(0);
    assert_eq!(
        dispatcher
            .dispatch(op.opcode(), &trailing)
            .await
            .unwrap_err(),
        DispatchError::MalformedBody
    );
    assert_eq!(
        dispatcher
            .dispatch(op.opcode() + 1, &encode_op(&op).unwrap())
            .await
            .unwrap_err(),
        DispatchError::OpcodeMismatch
    );
    assert!(
        LegofsService::read_metadata(server, Context::current(), "/must-not-exist".to_owned(),)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn product_namespace_and_lock_extensions_dispatch_without_a_socket() {
    let server = LegofsServer::new(&ServerConfig::memory_for_test());
    let dispatcher = CxlFsDispatcher::new(server);
    let cred = Cred::root();

    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::CreateMetadata {
                cred: cred.clone(),
                path: "/file".into(),
                metadata: Metadata::new_file(0o600, 0, 0, 1),
            },
        )
        .await,
        FsResponse::MetadataResult(Ok(_))
    ));
    for operation in [
        FsOp::Chmod {
            cred: cred.clone(),
            path: "/file".into(),
            mode: 0o640,
        },
        FsOp::Chown {
            cred: cred.clone(),
            path: "/file".into(),
            uid: 11,
            gid: 12,
        },
        FsOp::Utimens {
            cred: cred.clone(),
            path: "/file".into(),
            atime: 13,
            mtime: 14,
        },
        FsOp::Link {
            cred: cred.clone(),
            existing: "/file".into(),
            new_path: "/hard".into(),
            source_authority: 0,
            destination_authority: 0,
        },
        FsOp::Symlink {
            cred: cred.clone(),
            target: "/file".into(),
            path: "/sym".into(),
        },
        FsOp::LockAcquire {
            cred: cred.clone(),
            owner: 21,
            path: "/file".into(),
            kind: LockKind::Exclusive,
            scope: LockScope::Whole,
            nonblock: true,
        },
    ] {
        assert!(matches!(
            dispatch(&dispatcher, operation).await,
            FsResponse::Unit(Ok(()))
        ));
    }
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::Readlink {
                path: "/sym".into(),
            },
        )
        .await,
        FsResponse::StringResult(Ok(target)) if target == "/file"
    ));
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::LockProbe {
                cred,
                owner: 22,
                path: "/file".into(),
                kind: LockKind::Shared,
                scope: LockScope::Whole,
            },
        )
        .await,
        FsResponse::LockProbeResult(Ok(Some((LockKind::Exclusive, LockScope::Whole, 21))))
    ));
}

#[tokio::test]
async fn fused_open_pins_one_local_inode_and_preserves_unlink_lifetime() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let data_dir =
        std::env::temp_dir().join(format!("legofs-fused-open-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&data_dir).unwrap();
    let mut config = ServerConfig::memory_for_test();
    config.data_dir = Some(data_dir.clone());
    config.lifecycle_blob = true;
    config.wal_enabled = true;
    let server = LegofsServer::new(&config);
    let dispatcher = CxlFsDispatcher::new(server.clone());
    let cred = Cred::root();
    let created = match dispatch(
        &dispatcher,
        FsOp::CreateMetadata {
            cred: cred.clone(),
            path: "/pinned".into(),
            metadata: Metadata::new_file(0o600, 0, 0, 1),
        },
    )
    .await
    {
        FsResponse::MetadataResult(Ok(metadata)) => metadata,
        other => panic!("unexpected create response: {:?}", other),
    };
    let opened = match dispatch(
        &dispatcher,
        FsOp::OpenLifecyclePath {
            cred: cred.clone(),
            owner: 41,
            ofd_id: 51,
            path: "/pinned".into(),
            acquire_read_snapshot: false,
        },
    )
    .await
    {
        FsResponse::LifecycleOpenResult(Ok(Some(opened))) => opened,
        other => panic!("unexpected fused-open response: {:?}", other),
    };
    assert!(opened.open_pinned);
    assert_eq!(opened.view.metadata.ino, created.ino);
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::RemoveMetadata {
                cred: cred.clone(),
                path: "/pinned".into(),
                exhausted_direct_mutation: None,
            },
        )
        .await,
        FsResponse::Unit(Ok(()))
    ));
    assert!(
        LegofsService::read_metadata(server.clone(), Context::current(), "/pinned".into(),)
            .await
            .is_none()
    );
    assert!(
        LegofsService::read_metadata_by_inode(server.clone(), Context::current(), created.ino,)
            .await
            .is_some()
    );
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::CloseLifecyclePath {
                cred,
                owner: 41,
                ofd_id: 51,
                path: "/pinned".into(),
                file_id: Some(created.ino),
                read_snapshot: None,
            },
        )
        .await,
        FsResponse::LifecycleCloseResult(Ok(_))
    ));
    assert!(
        LegofsService::read_metadata_by_inode(server.clone(), Context::current(), created.ino)
            .await
            .is_none()
    );
    drop(dispatcher);
    drop(server);
    std::fs::remove_dir_all(data_dir).unwrap();
}

#[tokio::test]
async fn compound_create_open_pins_the_new_inode_before_publication_returns() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let data_dir = std::env::temp_dir().join(format!(
        "legofs-compound-create-open-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&data_dir).unwrap();
    let mut config = ServerConfig::memory_for_test();
    config.data_dir = Some(data_dir.clone());
    config.lifecycle_blob = true;
    config.wal_enabled = true;
    let server = LegofsServer::new(&config);
    let dispatcher = CxlFsDispatcher::new(server.clone());
    let cred = Cred::root();

    let opened = match dispatch(
        &dispatcher,
        FsOp::OpenOrCreateLifecyclePath {
            cred: cred.clone(),
            owner: 71,
            ofd_id: 81,
            path: "/created-and-pinned".into(),
            metadata: Metadata::new_file(0o600, 0, 0, 1),
            exclusive: true,
            acquire_read_snapshot: false,
            exhausted_direct_mutation: None,
        },
    )
    .await
    {
        FsResponse::LifecycleOpenResult(Ok(Some(opened))) => opened,
        other => panic!("unexpected compound create/open response: {:?}", other),
    };
    assert!(opened.open_pinned);
    let file_id = opened.view.metadata.ino;
    assert_ne!(file_id, 0);

    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::OpenOrCreateLifecyclePath {
                cred: cred.clone(),
                owner: 72,
                ofd_id: 82,
                path: "/created-and-pinned".into(),
                metadata: Metadata::new_file(0o600, 0, 0, 2),
                exclusive: true,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            },
        )
        .await,
        FsResponse::LifecycleOpenResult(Err(Error::Exists))
    ));

    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::RemoveMetadata {
                cred: cred.clone(),
                path: "/created-and-pinned".into(),
                exhausted_direct_mutation: None,
            },
        )
        .await,
        FsResponse::Unit(Ok(()))
    ));
    assert!(
        LegofsService::read_metadata_by_inode(server.clone(), Context::current(), file_id)
            .await
            .is_some()
    );
    assert!(matches!(
        dispatch(
            &dispatcher,
            FsOp::CloseLifecyclePath {
                cred,
                owner: 71,
                ofd_id: 81,
                path: "/created-and-pinned".into(),
                file_id: Some(file_id),
                read_snapshot: None,
            },
        )
        .await,
        FsResponse::LifecycleCloseResult(Ok(_))
    ));
    assert!(
        LegofsService::read_metadata_by_inode(server.clone(), Context::current(), file_id)
            .await
            .is_none()
    );

    drop(dispatcher);
    drop(server);
    std::fs::remove_dir_all(data_dir).unwrap();
}
