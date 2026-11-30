//! Namespace admission and authenticated role-only file decision tests.
use super::*;
use legofs_common::{
    cred::Cred,
    error::Error,
    namespace::{FileLinkIntent, FileLinkKind, FileLinkName, NamespaceOp, NamespaceReply},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_reservations_partition_names_and_apply_foreign_home_unlink() {
    let fixture = Fixture::new(4).await;
    let root = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap();
    for service in &fixture.services {
        service
            .install_directory_from_home(0, root.clone())
            .unwrap();
    }
    let name = |owner, prefix: &str| -> Vec<u8> {
        (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == owner
            })
            .unwrap()
    };
    let source = name(1, "source");
    let destination = name(2, "destination");
    fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
            mode: 0o640,
        })
        .unwrap();
    let file = match fixture.services[1]
        .execute(NamespaceOp::Lookup {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
        })
        .unwrap()
    {
        NamespaceReply::Entry { file, .. } => file,
        other => panic!("unexpected lookup: {other:?}"),
    };
    let mut intent = FileLinkIntent {
        format_version: 1,
        manifest: fixture.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 1,
            coordinator_generation: 3,
            sequence: 1,
        },
        source: FileLinkName {
            directory: root.handle.clone(),
            name: source.clone(),
        },
        source_version: 1,
        file,
        inode_version: 1,
        before_nlink: 1,
        inode_mode: libc::S_IFREG | 0o640,
        inode_uid: 0,
        inode_gid: 0,
        cred: Cred::root(),
        changed_at: 10,
        kind: FileLinkKind::Link {
            destination: FileLinkName {
                directory: root.handle.clone(),
                name: destination.clone(),
            },
        },
    };
    let mut receipts = Vec::new();
    for id in [1, 2] {
        receipts.push(
            fixture.services[id]
                .prepare_file_link(1, intent.clone())
                .unwrap()
                .receipt,
        );
    }
    let mut conflicting = intent.clone();
    conflicting.transaction.sequence = 99;
    assert!(matches!(
        fixture.services[1].prepare_file_link(1, conflicting),
        Err(Error::Errno(libc::EBUSY))
    ));
    let mut barrier = fixture.intent();
    barrier.transaction.sequence = 77;
    assert!(matches!(
        fixture.services[1].prepare_directory_barrier(0, barrier),
        Err(Error::Errno(libc::EBUSY))
    ));
    assert!(matches!(
        fixture.services[1].execute(NamespaceOp::UnlinkFile {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
        }),
        Err(Error::Errno(libc::EBUSY))
    ));
    assert!(matches!(
        fixture.services[1].execute(NamespaceOp::ReadInode { file }),
        Err(Error::Errno(libc::EBUSY))
    ));
    assert!(matches!(
        fixture.services[2].execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: destination.clone(),
            cred: Cred::root(),
            mode: 0o600,
        }),
        Err(Error::Errno(libc::EBUSY))
    ));
    // Another key on the same authority proceeds; no directory-wide freeze.
    fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: name(1, "unrelated"),
            cred: Cred::root(),
            mode: 0o600,
        })
        .unwrap();
    assert_eq!(fixture.stores[0].durable_prefix(), 0);
    assert_eq!(fixture.stores[3].durable_prefix(), 0);
    fixture.stores[1]
        .commit(intent.transaction, intent.digest().unwrap(), receipts)
        .unwrap();
    let evidence = fixture.stores[1]
        .file_commit_evidence(intent.transaction)
        .unwrap();
    fixture.services[1]
        .apply_file_link(intent.transaction)
        .unwrap();
    fixture.services[2]
        .import_file_link(intent.transaction, evidence)
        .unwrap();
    fixture.services[2]
        .import_file_link(intent.transaction, evidence)
        .unwrap();
    match fixture.services[1]
        .execute(NamespaceOp::ReadInode { file })
        .unwrap()
    {
        NamespaceReply::Inode(inode) => assert_eq!(inode.metadata.nlink, 2),
        other => panic!("unexpected inode: {other:?}"),
    }
    let old = intent.clone();
    intent.transaction.sequence = 2;
    intent.source.name = destination.clone();
    intent.inode_version = 3;
    intent.before_nlink = 2;
    intent.kind = FileLinkKind::Unlink;
    let receipts = [1, 2]
        .into_iter()
        .map(|id| {
            fixture.services[id]
                .prepare_file_link(1, intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    fixture.stores[1]
        .commit(intent.transaction, intent.digest().unwrap(), receipts)
        .unwrap();
    let evidence = fixture.stores[1]
        .file_commit_evidence(intent.transaction)
        .unwrap();
    fixture.services[1]
        .apply_file_link(intent.transaction)
        .unwrap();
    fixture.services[2]
        .import_file_link(intent.transaction, evidence)
        .unwrap();
    assert!(matches!(
        fixture.services[2].execute(NamespaceOp::Lookup {
            directory: root.handle.clone(),
            name: destination.clone(),
            cred: Cred::root(),
        }),
        Err(Error::NotFound)
    ));
    // Old apply/prepare cannot revive the removed link or reserve its name again.
    fixture.services[2]
        .apply_file_link(old.transaction)
        .unwrap();
    fixture.services[2].prepare_file_link(1, old).unwrap();
    fixture.services[2]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: destination,
            cred: Cred::root(),
            mode: 0o600,
        })
        .unwrap();
    // Abort releases only this transaction, including the absent destination.
    intent.transaction.sequence = 3;
    intent.source.name = source;
    intent.inode_version = 4;
    intent.before_nlink = 1;
    let aborted_name = name(2, "aborted");
    intent.kind = FileLinkKind::Link {
        destination: FileLinkName {
            directory: root.handle.clone(),
            name: aborted_name.clone(),
        },
    };
    for id in [1, 2] {
        fixture.services[id]
            .prepare_file_link(1, intent.clone())
            .unwrap();
    }
    assert!(fixture.services[2]
        .abort_file_with_decision(1, intent.clone(), None)
        .is_err());
    fixture.services[1]
        .abort_file_with_decision(1, intent.clone(), None)
        .unwrap();
    let abort = fixture.stores[1]
        .file_abort_evidence(intent.transaction)
        .unwrap();
    fixture.services[2]
        .abort_file_with_decision(1, intent.clone(), Some(abort))
        .unwrap();
    assert!(fixture.services[2]
        .prepare_file_link(1, intent.clone())
        .is_err());
    fixture.services[2]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: aborted_name.clone(),
            cred: Cred::root(),
            mode: 0o600,
        })
        .unwrap();
    fixture.services[2]
        .abort_file_with_decision(1, intent, Some(abort))
        .unwrap();
    assert!(
        matches!(fixture.services[1].execute(NamespaceOp::ReadInode { file }).unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 1)
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_link_decisions_use_authenticated_role_only_mesh() {
    let fixture = Fixture::new(4).await;
    let root = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap();
    for service in &fixture.services {
        service
            .install_directory_from_home(0, root.clone())
            .unwrap();
    }
    let name = |owner, prefix: &str| -> Vec<u8> {
        (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == owner
            })
            .unwrap()
    };
    let source = name(1, "source");
    let destination = name(2, "destination");
    fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
            mode: 0o640,
        })
        .unwrap();
    let file = match fixture.services[1]
        .execute(NamespaceOp::Lookup {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
        })
        .unwrap()
    {
        NamespaceReply::Entry { file, .. } => file,
        other => panic!("unexpected lookup: {other:?}"),
    };
    let mut intent = FileLinkIntent {
        format_version: 1,
        manifest: fixture.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 1,
            coordinator_generation: 3,
            sequence: 1,
        },
        source: FileLinkName {
            directory: root.handle.clone(),
            name: source.clone(),
        },
        source_version: 1,
        file,
        inode_version: 1,
        before_nlink: 1,
        inode_mode: libc::S_IFREG | 0o640,
        inode_uid: 0,
        inode_gid: 0,
        cred: Cred::root(),
        changed_at: 10,
        kind: FileLinkKind::Link {
            destination: FileLinkName {
                directory: root.handle.clone(),
                name: destination.clone(),
            },
        },
    };

    let rejected = fixture.meshes[0]
        .call(
            2,
            &AuthorityInternalOp::FilePrepare {
                intent: intent.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        rejected,
        AuthorityInternalResponse::Prepared(Err(_))
    ));
    assert_eq!(fixture.stores[2].durable_prefix(), 0);
    let mesh = &fixture.meshes[1];
    let before = mesh.counters();
    fixture.services[1]
        .advance_file_link(intent.clone(), mesh)
        .await
        .unwrap();
    let after = mesh.counters();
    assert_eq!((after.0 - before.0, after.1 - before.1), (2, 2));
    assert_eq!(fixture.stores[0].durable_prefix(), 0);
    assert_eq!(fixture.stores[3].durable_prefix(), 0);
    assert!(
        fixture.stores[1]
            .file_link(intent.transaction)
            .unwrap()
            .committed
    );
    assert!(
        fixture.stores[2]
            .file_link(intent.transaction)
            .unwrap()
            .committed
    );
    // Resume a committed transaction sends application only, never PREPARE.
    fixture.services[1].resume_file_links(mesh).await.unwrap();
    let resumed = mesh.counters();
    assert_eq!((resumed.0 - after.0, resumed.1 - after.1), (1, 1));
    // An occupied destination refuses the next prepare. Explicit evidenced
    // abort then restores the source admission; failure is never timed rollback.
    intent.transaction.sequence = 2;
    intent.inode_version = 2;
    intent.before_nlink = 2;
    assert!(fixture.services[1]
        .advance_file_link(intent.clone(), mesh)
        .await
        .is_err());
    assert!(
        !fixture.stores[1]
            .file_link(intent.transaction)
            .unwrap()
            .committed
    );
    fixture.services[1]
        .cancel_file_link(intent.transaction, mesh)
        .await
        .unwrap();
    assert!(fixture.stores[2]
        .file_is_aborted(intent.transaction)
        .unwrap());
    assert!(
        matches!(fixture.services[1].execute(NamespaceOp::ReadInode { file }).unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 2)
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_file_request_keeps_owned_home_progress() {
    let mut fixture = Fixture::new(4).await;
    let root = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap();
    for (id, service) in fixture.services.iter().enumerate() {
        if id == 2 {
            continue;
        } // The remote prepare must resolve its cold parent view.
        service
            .install_directory_from_home(0, root.clone())
            .unwrap();
    }
    let name = |owner, prefix: &str| -> Vec<u8> {
        (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == owner
            })
            .unwrap()
    };
    let source = name(1, "source");
    let destination = name(2, "destination");
    fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
            mode: 0o640,
        })
        .unwrap();
    let file = match fixture.services[1]
        .execute(NamespaceOp::Lookup {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root(),
        })
        .unwrap()
    {
        NamespaceReply::Entry { file, .. } => file,
        other => panic!("unexpected lookup: {other:?}"),
    };
    let intent = FileLinkIntent {
        format_version: 1,
        manifest: fixture.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 1,
            coordinator_generation: 3,
            sequence: 1,
        },
        source: FileLinkName {
            directory: root.handle.clone(),
            name: source.clone(),
        },
        source_version: 1,
        file,
        inode_version: 1,
        before_nlink: 1,
        inode_mode: libc::S_IFREG | 0o640,
        inode_uid: 0,
        inode_gid: 0,
        cred: Cred::root(),
        changed_at: 10,
        kind: FileLinkKind::Link {
            destination: FileLinkName {
                directory: root.handle.clone(),
                name: destination.clone(),
            },
        },
    };

    assert_eq!(
        fixture.services[1]
            .mutate_file_from_owner(
                1,
                file,
                intent.source.clone(),
                intent.source_version,
                intent.kind.clone(),
                intent.cred.clone()
            )
            .await
            .unwrap(),
        file
    );
    assert!(matches!(
        fixture.services[1]
            .mutate_file_from_owner(
                1,
                file,
                intent.source.clone(),
                intent.source_version,
                intent.kind.clone(),
                intent.cred.clone()
            )
            .await,
        Err(Error::Exists)
    ));
    assert!(fixture.stores[1]
        .file_links()
        .unwrap()
        .iter()
        .any(|entry| entry.aborted));
    let initial = fixture.stores[1].file_links().unwrap();
    assert_eq!(initial.len(), 2);
    assert!(initial[0].committed);
    let worker = fixture.workers.remove(2);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let request = AuthorityInternalOp::FileMutate {
        file,
        source: FileLinkName {
            directory: root.handle.clone(),
            name: destination.clone(),
        },
        source_version: 1,
        kind: FileLinkKind::Unlink,
        cred: Cred::root(),
    };
    let caller = fixture.meshes[2].clone();
    let before = fixture.meshes[1].counters().0;
    let waiting = tokio::spawn(async move { caller.call(1, &request).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if fixture.stores[1]
                .file_links()
                .unwrap()
                .iter()
                .any(|entry| !entry.committed && !entry.aborted)
                && fixture.meshes[1].counters().0 > before
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    fixture
        .workers
        .push(fixture._authorities[2].spawn_progress());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                fixture.services[2].execute(NamespaceOp::Lookup {
                    directory: root.handle.clone(),
                    name: destination.clone(),
                    cred: Cred::root(),
                }),
                Err(Error::NotFound)
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // A subsequent request drains the exact abandoned response on the same lane.
    fixture.meshes[2]
        .call(
            1,
            &AuthorityInternalOp::DirectoryResolve {
                file: fixture.manifest.root(),
            },
        )
        .await
        .unwrap();
    let final_state = fixture.stores[1].file_links().unwrap();
    assert_eq!(final_state.len(), 3);
    assert_eq!(
        final_state
            .iter()
            .filter(|entry| entry.committed && !entry.aborted)
            .count(),
        2
    );
    assert!(
        final_state[1].intent.transaction.sequence > final_state[0].intent.transaction.sequence
    );
    assert!(
        matches!(fixture.services[1].execute(NamespaceOp::ReadInode { file }).unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 1)
    );
    fixture.close().await;
}
