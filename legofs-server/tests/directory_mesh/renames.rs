//! Rename namespace admission and role-only mesh decisions.
use super::*;
use legofs_common::{
    cred::Cred,
    error::Error,
    namespace::{
        FileLinkKind, FileLinkName, FileRenameIntent, NamespaceOp, NamespaceReply, RenameInode,
        RenameReplacement,
    },
};
fn owner_name(fixture: &Fixture, owner: u32, prefix: &str) -> Vec<u8> {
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
}
async fn rename_fixture() -> (
    Fixture,
    legofs_common::namespace::DirectoryView,
    FileRenameIntent,
) {
    let fixture = Fixture::new(4).await;
    let root = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap();
    for service in &fixture.services {
        service
            .install_directory_from_home(0, root.clone())
            .unwrap();
    }
    let name = |owner, prefix: &str| owner_name(&fixture, owner, prefix);
    let source = name(1, "rename-source");
    let destination = name(2, "rename-destination");
    let create = |name: Vec<u8>| NamespaceOp::CreateFile {
        directory: root.handle.clone(),
        name,
        cred: Cred::root(),
        mode: 0o640,
    };
    let NamespaceReply::Entry { file, .. } =
        fixture.services[1].execute(create(source.clone())).unwrap()
    else {
        panic!("source")
    };
    let NamespaceReply::Entry { file: victim, .. } = fixture.services[2]
        .execute(create(destination.clone()))
        .unwrap()
    else {
        panic!("victim")
    };
    let precondition = |file| RenameInode {
        file,
        version: 1,
        nlink: 1,
        mode: libc::S_IFREG | 0o640,
        uid: 0,
        gid: 0,
    };
    let intent = FileRenameIntent {
        format_version: 1,
        manifest: fixture.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 1,
            coordinator_generation: 3,
            sequence: 33,
        },
        source: FileLinkName {
            directory: root.handle.clone(),
            name: source.clone(),
        },
        source_version: 1,
        inode: precondition(file),
        destination: FileLinkName {
            directory: root.handle.clone(),
            name: destination.clone(),
        },
        replacement: Some(RenameReplacement {
            name_version: 1,
            inode: precondition(victim),
        }),
        cred: Cred::root(),
        changed_at: 42,
    };
    (fixture, root, intent)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_reserves_source_and_victim_then_applies_one_decision() {
    let (fixture, root, intent) = rename_fixture().await;
    let source = intent.source.name.clone();
    let destination = intent.destination.name.clone();
    let file = intent.inode.file;
    let victim = intent.replacement.as_ref().unwrap().inode.file;
    let create = |name: Vec<u8>| NamespaceOp::CreateFile {
        directory: root.handle.clone(),
        name,
        cred: Cred::root(),
        mode: 0o640,
    };
    let name = |owner, prefix: &str| owner_name(&fixture, owner, prefix);
    let receipts = [1, 2]
        .into_iter()
        .map(|id| {
            fixture.services[id]
                .prepare_file_rename(1, intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    for (id, file) in [(1, file), (2, victim)] {
        assert!(matches!(
            fixture.services[id].execute(NamespaceOp::ReadInode { file }),
            Err(Error::Errno(libc::EBUSY))
        ));
    }
    assert!(matches!(
        fixture.services[2].execute(NamespaceOp::UnlinkFile {
            directory: root.handle.clone(),
            name: destination.clone(),
            cred: Cred::root()
        }),
        Err(Error::Errno(libc::EBUSY))
    ));
    fixture.services[2]
        .execute(create(name(2, "rename-unrelated")))
        .unwrap();
    fixture.stores[1]
        .commit(intent.transaction, intent.digest().unwrap(), receipts)
        .unwrap();
    fixture.services[1]
        .apply_file_rename(intent.transaction)
        .unwrap();
    fixture.services[2]
        .import_file_rename(
            intent.transaction,
            fixture.stores[1]
                .rename_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        fixture.services[1].execute(NamespaceOp::Lookup {
            directory: root.handle.clone(),
            name: source.clone(),
            cred: Cred::root()
        }),
        Err(Error::NotFound)
    ));
    assert!(
        matches!(fixture.services[2].execute(NamespaceOp::Lookup {directory:root.handle.clone(),name:destination,cred:Cred::root()}).unwrap(),NamespaceReply::Entry {file:actual,..} if actual==file)
    );
    assert!(
        matches!(fixture.services[2].execute(NamespaceOp::ReadInode {file:victim}).unwrap(),NamespaceReply::Inode(inode) if inode.metadata.nlink==0)
    );
    let NamespaceReply::Entry { file: new, .. } =
        fixture.services[1].execute(create(source)).unwrap()
    else {
        panic!("recreate")
    };
    assert_ne!(new, file);
    fixture.services[1]
        .apply_file_rename(intent.transaction)
        .unwrap();
    fixture.services[1]
        .prepare_file_rename(1, intent.clone())
        .unwrap();
    assert!(
        matches!(fixture.services[1].execute(NamespaceOp::Lookup {directory:root.handle.clone(),name:intent.source.name.clone(),cred:Cred::root()}).unwrap(),NamespaceReply::Entry {file:actual,..} if actual==new)
    );
    assert_eq!(fixture.stores[0].durable_prefix(), 0);
    assert_eq!(fixture.stores[3].durable_prefix(), 0);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_mesh_resumes_commit_and_evidences_abort() {
    let (fixture, root, intent) = rename_fixture().await;
    let source = intent.source.name.clone();
    let destination = intent.destination.name.clone();
    let file = intent.inode.file;
    let victim = intent.replacement.as_ref().unwrap().inode.file;
    let create = |name: Vec<u8>| NamespaceOp::CreateFile {
        directory: root.handle.clone(),
        name,
        cred: Cred::root(),
        mode: 0o640,
    };
    let precondition = |file| RenameInode {
        file,
        ..intent.inode.clone()
    };
    let mesh = &fixture.meshes[1];
    // A forged sender cannot prepare, apply, or abort a coordinator's intent.
    let forged = fixture.meshes[0]
        .call(
            2,
            &AuthorityInternalOp::RenamePrepare {
                intent: intent.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        forged,
        AuthorityInternalResponse::Prepared(Err(_))
    ));
    assert_eq!(fixture.stores[2].durable_prefix(), 0);
    let own = fixture.services[1]
        .prepare_file_rename(1, intent.clone())
        .unwrap();
    let AuthorityInternalResponse::Prepared(Ok(peer)) = mesh
        .call(
            2,
            &AuthorityInternalOp::RenamePrepare {
                intent: intent.clone(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("peer prepare")
    };
    fixture.stores[1]
        .commit(
            intent.transaction,
            intent.digest().unwrap(),
            vec![own.receipt, peer.receipt],
        )
        .unwrap();
    let decision = fixture.stores[1]
        .rename_commit_evidence(intent.transaction)
        .unwrap();
    for operation in [
        AuthorityInternalOp::RenameApply {
            transaction: intent.transaction,
            decision,
        },
        AuthorityInternalOp::RenameAbort {
            intent: intent.clone(),
            decision,
        },
    ] {
        assert!(matches!(
            fixture.meshes[0].call(2, &operation).await.unwrap(),
            AuthorityInternalResponse::Unit(Err(_))
        ));
    }
    assert_eq!(fixture.stores[2].durable_prefix(), 1);
    // Simulate the coordinator losing its caller after durable COMMIT, before
    // either namespace application. Resume reads the retained typed intent.
    let before = mesh.counters();
    fixture.services[1].resume_file_renames(mesh).await.unwrap();
    let after = mesh.counters();
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
    let lookup = |name: Vec<u8>| NamespaceOp::Lookup {
        directory: root.handle.clone(),
        name,
        cred: Cred::root(),
    };
    assert!(matches!(
        fixture.services[1].execute(lookup(source.clone())),
        Err(Error::NotFound)
    ));
    assert!(
        matches!(fixture.services[2].execute(lookup(destination.clone())).unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
    );
    assert!(
        matches!(fixture.services[2].execute(NamespaceOp::ReadInode {file:victim}).unwrap(), NamespaceReply::Inode(i) if i.metadata.nlink == 0)
    );
    let NamespaceReply::Entry { file: new, .. } =
        fixture.services[1].execute(create(source.clone())).unwrap()
    else {
        panic!("recreate")
    };
    fixture.services[1].resume_file_renames(mesh).await.unwrap();
    assert!(
        matches!(fixture.services[1].execute(lookup(source.clone())).unwrap(), NamespaceReply::Entry {file:actual,..} if actual == new)
    );
    // A later rename observes target absence, but the target is occupied.
    // PREPARE failure leaves home reserved until an exact durable ABORT.
    let mut refused = intent.clone();
    refused.transaction.sequence += 1;
    refused.inode = precondition(new);
    refused.inode.version = 3;
    refused.source_version = 3;
    refused.replacement = None;
    assert!(fixture.services[1]
        .advance_file_rename(refused.clone(), mesh)
        .await
        .is_err());
    assert!(matches!(
        fixture.services[1].execute(lookup(source.clone())),
        Err(Error::Errno(libc::EBUSY))
    ));
    assert!(
        !fixture.stores[1]
            .file_rename(refused.transaction)
            .unwrap()
            .committed
    );
    fixture.services[1]
        .cancel_file_rename(refused.transaction, mesh)
        .await
        .unwrap();
    assert!(fixture.stores[2]
        .rename_is_aborted(refused.transaction)
        .unwrap());
    assert!(
        matches!(fixture.services[1].execute(lookup(source)).unwrap(), NamespaceReply::Entry {file:actual,..} if actual == new)
    );
    assert!(matches!(
        mesh.call(2, &AuthorityInternalOp::RenamePrepare { intent: refused })
            .await
            .unwrap(),
        AuthorityInternalResponse::Prepared(Err(_))
    ));
    assert_eq!(fixture.stores[0].durable_prefix(), 0);
    assert_eq!(fixture.stores[3].durable_prefix(), 0);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_request_four_roles_preserve_other_hardlinks() {
    let (fixture, root, intent) = rename_fixture().await;
    let source = intent.source.name.clone();
    let destination = intent.destination.name.clone();
    let file = intent.inode.file;
    let victim = intent.replacement.as_ref().unwrap().inode.file;
    let mut intent = intent;
    let name = |owner, prefix: &str| owner_name(&fixture, owner, prefix);
    let alias_source = name(3, "source-alias");
    let alias_target = name(0, "target-alias");
    for (home, file, source, destination) in [
        (1, file, source.clone(), alias_source.clone()),
        (2, victim, destination.clone(), alias_target.clone()),
    ] {
        fixture.services[home]
            .mutate_file_from_owner(
                home as u32,
                file,
                FileLinkName {
                    directory: root.handle.clone(),
                    name: source,
                },
                1,
                FileLinkKind::Link {
                    destination: FileLinkName {
                        directory: root.handle.clone(),
                        name: destination,
                    },
                },
                Cred::root(),
            )
            .await
            .unwrap();
    }
    intent.source.name = alias_source.clone();
    intent.destination.name = alias_target.clone();
    intent.inode.version = 2;
    intent.inode.nlink = 2;
    let replacement = intent.replacement.as_mut().unwrap();
    replacement.inode.version = 2;
    replacement.inode.nlink = 2;
    replacement.name_version = 2; // authority0's root seed is namespace seq1.
    assert_eq!(intent.participants().unwrap().len(), 4);
    let mesh = &fixture.meshes[1];
    let before = mesh.counters();
    assert_eq!(
        fixture.services[3]
            .clone()
            .rename_file(
                intent.source.clone(),
                intent.destination.clone(),
                Cred::root()
            )
            .await
            .unwrap(),
        file
    );
    let after = mesh.counters();
    // Target name + victim inode observations, then three remote PREPARE/APPLY pairs.
    assert_eq!((after.0 - before.0, after.1 - before.1), (8, 8));
    let decided = fixture.stores[1].file_renames().unwrap();
    assert_eq!(decided.len(), 1);
    let actual = &decided[0].intent;
    assert_eq!(actual.inode, intent.inode);
    assert_eq!(actual.replacement, intent.replacement);
    assert_eq!(actual.source, intent.source);
    assert_eq!(actual.destination, intent.destination);
    intent.transaction = actual.transaction;
    let lookup = |name: Vec<u8>| NamespaceOp::Lookup {
        directory: root.handle.clone(),
        name,
        cred: Cred::root(),
    };
    assert!(matches!(
        fixture.services[3].execute(lookup(alias_source)),
        Err(Error::NotFound)
    ));
    for (owner, name, expected) in [
        (0, alias_target, file),
        (1, source, file),
        (2, destination, victim),
    ] {
        assert!(
            matches!(fixture.services[owner].execute(lookup(name)).unwrap(), NamespaceReply::Entry {file: actual,..} if actual == expected)
        );
    }
    for (owner, file, links) in [(1, file, 2), (2, victim, 1)] {
        assert!(
            matches!(fixture.services[owner].execute(NamespaceOp::ReadInode {file}).unwrap(), NamespaceReply::Inode(i) if i.metadata.nlink == links)
        );
    }
    for store in &fixture.stores {
        assert!(store.file_rename(intent.transaction).unwrap().committed);
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_rename_waiter_leaves_home_owned_progress() {
    let (mut fixture, root, intent) = rename_fixture().await;
    let file = intent.inode.file;
    let alias = FileLinkName {
        directory: root.handle.clone(),
        name: owner_name(&fixture, 3, "cancel-source"),
    };
    fixture.services[1]
        .mutate_file_from_owner(
            1,
            file,
            intent.source.clone(),
            1,
            FileLinkKind::Link {
                destination: alias.clone(),
            },
            Cred::root(),
        )
        .await
        .unwrap();
    // A forged home request has no authority to capture or reserve this name.
    assert!(matches!(
        fixture.meshes[0]
            .call(
                1,
                &AuthorityInternalOp::RenameMutate {
                    file,
                    source: alias.clone(),
                    source_version: 1,
                    destination: intent.destination.clone(),
                    cred: Cred::root(),
                }
            )
            .await
            .unwrap(),
        AuthorityInternalResponse::Renamed(Err(Error::Invalid))
    ));
    assert!(fixture.stores[1].file_renames().unwrap().is_empty());
    // Pause the source name role, not target snapshot service. Home reaches
    // durable PREPARE before awaiting this role's request completion.
    let worker = fixture.workers.swap_remove(3);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let caller = fixture.meshes[3].clone();
    let target = intent.destination.clone();
    let source = alias.clone();
    let waiting = tokio::spawn(async move {
        caller
            .call(
                1,
                &AuthorityInternalOp::RenameMutate {
                    file,
                    source,
                    source_version: 1,
                    destination: target,
                    cred: Cred::root(),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if fixture.stores[1]
                .file_renames()
                .unwrap()
                .iter()
                .any(|p| !p.committed && !p.aborted)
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
        .push(fixture._authorities[3].spawn_progress());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                fixture.services[3].execute(NamespaceOp::Lookup {
                    directory: root.handle.clone(),
                    name: alias.name.clone(),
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
    // Drain the abandoned reply on the original lane; assert the final outcome.
    fixture.meshes[3]
        .call(1, &AuthorityInternalOp::RenameInode { file })
        .await
        .unwrap();
    assert!(matches!(fixture.services[2].execute(NamespaceOp::Lookup {
        directory: root.handle.clone(), name: intent.destination.name, cred: Cred::root(),
    }).unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file));
    for id in [1, 2, 3] {
        assert!(fixture.stores[id].file_renames().unwrap()[0].committed);
    }
    assert!(fixture.stores[0].file_renames().unwrap().is_empty());
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_target_does_not_call_back_over_the_original_request_lane() {
    let (fixture, root, intent) = rename_fixture().await;
    let source = FileLinkName {
        directory: root.handle.clone(),
        name: owner_name(&fixture, 2, "cycle-source"),
    };
    let victim_source = FileLinkName {
        directory: root.handle.clone(),
        name: owner_name(&fixture, 1, "cycle-victim"),
    };
    let target = FileLinkName {
        directory: root.handle.clone(),
        name: owner_name(&fixture, 2, "cycle-target"),
    };
    fixture.services[1]
        .mutate_file_from_owner(
            1,
            intent.inode.file,
            intent.source,
            1,
            FileLinkKind::Link {
                destination: source.clone(),
            },
            Cred::root(),
        )
        .await
        .unwrap();
    let NamespaceReply::Entry { file: victim, .. } = fixture.services[1]
        .execute(NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name: victim_source.name.clone(),
            mode: 0o640,
            cred: Cred::root(),
        })
        .unwrap()
    else {
        panic!("victim")
    };
    // Read the new source version via the normal link request capture.
    fixture.services[1]
        .clone()
        .execute_serving(NamespaceOp::LinkFile {
            source: victim_source,
            destination: target.clone(),
            cred: Cred::root(),
        })
        .await
        .unwrap();
    let before = fixture.meshes[1].counters();
    tokio::time::timeout(
        Duration::from_secs(10),
        fixture.services[2]
            .clone()
            .rename_file(source, target.clone(), Cred::root()),
    )
    .await
    .unwrap()
    .unwrap();
    let after = fixture.meshes[1].counters();
    // One name observation and one remote PREPARE/APPLY; both inode homes local.
    assert_eq!((after.0 - before.0, after.1 - before.1), (3, 3));
    assert!(matches!(fixture.services[2].execute(NamespaceOp::Lookup {
        directory: root.handle, name: target.name, cred: Cred::root(),
    }).unwrap(), NamespaceReply::Entry {file,..} if file == intent.inode.file));
    assert!(
        matches!(fixture.services[1].execute(NamespaceOp::ReadInode {file: victim}).unwrap(), NamespaceReply::Inode(i) if i.metadata.nlink == 1)
    );
    fixture.close().await;
}
