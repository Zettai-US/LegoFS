//! Direct namespace adapter tests; mesh directory-move opcodes are separate.
use super::*;
use legofs_common::{
    cred::Cred,
    error::Error,
    namespace::{
        DirectoryMoveInode, DirectoryMoveIntent, DirectoryMoveReplacement, DirectoryMoveRequest,
        DirectoryTopologyEdge, DirectoryView, FileLinkName, NamespaceOp, NamespaceReply,
    },
    serving_transport::internal::FileId,
};

fn name(f: &Fixture, parent: FileId, owner: usize, prefix: &str) -> Vec<u8> {
    (0..10000)
        .map(|i| format!("{prefix}-{i}").into_bytes())
        .find(|n| f.manifest.route(parent, n).unwrap().authority as usize == owner)
        .unwrap()
}
fn create_dir(
    f: &Fixture,
    parent: &DirectoryView,
    owner: usize,
    prefix: &str,
) -> (Vec<u8>, DirectoryView) {
    let name = name(f, parent.handle.file(), owner, prefix);
    let NamespaceReply::Entry { file, .. } = f.services[owner]
        .execute(NamespaceOp::CreateDirectory {
            directory: parent.handle.clone(),
            name: name.clone(),
            cred: Cred::root(),
            mode: 0o777,
        })
        .unwrap()
    else {
        panic!("directory")
    };
    let view = f.services[owner].directory_view(file).unwrap();
    (name, view)
}
async fn setup(count: u32) -> (Fixture, DirectoryView, DirectoryMoveIntent) {
    setup_views(count, true).await
}
async fn setup_views(count: u32, all_views: bool) -> (Fixture, DirectoryView, DirectoryMoveIntent) {
    setup_request_views(count, all_views, true).await
}
async fn setup_request_views(
    count: u32,
    all_views: bool,
    warm_origin: bool,
) -> (Fixture, DirectoryView, DirectoryMoveIntent) {
    let f = Fixture::new(count).await;
    let root = f.services[0].directory_view(f.manifest.root()).unwrap();
    for service in &f.services {
        service
            .install_directory_from_home(0, root.clone())
            .unwrap();
    }
    let (source, moved) = create_dir(&f, &root, usize::min(1, count as usize - 1), "move-source");
    let (_, parent) = create_dir(&f, &root, count as usize - 1, "move-parent");
    f.services[usize::min(2, count as usize - 1)]
        .install_directory_from_home(parent.handle.file().home_authority, parent.clone())
        .unwrap();
    let (destination, victim) = create_dir(
        &f,
        &parent,
        usize::min(2, count as usize - 1),
        "move-victim",
    );
    for (id, service) in f.services.iter().enumerate() {
        if all_views || (warm_origin && id == usize::min(1, count as usize - 1)) {
            for view in [&moved, &parent, &victim] {
                service
                    .install_directory_from_home(view.handle.file().home_authority, view.clone())
                    .unwrap();
            }
        }
    }
    // Versions are authority WAL sequences, not per-inode mutation counts.
    let mut sequences = vec![0; count as usize];
    sequences[0] = 1; // Fixture's root creation.
    let mut next = |owner: u32| {
        sequences[owner as usize] += 1;
        sequences[owner as usize]
    };
    let source_version = next(moved.handle.file().home_authority);
    let parent_version = next(parent.handle.file().home_authority);
    let victim_version = next(victim.handle.file().home_authority);
    let intent = DirectoryMoveIntent {
        format_version: 1,
        manifest: f.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 73,
        },
        source: FileLinkName {
            directory: root.handle.clone(),
            name: source,
        },
        source_version,
        directory: DirectoryMoveInode {
            version: source_version,
            view: moved,
            parent: root.handle.file(),
        },
        destination: FileLinkName {
            directory: parent.handle.clone(),
            name: destination,
        },
        replacement: Some(DirectoryMoveReplacement {
            name_version: victim_version,
            inode: DirectoryMoveInode {
                version: victim_version,
                view: victim,
                parent: parent.handle.file(),
            },
        }),
        ancestry: vec![
            DirectoryTopologyEdge {
                file: parent.handle.file(),
                parent: root.handle.file(),
                version: parent_version,
                control_epoch: 1,
            },
            DirectoryTopologyEdge {
                file: root.handle.file(),
                parent: root.handle.file(),
                version: 1,
                control_epoch: 1,
            },
        ],
        cred: Cred::root(),
        changed_at: 42,
    };
    intent.validate().unwrap();
    (f, root, intent)
}
fn create_file(directory: &DirectoryHandle, name: Vec<u8>) -> NamespaceOp {
    NamespaceOp::CreateFile {
        directory: directory.clone(),
        name,
        cred: Cred::root(),
        mode: 0o600,
    }
}
fn lookup(directory: &DirectoryHandle, name: Vec<u8>) -> NamespaceOp {
    NamespaceOp::Lookup {
        directory: directory.clone(),
        name,
        cred: Cred::root(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_move_applies_all_shards_without_rewriting_descendants() {
    for count in [1, 2, 4] {
        let (f, root, intent) = setup(count).await;
        let tx = intent.transaction;
        let moved = intent.directory.view.handle.file();
        let victim = intent
            .replacement
            .as_ref()
            .unwrap()
            .inode
            .view
            .handle
            .file();
        let child_owner = count as usize - 1;
        let child_name = name(&f, moved, child_owner, "retained-child");
        let child_before = f.services[child_owner]
            .execute(create_file(
                &intent.directory.view.handle,
                child_name.clone(),
            ))
            .unwrap();
        assert!(f.services[0]
            .prepare_directory_move(1, intent.clone())
            .is_err());
        assert_eq!(f.stores[0].durable_prefix(), 0);
        let receipts = f
            .services
            .iter()
            .map(|s| s.prepare_directory_move(0, intent.clone()).unwrap().receipt)
            .collect();
        for (id, service) in f.services.iter().enumerate() {
            assert!(service.settle_directory_move(tx).is_err());
            let child = name(&f, moved, id, "blocked-child");
            assert!(matches!(
                service.execute(create_file(&intent.directory.view.handle, child)),
                Err(Error::Errno(libc::EBUSY))
            ));
            let other = name(&f, root.handle.file(), id, "unrelated-child");
            service.execute(create_file(&root.handle, other)).unwrap();
        }
        let parent = intent.destination.directory.file();
        let before = f.services[parent.home_authority as usize]
            .directory_view(parent)
            .unwrap();
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(&f.manifest, parent, 2).unwrap();
        after.mode = libc::S_IFDIR | 0o700;
        let barrier = DirectoryBarrierIntent {
            format_version: 3,
            removal: None,
            require_empty: false,
            manifest: f.manifest.encode(),
            transaction: TxId {
                coordinator_authority: parent.home_authority,
                coordinator_generation: 3,
                sequence: 99,
            },
            before,
            after,
            changed_at: 43,
        };
        assert!(matches!(
            f.services[parent.home_authority as usize]
                .prepare_directory_barrier(parent.home_authority, barrier),
            Err(Error::Errno(libc::EBUSY))
        ));
        f.stores[0]
            .commit(tx, intent.digest().unwrap(), receipts)
            .unwrap();
        let proof = f.stores[0].move_commit_evidence(tx).unwrap();
        assert!(f.services[0].settle_directory_move(tx).is_err());
        f.services[0].apply_directory_move(tx).unwrap();
        for id in 1..count as usize {
            f.services[id].import_directory_move(tx, proof).unwrap();
        }
        let source_owner = f
            .manifest
            .route(root.handle.file(), &intent.source.name)
            .unwrap()
            .authority as usize;
        let target_owner = f
            .manifest
            .route(parent, &intent.destination.name)
            .unwrap()
            .authority as usize;
        assert!(matches!(
            f.services[source_owner].execute(lookup(&root.handle, intent.source.name.clone())),
            Err(Error::NotFound)
        ));
        assert!(
            matches!(f.services[target_owner].execute(lookup(&intent.destination.directory, intent.destination.name.clone())).unwrap(), NamespaceReply::Entry {file, ..} if file == moved)
        );
        assert!(
            matches!(f.services[moved.home_authority as usize].execute(NamespaceOp::ReadInode {file:moved}).unwrap(), NamespaceReply::Inode(inode) if inode.parent == Some(parent) && inode.control_epoch == 1)
        );
        assert!(
            matches!(f.services[victim.home_authority as usize].execute(NamespaceOp::ReadInode {file:victim}).unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 0 && inode.control_epoch == 2)
        );
        let child_after = f.services[child_owner]
            .execute(lookup(&intent.directory.view.handle, child_name))
            .unwrap();
        let NamespaceReply::Entry {
            file: before_file,
            inode: before_inode,
        } = child_before
        else {
            panic!("child")
        };
        assert!(
            matches!(child_after, NamespaceReply::Entry {file, inode} if file == before_file && inode == before_inode)
        );
        for (id, service) in f.services.iter().enumerate() {
            assert!(service
                .execute(create_file(
                    &intent.replacement.as_ref().unwrap().inode.view.handle,
                    name(&f, victim, id, "removed-child")
                ))
                .is_err());
            assert_eq!(f.stores[id].pending_topology().unwrap(), Some(tx));
        }
        let created = f.services[source_owner]
            .execute(create_file(&root.handle, intent.source.name.clone()))
            .unwrap();
        for service in &f.services {
            service.apply_directory_move(tx).unwrap();
            service.prepare_directory_move(0, intent.clone()).unwrap();
        }
        let NamespaceReply::Entry {
            file: created_file,
            inode: created_inode,
        } = created
        else {
            panic!("recreated entry")
        };
        assert!(
            matches!(f.services[source_owner].execute(lookup(&root.handle, intent.source.name.clone())).unwrap(), NamespaceReply::Entry {file, inode} if file == created_file && inode == created_inode)
        );
        let settlements: Vec<_> = f
            .services
            .iter()
            .map(|service| service.settle_directory_move(tx).unwrap())
            .collect();
        assert!(f.stores[0]
            .release_directory_move(tx, settlements[..settlements.len() - 1].to_vec())
            .is_err());
        let mut wrong = settlements.clone();
        wrong[0] = proof; // A decision cannot substitute for namespace settlement.
        assert!(f.stores[0].release_directory_move(tx, wrong).is_err());
        let mut reversed = settlements.clone();
        reversed.reverse();
        let release = f.stores[0].release_directory_move(tx, reversed).unwrap();
        assert_eq!(
            f.stores[0].release_directory_move(tx, settlements).unwrap(),
            release
        );
        for id in 1..count as usize {
            f.stores[id].import_move_release(tx, release).unwrap();
            f.stores[id].import_move_release(tx, release).unwrap();
        }
        for (id, service) in f.services.iter().enumerate() {
            assert_eq!(f.stores[id].pending_topology().unwrap(), None);
            let prefix = f.stores[id].durable_prefix();
            service.settle_directory_move(tx).unwrap();
            assert_eq!(f.stores[id].durable_prefix(), prefix);
        }
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_move_rejects_foreign_victim_children_before_freezing() {
    let (f, _, intent) = setup(4).await;
    let victim = &intent.replacement.as_ref().unwrap().inode.view;
    let name = name(&f, victim.handle.file(), 3, "nonempty");
    f.services[3]
        .execute(create_file(&victim.handle, name.clone()))
        .unwrap();
    assert!(matches!(
        f.services[3].prepare_directory_move(0, intent.clone()),
        Err(Error::Errno(libc::ENOTEMPTY))
    ));
    assert_eq!(f.stores[3].durable_prefix(), 0);
    f.services[3].execute(lookup(&victim.handle, name)).unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_move_abort_releases_only_its_owned_admission() {
    let (f, root, intent) = setup(4).await;
    let tx = intent.transaction;
    for id in 0..3 {
        f.services[id]
            .prepare_directory_move(0, intent.clone())
            .unwrap();
    }
    f.services[0]
        .abort_directory_move(0, intent.clone(), None)
        .unwrap();
    let proof = f.stores[0].move_abort_evidence(tx).unwrap();
    for id in 1..4 {
        f.services[id]
            .abort_directory_move(0, intent.clone(), Some(proof))
            .unwrap();
    }
    for (id, service) in f.services.iter().enumerate() {
        assert!(service.prepare_directory_move(0, intent.clone()).is_err());
        service
            .execute(create_file(
                &intent.directory.view.handle,
                name(&f, intent.directory.view.handle.file(), id, "after-abort"),
            ))
            .unwrap();
        service
            .abort_directory_move(0, intent.clone(), if id == 0 { None } else { Some(proof) })
            .unwrap();
    }
    let source_owner = f
        .manifest
        .route(root.handle.file(), &intent.source.name)
        .unwrap()
        .authority as usize;
    assert!(
        matches!(f.services[source_owner].execute(lookup(&root.handle, intent.source.name.clone())).unwrap(), NamespaceReply::Entry {file, ..} if file == intent.directory.view.handle.file())
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_name_directory_move_keeps_nonempty_directory_and_epoch() {
    let (f, _, mut intent) = setup(4).await;
    intent.destination = intent.source.clone();
    intent.replacement = Some(DirectoryMoveReplacement {
        name_version: intent.source_version,
        inode: intent.directory.clone(),
    });
    intent.ancestry.remove(0); // Destination is now the root, not the other parent.
    let moved = &intent.directory.view;
    let child = name(&f, moved.handle.file(), 3, "noop-child");
    f.services[3]
        .execute(create_file(&moved.handle, child.clone()))
        .unwrap();
    let receipts = f
        .services
        .iter()
        .map(|service| {
            service
                .prepare_directory_move(0, intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    f.stores[0]
        .commit(intent.transaction, intent.digest().unwrap(), receipts)
        .unwrap();
    let proof = f.stores[0]
        .move_commit_evidence(intent.transaction)
        .unwrap();
    f.services[0]
        .apply_directory_move(intent.transaction)
        .unwrap();
    for service in &f.services[1..] {
        service
            .import_directory_move(intent.transaction, proof)
            .unwrap();
    }
    assert_eq!(
        f.services[moved.handle.file().home_authority as usize]
            .directory_view(moved.handle.file())
            .unwrap(),
        *moved
    );
    f.services[3].execute(lookup(&moved.handle, child)).unwrap();
    let owner = f
        .manifest
        .route(intent.source.directory.file(), &intent.source.name)
        .unwrap()
        .authority as usize;
    assert!(
        matches!(f.services[owner].execute(lookup(&intent.source.directory, intent.source.name)).unwrap(), NamespaceReply::Entry {file, ..} if file == moved.handle.file())
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_ancestor_barrier_prevents_move_prepare_without_freezing_children() {
    let (f, _, intent) = setup(4).await;
    let parent = intent.destination.directory.file();
    let service = &f.services[parent.home_authority as usize];
    let before = service.directory_view(parent).unwrap();
    let mut after = before.clone();
    after.handle = DirectoryHandle::new(&f.manifest, parent, 2).unwrap();
    after.mode = libc::S_IFDIR | 0o700;
    let barrier = DirectoryBarrierIntent {
        format_version: 3,
        removal: None,
        require_empty: false,
        manifest: f.manifest.encode(),
        transaction: TxId {
            coordinator_authority: parent.home_authority,
            coordinator_generation: 3,
            sequence: 99,
        },
        before,
        after,
        changed_at: 43,
    };
    service
        .prepare_directory_barrier(parent.home_authority, barrier.clone())
        .unwrap();
    let prefix = f.stores[parent.home_authority as usize].durable_prefix();
    assert!(matches!(
        service.prepare_directory_move(0, intent.clone()),
        Err(Error::Errno(libc::EBUSY))
    ));
    assert_eq!(
        f.stores[parent.home_authority as usize].durable_prefix(),
        prefix
    );
    assert_eq!(
        f.stores[parent.home_authority as usize]
            .pending_topology()
            .unwrap(),
        None
    );
    let child = name(
        &f,
        intent.directory.view.handle.file(),
        parent.home_authority as usize,
        "barrier-unrelated-child",
    );
    service
        .execute(create_file(&intent.directory.view.handle, child))
        .unwrap();
    service
        .abort_directory_with_decision(parent.home_authority, barrier, None)
        .unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settled_abort_allows_next_move_and_old_release_cannot_clear_it() {
    let (f, _, mut intent) = setup(4).await;
    let old = intent.transaction;
    let mut old_release = None;
    for round in 0..2 {
        let tx = intent.transaction;
        for service in &f.services {
            service.prepare_directory_move(0, intent.clone()).unwrap();
        }
        if let Some(release) = old_release {
            for store in &f.stores[1..] {
                store.import_move_release(old, release).unwrap();
            }
            for store in &f.stores {
                assert_eq!(store.pending_topology().unwrap(), Some(tx));
            }
        }
        f.services[0]
            .abort_directory_move(0, intent.clone(), None)
            .unwrap();
        let decision = f.stores[0].move_abort_evidence(tx).unwrap();
        for service in &f.services[1..] {
            service
                .abort_directory_move(0, intent.clone(), Some(decision))
                .unwrap();
        }
        let receipts: Vec<_> = f
            .services
            .iter()
            .map(|service| service.settle_directory_move(tx).unwrap())
            .collect();
        let mut duplicate = receipts.clone();
        duplicate[3] = duplicate[2];
        assert!(f.stores[0].release_directory_move(tx, duplicate).is_err());
        assert!(f.stores[1]
            .release_directory_move(tx, receipts.clone())
            .is_err());
        let release = f.stores[0].release_directory_move(tx, receipts).unwrap();
        for store in &f.stores[1..] {
            store.import_move_release(tx, release).unwrap();
        }
        for store in &f.stores {
            assert_eq!(store.pending_topology().unwrap(), None);
        }
        if round == 0 {
            old_release = Some(release);
        }
        intent.transaction.sequence += 1;
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_move_control_uses_authenticated_mesh_and_completes_release() {
    use legofs_common::serving_transport::internal::{encode_internal, InternalOperationError};
    for count in [1, 2, 4] {
        let (f, _, mut intent) = setup(count).await;
        for commit in [false, true] {
            let tx = intent.transaction;
            let digest = intent.digest().unwrap();
            let own = f.services[0]
                .prepare_directory_move(0, intent.clone())
                .unwrap();
            let prepare = AuthorityInternalOp::MovePrepare {
                transaction: tx,
                digest,
                prepared: own.receipt.durable,
            };
            assert!(encode_internal(&prepare).unwrap().len() <= 128);
            if count == 4 {
                let prefix = f.stores[2].durable_prefix();
                assert!(matches!(
                    f.meshes[1].call(2, &prepare).await.unwrap(),
                    AuthorityInternalResponse::Prepared(Err(InternalOperationError::Invalid))
                ));
                assert_eq!(f.stores[2].durable_prefix(), prefix);
            }
            let mut receipts = vec![own.receipt];
            for peer in 1..count {
                let AuthorityInternalResponse::Prepared(Ok(prepared)) =
                    f.meshes[0].call(peer, &prepare).await.unwrap()
                else {
                    panic!("prepare")
                };
                receipts.push(prepared.receipt);
                assert!(matches!(
                    f.meshes[0]
                        .call(peer, &AuthorityInternalOp::MoveSettle { transaction: tx })
                        .await
                        .unwrap(),
                    AuthorityInternalResponse::MoveSettled(Err(_))
                ));
            }
            let operation = if commit {
                f.stores[0].commit(tx, digest, receipts).unwrap();
                let decision = f.stores[0].move_commit_evidence(tx).unwrap();
                f.services[0].apply_directory_move(tx).unwrap();
                AuthorityInternalOp::MoveApply {
                    transaction: tx,
                    decision,
                }
            } else {
                f.services[0]
                    .abort_directory_move(0, intent.clone(), None)
                    .unwrap();
                AuthorityInternalOp::MoveAbort {
                    transaction: tx,
                    digest,
                    decision: f.stores[0].move_abort_evidence(tx).unwrap(),
                }
            };
            assert!(encode_internal(&operation).unwrap().len() <= 128);
            let mut settled = vec![f.services[0].settle_directory_move(tx).unwrap()];
            for peer in 1..count {
                let AuthorityInternalResponse::MoveSettled(Ok(reference)) =
                    f.meshes[0].call(peer, &operation).await.unwrap()
                else {
                    panic!("settlement")
                };
                assert_eq!(reference.authority, peer);
                let repeated = f.meshes[0].call(peer, &operation).await.unwrap();
                assert_eq!(
                    repeated,
                    AuthorityInternalResponse::MoveSettled(Ok(reference))
                );
                settled.push(reference);
            }
            let release = f.stores[0].release_directory_move(tx, settled).unwrap();
            for peer in 1..count {
                let op = AuthorityInternalOp::MoveRelease {
                    transaction: tx,
                    release,
                };
                assert!(matches!(
                    f.meshes[0].call(peer, &op).await.unwrap(),
                    AuthorityInternalResponse::Unit(Ok(()))
                ));
                assert_eq!(f.stores[peer as usize].pending_topology().unwrap(), None);
            }
            assert_eq!(f.stores[0].pending_topology().unwrap(), None);
            intent.transaction.sequence += 1;
        }
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owned_move_warms_cold_peers_before_freeze_without_origin_callback() {
    for count in [1, 2, 4] {
        let (f, _, intent) = setup_views(count, false).await;
        let origin = intent
            .source
            .directory
            .route(&f.manifest, &intent.source.name)
            .unwrap()
            .authority as usize;
        let before = f.meshes[origin].counters();
        if origin != 0 {
            let missing = DirectoryHandle::new(
                &f.manifest,
                FileId {
                    local_ino: 9999,
                    ..f.manifest.root()
                },
                1,
            )
            .unwrap();
            let op = AuthorityInternalOp::MoveWarm {
                directories: vec![missing],
                cache_only: true,
            };
            assert!(matches!(
                f.meshes[0].call(origin as u32, &op).await.unwrap(),
                AuthorityInternalResponse::Unit(Err(_))
            ));
            assert_eq!(
                f.meshes[origin].counters(),
                before,
                "cache-only miss queried root"
            );
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            f.services[0].advance_directory_move(intent.clone(), f.meshes[0].clone()),
        )
        .await
        .unwrap()
        .unwrap();
        if origin != 0 {
            assert_eq!(
                f.meshes[origin].counters(),
                before,
                "original caller issued reverse requests"
            );
        }
        for store in &f.stores {
            assert!(store.directory_move(intent.transaction).unwrap().committed);
            assert_eq!(store.pending_topology().unwrap(), None);
        }
        let peer = intent
            .destination
            .directory
            .route(&f.manifest, &intent.destination.name)
            .unwrap()
            .authority as usize;
        assert!(
            matches!(f.services[peer].execute(lookup(&intent.destination.directory, intent.destination.name.clone())).unwrap(), NamespaceReply::Entry {file, ..} if file == intent.directory.view.handle.file())
        );
        f.services[0]
            .advance_directory_move(intent.clone(), f.meshes[0].clone())
            .await
            .unwrap();
        let mut altered = intent.clone();
        altered.changed_at += 1;
        assert!(f.services[0]
            .advance_directory_move(altered, f.meshes[0].clone())
            .await
            .is_err());
        assert!(f.services[0]
            .cancel_directory_move(intent.transaction, f.meshes[0].clone())
            .await
            .is_err());
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owned_move_definite_rejection_finishes_all_member_abort_and_release() {
    let (f, root, intent) = setup_views(4, false).await;
    let victim = &intent.replacement.as_ref().unwrap().inode.view;
    f.services[3]
        .install_directory_from_home(victim.handle.file().home_authority, victim.clone())
        .unwrap();
    let child = name(&f, victim.handle.file(), 3, "owned-nonempty");
    f.services[3]
        .execute(create_file(&victim.handle, child.clone()))
        .unwrap();
    assert!(matches!(
        f.services[0]
            .advance_directory_move(intent.clone(), f.meshes[0].clone())
            .await,
        Err(Error::Errno(libc::ENOTEMPTY))
    ));
    for store in &f.stores {
        assert!(store.move_is_aborted(intent.transaction).unwrap());
        assert_eq!(store.pending_topology().unwrap(), None);
    }
    let source_owner = intent
        .source
        .directory
        .route(&f.manifest, &intent.source.name)
        .unwrap()
        .authority as usize;
    f.services[source_owner]
        .execute(lookup(&root.handle, intent.source.name.clone()))
        .unwrap();
    f.services[3]
        .execute(lookup(&victim.handle, child))
        .unwrap();
    assert!(f.services[0]
        .advance_directory_move(intent.clone(), f.meshes[0].clone())
        .await
        .is_err());
    f.services[0]
        .cancel_directory_move(intent.transaction, f.meshes[0].clone())
        .await
        .unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_move_waiter_does_not_cancel_prepared_authority_work() {
    let (mut f, _, intent) = setup(4).await;
    f.services[0]
        .prepare_directory_move(0, intent.clone())
        .unwrap();
    let worker = f.workers.swap_remove(3);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let root = f.services[0].clone();
    let mesh = f.meshes[0].clone();
    let request = intent.clone();
    let before = mesh.counters();
    let waiting = tokio::spawn(async move { root.advance_directory_move(request, mesh).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.meshes[0].counters().0 < before.0 + 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    assert_eq!(
        f.stores[0].pending_topology().unwrap(),
        Some(intent.transaction)
    );
    f.workers.push(f._authorities[3].spawn_progress());
    tokio::time::timeout(Duration::from_secs(10), async {
        while f
            .stores
            .iter()
            .any(|store| store.pending_topology().unwrap().is_some())
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Reentry joins after the owned topology task and drains all release replies.
    f.services[0]
        .advance_directory_move(intent.clone(), f.meshes[0].clone())
        .await
        .unwrap();
    for store in &f.stores {
        assert!(store.directory_move(intent.transaction).unwrap().committed);
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_directory_rename_builds_root_intent_and_moves_back_on_cold_mesh() {
    for count in [1, 2, 4] {
        let (f, _, before) = setup_request_views(count, false, false).await;
        let file = before.directory.view.handle.file();
        let origin = before
            .source
            .directory
            .route(&f.manifest, &before.source.name)
            .unwrap()
            .authority as usize;
        let target = before
            .destination
            .directory
            .route(&f.manifest, &before.destination.name)
            .unwrap()
            .authority as usize;
        let op = NamespaceOp::RenameFile {
            source: before.source.clone(),
            destination: before.destination.clone(),
            cred: Cred::root(),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            f.services[origin].clone().execute_serving(op),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(result, NamespaceReply::Entry {file: actual, ..} if actual == file));
        let transactions = f.stores[0].directory_moves().unwrap();
        assert_eq!(transactions.len(), 1);
        let actual = &transactions[0].intent;
        assert_eq!(actual.source, before.source);
        assert_eq!(actual.destination, before.destination);
        assert_eq!(actual.directory, before.directory);
        assert_eq!(actual.ancestry, before.ancestry);
        assert_eq!(actual.transaction.coordinator_authority, 0);
        assert_ne!(
            actual.transaction, before.transaction,
            "request selected its own transaction"
        );
        for store in &f.stores {
            assert!(store.directory_move(actual.transaction).unwrap().committed);
            assert_eq!(store.pending_topology().unwrap(), None);
        }
        let reverse = NamespaceOp::RenameFile {
            source: before.destination.clone(),
            destination: before.source.clone(),
            cred: Cred::root(),
        };
        tokio::time::timeout(
            Duration::from_secs(10),
            f.services[target].clone().execute_serving(reverse),
        )
        .await
        .unwrap()
        .unwrap();
        let inode = f.services[file.home_authority as usize]
            .execute(NamespaceOp::ReadInode { file })
            .unwrap();
        let NamespaceReply::Inode(inode) = inode else {
            panic!("inode")
        };
        assert_eq!(inode.parent, Some(before.source.directory.file()));
        f.services[origin]
            .clone()
            .execute_serving(NamespaceOp::RenameFile {
                source: before.source.clone(),
                destination: before.source.clone(),
                cred: Cred::root(),
            })
            .await
            .unwrap();
        assert!(
            matches!(f.services[file.home_authority as usize].execute(NamespaceOp::ReadInode {file}).unwrap(), NamespaceReply::Inode(after) if after == inode)
        );
        assert_eq!(f.stores[0].directory_moves().unwrap().len(), 3);
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_directory_rename_rejects_cycle_without_persisting_transaction() {
    let (f, _, before) = setup_request_views(4, false, false).await;
    let file = before.directory.view.handle.file();
    let source_owner = before
        .source
        .directory
        .route(&f.manifest, &before.source.name)
        .unwrap()
        .authority as usize;
    let child_owner = 3;
    f.services[child_owner]
        .install_directory_from_home(file.home_authority, before.directory.view.clone())
        .unwrap();
    let (_, child) = create_dir(&f, &before.directory.view, child_owner, "cycle-child");
    let destination = FileLinkName {
        directory: child.handle.clone(),
        name: name(&f, child.handle.file(), 2, "cycle-target"),
    };
    let prefixes: Vec<_> = f
        .stores
        .iter()
        .map(|store| store.durable_prefix())
        .collect();
    assert!(matches!(
        f.services[source_owner]
            .clone()
            .execute_serving(NamespaceOp::RenameFile {
                source: before.source.clone(),
                destination,
                cred: Cred::root()
            })
            .await,
        Err(Error::Invalid)
    ));
    assert_eq!(
        f.stores
            .iter()
            .map(|store| store.durable_prefix())
            .collect::<Vec<_>>(),
        prefixes
    );
    assert!(f.services[source_owner]
        .execute(lookup(&before.source.directory, before.source.name))
        .is_ok());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_request_authentication_precedes_snapshot_queries() {
    use legofs_common::namespace::DirectoryMoveRequest;
    let (f, _, intent) = setup_request_views(4, false, false).await;
    let request = DirectoryMoveRequest {
        source: intent.source.clone(),
        source_version: intent.source_version,
        directory: intent.directory.clone(),
        destination: intent.destination.clone(),
        replacement: intent.replacement.clone(),
        cred: Cred::root(),
    };
    let before = f.meshes[0].counters();
    assert!(matches!(
        f.meshes[2]
            .call(0, &AuthorityInternalOp::MoveMutate { request })
            .await
            .unwrap(),
        AuthorityInternalResponse::DirectoryMoved(Err(Error::Invalid))
    ));
    assert_eq!(f.meshes[0].counters(), before);
    let target = intent
        .destination
        .directory
        .route(&f.manifest, &intent.destination.name)
        .unwrap()
        .authority;
    assert!(matches!(
        f.meshes[3]
            .call(
                target,
                &AuthorityInternalOp::MoveTarget {
                    source: intent.source,
                    destination: intent.destination,
                    cred: Cred::root()
                }
            )
            .await
            .unwrap(),
        AuthorityInternalResponse::MoveTarget(Err(Error::Invalid))
    ));
    for store in &f.stores {
        assert_eq!(store.durable_prefix(), 0);
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_original_move_lane_finishes_and_accepts_next_request() {
    let (mut f, _, before) = setup(4).await;
    let file = before.directory.view.handle.file();
    let origin = before
        .source
        .directory
        .route(&f.manifest, &before.source.name)
        .unwrap()
        .authority as usize;
    assert_eq!(origin, 1);
    // Stop only the source authority's request consumer. Its outbound lane to
    // root remains live. Root can read ancestry, but cannot finish cache-only
    // warming on this source until the same consumer resumes.
    let worker = f.workers.swap_remove(origin);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let caller = f.meshes[origin].clone();
    let request = DirectoryMoveRequest {
        source: before.source.clone(),
        source_version: before.source_version,
        directory: before.directory.clone(),
        destination: before.destination.clone(),
        replacement: before.replacement.clone(),
        cred: Cred::root(),
    };
    let root_before = f.meshes[0].counters().0;
    let waiting = tokio::spawn(async move {
        caller
            .call(0, &AuthorityInternalOp::MoveMutate { request })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        // One remote ancestry snapshot plus three warm requests. All fixture
        // views are installed, so local warming makes no additional requests.
        while f.meshes[0].counters().0 < root_before + 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!waiting.is_finished());
    assert!(f.stores[0].directory_moves().unwrap().is_empty());
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    f.workers.push(f._authorities[origin].spawn_progress());
    // This uses the exact original SPSC lane. It must consume the abandoned
    // MoveMutate reply before it can return its own typed response.
    let reply = tokio::time::timeout(
        Duration::from_secs(10),
        f.meshes[origin].call(
            0,
            &AuthorityInternalOp::MoveInode {
                file: f.manifest.root(),
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(reply, AuthorityInternalResponse::MoveInode(Ok(inode))
        if inode.view.handle.file() == f.manifest.root())
    );
    let moves = f.stores[0].directory_moves().unwrap();
    assert_eq!(moves.len(), 1);
    let tx = moves[0].intent.transaction;
    for store in &f.stores {
        assert!(store.directory_move(tx).unwrap().committed);
        assert_eq!(store.pending_topology().unwrap(), None);
    }
    assert!(matches!(
        f.services[origin].execute(lookup(&before.source.directory, before.source.name.clone())),
        Err(Error::NotFound)
    ));
    let target = before
        .destination
        .directory
        .route(&f.manifest, &before.destination.name)
        .unwrap()
        .authority as usize;
    assert!(matches!(f.services[target].execute(lookup(
        &before.destination.directory, before.destination.name.clone())).unwrap(),
        NamespaceReply::Entry { file: actual, .. } if actual == file));
    // A subsequent public move must obtain a fresh topology slot without any
    // retry/reentry API call completing the cancelled transaction for it.
    tokio::time::timeout(
        Duration::from_secs(10),
        f.services[target]
            .clone()
            .execute_serving(NamespaceOp::RenameFile {
                source: before.destination,
                destination: before.source,
                cred: Cred::root(),
            }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(f.stores[0].directory_moves().unwrap().len(), 2);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_move_recovery_obeys_decision_and_propagates_root_release() {
    for cut in 0..3 {
        let (f, _, intent) = setup(4).await;
        let tx = intent.transaction;
        let mut receipts = vec![
            f.services[0]
                .prepare_directory_move(0, intent.clone())
                .unwrap()
                .receipt,
        ];
        // The undecided cut includes a real prepared peer and two peers which
        // have never seen the intent. All must accept the same evidenced abort.
        receipts.push(
            f.services[1]
                .prepare_directory_move(0, intent.clone())
                .unwrap()
                .receipt,
        );
        if cut > 0 {
            for service in &f.services[2..] {
                receipts.push(
                    service
                        .prepare_directory_move(0, intent.clone())
                        .unwrap()
                        .receipt,
                );
            }
            f.stores[0]
                .commit(tx, intent.digest().unwrap(), receipts)
                .unwrap();
        }
        if cut == 2 {
            let proof = f.stores[0].move_commit_evidence(tx).unwrap();
            let mut settled = Vec::new();
            for (id, service) in f.services.iter().enumerate() {
                if id != 0 {
                    f.stores[id].import_move_commit(tx, proof).unwrap();
                }
                service.apply_directory_move(tx).unwrap();
                settled.push(service.settle_directory_move(tx).unwrap());
            }
            f.stores[0].release_directory_move(tx, settled).unwrap();
            assert_eq!(f.stores[0].pending_topology().unwrap(), None);
            assert_eq!(f.stores[3].pending_topology().unwrap(), Some(tx));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            f.services[0].recover_directory_moves(f.meshes[0].clone()),
        )
        .await
        .unwrap()
        .unwrap();
        for store in &f.stores {
            assert_eq!(store.pending_topology().unwrap(), None);
            assert_eq!(store.move_is_aborted(tx).unwrap(), cut == 0);
            if cut > 0 {
                assert!(store.directory_move(tx).unwrap().committed);
            }
        }
        assert_eq!(
            f.stores[0].directory_move_recovery_transactions().unwrap(),
            vec![tx]
        );
        let prefixes: Vec<_> = f.stores.iter().map(|s| s.durable_prefix()).collect();
        f.services[0]
            .recover_directory_moves(f.meshes[0].clone())
            .await
            .unwrap();
        assert_eq!(
            prefixes,
            f.stores
                .iter()
                .map(|s| s.durable_prefix())
                .collect::<Vec<_>>()
        );
        // A peer must never originate a recovery decision for the root.
        assert!(matches!(
            f.services[1]
                .recover_directory_move(tx, f.meshes[1].clone())
                .await,
            Err(Error::Invalid)
        ));
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_dispatch_rejects_new_work_but_finishes_evidenced_abort() {
    use legofs_common::serving_transport::internal::{decode_internal, encode_internal};
    use legofs_server::internal_dispatcher::InternalDispatchError;
    let (f, _, intent) = setup(2).await;
    let tx = intent.transaction;
    let prepared = f.services[0]
        .prepare_directory_move(0, intent.clone())
        .unwrap();
    let dispatcher = AuthorityInternalDispatcher::new_namespace_for_peer(
        f.stores[1].clone(),
        f.services[1].clone(),
        0,
    )
    .unwrap();
    for op in [
        AuthorityInternalOp::MovePrepare {
            transaction: tx,
            digest: intent.digest().unwrap(),
            prepared: prepared.receipt.durable,
        },
        AuthorityInternalOp::MoveInode {
            file: intent.directory.view.handle.file(),
        },
        AuthorityInternalOp::MoveWarm {
            directories: vec![intent.source.directory.clone()],
            cache_only: true,
        },
    ] {
        let before = f.stores[1].durable_prefix();
        assert!(matches!(
            dispatcher
                .dispatch_recovery(op.opcode(), &encode_internal(&op).unwrap())
                .await,
            Err(InternalDispatchError::RecoveryOnly)
        ));
        assert_eq!(f.stores[1].durable_prefix(), before);
    }
    f.services[0]
        .abort_directory_move(0, intent.clone(), None)
        .unwrap();
    let op = AuthorityInternalOp::MoveAbort {
        transaction: tx,
        digest: intent.digest().unwrap(),
        decision: f.stores[0].move_abort_evidence(tx).unwrap(),
    };
    let response: AuthorityInternalResponse = decode_internal(
        &dispatcher
            .dispatch_recovery(op.opcode(), &encode_internal(&op).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        response,
        AuthorityInternalResponse::MoveSettled(Ok(_))
    ));
    assert!(f.stores[1].move_is_aborted(tx).unwrap());
    f.services[0]
        .recover_directory_moves(f.meshes[0].clone())
        .await
        .unwrap();
    f.close().await;
}
