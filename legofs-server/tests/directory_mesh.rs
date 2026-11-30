#[path = "directory_mesh/bootstrap.rs"]
mod bootstrap;
#[path = "directory_mesh/client_lanes.rs"]
mod client_lanes;
#[path = "directory_mesh/directory_moves.rs"]
mod directory_moves;
#[path = "directory_mesh/file_links.rs"]
mod file_links;
#[path = "directory_mesh/reconnect.rs"]
mod reconnect;
#[path = "directory_mesh/renames.rs"]
mod renames;

use legofs_common::serving_transport::{
    direct_metadata::CxlDirectMetadataStore,
    durable_journal::CxlDurableJournal,
    internal::{AuthorityInternalOp, AuthorityInternalResponse, MarkerSegmentDescriptor, TxId},
    layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
};
use legofs_common::{
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    metadata::metadata::Metadata,
    namespace::{
        DirectoryBarrierIntent, DirectoryHandle, InodeUpdate, NamespaceBatch, NamespaceInode,
        NamespaceJournal, NamespaceManifest,
    },
};
use legofs_server::{
    authority_mesh::{lane_generation, serving_incarnation, AuthorityMesh},
    authority_transaction::AuthorityTransactionStore,
    cxl_serving::CxlServingAuthority,
    internal_dispatcher::AuthorityInternalDispatcher,
    namespace_authority::NamespaceAuthority,
    LegofsServer, ServerConfig,
};
use std::{collections::BTreeMap, fs::OpenOptions, sync::Arc, time::Duration};

const PARTITION: u64 = 256 * 1024 * 1024;
const CLUSTER: u64 = 7;
const LANES: u32 = 24;

struct Fixture {
    directory: std::path::PathBuf,
    manifest: NamespaceManifest,
    services: Vec<Arc<NamespaceAuthority>>,
    stores: Vec<Arc<AuthorityTransactionStore>>,
    meshes: Vec<Arc<AuthorityMesh>>,
    _authorities: Vec<Arc<CxlServingAuthority>>,
    workers: Vec<tokio::task::JoinHandle<()>>,
}
impl Fixture {
    async fn new(count: u32) -> Self {
        Self::with_split_directory(count, false).await
    }

    async fn with_split_directory(count: u32, split: bool) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "legofs-directory-mesh-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("region");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.set_len(PARTITION * count as u64).unwrap();
        let ids: Vec<_> = (0..count).collect();
        let manifest = NamespaceManifest::new([8; 16], 3, &ids).unwrap();
        let mut mappings = Vec::new();
        let mut layouts = Vec::new();
        let mut authorities = Vec::new();
        let mut journals = Vec::new();
        for id in 0..count {
            let layout = ServingRegionLayout::new(
                id as u64 * PARTITION,
                PARTITION,
                LANES,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let mapping = Arc::new(
                FabricRegionMapping::open(
                    &path,
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            );
            let authority = CxlServingAuthority::initialize_transport_only(
                mapping.clone(),
                layout,
                3,
                id,
                serving_incarnation(CLUSTER, id),
                1,
                1,
                1,
            )
            .unwrap();
            journals.push(
                CxlDurableJournal::open(
                    mapping.clone(),
                    layout.txn_journal_offset,
                    layout.txn_journal_length,
                    id,
                    3,
                    1,
                )
                .unwrap(),
            );
            mappings.push(mapping);
            layouts.push(layout);
            authorities.push(authority);
        }
        let readers: BTreeMap<_, _> = journals
            .iter()
            .enumerate()
            .map(|(id, j)| (id as u32, j.reader()))
            .collect();
        let mut services = Vec::new();
        let mut stores = Vec::new();
        for (id, journal) in journals.into_iter().enumerate() {
            let layout = layouts[id];
            let mapping = mappings[id].clone();
            let id = id as u32;
            let store = Arc::new(
                AuthorityTransactionStore::open(
                    id,
                    3,
                    1,
                    serving_incarnation(CLUSTER, id),
                    MarkerSegmentDescriptor {
                        authority: id,
                        format_generation: 3,
                        segment_generation: 1,
                        region_offset: layout.marker_segment_offset,
                        length: layout.marker_segment_length,
                    },
                    Some(mapping.clone()),
                    journal,
                    readers.clone(),
                )
                .unwrap(),
            );
            let mut namespace = NamespaceJournal::create_new(
                &directory.join(format!("namespace-{id}.wal")),
                manifest.clone(),
                id,
            )
            .unwrap();
            if id == 0 {
                let mut metadata = Metadata::new_dir(0o777, 100, 100, 1);
                metadata.ino = 1;
                metadata.home_authority = Some(0);
                metadata.home_generation = 3;
                namespace
                    .append(&NamespaceBatch {
                        control: None,
                        truncate: None,
                        dentries: vec![],
                        inodes: vec![InodeUpdate {
                            file: manifest.root(),
                            expected_version: None,
                            after: Some(NamespaceInode {
                                symlink_target: None,
                                metadata,
                                parent: Some(manifest.root()),
                                control_epoch: 1,
                            }),
                        }],
                    })
                    .unwrap();
            }
            if split {
                assert!(count >= 2);
                let mut file = manifest.root();
                file.local_ino = 2;
                if id == 0 {
                    let mut metadata = Metadata::new_dir(0o755, 300, 300, 1);
                    metadata.ino = file.local_ino;
                    metadata.home_authority = Some(0);
                    metadata.home_generation = 3;
                    namespace
                        .append(&NamespaceBatch {
                            inodes: vec![InodeUpdate {
                                file,
                                expected_version: None,
                                after: Some(NamespaceInode {
                                    symlink_target: None,
                                    metadata,
                                    parent: Some(manifest.root()),
                                    control_epoch: 1,
                                }),
                            }],
                            ..Default::default()
                        })
                        .unwrap();
                } else if id == 1 {
                    namespace
                        .append(&NamespaceBatch {
                            dentries: vec![legofs_common::namespace::DentryUpdate {
                                parent: manifest.root(),
                                name: split_directory_name(&manifest),
                                expected_version: None,
                                after: Some(file),
                                after_is_directory: true,
                                modified_at: 1,
                            }],
                            ..Default::default()
                        })
                        .unwrap();
                }
            }
            let service = Arc::new(
                NamespaceAuthority::from_journal(
                    namespace,
                    mapping,
                    layout,
                    serving_incarnation(CLUSTER, id),
                )
                .unwrap(),
            );
            service
                .attach_directory_transactions(store.clone())
                .unwrap();
            services.push(service);
            stores.push(store);
        }
        for destination in 0..count {
            for source in 0..count {
                if source == destination {
                    continue;
                }
                let dispatcher = AuthorityInternalDispatcher::new_namespace_for_peer(
                    stores[destination as usize].clone(),
                    services[destination as usize].clone(),
                    source,
                )
                .unwrap();
                let lane = layouts[destination as usize]
                    .authority_internal_lane_id(source, destination)
                    .unwrap();
                // A source binding cannot be installed into another source's slot.
                assert!(authorities[destination as usize]
                    .register_internal_lane(
                        lane + 1,
                        CLUSTER,
                        lane_generation(CLUSTER, lane + 1),
                        dispatcher.clone()
                    )
                    .is_err());
                authorities[destination as usize]
                    .register_internal_lane(
                        lane,
                        CLUSTER,
                        lane_generation(CLUSTER, lane),
                        dispatcher,
                    )
                    .unwrap();
            }
            authorities[destination as usize]
                .publish_genesis_serving()
                .unwrap();
        }
        let workers = authorities.iter().map(|a| a.spawn_progress()).collect();
        let mut meshes = Vec::new();
        for source in 0..count {
            let mesh = AuthorityMesh::map(
                &path,
                source,
                count,
                PARTITION * count as u64,
                LANES,
                4096,
                CLUSTER,
                3,
                1,
            )
            .unwrap();
            for connector in mesh.spawn_connectors() {
                tokio::time::timeout(Duration::from_secs(5), connector)
                    .await
                    .unwrap()
                    .unwrap();
            }
            meshes.push(mesh);
        }
        for (service, mesh) in services.iter().zip(&meshes) {
            service.attach_mesh(mesh.clone()).unwrap();
        }
        Self {
            directory,
            manifest,
            services,
            stores,
            meshes,
            _authorities: authorities,
            workers,
        }
    }
    fn intent(&self) -> DirectoryBarrierIntent {
        let before = self.services[0]
            .directory_view(self.manifest.root())
            .unwrap();
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(
            &self.manifest,
            self.manifest.root(),
            before.handle.control_epoch() + 1,
        )
        .unwrap();
        after.mode = libc::S_IFDIR | 0o700;
        DirectoryBarrierIntent {
            format_version: 3,
            removal: None,
            require_empty: false,
            manifest: self.manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 1,
            },
            before,
            after,
            changed_at: 42,
        }
    }
    async fn close(mut self) {
        for mesh in &self.meshes {
            let (sq, cq) = mesh.counters();
            assert_eq!(sq, cq);
        }
        for worker in self.workers.drain(..) {
            worker.abort();
            assert!(worker.await.unwrap_err().is_cancelled());
        }
        let directory = self.directory.clone();
        drop(self);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_and_four_authorities_complete_permission_barrier_over_real_mesh() {
    for count in [2, 4] {
        let fixture = Fixture::new(count).await;
        let mesh = &fixture.meshes[0];
        let home = &fixture.services[0];
        home.distribute_directory_view(fixture.manifest.root(), mesh)
            .await
            .unwrap();
        let intent = fixture.intent();
        home.advance_directory_barrier(intent.clone(), mesh)
            .await
            .unwrap();
        for (store, service) in fixture.stores.iter().zip(&fixture.services) {
            assert!(
                store
                    .directory_barrier(intent.transaction)
                    .unwrap()
                    .committed
            );
            service
                .install_directory_from_home(0, intent.after.clone())
                .unwrap();
            assert!(service
                .install_directory_from_home(0, intent.before.clone())
                .is_err());
            assert_eq!(store.durable_prefix(), 2);
        }
        assert_eq!(
            mesh.counters(),
            (3 * (count as u64 - 1), 3 * (count as u64 - 1))
        );
        // Resume an already-decided operation: only resend exact decision/apply,
        // no new PREPARE or duplicate journal writes.
        home.resume_directory_barriers(mesh).await.unwrap();
        for store in &fixture.stores {
            assert_eq!(store.durable_prefix(), 2);
        }
        assert_eq!(
            mesh.counters(),
            (4 * (count as u64 - 1), 4 * (count as u64 - 1))
        );
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_prepare_round_stays_undecided_and_explicit_resume_completes_all_members() {
    let fixture = Fixture::new(4).await;
    let mesh = &fixture.meshes[0];
    let home = &fixture.services[0];
    let intent = fixture.intent();
    home.install_directory_from_home(0, intent.before.clone())
        .unwrap();
    home.prepare_directory_barrier(0, intent.clone()).unwrap();
    // Model an interrupted coordinator round: only two remote PREPAREs have
    // been sent. The last member has no receipt; no decision may be inferred.
    for peer in [1, 2] {
        assert!(matches!(
            mesh.call(
                peer,
                &AuthorityInternalOp::DirectoryPrepare {
                    intent: intent.clone()
                }
            )
            .await
            .unwrap(),
            AuthorityInternalResponse::Prepared(Ok(_))
        ));
    }

    assert!(
        !fixture.stores[0]
            .directory_barrier(intent.transaction)
            .unwrap()
            .committed
    );
    for store in &fixture.stores[..3] {
        assert_eq!(store.durable_prefix(), 1);
    }
    assert_eq!(fixture.stores[3].durable_prefix(), 0);
    assert!(home
        .install_directory_from_home(0, intent.before.clone())
        .is_err());
    mesh.call(
        3,
        &AuthorityInternalOp::DirectoryInstall {
            view: intent.before.clone(),
        },
    )
    .await
    .unwrap();
    home.resume_directory_barriers(mesh).await.unwrap();
    for store in &fixture.stores {
        assert_eq!(store.durable_prefix(), 2);
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lane_source_cannot_impersonate_directory_home() {
    let fixture = Fixture::new(2).await;
    let intent = fixture.intent();
    let reply = fixture.meshes[1]
        .call(
            0,
            &AuthorityInternalOp::DirectoryInstall {
                view: intent.before.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(reply, AuthorityInternalResponse::Unit(Err(_))));
    let reply = fixture.meshes[1]
        .call(0, &AuthorityInternalOp::DirectoryPrepare { intent })
        .await
        .unwrap();
    assert!(matches!(reply, AuthorityInternalResponse::Prepared(Err(_))));
    let legacy = AuthorityInternalDispatcher::new(
        fixture.stores[0].clone(),
        LegofsServer::new(&ServerConfig::memory_for_test()),
    );
    let operation = AuthorityInternalOp::DirectoryInstall {
        view: fixture.intent().before,
    };
    let body = legofs_common::serving_transport::internal::encode_internal(&operation).unwrap();
    assert!(
        legacy.dispatch(operation.opcode(), &body).await.is_err(),
        "legacy dispatcher must not accept identity control"
    );
    assert_eq!(fixture.stores[0].durable_prefix(), 0);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mesh_abort_covers_unprepared_members_and_cannot_thaw_a_later_barrier() {
    let fixture = Fixture::new(4).await;
    let home = &fixture.services[0];
    let mesh = &fixture.meshes[0];
    let intent = fixture.intent();
    home.install_directory_from_home(0, intent.before.clone())
        .unwrap();
    home.prepare_directory_barrier(0, intent.clone()).unwrap();
    // Model an interrupted coordinator round: only two remote PREPAREs have
    // been sent. The last member has no receipt; no decision may be inferred.
    for peer in [1, 2] {
        mesh.call(
            peer,
            &AuthorityInternalOp::DirectoryPrepare {
                intent: intent.clone(),
            },
        )
        .await
        .unwrap();
    }

    home.cancel_directory_barrier(intent.transaction, mesh)
        .await
        .unwrap();
    for store in &fixture.stores {
        assert!(store.directory_is_aborted(intent.transaction).unwrap());
    }
    assert_eq!(fixture.stores[3].stats().prepare_receipts, 0);
    assert_eq!(fixture.stores[3].durable_prefix(), 1);
    home.resume_directory_barriers(mesh).await.unwrap();
    home.distribute_directory_view(fixture.manifest.root(), mesh)
        .await
        .unwrap();
    let late = mesh
        .call(
            3,
            &AuthorityInternalOp::DirectoryPrepare {
                intent: intent.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(late, AuthorityInternalResponse::Prepared(Err(_))));
    fixture.services[3]
        .install_directory_from_home(0, intent.before.clone())
        .unwrap();
    let mut next = intent.clone();
    next.transaction.sequence += 1;
    home.prepare_directory_barrier(0, next.clone()).unwrap();
    for peer in [1, 2, 3] {
        assert!(matches!(
            mesh.call(
                peer,
                &AuthorityInternalOp::DirectoryPrepare {
                    intent: next.clone()
                }
            )
            .await
            .unwrap(),
            AuthorityInternalResponse::Prepared(Ok(_))
        ));
    }
    home.cancel_directory_barrier(intent.transaction, mesh)
        .await
        .unwrap();
    for service in &fixture.services {
        assert!(service
            .install_directory_from_home(0, intent.before.clone())
            .is_err());
    }
    home.advance_directory_barrier(next.clone(), mesh)
        .await
        .unwrap();
    assert!(home
        .cancel_directory_barrier(next.transaction, mesh)
        .await
        .is_err());
    for store in &fixture.stores {
        assert!(store.directory_barrier(next.transaction).unwrap().committed);
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_mesh_calls_drain_exact_reply_before_submitting_again() {
    let mut fixture = Fixture::new(2).await;
    let worker = fixture.workers.pop().unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let mesh = &fixture.meshes[0];
    let before = fixture.services[0]
        .directory_view(fixture.manifest.root())
        .unwrap();
    let install = AuthorityInternalOp::DirectoryInstall { view: before };
    {
        let call = mesh.call(1, &install);
        tokio::pin!(call);
        assert!(futures::poll!(call.as_mut()).is_pending());
        assert_eq!(mesh.counters(), (1, 0));
        // Drop after publication, while the destination cannot produce a CQE.
    }
    assert!(mesh.quiesce_peer(1).await.is_err());
    assert!(mesh.reconnect_peer(1).await.is_err());
    // Calling startup again must preserve the lane and its abandoned SQE.
    for connector in mesh.spawn_connectors() {
        tokio::time::timeout(Duration::from_secs(5), connector)
            .await
            .unwrap()
            .unwrap();
    }
    let prepare = AuthorityInternalOp::DirectoryPrepare {
        intent: fixture.intent(),
    };
    {
        let call = mesh.call(1, &prepare);
        tokio::pin!(call);
        assert!(futures::poll!(call.as_mut()).is_pending());
        // Cancelling a second time during drain must not publish another SQE.
        assert_eq!(mesh.counters(), (1, 0));
    }
    fixture
        .workers
        .push(fixture._authorities[1].spawn_progress());
    let response = tokio::time::timeout(Duration::from_secs(5), mesh.call(1, &prepare))
        .await
        .unwrap()
        .unwrap();
    // The abandoned install returned Unit; it cannot satisfy this PREPARE.
    assert!(matches!(
        response,
        AuthorityInternalResponse::Prepared(Ok(_))
    ));
    assert_eq!(mesh.counters(), (2, 2));
    assert_eq!(fixture.stores[1].durable_prefix(), 1);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_barrier_freezes_uncached_members_and_rejects_delayed_resolve_views() {
    use legofs_common::{cred::Cred, error::Error, namespace::NamespaceOp};
    let fixture = Fixture::new(4).await;
    let intent = fixture.intent();
    fixture.services[0]
        .install_directory_from_home(0, intent.before.clone())
        .unwrap();
    // This reply can race PREPARE on peers which have never cached the view.
    let delayed = fixture.services[0]
        .resolve_directory_view(fixture.manifest.root())
        .unwrap();
    fixture.services[0]
        .advance_directory_barrier(intent.clone(), &fixture.meshes[0])
        .await
        .unwrap();
    for (id, service) in fixture.services.iter().enumerate() {
        assert!(service
            .install_directory_from_home(0, delayed.clone())
            .is_err());
        let name = (0..1000)
            .map(|n| format!("late-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == id as u32
            })
            .unwrap();
        assert!(matches!(
            service.execute(NamespaceOp::CreateFile {
                directory: intent.after.handle.clone(),
                name,
                cred: Cred {
                    uid: 200,
                    gid: 200,
                    groups: vec![]
                },
                mode: 0o600
            }),
            Err(Error::PermissionDenied)
        ));
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflicting_transaction_cannot_freeze_an_unrelated_directory() {
    for count in [2, 4] {
        let fixture = Fixture::new(count).await;
        let intent = fixture.intent();
        let peer = &fixture.services[1];
        let receipt = peer.prepare_directory_barrier(0, intent.clone()).unwrap();
        let mut other = intent.clone();
        let mut file = fixture.manifest.root();
        file.local_ino += 100;
        other.before.handle = DirectoryHandle::new(&fixture.manifest, file, 1).unwrap();
        other.after.handle = DirectoryHandle::new(&fixture.manifest, file, 2).unwrap();
        peer.install_directory_from_home(0, other.before.clone())
            .unwrap();
        let prefix = fixture.stores[1].durable_prefix();
        assert!(peer.prepare_directory_barrier(0, other.clone()).is_err());
        assert_eq!(fixture.stores[1].durable_prefix(), prefix);
        // Rejected identity reuse must not poison unrelated directory admission.
        peer.install_directory_from_home(0, other.before.clone())
            .unwrap();
        // The original accepted prepare must remain frozen and retain its proof.
        assert!(peer
            .install_directory_from_home(0, intent.before.clone())
            .is_err());
        assert_eq!(peer.prepare_directory_barrier(0, intent).unwrap(), receipt);
        other.transaction.sequence += 1;
        peer.prepare_directory_barrier(0, other.clone()).unwrap();
        assert!(peer.install_directory_from_home(0, other.before).is_err());
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_barrier_requires_every_shard_and_abort_preserves_children() {
    use legofs_common::{cred::Cred, error::Error, namespace::NamespaceOp};
    for count in [2, 4] {
        let fixture = Fixture::new(count).await;
        let home = &fixture.services[0];
        let mesh = &fixture.meshes[0];
        home.distribute_directory_view(fixture.manifest.root(), mesh)
            .await
            .unwrap();
        let mut intent = fixture.intent();
        intent.require_empty = true;
        let owner = count - 1;
        let name = (0..1000)
            .map(|n| format!("child-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == owner
            })
            .unwrap();
        let cred = Cred {
            uid: 0,
            gid: 0,
            groups: vec![],
        };
        fixture.services[owner as usize]
            .execute(NamespaceOp::CreateFile {
                directory: intent.before.handle.clone(),
                name: name.clone(),
                cred: cred.clone(),
                mode: 0o600,
            })
            .unwrap();
        assert!(matches!(
            home.advance_directory_barrier(intent.clone(), mesh).await,
            Err(Error::Errno(libc::ENOTEMPTY))
        ));
        assert!(
            !fixture.stores[0]
                .directory_barrier(intent.transaction)
                .unwrap()
                .committed
        );
        assert!(fixture.stores[owner as usize]
            .directory_barrier(intent.transaction)
            .is_err());
        // The nonempty shard supplied no proof and was not frozen. Earlier
        // participants remain frozen until an explicit durable abort arrives.
        fixture.services[owner as usize]
            .install_directory_from_home(0, intent.before.clone())
            .unwrap();
        assert!(home
            .install_directory_from_home(0, intent.before.clone())
            .is_err());
        let blocked_name = (0..1000)
            .map(|n| format!("blocked-{n}").into_bytes())
            .find(|name| {
                fixture
                    .manifest
                    .route(fixture.manifest.root(), name)
                    .unwrap()
                    .authority
                    == 0
            })
            .unwrap();
        assert!(matches!(
            home.execute(NamespaceOp::CreateFile {
                directory: intent.before.handle.clone(),
                name: blocked_name,
                cred: cred.clone(),
                mode: 0o600,
            }),
            Err(Error::Errno(libc::EBUSY))
        ));
        home.cancel_directory_barrier(intent.transaction, mesh)
            .await
            .unwrap();
        fixture.services[owner as usize]
            .execute(NamespaceOp::UnlinkFile {
                directory: intent.before.handle.clone(),
                name,
                cred,
            })
            .unwrap();
        intent.transaction.sequence += 1;
        home.advance_directory_barrier(intent.clone(), mesh)
            .await
            .unwrap();
        for store in &fixture.stores {
            let progress = store.directory_barrier(intent.transaction).unwrap();
            assert!(progress.committed && progress.intent.require_empty);
        }
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_removal_reserves_only_its_name_and_replay_preserves_recreation() {
    use legofs_common::{
        cred::Cred,
        error::Error,
        namespace::{DirectoryRemoval, NamespaceOp, NamespaceReply},
    };
    for count in [1, 2, 4] {
        let fixture = Fixture::new(count).await;
        let home = &fixture.services[0];
        let mesh = &fixture.meshes[0];
        let root = fixture.manifest.root();
        home.distribute_directory_view(root, mesh).await.unwrap();
        let parent = home.directory_view(root).unwrap().handle;
        let names: Vec<_> = (0..1000)
            .map(|n| format!("remove-{n}").into_bytes())
            .filter(|name| fixture.manifest.route(root, name).unwrap().authority == 0)
            .take(2)
            .collect();
        let NamespaceReply::Entry { file, .. } = home
            .execute(NamespaceOp::CreateDirectory {
                directory: parent.clone(),
                name: names[0].clone(),
                cred: Cred::root(),
                mode: 0o755,
            })
            .unwrap()
        else {
            panic!("directory identity")
        };
        home.distribute_directory_view(file, mesh).await.unwrap();
        let NamespaceReply::DirectoryPage(page) = home
            .execute(NamespaceOp::ReadDirectoryPage {
                directory: parent.clone(),
                cred: Cred::root(),
                cursor: None,
                limit: 128,
            })
            .unwrap()
        else {
            panic!("parent page")
        };
        let version = page
            .entries
            .iter()
            .find(|entry| entry.name == names[0])
            .unwrap()
            .version;
        let before = home.directory_view(file).unwrap();
        let mut after = before.clone();
        after.handle =
            DirectoryHandle::new(&fixture.manifest, file, before.handle.control_epoch() + 1)
                .unwrap();
        after.removed = true;
        let intent = DirectoryBarrierIntent {
            format_version: 3,
            require_empty: true,
            removal: Some(DirectoryRemoval {
                parent: parent.clone(),
                name: names[0].clone(),
                expected_version: version,
                cred: Cred::root(),
            }),
            manifest: fixture.manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 10,
            },
            before,
            after,
            changed_at: 42,
        };
        home.prepare_directory_barrier(0, intent.clone()).unwrap();
        let lookup = || NamespaceOp::Lookup {
            directory: parent.clone(),
            name: names[0].clone(),
            cred: Cred::root(),
        };
        assert!(matches!(
            home.execute(lookup()),
            Err(Error::Errno(libc::EBUSY))
        ));
        let mut parent_barrier = fixture.intent();
        parent_barrier.transaction.sequence = 11;
        assert!(matches!(
            home.prepare_directory_barrier(0, parent_barrier),
            Err(Error::Errno(libc::EBUSY))
        ));
        home.execute(NamespaceOp::CreateFile {
            directory: parent.clone(),
            name: names[1].clone(),
            cred: Cred::root(),
            mode: 0o600,
        })
        .unwrap();
        home.advance_directory_barrier(intent.clone(), mesh)
            .await
            .unwrap();
        assert!(matches!(home.execute(lookup()), Err(Error::NotFound)));
        let NamespaceReply::Inode(inode) = home.execute(NamespaceOp::ReadInode { file }).unwrap()
        else {
            panic!("retained inode")
        };
        assert_eq!(inode.metadata.nlink, 0);
        assert_eq!(inode.control_epoch, intent.after.handle.control_epoch());
        for (id, peer) in fixture.services.iter().enumerate() {
            assert!(peer
                .install_directory_from_home(0, intent.before.clone())
                .is_err());
            let child = (0..1000)
                .map(|n| format!("late-{n}").into_bytes())
                .find(|name| fixture.manifest.route(file, name).unwrap().authority == id as u32)
                .unwrap();
            assert!(matches!(
                peer.execute(NamespaceOp::CreateFile {
                    directory: intent.after.handle.clone(),
                    name: child,
                    cred: Cred::root(),
                    mode: 0o600,
                }),
                Err(Error::NotFound)
            ));
        }
        let NamespaceReply::Entry {
            file: replacement, ..
        } = home
            .execute(NamespaceOp::CreateDirectory {
                directory: parent.clone(),
                name: names[0].clone(),
                cred: Cred::root(),
                mode: 0o755,
            })
            .unwrap()
        else {
            panic!("replacement identity")
        };
        assert_ne!(replacement, file);
        home.resume_directory_barriers(mesh).await.unwrap();
        let NamespaceReply::Entry { file: found, .. } = home.execute(lookup()).unwrap() else {
            panic!("replacement lookup")
        };
        assert_eq!(found, replacement);
        fixture.close().await;
    }
}

fn split_directory_name(manifest: &NamespaceManifest) -> Vec<u8> {
    (0..1000)
        .map(|n| format!("split-{n}").into_bytes())
        .find(|name| manifest.route(manifest.root(), name).unwrap().authority == 1)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_directory_removal_checks_owner_version_and_aborts_exact_reservations() {
    use legofs_common::{
        cred::Cred,
        error::Error,
        namespace::{DirectoryRemoval, NamespaceOp, NamespaceReply},
    };
    for count in [2, 4] {
        // Seed a valid split ownership state in the accepted namespace journals;
        // the operation under test is removal, not creation/migration of that state.
        let fixture = Fixture::with_split_directory(count, true).await;
        let home = &fixture.services[0];
        let owner = &fixture.services[1];
        let mesh = &fixture.meshes[0];
        let root = fixture.manifest.root();
        let mut file = root;
        file.local_ino = 2;
        home.distribute_directory_view(root, mesh).await.unwrap();
        home.distribute_directory_view(file, mesh).await.unwrap();
        let parent = home.directory_view(root).unwrap().handle;
        let name = split_directory_name(&fixture.manifest);
        let before = home.directory_view(file).unwrap();
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(&fixture.manifest, file, 2).unwrap();
        after.removed = true;
        let mut intent = DirectoryBarrierIntent {
            format_version: 3,
            require_empty: true,
            removal: Some(DirectoryRemoval {
                parent: parent.clone(),
                name: name.clone(),
                expected_version: 1,
                cred: Cred::root(),
            }),
            manifest: fixture.manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 10,
            },
            before,
            after,
            changed_at: 42,
        };
        let lookup = || NamespaceOp::Lookup {
            directory: parent.clone(),
            name: name.clone(),
            cred: Cred::root(),
        };
        let mut stale = intent.clone();
        stale.removal.as_mut().unwrap().expected_version += 1;
        let prefix = fixture.stores[1].durable_prefix();
        assert!(matches!(
            owner.prepare_directory_barrier(0, stale),
            Err(Error::Errno(libc::ESTALE))
        ));
        assert_eq!(fixture.stores[1].durable_prefix(), prefix);
        assert!(
            matches!(owner.execute(lookup()), Ok(NamespaceReply::Entry { file: found, .. }) if found == file)
        );
        assert!(home
            .prepare_directory_removal(0, file, intent.removal.clone().unwrap())
            .is_err());
        intent = home
            .prepare_directory_removal(1, file, intent.removal.clone().unwrap())
            .unwrap();
        assert!(fixture.stores[0]
            .directory_barrier(intent.transaction)
            .is_ok());
        owner.prepare_directory_barrier(0, intent.clone()).unwrap();
        assert!(matches!(
            owner.execute(lookup()),
            Err(Error::Errno(libc::EBUSY))
        ));
        home.cancel_directory_barrier(intent.transaction, mesh)
            .await
            .unwrap();
        assert!(
            matches!(owner.execute(lookup()), Ok(NamespaceReply::Entry { file: found, .. }) if found == file)
        );
        let previous = intent.transaction;
        let child_owner = count - 1;
        let child = (0..1000)
            .map(|n| format!("busy-{n}").into_bytes())
            .find(|name| fixture.manifest.route(file, name).unwrap().authority == child_owner)
            .unwrap();
        fixture.services[child_owner as usize]
            .execute(NamespaceOp::CreateFile {
                directory: intent.before.handle.clone(),
                name: child.clone(),
                cred: Cred::root(),
                mode: 0o600,
            })
            .unwrap();
        let request = AuthorityInternalOp::DirectoryRemove {
            file,
            removal: intent.removal.clone().unwrap(),
        };
        let reply =
            tokio::time::timeout(Duration::from_secs(10), fixture.meshes[1].call(0, &request))
                .await
                .unwrap()
                .unwrap();
        assert!(matches!(
            reply,
            AuthorityInternalResponse::Removed(Err(Error::Errno(libc::ENOTEMPTY)))
        ));
        // A definite refusal completes durable abort before the caller sees it.
        assert!(
            matches!(owner.execute(lookup()), Ok(NamespaceReply::Entry { file: found, .. }) if found == file)
        );
        fixture.services[child_owner as usize]
            .execute(NamespaceOp::UnlinkFile {
                directory: intent.before.handle.clone(),
                name: child,
                cred: Cred::root(),
            })
            .unwrap();
        let reply =
            tokio::time::timeout(Duration::from_secs(10), fixture.meshes[1].call(0, &request))
                .await
                .unwrap()
                .unwrap();
        assert!(matches!(reply, AuthorityInternalResponse::Removed(Ok(found)) if found == file));
        let applied = fixture.stores[0]
            .directory_barriers()
            .unwrap()
            .into_iter()
            .find(|barrier| barrier.intent.before.handle.file() == file)
            .unwrap();
        assert!(applied.committed && applied.intent.transaction.sequence > previous.sequence);
        assert!(matches!(owner.execute(lookup()), Err(Error::NotFound)));
        let NamespaceReply::Inode(inode) = home.execute(NamespaceOp::ReadInode { file }).unwrap()
        else {
            panic!("home inode")
        };
        assert_eq!(inode.metadata.nlink, 0);
        let NamespaceReply::Entry {
            file: replacement, ..
        } = owner
            .execute(NamespaceOp::CreateDirectory {
                directory: parent.clone(),
                name: name.clone(),
                cred: Cred::root(),
                mode: 0o755,
            })
            .unwrap()
        else {
            panic!("replacement")
        };
        assert_eq!(replacement.home_authority, 1);
        home.resume_directory_barriers(mesh).await.unwrap();
        assert!(
            matches!(owner.execute(lookup()), Ok(NamespaceReply::Entry { file: found, .. }) if found == replacement)
        );
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_remove_request_finishes_when_peer_progress_returns() {
    use legofs_common::{
        cred::Cred,
        error::Error,
        namespace::{DirectoryRemoval, NamespaceOp},
    };
    let mut fixture = Fixture::with_split_directory(2, true).await;
    let home = fixture.services[0].clone();
    let root = fixture.manifest.root();
    let mut file = root;
    file.local_ino = 2;
    home.distribute_directory_view(root, &fixture.meshes[0])
        .await
        .unwrap();
    home.distribute_directory_view(file, &fixture.meshes[0])
        .await
        .unwrap();
    let parent = home.directory_view(root).unwrap().handle;
    let name = split_directory_name(&fixture.manifest);
    let worker = fixture.workers.pop().unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let caller = fixture.meshes[1].clone();
    let request = AuthorityInternalOp::DirectoryRemove {
        file,
        removal: DirectoryRemoval {
            parent: parent.clone(),
            name: name.clone(),
            expected_version: 1,
            cred: Cred::root(),
        },
    };
    let before = fixture.meshes[0].counters().0;
    let waiting = tokio::spawn(async move { caller.call(0, &request).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let prepared = fixture.stores[0].directory_barriers().unwrap();
            if prepared
                .iter()
                .any(|barrier| barrier.intent.before.handle.file() == file && !barrier.committed)
                && fixture.meshes[0].counters().0 > before
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(fixture.stores[1].directory_barriers().unwrap().is_empty());
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    fixture
        .workers
        .push(fixture._authorities[1].spawn_progress());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                fixture.services[1].execute(NamespaceOp::Lookup {
                    directory: parent.clone(),
                    name: name.clone(),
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
    // The next operation drains the abandoned response by its exact identity.
    let reply = fixture.meshes[1]
        .call(0, &AuthorityInternalOp::DirectoryResolve { file })
        .await
        .unwrap();
    assert!(matches!(reply, AuthorityInternalResponse::DirectoryView(Ok(view)) if view.removed));
    assert!(fixture.stores[0]
        .directory_barriers()
        .unwrap()
        .iter()
        .any(|barrier| barrier.committed && barrier.intent.before.handle.file() == file));
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_sticky_directory_refusal_releases_all_prepares() {
    use legofs_common::{cred::Cred, error::Error, namespace::DirectoryRemoval};
    for count in [2, 4] {
        for allowed_uid in [100, 300] {
            let fixture = Fixture::with_split_directory(count, true).await;
            let home = &fixture.services[0];
            let mesh = &fixture.meshes[0];
            let root = fixture.manifest.root();
            let mut file = root;
            file.local_ino = 2;
            home.distribute_directory_view(root, mesh).await.unwrap();
            home.distribute_directory_view(file, mesh).await.unwrap();
            let target = home.directory_view(file).unwrap();
            assert_eq!(target.uid, 300);
            let mut permission = fixture.intent();
            permission.after.mode = libc::S_IFDIR | 0o1777;
            home.advance_directory_barrier(permission.clone(), mesh)
                .await
                .unwrap();
            let mut removal = DirectoryRemoval {
                parent: permission.after.handle,
                name: split_directory_name(&fixture.manifest),
                expected_version: 1,
                cred: Cred {
                    uid: 200,
                    gid: 200,
                    groups: vec![],
                },
            };
            let reply = fixture.meshes[1]
                .call(
                    0,
                    &AuthorityInternalOp::DirectoryRemove {
                        file,
                        removal: removal.clone(),
                    },
                )
                .await
                .unwrap();
            assert!(matches!(
                reply,
                AuthorityInternalResponse::Removed(Err(Error::Errno(libc::EPERM)))
            ));
            let rejected = fixture.stores[0]
                .directory_barriers()
                .unwrap()
                .into_iter()
                .find(|barrier| barrier.intent.before.handle.file() == file)
                .unwrap();
            assert!(rejected.aborted && !rejected.committed);
            for service in &fixture.services {
                service
                    .install_directory_from_home(0, target.clone())
                    .unwrap();
            }
            // Sticky directories permit either parent owner or target owner.
            removal.cred = Cred {
                uid: allowed_uid,
                gid: allowed_uid,
                groups: vec![],
            };
            let reply = fixture.meshes[1]
                .call(0, &AuthorityInternalOp::DirectoryRemove { file, removal })
                .await
                .unwrap();
            assert!(
                matches!(reply, AuthorityInternalResponse::Removed(Ok(found)) if found == file)
            );
            fixture.close().await;
        }
    }
}
