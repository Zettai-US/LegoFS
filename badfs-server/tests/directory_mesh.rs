#[path = "directory_mesh/bootstrap.rs"]
mod bootstrap;
#[path = "directory_mesh/client_lanes.rs"]
mod client_lanes;
#[path = "directory_mesh/reconnect.rs"]
mod reconnect;

use badfs_common::serving_transport::{
    direct_metadata::CxlDirectMetadataStore,
    durable_journal::CxlDurableJournal,
    internal::{AuthorityInternalOp, AuthorityInternalResponse, MarkerSegmentDescriptor, TxId},
    layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
};
use badfs_common::{
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    metadata::metadata::Metadata,
    namespace::{
        DirectoryBarrierIntent, DirectoryHandle, InodeUpdate, NamespaceBatch, NamespaceInode,
        NamespaceJournal, NamespaceManifest,
    },
};
use badfs_server::{
    authority_mesh::{lane_generation, serving_incarnation, AuthorityMesh},
    authority_transaction::AuthorityTransactionStore,
    cxl_serving::CxlServingAuthority,
    internal_dispatcher::AuthorityInternalDispatcher,
    namespace_authority::NamespaceAuthority,
    BadfsServer, ServerConfig,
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
        BadfsServer::new(&ServerConfig::memory_for_test()),
    );
    let operation = AuthorityInternalOp::DirectoryInstall {
        view: fixture.intent().before,
    };
    let body = badfs_common::serving_transport::internal::encode_internal(&operation).unwrap();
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
    use badfs_common::{cred::Cred, error::Error, namespace::NamespaceOp};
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
