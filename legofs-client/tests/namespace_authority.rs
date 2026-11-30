use legofs_client::cxl_serving::CxlServingClient;
use legofs_common::cred::Cred;
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::namespace::{
    DirectoryHandle, InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal,
    NamespaceManifest, NamespaceOp, NamespaceReply,
};
use legofs_common::serving_transport::abi::CompletionDisposition;
use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::direct_metadata::CxlDirectMetadataStore;
use legofs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use legofs_common::serving_transport::internal::{FileId, TxId};
use legofs_common::serving_transport::lane::{AuthorityLane, ClientLane, ServingRegionOwner};
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use legofs_server::dispatcher::CxlFsDispatcher;
use legofs_server::namespace_authority::NamespaceAuthority;
use legofs_server::{LegofsServer, ServerConfig};
use std::fs::OpenOptions;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

struct Node {
    directory: PathBuf,
    layout: ServingRegionLayout,
    mapping: Arc<FabricRegionMapping>,
    client: Arc<CxlServingClient>,
    authority: Arc<NamespaceAuthority>,
    gate: CxlServingGate,
    stop: Arc<AtomicBool>,
    worker: tokio::task::JoinHandle<()>,
    _owner: ServingRegionOwner,
}

impl Node {
    fn new(manifest: &NamespaceManifest, authority: u32) -> Self {
        Self::with_root_mode(manifest, authority, 0o1777)
    }
    fn with_root_mode(manifest: &NamespaceManifest, authority: u32, root_mode: u32) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "legofs-namespace-authority-{}-{}-{}",
            std::process::id(),
            authority,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let mut journal = NamespaceJournal::create_new(
            &directory.join("namespace.wal"),
            manifest.clone(),
            authority,
        )
        .unwrap();
        if authority == 0 {
            let mut metadata = Metadata::new_dir(root_mode, 100, 100, 0);
            metadata.ino = 1;
            metadata.home_authority = Some(0);
            metadata.home_generation = 3;
            journal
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
        let path = directory.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
                .unwrap(),
        );
        let owner =
            ServingRegionOwner::initialize(mapping.clone(), layout, 3, layout.layout_digest())
                .unwrap();
        owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 7, 9)
            .unwrap();
        let gate = CxlServingGate::initialize_genesis(
            mapping.clone(),
            layout,
            authority,
            3,
            100 + authority as u64,
            1,
            1,
        )
        .unwrap();
        let service = Arc::new(
            NamespaceAuthority::from_journal(
                journal,
                mapping.clone(),
                layout,
                100 + authority as u64,
            )
            .unwrap(),
        );
        let client_mapping = Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
                .unwrap(),
        );
        let client_lane = ClientLane::open(
            client_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            layout.layout_digest(),
            7,
            9,
        )
        .unwrap();
        let authority_lane = AuthorityLane::open(
            mapping.clone(),
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            layout.layout_digest(),
            7,
            9,
        )
        .unwrap();
        let dispatcher = CxlFsDispatcher::new_namespace(
            service.clone(),
            legofs_common::observation::ObserverHandle::off(),
        );
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let worker = tokio::spawn(async move {
            while !stopped.load(Ordering::Acquire) {
                if let Some(pending) = authority_lane.poll_request().unwrap() {
                    let response = dispatcher
                        .dispatch(pending.sqe.opcode, &pending.body)
                        .await
                        .unwrap();
                    authority_lane
                        .complete(&pending, CompletionDisposition::Completed, 0, 0, &response)
                        .unwrap();
                } else {
                    tokio::task::yield_now().await;
                }
            }
        });
        Self {
            directory,
            layout,
            mapping,
            client: Arc::new(CxlServingClient::from_lane(client_lane)),
            authority: service,
            gate,
            stop,
            worker,
            _owner: owner,
        }
    }
    fn serve(&self) {
        self.gate
            .transition(
                self.gate.current().unwrap(),
                ServingGateState::Serving,
                100 + self.authority.authority() as u64,
            )
            .unwrap();
    }
    async fn close(self) -> PathBuf {
        self.stop.store(true, Ordering::Release);
        self.worker.await.unwrap();
        let counters = self.client.counters();
        assert_eq!(counters.sqe_submitted, counters.cqe_consumed);
        self.directory
    }
}

fn manifest() -> NamespaceManifest {
    NamespaceManifest::new([7; 16], 3, &[0, 1]).unwrap()
}
fn cred(uid: u32) -> Cred {
    Cred {
        uid,
        gid: uid,
        groups: vec![],
    }
}
fn name_for(manifest: &NamespaceManifest, owner: u32) -> Vec<u8> {
    (0..100)
        .map(|n| format!("file-{n}").into_bytes())
        .find(|name| manifest.route(manifest.root(), name).unwrap().authority == owner)
        .unwrap()
}
fn create(handle: &DirectoryHandle, name: &[u8], uid: u32) -> NamespaceOp {
    NamespaceOp::CreateFile {
        directory: handle.clone(),
        name: name.to_vec(),
        cred: cred(uid),
        mode: 0o640,
    }
}
fn created(reply: NamespaceReply, authority: u32) -> FileId {
    match reply {
        NamespaceReply::Entry {
            file,
            inode: Some(inode),
        } => {
            assert_eq!(file.home_authority, authority);
            assert_eq!(inode.metadata.nlink, 1);
            file
        }
        reply => panic!("unexpected create result: {:?}", reply),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_cxl_authorities_mutate_one_directory_and_retain_unlinked_inodes() {
    let manifest = manifest();
    let a = Node::new(&manifest, 0);
    let b = Node::new(&manifest, 1);
    let view = a.authority.directory_view(manifest.root()).unwrap();
    a.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    b.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    a.serve();
    b.serve();
    let na = name_for(&manifest, 0);
    let nb = name_for(&manifest, 1);
    let routed = legofs_client::namespace::NamespaceClient::new(
        manifest.clone(),
        vec![(1, b.client.clone()), (0, a.client.clone())],
    )
    .unwrap();
    assert_eq!(routed.root_handle().await.unwrap(), view.handle);
    let user = cred(100);
    let empty = routed.directory_stat(&view.handle, &user).await.unwrap();
    assert_eq!(empty.entries, 0);
    assert_eq!(empty.versions, vec![(0, 0), (1, 0)]);
    assert_eq!(empty.inode.metadata.mtime, 0);
    let (ra, rb) = tokio::join!(
        routed.create_at(&view.handle, &na, &user, 0o640),
        routed.create_at(&view.handle, &nb, &user, 0o640)
    );
    let fa = created(ra.unwrap(), 0);
    let fb = created(rb.unwrap(), 1);
    let populated = routed.directory_stat(&view.handle, &user).await.unwrap();
    assert_eq!(populated.entries, 2);
    assert_eq!(populated.inode.metadata.nlink, 2);
    assert_eq!(populated.versions, vec![(0, 2), (1, 1)]);
    assert!(populated.inode.metadata.mtime > 0);
    assert!(matches!(
        b.client
            .namespace_command(create(&view.handle, &nb, 100))
            .await
            .unwrap(),
        Err(legofs_common::error::Error::Exists)
    ));
    assert!(matches!(
        a.client
            .namespace_command(create(&view.handle, &nb, 100))
            .await
            .unwrap(),
        Err(legofs_common::error::Error::Invalid)
    ));
    for (node, name, file) in [(&a, &na, fa), (&b, &nb, fb)] {
        let found = node
            .client
            .namespace_command(NamespaceOp::Lookup {
                directory: view.handle.clone(),
                name: name.clone(),
                cred: cred(100),
            })
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(found, NamespaceReply::Entry { file: f, .. } if f == file));
        node.client
            .namespace_command(NamespaceOp::UnlinkFile {
                directory: view.handle.clone(),
                name: name.clone(),
                cred: cred(100),
            })
            .await
            .unwrap()
            .unwrap();
        let inode = node
            .client
            .namespace_command(NamespaceOp::ReadInode { file })
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(inode, NamespaceReply::Inode(i) if i.metadata.nlink == 0));
    }
    assert_eq!(
        a.authority.directory_view(manifest.root()).unwrap(),
        view,
        "ordinary child mutations must not synchronously mutate directory-home control"
    );
    let deleted = routed.directory_stat(&view.handle, &user).await.unwrap();
    assert_eq!(deleted.entries, 0);
    assert_eq!(deleted.versions, vec![(0, 3), (1, 2)]);
    assert!(deleted.inode.metadata.mtime >= populated.inode.metadata.mtime);
    drop(routed);
    let pa = a.close().await;
    let pb = b.close().await;
    for (path, owner, file) in [(&pa, 0, fa), (&pb, 1, fb)] {
        let recovered =
            NamespaceJournal::open(&path.join("namespace.wal"), manifest.clone(), owner).unwrap();
        assert_eq!(
            recovered
                .state()
                .unwrap()
                .inode(file)
                .unwrap()
                .unwrap()
                .value
                .metadata
                .nlink,
            0
        );
        assert_eq!(recovered.state().unwrap().dentry_count(), 0);
        let attrs = recovered
            .state()
            .unwrap()
            .directory_attributes(manifest.root())
            .unwrap();
        assert_eq!(attrs.entries, 0);
        assert!(attrs.modified_at.unwrap() >= populated.inode.metadata.mtime);
        if owner == 0 {
            let root = recovered
                .state()
                .unwrap()
                .inode(manifest.root())
                .unwrap()
                .unwrap();
            assert_eq!(
                root.version, 1,
                "child mutations must not write the directory inode"
            );
            assert_eq!(root.value.metadata.mtime, 0);
        }
    }
    std::fs::remove_dir_all(pa).unwrap();
    std::fs::remove_dir_all(pb).unwrap();
}

#[tokio::test]
async fn directory_epoch_freeze_and_permissions_are_enforced_on_cxl_commands() {
    use legofs_common::error::Error;
    let manifest = manifest();
    let node = Node::new(&manifest, 0);
    let old = node.authority.directory_view(manifest.root()).unwrap();
    let name = name_for(&manifest, 0);
    node.serve();
    assert!(matches!(
        node.client
            .namespace_command(NamespaceOp::Lookup {
                directory: old.handle.clone(),
                name: name.clone(),
                cred: cred(100)
            })
            .await
            .unwrap(),
        Err(Error::NotFound)
    ));
    assert!(node
        .authority
        .install_directory_from_home(1, old.clone())
        .is_err());
    node.authority
        .install_directory_from_home(0, old.clone())
        .unwrap();
    node.client
        .namespace_command(create(&old.handle, &name, 100))
        .await
        .unwrap()
        .unwrap();
    let unlink = NamespaceOp::UnlinkFile {
        directory: old.handle.clone(),
        name: name.clone(),
        cred: cred(200),
    };
    assert!(matches!(
        node.client.namespace_command(unlink).await.unwrap(),
        Err(Error::Errno(libc::EPERM))
    ));
    let tx = TxId {
        coordinator_authority: 0,
        coordinator_generation: 3,
        sequence: 1,
    };
    let ack = node
        .authority
        .freeze_directory(0, manifest.root(), 1, tx)
        .unwrap();
    assert_eq!(
        node.authority
            .freeze_directory(0, manifest.root(), 1, tx)
            .unwrap(),
        ack
    );
    assert!(node
        .authority
        .install_directory_from_home(0, old.clone())
        .is_err());
    assert!(matches!(
        node.client
            .namespace_command(create(&old.handle, &name, 100))
            .await
            .unwrap(),
        Err(Error::Errno(libc::EBUSY))
    ));
    let mut next = old.clone();
    next.handle = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
    next.mode = libc::S_IFDIR | 0o555;
    let mut wrong_ack = ack;
    wrong_ack.serving_incarnation += 1;
    assert!(node
        .authority
        .install_committed_directory(0, next.clone(), wrong_ack)
        .is_err());
    // This exercises local application only; a real coordinator's all-shard
    // durable decision and fault history are a separate acceptance gate.
    node.authority
        .install_committed_directory(0, next.clone(), ack)
        .unwrap();
    node.authority
        .install_committed_directory(0, next.clone(), ack)
        .unwrap();
    assert!(matches!(
        node.client
            .namespace_command(create(&old.handle, &name, 200))
            .await
            .unwrap(),
        Err(Error::Errno(libc::ESTALE))
    ));
    assert!(matches!(
        node.client
            .namespace_command(create(&next.handle, &name, 200))
            .await
            .unwrap(),
        Err(Error::PermissionDenied)
    ));
    let later = TxId { sequence: 2, ..tx };
    node.authority
        .freeze_directory(0, manifest.root(), 2, later)
        .unwrap();
    assert!(
        node.authority
            .install_committed_directory(0, next.clone(), ack)
            .is_err(),
        "a delayed earlier COMMIT must not reopen a later freeze"
    );
    let path = node.close().await;
    let recovered =
        NamespaceJournal::open(&path.join("namespace.wal"), manifest.clone(), 0).unwrap();
    let root = recovered
        .state()
        .unwrap()
        .inode(manifest.root())
        .unwrap()
        .unwrap();
    assert_eq!(root.value.control_epoch, 2);
    assert_eq!(root.value.metadata.mode, next.mode);
    drop(recovered);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn publication_failure_is_unknown_and_requires_recovery_not_rollback() {
    use legofs_common::error::Error;
    let manifest = manifest();
    let node = Node::new(&manifest, 0);
    let view = node.authority.directory_view(manifest.root()).unwrap();
    node.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    node.serve();
    // Make the runtime publication cut unavailable after startup. The accepted
    // application WAL must survive a subsequent failed publish acknowledgement.
    let offset = node.layout.metadata_anchor_offset;
    let sequence = node.mapping.load_u64(offset, Ordering::Acquire).unwrap();
    node.mapping
        .store_u64(offset, sequence | 1, Ordering::Release)
        .unwrap();
    let name = name_for(&manifest, 0);
    assert!(matches!(
        node.client
            .namespace_command(create(&view.handle, &name, 100))
            .await
            .unwrap(),
        Err(Error::Io)
    ));
    assert!(matches!(
        node.client
            .namespace_command(create(&view.handle, &name, 100))
            .await
            .unwrap(),
        Err(Error::Io)
    ));
    let path = node.close().await;
    let recovered =
        NamespaceJournal::open(&path.join("namespace.wal"), manifest.clone(), 0).unwrap();
    assert!(recovered
        .state()
        .unwrap()
        .lookup(manifest.root(), &name)
        .unwrap()
        .is_some());
    drop(recovered);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn identity_dispatcher_rejects_legacy_operations_without_a_legacy_backend() {
    use legofs_common::fs_ops::{FsOp, FsResponse};
    use legofs_server::dispatcher::DispatchError;
    let node = Node::new(&manifest(), 0);
    let dispatcher = CxlFsDispatcher::new_namespace(
        node.authority.clone(),
        legofs_common::observation::ObserverHandle::off(),
    );
    let operation = FsOp::CreateMetadata {
        cred: Cred::root(),
        path: "/must-not-create".into(),
        metadata: Metadata::new_file(0o644, 0, 0, 0),
    };
    assert!(matches!(
        dispatcher.dispatch_owned(operation.clone()).await,
        Err(DispatchError::OpcodeMismatch)
    ));
    let bytes = legofs_common::fs_ops::encode_op(&operation).unwrap();
    assert!(matches!(
        dispatcher.dispatch(operation.opcode(), &bytes).await,
        Err(DispatchError::OpcodeMismatch)
    ));
    let legacy_dispatcher =
        CxlFsDispatcher::new(LegofsServer::new(&ServerConfig::memory_for_test()));
    assert!(matches!(
        legacy_dispatcher
            .dispatch_owned(FsOp::Namespace(NamespaceOp::ReadInode {
                file: manifest().root()
            }))
            .await
            .unwrap(),
        FsResponse::NamespaceResult(Err(legofs_common::error::Error::NotSupported))
    ));
    let path = node.close().await;
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_gather_rejects_missing_frozen_and_mixed_epoch_contributions() {
    use legofs_client::namespace::{NamespaceClient, NamespaceClientError};
    use legofs_common::error::Error;
    let manifest = manifest();
    let a = Node::new(&manifest, 0);
    let b = Node::new(&manifest, 1);
    let view = a.authority.directory_view(manifest.root()).unwrap();
    a.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    a.serve();
    b.serve();
    let routed = NamespaceClient::new(
        manifest.clone(),
        vec![(0, a.client.clone()), (1, b.client.clone())],
    )
    .unwrap();
    assert!(matches!(
        routed.directory_stat(&view.handle, &cred(100)).await,
        Err(NamespaceClientError::Filesystem(Error::NotSupported))
    ));
    b.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    assert_eq!(
        routed
            .directory_stat(&view.handle, &cred(100))
            .await
            .unwrap()
            .entries,
        0
    );
    let tx = TxId {
        coordinator_authority: 0,
        coordinator_generation: 3,
        sequence: 1,
    };
    let ack = b
        .authority
        .freeze_directory(0, manifest.root(), 1, tx)
        .unwrap();
    assert!(matches!(
        routed.directory_stat(&view.handle, &cred(100)).await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBUSY)))
    ));
    let mut next = view.clone();
    next.handle = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
    next.mode = libc::S_IFDIR | 0o700;
    // Simulate a partially applied, already-decided barrier. Neither old nor new
    // handle may gather a mixed result. This is not a coordinator proof.
    b.authority
        .install_committed_directory(0, next.clone(), ack)
        .unwrap();
    for handle in [&view.handle, &next.handle] {
        assert!(matches!(
            routed.directory_stat(handle, &cred(100)).await,
            Err(NamespaceClientError::Filesystem(Error::Errno(libc::ESTALE)))
        ));
    }
    let home_ack = a
        .authority
        .freeze_directory(0, manifest.root(), 1, tx)
        .unwrap();
    a.authority
        .install_committed_directory(0, next.clone(), home_ack)
        .unwrap();
    assert!(matches!(
        routed.directory_stat(&next.handle, &cred(200)).await,
        Err(NamespaceClientError::Filesystem(Error::PermissionDenied))
    ));
    assert_eq!(
        routed
            .directory_stat(&next.handle, &cred(100))
            .await
            .unwrap()
            .entries,
        0
    );
    drop(routed);
    let pa = a.close().await;
    let pb = b.close().await;
    std::fs::remove_dir_all(pa).unwrap();
    std::fs::remove_dir_all(pb).unwrap();
}

fn directory_transaction_stores(
    nodes: &[&Node],
) -> Vec<Arc<legofs_server::authority_transaction::AuthorityTransactionStore>> {
    let images: Vec<_> = nodes
        .iter()
        .map(|node| {
            (
                node.mapping.clone(),
                node.layout,
                node.authority.authority(),
            )
        })
        .collect();
    open_directory_transaction_images(&images)
}

fn open_directory_transaction_images(
    nodes: &[(Arc<FabricRegionMapping>, ServingRegionLayout, u32)],
) -> Vec<Arc<legofs_server::authority_transaction::AuthorityTransactionStore>> {
    try_open_directory_transaction_images(nodes).unwrap()
}

fn try_open_directory_transaction_images(
    nodes: &[(Arc<FabricRegionMapping>, ServingRegionLayout, u32)],
) -> std::result::Result<
    Vec<Arc<legofs_server::authority_transaction::AuthorityTransactionStore>>,
    legofs_server::authority_transaction::AuthorityTransactionError,
> {
    use legofs_common::serving_transport::durable_journal::CxlDurableJournal;
    use legofs_common::serving_transport::internal::MarkerSegmentDescriptor;
    use legofs_server::authority_transaction::AuthorityTransactionStore;
    let journals: Vec<_> = nodes
        .iter()
        .map(|node| {
            CxlDurableJournal::open(
                node.0.clone(),
                node.1.txn_journal_offset,
                node.1.txn_journal_length,
                node.2,
                3,
                7,
            )
            .unwrap()
        })
        .collect();
    let readers = nodes
        .iter()
        .zip(&journals)
        .map(|(node, journal)| (node.2, journal.reader()))
        .collect::<std::collections::BTreeMap<_, _>>();
    nodes
        .iter()
        .zip(journals)
        .map(|(node, journal)| {
            let id = node.2;
            AuthorityTransactionStore::open(
                id,
                3,
                7,
                100 + id as u64,
                MarkerSegmentDescriptor {
                    authority: id,
                    format_generation: 3,
                    segment_generation: 1,
                    region_offset: node.1.marker_segment_offset,
                    length: node.1.marker_segment_length,
                },
                Some(node.0.clone()),
                journal,
                readers.clone(),
            )
            .map(Arc::new)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_directory_barrier_gates_real_cxl_commands_until_decision_application() {
    use legofs_common::error::Error;
    use legofs_common::namespace::DirectoryBarrierIntent;
    let manifest = manifest();
    let a = Node::new(&manifest, 0);
    let b = Node::new(&manifest, 1);
    let stores = directory_transaction_stores(&[&a, &b]);
    a.authority
        .attach_directory_transactions(stores[0].clone())
        .unwrap();
    b.authority
        .attach_directory_transactions(stores[1].clone())
        .unwrap();
    let before = a.authority.directory_view(manifest.root()).unwrap();
    a.authority
        .install_directory_from_home(0, before.clone())
        .unwrap();
    b.authority
        .install_directory_from_home(0, before.clone())
        .unwrap();
    a.serve();
    b.serve();
    let mut after = before.clone();
    after.handle = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
    after.mode = libc::S_IFDIR | 0o700;
    let intent = DirectoryBarrierIntent {
        format_version: 3,
        removal: None,
        require_empty: false,
        manifest: manifest.encode(),
        transaction: TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 1,
        },
        before: before.clone(),
        after: after.clone(),
        changed_at: 42,
    };
    let na = name_for(&manifest, 0);
    let nb = name_for(&manifest, 1);
    assert!(a
        .authority
        .prepare_directory_barrier(1, intent.clone())
        .is_err());
    let pa = a
        .authority
        .prepare_directory_barrier(0, intent.clone())
        .unwrap();
    assert!(stores[0]
        .commit(
            intent.transaction,
            intent.digest().unwrap(),
            vec![pa.receipt]
        )
        .is_err());
    assert!(a
        .authority
        .apply_directory_barrier(intent.transaction)
        .is_err());
    assert!(matches!(
        a.client
            .namespace_command(create(&before.handle, &na, 100))
            .await
            .unwrap(),
        Err(Error::Errno(libc::EBUSY))
    ));
    let pb = b
        .authority
        .prepare_directory_barrier(0, intent.clone())
        .unwrap();
    assert!(b
        .authority
        .install_directory_from_home(0, before.clone())
        .is_err());
    stores[0]
        .commit(
            intent.transaction,
            intent.digest().unwrap(),
            vec![pa.receipt, pb.receipt],
        )
        .unwrap();
    a.authority
        .apply_directory_barrier(intent.transaction)
        .unwrap();
    a.authority
        .apply_directory_barrier(intent.transaction)
        .unwrap();
    assert!(b
        .authority
        .apply_directory_barrier(intent.transaction)
        .is_err());
    assert!(matches!(
        b.client
            .namespace_command(create(&before.handle, &nb, 100))
            .await
            .unwrap(),
        Err(Error::Errno(libc::EBUSY))
    ));
    stores[1]
        .import_directory_commit(
            intent.transaction,
            stores[0]
                .directory_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
    b.authority
        .apply_directory_barrier(intent.transaction)
        .unwrap();
    for (node, name) in [(&a, &na), (&b, &nb)] {
        assert!(matches!(
            node.client
                .namespace_command(create(&before.handle, name, 100))
                .await
                .unwrap(),
            Err(Error::Errno(libc::ESTALE))
        ));
        assert!(matches!(
            node.client
                .namespace_command(create(&after.handle, name, 200))
                .await
                .unwrap(),
            Err(Error::PermissionDenied)
        ));
        assert!(node
            .client
            .namespace_command(create(&after.handle, name, 100))
            .await
            .unwrap()
            .is_ok());
    }
    // A delayed earlier application must not reopen the next prepared epoch.
    let mut next = intent.clone();
    next.transaction.sequence += 1;
    next.before = after.clone();
    next.after.handle = DirectoryHandle::new(&manifest, manifest.root(), 3).unwrap();
    a.authority.prepare_directory_barrier(0, next).unwrap();
    assert!(a
        .authority
        .apply_directory_barrier(intent.transaction)
        .is_err());
    let root = a.authority.directory_view(manifest.root()).unwrap();
    assert_eq!(root, after);
    let a_path = a.close().await;
    let b_path = b.close().await;
    // Rebuild application service from accepted WAL plus durable transaction
    // state on a fresh publication mapping, while admission is still closed.
    let (recovered, mapping) = recovered_directory_service(&a_path, &manifest, stores[0].clone());
    assert!(
        recovered.install_directory_from_home(0, after).is_err(),
        "pending next barrier survives application restart"
    );
    assert!(recovered
        .apply_directory_barrier(intent.transaction)
        .is_err());
    drop(recovered);
    drop(mapping);
    drop(stores);
    std::fs::remove_dir_all(a_path).unwrap();
    std::fs::remove_dir_all(b_path).unwrap();
}

fn recovered_directory_service(
    directory: &std::path::Path,
    manifest: &NamespaceManifest,
    transactions: Arc<legofs_server::authority_transaction::AuthorityTransactionStore>,
) -> (NamespaceAuthority, Arc<FabricRegionMapping>) {
    try_recovered_directory_service(directory, manifest, transactions).unwrap()
}

fn try_recovered_directory_service(
    directory: &std::path::Path,
    manifest: &NamespaceManifest,
    transactions: Arc<legofs_server::authority_transaction::AuthorityTransactionStore>,
) -> std::result::Result<(NamespaceAuthority, Arc<FabricRegionMapping>), legofs_common::error::Error>
{
    let path = directory.join("recovered-region");
    let layout =
        ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    file.set_len(layout.region_length).unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let owner =
        ServingRegionOwner::initialize(mapping.clone(), layout, 3, layout.layout_digest()).unwrap();
    let authority = transactions.authority();
    CxlServingGate::initialize_genesis(
        mapping.clone(),
        layout,
        authority,
        3,
        transactions.serving_incarnation(),
        1,
        1,
    )
    .unwrap();
    let publisher = CxlDirectMetadataStore::initialize_namespace(
        mapping.clone(),
        layout,
        authority,
        1,
        manifest.clone(),
    )
    .unwrap();
    let journal = NamespaceJournal::open(
        &directory.join("namespace.wal"),
        manifest.clone(),
        authority,
    )
    .unwrap();
    let service =
        NamespaceAuthority::new(journal, publisher, transactions.serving_incarnation()).unwrap();
    service.attach_directory_transactions(transactions)?;
    drop(owner);
    Ok((service, mapping))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_barrier_recovery_finishes_missing_application_and_is_idempotent() {
    use legofs_common::namespace::DirectoryBarrierIntent;
    for applied in [false, true] {
        let manifest = manifest();
        let a = Node::new(&manifest, 0);
        let b = Node::new(&manifest, 1);
        let stores = directory_transaction_stores(&[&a, &b]);
        a.authority
            .attach_directory_transactions(stores[0].clone())
            .unwrap();
        b.authority
            .attach_directory_transactions(stores[1].clone())
            .unwrap();
        let before = a.authority.directory_view(manifest.root()).unwrap();
        a.authority
            .install_directory_from_home(0, before.clone())
            .unwrap();
        b.authority
            .install_directory_from_home(0, before.clone())
            .unwrap();
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
        after.mode = libc::S_IFDIR | 0o700;
        let intent = DirectoryBarrierIntent {
            format_version: 3,
            removal: None,
            require_empty: false,
            manifest: manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 1,
            },
            before: before.clone(),
            after: after.clone(),
            changed_at: 42,
        };
        let pa = a
            .authority
            .prepare_directory_barrier(0, intent.clone())
            .unwrap();
        let pb = b
            .authority
            .prepare_directory_barrier(0, intent.clone())
            .unwrap();
        stores[0]
            .commit(
                intent.transaction,
                intent.digest().unwrap(),
                vec![pa.receipt, pb.receipt],
            )
            .unwrap();
        if applied {
            a.authority
                .apply_directory_barrier(intent.transaction)
                .unwrap();
        }
        let a_path = a.close().await;
        let b_path = b.close().await;
        let (home, home_mapping) =
            recovered_directory_service(&a_path, &manifest, stores[0].clone());
        assert_eq!(home.directory_view(manifest.root()).unwrap(), after);
        home.apply_directory_barrier(intent.transaction).unwrap();
        let (peer, peer_mapping) =
            recovered_directory_service(&b_path, &manifest, stores[1].clone());
        assert!(peer.install_directory_from_home(0, before).is_err());
        assert!(peer.apply_directory_barrier(intent.transaction).is_err());
        stores[1]
            .import_directory_commit(
                intent.transaction,
                stores[0]
                    .directory_commit_evidence(intent.transaction)
                    .unwrap(),
            )
            .unwrap();
        peer.apply_directory_barrier(intent.transaction).unwrap();
        peer.install_directory_from_home(0, after).unwrap();
        drop(home);
        drop(peer);
        drop(home_mapping);
        drop(peer_mapping);
        drop(stores);
        let journal =
            NamespaceJournal::open(&a_path.join("namespace.wal"), manifest.clone(), 0).unwrap();
        let root = journal
            .state()
            .unwrap()
            .inode(manifest.root())
            .unwrap()
            .unwrap();
        assert_eq!(
            root.version, 2,
            "recovery must not duplicate the accepted home-inode write"
        );
        assert_eq!(root.value.metadata.ctime, 42);
        assert_eq!(
            journal.state().unwrap().applied_control(intent.transaction),
            Some(intent.digest().unwrap())
        );
        drop(journal);
        let journal =
            NamespaceJournal::open(&b_path.join("namespace.wal"), manifest.clone(), 1).unwrap();
        assert_eq!(
            journal.state().unwrap().applied_control(intent.transaction),
            Some(intent.digest().unwrap())
        );
        drop(journal);
        std::fs::remove_dir_all(a_path).unwrap();
        std::fs::remove_dir_all(b_path).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aborted_barrier_restores_old_permissions_without_advancing_directory_epoch() {
    use legofs_common::namespace::DirectoryBarrierIntent;
    let manifest = manifest();
    let a = Node::new(&manifest, 0);
    let b = Node::new(&manifest, 1);
    let stores = directory_transaction_stores(&[&a, &b]);
    let before = a.authority.directory_view(manifest.root()).unwrap();
    for (node, store) in [(&a, &stores[0]), (&b, &stores[1])] {
        node.authority
            .attach_directory_transactions(store.clone())
            .unwrap();
        node.authority
            .install_directory_from_home(0, before.clone())
            .unwrap();
        node.serve();
    }
    let mut after = before.clone();
    after.handle = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
    after.mode = libc::S_IFDIR | 0o700;
    let intent = DirectoryBarrierIntent {
        format_version: 3,
        removal: None,
        require_empty: false,
        manifest: manifest.encode(),
        before: before.clone(),
        after,
        transaction: TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 1,
        },
        changed_at: 42,
    };
    a.authority
        .prepare_directory_barrier(0, intent.clone())
        .unwrap();
    b.authority
        .prepare_directory_barrier(0, intent.clone())
        .unwrap();
    a.authority
        .abort_directory_with_decision(0, intent.clone(), None)
        .unwrap();
    let proof = stores[0]
        .directory_abort_evidence(intent.transaction)
        .unwrap();
    b.authority
        .abort_directory_with_decision(0, intent.clone(), Some(proof))
        .unwrap();
    for node in [&a, &b] {
        assert!(node
            .authority
            .prepare_directory_barrier(0, intent.clone())
            .is_err());
        node.authority
            .install_directory_from_home(0, before.clone())
            .unwrap();
        let name = name_for(&manifest, node.authority.authority());
        assert!(
            node.client
                .namespace_command(create(&before.handle, &name, 200))
                .await
                .unwrap()
                .is_ok(),
            "old permissions remain effective"
        );
    }
    let pa = a.close().await;
    let pb = b.close().await;
    for (path, store) in [(&pa, &stores[0]), (&pb, &stores[1])] {
        let (service, mapping) = recovered_directory_service(path, &manifest, store.clone());
        service
            .install_directory_from_home(0, before.clone())
            .unwrap();
        assert!(service
            .prepare_directory_barrier(0, intent.clone())
            .is_err());
        service
            .install_directory_from_home(0, before.clone())
            .unwrap();
        drop(service);
        drop(mapping);
    }
    let journal = NamespaceJournal::open(&pa.join("namespace.wal"), manifest.clone(), 0).unwrap();
    let root = journal
        .state()
        .unwrap()
        .inode(manifest.root())
        .unwrap()
        .unwrap();
    assert_eq!(root.version, 1);
    assert_eq!(root.value.control_epoch, 1);
    assert_eq!(root.value.metadata.ctime, 0);
    drop(journal);
    drop(stores);
    std::fs::remove_dir_all(pa).unwrap();
    std::fs::remove_dir_all(pb).unwrap();
}

#[tokio::test]
async fn namespace_startup_rejects_wrong_incarnation_before_rebuilding() {
    let manifest = manifest();
    let node = Node::new(&manifest, 0);
    let directory = node.close().await;
    let path = directory.join("mismatched-incarnation-region");
    let layout =
        ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(layout.region_length)
        .unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let gate =
        CxlServingGate::initialize_genesis(mapping.clone(), layout, 0, 3, 999, 1, 1).unwrap();
    let publisher = CxlDirectMetadataStore::initialize_namespace(
        mapping.clone(),
        layout,
        0,
        1,
        manifest.clone(),
    )
    .unwrap();
    let before = mapping.read(layout.metadata_anchor_offset, 256).unwrap();
    let journal =
        NamespaceJournal::open(&directory.join("namespace.wal"), manifest.clone(), 0).unwrap();
    assert!(NamespaceAuthority::new(journal, publisher, 1000).is_err());
    assert_eq!(
        mapping.read(layout.metadata_anchor_offset, 256).unwrap(),
        before
    );
    let journal = NamespaceJournal::open(&directory.join("namespace.wal"), manifest, 0).unwrap();
    assert!(NamespaceAuthority::from_journal(journal, mapping.clone(), layout, 1000).is_err());
    assert_eq!(
        mapping.read(layout.metadata_anchor_offset, 256).unwrap(),
        before
    );
    drop((mapping, gate));
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_pages_preserve_raw_names_and_cursor_permissions_across_shards() {
    use legofs_client::namespace::NamespaceClient;
    use legofs_common::error::Error;
    use std::collections::BTreeMap;
    let manifest = manifest();
    let a = Node::with_root_mode(&manifest, 0, 0o400);
    let b = Node::new(&manifest, 1);
    let view = a.authority.directory_view(manifest.root()).unwrap();
    a.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    b.authority
        .install_directory_from_home(0, view.clone())
        .unwrap();
    a.serve();
    b.serve();
    let client = NamespaceClient::new(
        manifest.clone(),
        vec![(1, b.client.clone()), (0, a.client.clone())],
    )
    .unwrap();
    let mut expected = BTreeMap::new();
    for n in 0..19 {
        let mut name = format!("entry-{n:02}").into_bytes();
        name.push(0xff);
        if n == 18 {
            name.resize(255, 0xfe);
        }
        let NamespaceReply::Entry { file, .. } = client
            .create_at(&view.handle, &name, &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("create")
        };
        expected.insert(name, file);
    }
    let mut reader = client.open_directory(&view.handle).unwrap();
    // An unreadable credential must not advance any shard's iterator.
    assert!(client
        .read_directory_batch(&mut reader, &cred(200), 2)
        .await
        .is_err());
    let mut found = BTreeMap::new();
    let mut batches = 0;
    while !reader.is_complete() {
        let entries = client
            .read_directory_batch(&mut reader, &cred(100), 2)
            .await
            .unwrap();
        assert!(entries.len() <= 4);
        for entry in entries {
            assert!(found.insert(entry.name, entry.file).is_none());
        }
        batches += 1;
        assert!(batches < 20);
    }
    assert!(batches > 1);
    assert_eq!(found, expected);
    assert!(client
        .read_directory_batch(&mut reader, &cred(100), 2)
        .await
        .unwrap()
        .is_empty());
    // Read permission alone allows listing; lookup still requires search.
    assert!(matches!(
        a.authority.execute(NamespaceOp::Lookup {
            directory: view.handle.clone(),
            name: name_for(&manifest, 0),
            cred: cred(100)
        }),
        Err(Error::PermissionDenied)
    ));
    let NamespaceReply::DirectoryPage(first) = a
        .authority
        .execute(NamespaceOp::ReadDirectoryPage {
            directory: view.handle.clone(),
            cred: cred(100),
            cursor: None,
            limit: 1,
        })
        .unwrap()
    else {
        panic!("page")
    };
    assert!(first.next.is_some());
    assert!(matches!(
        b.authority.execute(NamespaceOp::ReadDirectoryPage {
            directory: view.handle.clone(),
            cred: cred(100),
            cursor: first.next,
            limit: 1
        }),
        Err(Error::Invalid)
    ));
    assert!(matches!(
        a.authority.execute(NamespaceOp::ReadDirectoryPage {
            directory: view.handle.clone(),
            cred: cred(100),
            cursor: None,
            limit: 129
        }),
        Err(Error::Invalid)
    ));
    let ap = a.close().await;
    let bp = b.close().await;
    std::fs::remove_dir_all(ap).unwrap();
    std::fs::remove_dir_all(bp).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_application_marker_cannot_substitute_for_a_durable_decision() {
    use legofs_common::namespace::NamespaceControlPublication;
    use legofs_common::serving_transport::internal::TxId;
    let manifest = manifest();
    let a = Node::new(&manifest, 0);
    let b = Node::new(&manifest, 1);
    let stores = directory_transaction_stores(&[&a, &b]);
    let a_path = a.close().await;
    let b_path = b.close().await;
    let mut journal =
        NamespaceJournal::open(&a_path.join("namespace.wal"), manifest.clone(), 0).unwrap();
    journal
        .append(&NamespaceBatch {
            control: Some(NamespaceControlPublication {
                transaction: TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 3,
                    sequence: 99,
                },
                mutation_digest: [7; 32],
            }),
            ..Default::default()
        })
        .unwrap();
    drop(journal);
    assert!(try_recovered_directory_service(&a_path, &manifest, stores[0].clone()).is_err());
    drop(stores);
    std::fs::remove_dir_all(a_path).unwrap();
    std::fs::remove_dir_all(b_path).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_recovery_finishes_decision_and_preserves_later_name_reuse() {
    use legofs_common::namespace::{
        DirectoryBarrierIntent, DirectoryRemoval, NamespaceOp, NamespaceReply,
    };
    use legofs_common::serving_transport::internal::TxId;
    for applied in [false, true] {
        let manifest = manifest();
        let a = Node::new(&manifest, 0);
        let b = Node::new(&manifest, 1);
        let stores = directory_transaction_stores(&[&a, &b]);
        let parent = a.authority.directory_view(manifest.root()).unwrap();
        for (node, store) in [(&a, &stores[0]), (&b, &stores[1])] {
            node.authority
                .attach_directory_transactions(store.clone())
                .unwrap();
            node.authority
                .install_directory_from_home(0, parent.clone())
                .unwrap();
            node.serve();
        }
        let name = (0..1000)
            .map(|n| format!("remove-{n}").into_bytes())
            .find(|name| manifest.route(manifest.root(), name).unwrap().authority == 0)
            .unwrap();
        let create = || NamespaceOp::CreateDirectory {
            directory: parent.handle.clone(),
            name: name.clone(),
            cred: Cred::root(),
            mode: 0o755,
        };
        let NamespaceReply::Entry { file, .. } = a.authority.execute(create()).unwrap() else {
            panic!("directory")
        };
        let before = a.authority.directory_view(file).unwrap();
        b.authority
            .install_directory_from_home(0, before.clone())
            .unwrap();
        let NamespaceReply::DirectoryPage(page) = a
            .authority
            .execute(NamespaceOp::ReadDirectoryPage {
                directory: parent.handle.clone(),
                cred: Cred::root(),
                cursor: None,
                limit: 128,
            })
            .unwrap()
        else {
            panic!("page")
        };
        let version = page
            .entries
            .iter()
            .find(|entry| entry.name == name)
            .unwrap()
            .version;
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(&manifest, file, 2).unwrap();
        after.removed = true;
        let intent = DirectoryBarrierIntent {
            format_version: 3,
            require_empty: true,
            removal: Some(DirectoryRemoval {
                parent: parent.handle.clone(),
                name: name.clone(),
                expected_version: version,
                cred: Cred::root(),
            }),
            manifest: manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 7,
            },
            before,
            after: after.clone(),
            changed_at: 42,
        };
        let pa = a
            .authority
            .prepare_directory_barrier(0, intent.clone())
            .unwrap();
        let pb = b
            .authority
            .prepare_directory_barrier(0, intent.clone())
            .unwrap();
        stores[0]
            .commit(
                intent.transaction,
                intent.digest().unwrap(),
                vec![pa.receipt, pb.receipt],
            )
            .unwrap();
        let replacement = if applied {
            a.authority
                .apply_directory_barrier(intent.transaction)
                .unwrap();
            let NamespaceReply::Entry {
                file: replacement, ..
            } = a.authority.execute(create()).unwrap()
            else {
                panic!("replacement")
            };
            Some(replacement)
        } else {
            None
        };
        let a_path = a.close().await;
        let b_path = b.close().await;
        let (home, home_mapping) =
            recovered_directory_service(&a_path, &manifest, stores[0].clone());
        assert_eq!(home.directory_view(file).unwrap(), after);
        home.apply_directory_barrier(intent.transaction).unwrap();
        let (peer, peer_mapping) =
            recovered_directory_service(&b_path, &manifest, stores[1].clone());
        peer.import_directory_barrier(
            intent.transaction,
            stores[0]
                .directory_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
        assert!(peer
            .install_directory_from_home(0, intent.before.clone())
            .is_err());
        peer.install_directory_from_home(0, after).unwrap();
        drop(home);
        drop(peer);
        drop(home_mapping);
        drop(peer_mapping);
        drop(stores);
        let journal =
            NamespaceJournal::open(&a_path.join("namespace.wal"), manifest.clone(), 0).unwrap();
        let shard = journal.state().unwrap();
        assert_eq!(
            shard
                .lookup(manifest.root(), &name)
                .unwrap()
                .map(|entry| entry.value),
            replacement
        );
        assert_eq!(shard.inode(file).unwrap().unwrap().value.metadata.nlink, 0);
        assert_eq!(
            shard.applied_control(intent.transaction),
            Some(intent.digest().unwrap())
        );
        drop(journal);
        std::fs::remove_dir_all(a_path).unwrap();
        std::fs::remove_dir_all(b_path).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_link_attachment_restores_reservations_and_partial_applications() {
    use legofs_common::{
        error::Error,
        namespace::{FileLinkIntent, FileLinkKind, FileLinkName},
    };
    // 0: PREPARED, 1: durable decision only, 2: home applied, 3: both applied
    // followed by source-name reuse. Rebuild runtime metadata on a fresh mapping;
    // the original namespace WAL and authority durable streams are retained.
    for cut in 0..4 {
        let manifest = manifest();
        let a = Node::new(&manifest, 0);
        let b = Node::new(&manifest, 1);
        let stores = directory_transaction_stores(&[&a, &b]);
        let root = a.authority.directory_view(manifest.root()).unwrap();
        for (node, store) in [(&a, &stores[0]), (&b, &stores[1])] {
            node.authority
                .attach_directory_transactions(store.clone())
                .unwrap();
            node.authority
                .install_directory_from_home(0, root.clone())
                .unwrap();
            node.serve();
        }
        let name = |owner, prefix: &str| -> Vec<u8> {
            (0..1000)
                .map(|n| format!("{prefix}-{n}").into_bytes())
                .find(|name| manifest.route(manifest.root(), name).unwrap().authority == owner)
                .unwrap()
        };
        let source = name(0, "source");
        let destination = name(1, "link");
        let create = |name: Vec<u8>| NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name,
            cred: Cred::root(),
            mode: 0o640,
        };
        let NamespaceReply::Entry { file, .. } =
            a.authority.execute(create(source.clone())).unwrap()
        else {
            panic!("file");
        };
        let intent = FileLinkIntent {
            format_version: 1,
            manifest: manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 71,
            },
            source: FileLinkName {
                directory: root.handle.clone(),
                name: source.clone(),
            },
            source_version: 2,
            file,
            inode_version: 2,
            before_nlink: 1,
            inode_mode: libc::S_IFREG | 0o640,
            inode_uid: 0,
            inode_gid: 0,
            cred: Cred::root(),
            changed_at: 42,
            kind: FileLinkKind::Link {
                destination: FileLinkName {
                    directory: root.handle.clone(),
                    name: destination.clone(),
                },
            },
        };
        let receipts = [(&a, 0), (&b, 1)]
            .iter()
            .map(|(node, _)| {
                node.authority
                    .prepare_file_link(0, intent.clone())
                    .unwrap()
                    .receipt
            })
            .collect();
        if cut > 0 {
            stores[0]
                .commit(intent.transaction, intent.digest().unwrap(), receipts)
                .unwrap();
        }
        if cut > 1 {
            a.authority.apply_file_link(intent.transaction).unwrap();
        }
        let replacement = if cut == 3 {
            b.authority
                .import_file_link(
                    intent.transaction,
                    stores[0].file_commit_evidence(intent.transaction).unwrap(),
                )
                .unwrap();
            a.authority
                .execute(NamespaceOp::UnlinkFile {
                    directory: root.handle.clone(),
                    name: source.clone(),
                    cred: Cred::root(),
                })
                .unwrap();
            let NamespaceReply::Entry { file, .. } =
                a.authority.execute(create(source.clone())).unwrap()
            else {
                panic!("replacement");
            };
            Some(file)
        } else {
            None
        };
        let a_path = a.close().await;
        let b_path = b.close().await;
        let (home, home_mapping) =
            recovered_directory_service(&a_path, &manifest, stores[0].clone());
        let (peer, peer_mapping) =
            recovered_directory_service(&b_path, &manifest, stores[1].clone());
        for (service, mapping, store) in [
            (&home, &home_mapping, &stores[0]),
            (&peer, &peer_mapping, &stores[1]),
        ] {
            service
                .install_directory_from_home(0, root.clone())
                .unwrap();
            let layout =
                ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096)
                    .unwrap();
            let gate = CxlServingGate::open(mapping.clone(), layout, store.authority(), 3).unwrap();
            gate.transition(
                gate.current().unwrap(),
                ServingGateState::Serving,
                store.serving_incarnation(),
            )
            .unwrap();
        }
        if cut == 0 {
            assert!(matches!(
                home.execute(NamespaceOp::ReadInode { file }),
                Err(Error::Errno(libc::EBUSY))
            ));
            assert!(matches!(
                peer.execute(create(destination.clone())),
                Err(Error::Errno(libc::EBUSY))
            ));
            home.abort_file_with_decision(0, intent.clone(), None)
                .unwrap();
            peer.abort_file_with_decision(
                0,
                intent.clone(),
                Some(stores[0].file_abort_evidence(intent.transaction).unwrap()),
            )
            .unwrap();
            peer.execute(create(destination.clone())).unwrap();
        } else {
            if cut < 3 {
                assert!(matches!(
                    peer.execute(create(destination.clone())),
                    Err(Error::Errno(libc::EBUSY))
                ));
            }
            peer.import_file_link(
                intent.transaction,
                stores[0].file_commit_evidence(intent.transaction).unwrap(),
            )
            .unwrap();
            home.apply_file_link(intent.transaction).unwrap();
            let NamespaceReply::Entry { file: actual, .. } = home
                .execute(NamespaceOp::Lookup {
                    directory: root.handle.clone(),
                    name: source.clone(),
                    cred: Cred::root(),
                })
                .unwrap()
            else {
                panic!("source");
            };
            assert_eq!(actual, replacement.unwrap_or(file));
            let NamespaceReply::Entry { file: actual, .. } = peer
                .execute(NamespaceOp::Lookup {
                    directory: root.handle.clone(),
                    name: destination.clone(),
                    cred: Cred::root(),
                })
                .unwrap()
            else {
                panic!("destination");
            };
            assert_eq!(actual, file);
            assert!(
                matches!(home.execute(NamespaceOp::ReadInode { file }).unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == if cut == 3 { 1 } else { 2 })
            );
        }
        drop(home);
        drop(peer);
        drop(home_mapping);
        drop(peer_mapping);
        drop(stores);
        std::fs::remove_dir_all(a_path).unwrap();
        std::fs::remove_dir_all(b_path).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_attachment_finishes_replacement_and_preserves_source_name_reuse() {
    use legofs_common::namespace::{FileLinkName, FileRenameIntent, RenameInode, RenameReplacement};
    for applied in [false, true] {
        let manifest = manifest();
        let a = Node::new(&manifest, 0);
        let b = Node::new(&manifest, 1);
        let stores = directory_transaction_stores(&[&a, &b]);
        let root = a.authority.directory_view(manifest.root()).unwrap();
        for (node, store) in [(&a, &stores[0]), (&b, &stores[1])] {
            node.authority
                .attach_directory_transactions(store.clone())
                .unwrap();
            node.authority
                .install_directory_from_home(0, root.clone())
                .unwrap();
            node.serve();
        }
        let name = |owner, prefix: &str| {
            (0..1000)
                .map(|n| format!("{prefix}-{n}").into_bytes())
                .find(|name| manifest.route(manifest.root(), name).unwrap().authority == owner)
                .unwrap()
        };
        let source = name(0, "rename-source");
        let destination = name(1, "rename-target");
        let create = |name: Vec<u8>| NamespaceOp::CreateFile {
            directory: root.handle.clone(),
            name,
            cred: Cred::root(),
            mode: 0o640,
        };
        let NamespaceReply::Entry { file, .. } =
            a.authority.execute(create(source.clone())).unwrap()
        else {
            panic!("source")
        };
        let NamespaceReply::Entry { file: victim, .. } =
            b.authority.execute(create(destination.clone())).unwrap()
        else {
            panic!("victim")
        };
        let inode = |file, version| RenameInode {
            file,
            version,
            nlink: 1,
            mode: libc::S_IFREG | 0o640,
            uid: 0,
            gid: 0,
        };
        let intent = FileRenameIntent {
            format_version: 1,
            manifest: manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 88,
            },
            source: FileLinkName {
                directory: root.handle.clone(),
                name: source.clone(),
            },
            source_version: 2,
            inode: inode(file, 2),
            destination: FileLinkName {
                directory: root.handle.clone(),
                name: destination.clone(),
            },
            replacement: Some(RenameReplacement {
                name_version: 1,
                inode: inode(victim, 1),
            }),
            cred: Cred::root(),
            changed_at: 42,
        };
        let own = a.authority.prepare_file_rename(0, intent.clone()).unwrap();
        let peer = b.authority.prepare_file_rename(0, intent.clone()).unwrap();
        stores[0]
            .commit(
                intent.transaction,
                intent.digest().unwrap(),
                vec![own.receipt, peer.receipt],
            )
            .unwrap();
        let replacement = if applied {
            a.authority.apply_file_rename(intent.transaction).unwrap();
            let NamespaceReply::Entry { file, .. } =
                a.authority.execute(create(source.clone())).unwrap()
            else {
                panic!("recreate")
            };
            Some(file)
        } else {
            None
        };
        let a_path = a.close().await;
        let b_path = b.close().await;
        let (home, home_mapping) =
            recovered_directory_service(&a_path, &manifest, stores[0].clone());
        let (peer, peer_mapping) =
            recovered_directory_service(&b_path, &manifest, stores[1].clone());
        home.apply_file_rename(intent.transaction).unwrap();
        peer.import_file_rename(
            intent.transaction,
            stores[0]
                .rename_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
        peer.import_file_rename(
            intent.transaction,
            stores[0]
                .rename_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
        drop(home);
        drop(peer);
        drop(home_mapping);
        drop(peer_mapping);
        drop(stores);
        let home =
            NamespaceJournal::open(&a_path.join("namespace.wal"), manifest.clone(), 0).unwrap();
        let peer =
            NamespaceJournal::open(&b_path.join("namespace.wal"), manifest.clone(), 1).unwrap();
        let a_state = home.state().unwrap();
        let b_state = peer.state().unwrap();
        assert_eq!(
            a_state
                .lookup(manifest.root(), &source)
                .unwrap()
                .map(|entry| entry.value),
            replacement
        );
        assert_eq!(
            b_state
                .lookup(manifest.root(), &destination)
                .unwrap()
                .unwrap()
                .value,
            file
        );
        assert_eq!(
            b_state.inode(victim).unwrap().unwrap().value.metadata.nlink,
            0
        );
        assert_eq!(
            a_state.inode(file).unwrap().unwrap().value.metadata.nlink,
            1
        );
        for state in [a_state, b_state] {
            assert_eq!(
                state.applied_control(intent.transaction),
                Some(intent.digest().unwrap())
            );
        }
        drop(home);
        drop(peer);
        std::fs::remove_dir_all(a_path).unwrap();
        std::fs::remove_dir_all(b_path).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_move_attachment_restores_freezes_and_partial_application() {
    use legofs_common::namespace::{
        DirectoryMoveInode, DirectoryMoveIntent, DirectoryMoveReplacement, DirectoryTopologyEdge,
        FileLinkName,
    };
    // Undecided, committed before any application, and home-only application.
    for outcome in 0..7 {
        let manifest = manifest();
        let a = Node::new(&manifest, 0);
        let b = Node::new(&manifest, 1);
        let stores = directory_transaction_stores(&[&a, &b]);
        let root = a.authority.directory_view(manifest.root()).unwrap();
        for (node, store) in [(&a, &stores[0]), (&b, &stores[1])] {
            node.authority
                .attach_directory_transactions(store.clone())
                .unwrap();
            node.authority
                .install_directory_from_home(0, root.clone())
                .unwrap();
            node.serve();
        }
        let name = |parent, owner, prefix: &str| {
            (0..1000)
                .map(|i| format!("{prefix}-{i}").into_bytes())
                .find(|n| manifest.route(parent, n).unwrap().authority == owner)
                .unwrap()
        };
        let source = name(manifest.root(), 0, "move-source");
        let destination = name(manifest.root(), 1, "move-target");
        let create = |name: Vec<u8>| NamespaceOp::CreateDirectory {
            directory: root.handle.clone(),
            name,
            cred: Cred::root(),
            mode: 0o777,
        };
        let NamespaceReply::Entry { file, .. } =
            a.authority.execute(create(source.clone())).unwrap()
        else {
            panic!("source")
        };
        let NamespaceReply::Entry { file: victim, .. } =
            b.authority.execute(create(destination.clone())).unwrap()
        else {
            panic!("victim")
        };
        let moved = a.authority.directory_view(file).unwrap();
        let removed = b.authority.directory_view(victim).unwrap();
        for node in [&a, &b] {
            node.authority
                .install_directory_from_home(0, moved.clone())
                .unwrap();
            node.authority
                .install_directory_from_home(1, removed.clone())
                .unwrap();
        }
        let child_name = name(file, 1, "move-child");
        let NamespaceReply::Entry { file: child, .. } = b
            .authority
            .execute(NamespaceOp::CreateFile {
                directory: moved.handle.clone(),
                name: child_name.clone(),
                cred: Cred::root(),
                mode: 0o600,
            })
            .unwrap()
        else {
            panic!("child")
        };
        let intent = DirectoryMoveIntent {
            format_version: 1,
            manifest: manifest.encode(),
            transaction: TxId {
                coordinator_authority: 0,
                coordinator_generation: 3,
                sequence: 89,
            },
            source: FileLinkName {
                directory: root.handle.clone(),
                name: source.clone(),
            },
            source_version: 2,
            directory: DirectoryMoveInode {
                version: 2,
                view: moved.clone(),
                parent: manifest.root(),
            },
            destination: FileLinkName {
                directory: root.handle.clone(),
                name: destination.clone(),
            },
            replacement: Some(DirectoryMoveReplacement {
                name_version: 1,
                inode: DirectoryMoveInode {
                    version: 1,
                    view: removed,
                    parent: manifest.root(),
                },
            }),
            ancestry: vec![DirectoryTopologyEdge {
                file: manifest.root(),
                parent: manifest.root(),
                version: 1,
                control_epoch: 1,
            }],
            cred: Cred::root(),
            changed_at: 42,
        };
        let own = a
            .authority
            .prepare_directory_move(0, intent.clone())
            .unwrap();
        let peer = b
            .authority
            .prepare_directory_move(0, intent.clone())
            .unwrap();
        if outcome > 0 {
            stores[0]
                .commit(
                    intent.transaction,
                    intent.digest().unwrap(),
                    vec![own.receipt, peer.receipt],
                )
                .unwrap();
        }
        let images = [
            (a.mapping.clone(), a.layout, 0),
            (b.mapping.clone(), b.layout, 1),
        ];
        let before_apply = std::fs::read(a.directory.join("namespace.wal")).unwrap();
        let mut after_apply = Vec::new();
        let replacement = if outcome >= 2 {
            a.authority
                .apply_directory_move(intent.transaction)
                .unwrap();
            after_apply = std::fs::read(a.directory.join("namespace.wal")).unwrap();
            let NamespaceReply::Entry { file, .. } =
                a.authority.execute(create(source.clone())).unwrap()
            else {
                panic!("recreated")
            };
            Some(file)
        } else {
            None
        };
        if outcome >= 2 {
            a.authority
                .settle_directory_move(intent.transaction)
                .unwrap();
        }
        if outcome >= 5 {
            b.authority
                .import_directory_move(
                    intent.transaction,
                    stores[0].move_commit_evidence(intent.transaction).unwrap(),
                )
                .unwrap();
            let settlements = vec![
                a.authority
                    .settle_directory_move(intent.transaction)
                    .unwrap(),
                b.authority
                    .settle_directory_move(intent.transaction)
                    .unwrap(),
            ];
            let released = stores[0]
                .release_directory_move(intent.transaction, settlements)
                .unwrap();
            stores[1]
                .import_move_release(intent.transaction, released)
                .unwrap();
        }
        let a_path = a.close().await;
        let b_path = b.close().await;
        drop(stores);
        if outcome == 6 {
            use legofs_common::serving_transport::durable_journal::CxlDurableJournal;
            let (mapping, layout, _) = &images[0];
            let journal = CxlDurableJournal::open(
                mapping.clone(),
                layout.txn_journal_offset,
                layout.txn_journal_length,
                0,
                3,
                7,
            )
            .unwrap();
            let reader = journal.reader();
            let prefix = reader.read_prefix().unwrap();
            // Remove only the latest accepted root RELEASE anchor. Peer retains
            // its imported release; record bytes alone must not authorize it.
            mapping
                .zero(
                    reader.anchor_offset(prefix.anchor_generation).unwrap(),
                    4096,
                )
                .unwrap();
            assert_eq!(
                reader.read_prefix().unwrap().durable_seq,
                prefix.durable_seq - 1
            );
            drop(journal);
            assert!(try_open_directory_transaction_images(&images).is_err());
            drop(images);
            std::fs::remove_dir_all(a_path).unwrap();
            std::fs::remove_dir_all(b_path).unwrap();
            continue;
        }
        let stores = open_directory_transaction_images(&images);
        if outcome == 3 || outcome == 4 {
            // Replace only this fixture's namespace WAL with an earlier complete
            // valid prefix. Outcome 4 retains the application marker but loses
            // later bytes covered by the recorded settlement cut.
            std::fs::write(
                a_path.join("namespace.wal"),
                if outcome == 3 {
                    &before_apply
                } else {
                    &after_apply
                },
            )
            .unwrap();
            assert!(
                try_recovered_directory_service(&a_path, &manifest, stores[0].clone()).is_err()
            );
            drop(stores);
            drop(images);
            std::fs::remove_dir_all(a_path).unwrap();
            std::fs::remove_dir_all(b_path).unwrap();
            continue;
        }
        let (home, home_mapping) =
            recovered_directory_service(&a_path, &manifest, stores[0].clone());
        let (peer, peer_mapping) =
            recovered_directory_service(&b_path, &manifest, stores[1].clone());
        if outcome == 0 {
            assert!(home.install_directory_from_home(0, moved.clone()).is_err());
            assert!(peer.install_directory_from_home(0, moved.clone()).is_err());
            assert!(home.apply_directory_move(intent.transaction).is_err());
            home.abort_directory_move(0, intent.clone(), None).unwrap();
            peer.abort_directory_move(
                0,
                intent.clone(),
                Some(stores[0].move_abort_evidence(intent.transaction).unwrap()),
            )
            .unwrap();
            home.install_directory_from_home(0, moved.clone()).unwrap();
            peer.install_directory_from_home(0, moved).unwrap();
        } else {
            home.apply_directory_move(intent.transaction).unwrap();
            let proof = stores[0].move_commit_evidence(intent.transaction).unwrap();
            peer.import_directory_move(intent.transaction, proof)
                .unwrap();
            peer.import_directory_move(intent.transaction, proof)
                .unwrap();
        }
        for store in &stores {
            assert_eq!(
                store.pending_topology().unwrap(),
                if outcome == 5 {
                    None
                } else {
                    Some(intent.transaction)
                }
            );
        }
        drop(home);
        drop(peer);
        drop(home_mapping);
        drop(peer_mapping);
        drop(stores);
        let home =
            NamespaceJournal::open(&a_path.join("namespace.wal"), manifest.clone(), 0).unwrap();
        let peer =
            NamespaceJournal::open(&b_path.join("namespace.wal"), manifest.clone(), 1).unwrap();
        let hs = home.state().unwrap();
        let ps = peer.state().unwrap();
        assert_eq!(
            hs.lookup(manifest.root(), &source)
                .unwrap()
                .map(|e| e.value),
            if outcome == 0 {
                Some(file)
            } else {
                replacement
            }
        );
        assert_eq!(
            ps.lookup(manifest.root(), &destination)
                .unwrap()
                .unwrap()
                .value,
            if outcome == 0 { victim } else { file }
        );
        assert_eq!(
            ps.inode(victim).unwrap().unwrap().value.metadata.nlink == 0,
            outcome > 0
        );
        assert_eq!(ps.lookup(file, &child_name).unwrap().unwrap().value, child);
        assert_eq!(ps.inode(child).unwrap().unwrap().version, 2);
        for shard in [hs, ps] {
            assert_eq!(
                shard.applied_control(intent.transaction),
                if outcome == 0 {
                    None
                } else {
                    Some(intent.digest().unwrap())
                }
            );
        }
        drop(home);
        drop(peer);
        std::fs::remove_dir_all(a_path).unwrap();
        std::fs::remove_dir_all(b_path).unwrap();
    }
}
