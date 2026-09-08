use badfs_client::{cxl_serving::CxlServingClient, namespace::NamespaceClient};
use badfs_common::{
    cred::Cred,
    fabric::FabricRegionId,
    metadata::metadata::Metadata,
    namespace::{
        InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal, NamespaceManifest,
        NamespaceReply,
    },
    observation::ObserverHandle,
    serving_transport::{
        layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
        namespace_bootstrap::NamespaceBootstrapRequest,
    },
};
use badfs_server::namespace_runtime::{NamespaceGenesisConfig, NamespaceRuntime};
use std::{fs::OpenOptions, path::PathBuf, sync::Arc};
const PARTITION: u64 = 256 * 1024 * 1024;

struct Image {
    directory: PathBuf,
    manifest: NamespaceManifest,
    configs: Vec<NamespaceGenesisConfig>,
}
impl Image {
    fn new(count: u32) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "legofs-namespace-runtime-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let device = directory.join("region");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&device)
            .unwrap()
            .set_len(PARTITION * count as u64)
            .unwrap();
        let region = FabricRegionId::derive_from_local_path(&device).unwrap();
        let manifest = NamespaceManifest::new([6; 16], 3, &(0..count).collect::<Vec<_>>()).unwrap();
        manifest.create_new(&directory.join("manifest")).unwrap();
        let mut configs = Vec::new();
        for id in 0..count {
            let path = directory.join(format!("namespace-{id}.wal"));
            let mut journal = NamespaceJournal::create_new(&path, manifest.clone(), id).unwrap();
            if id == 0 {
                let mut metadata = Metadata::new_dir(0o2777, 0, 0, 1);
                metadata.ino = 1;
                metadata.home_authority = Some(0);
                metadata.home_generation = 3;
                journal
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
            drop(journal);
            configs.push(NamespaceGenesisConfig {
                manifest: directory.join("manifest"),
                journal: path,
                device: device.clone(),
                region,
                region_size: PARTITION * count as u64,
                authority: id,
                authority_count: count,
                cluster_generation: 9,
                log_stream_generation: 1,
                max_clients: 24,
                alignment: 4096,
                dispatch_workers: 1,
                data: None,
            });
        }
        Self {
            directory,
            manifest,
            configs,
        }
    }
    fn with_data(mut self) -> Self {
        for config in &mut self.configs {
            let data = badfs_server::namespace_data::NamespaceDataConfig {
                storage: self.directory.join(format!("data-{}", config.authority)),
                max_general_extents: 32,
                small_segments: Some(2),
            };
            let layout = ServingRegionLayout::new(
                config.authority as u64 * PARTITION,
                PARTITION,
                config.max_clients,
                DEFAULT_LANE_DEPTH,
                config.alignment,
            )
            .unwrap();
            data.format_functional_model_new(
                &self.manifest,
                config.authority,
                &config.device,
                config.region,
                config.region_size,
                layout,
                config.alignment,
                1,
            )
            .unwrap();
            config.data = Some(data);
        }
        self
    }
}
impl Drop for Image {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.directory).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_two_four_authority_genesis_runs_real_bootstrap_and_partitioned_namespace() {
    for count in [1, 2, 4] {
        let image = Image::new(count).with_data();
        let runtimes =
            tokio::time::timeout(
                std::time::Duration::from_secs(20),
                futures::future::try_join_all(
                    image.configs.iter().cloned().map(|config| {
                        NamespaceRuntime::open_genesis(config, ObserverHandle::off())
                    }),
                ),
            )
            .await
            .unwrap()
            .unwrap();
        let mut endpoints = Vec::new();
        for (id, runtime) in runtimes.iter().enumerate() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let registrar = runtime.registrar.clone();
            let worker = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                registrar.serve_connection(stream).await.unwrap();
            });
            let config = &image.configs[id];
            let layout = ServingRegionLayout::new(
                id as u64 * PARTITION,
                PARTITION,
                24,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let endpoint = CxlServingClient::bootstrap_namespace(
                &address,
                config.device.to_str().unwrap(),
                &image.manifest,
                NamespaceBootstrapRequest {
                    manifest: image.manifest.fingerprint(),
                    authority: id as u32,
                    format_generation: 3,
                    region: config.region,
                    layout_digest: layout.layout_digest(),
                    lane_id: 0,
                    process_id: std::process::id(),
                    exec_incarnation: 21,
                },
                4096,
            )
            .await
            .unwrap();
            worker.await.unwrap();
            endpoints.push((id as u32, Arc::new(endpoint)));
        }
        let client = NamespaceClient::new(image.manifest.clone(), endpoints).unwrap();
        let root = client.root_handle().await.unwrap();
        for id in 0..count {
            let name = (0..1000)
                .map(|n| format!("runtime-{n}").into_bytes())
                .find(|name| image.manifest.route(root.file(), name).unwrap().authority == id)
                .unwrap();
            let NamespaceReply::Entry { file, .. } = client
                .create_at(&root, &name, &Cred::root(), 0o600)
                .await
                .unwrap()
            else {
                panic!("create reply")
            };
            assert_eq!(file.home_authority, id);
            let info = runtimes[id as usize]
                .namespace
                .data_file_info(file)
                .unwrap();
            assert!(info.exists);
            assert_eq!(
                info.name,
                format!("inode:{}:{}:{}", id, file.home_generation, file.local_ino)
            );
            if count > 1 {
                assert!(runtimes[((id + 1) % count) as usize]
                    .namespace
                    .data_file_info(file)
                    .is_err());
            }
        }
        assert_eq!(
            client
                .directory_stat(&root, &Cred::root())
                .await
                .unwrap()
                .entries,
            count as u64
        );
        let folder_name = (0..1000)
            .map(|n| format!("folder-{n}").into_bytes())
            .find(|name| image.manifest.route(root.file(), name).unwrap().authority == count - 1)
            .unwrap();
        let owner = Cred {
            uid: 123,
            gid: 456,
            groups: vec![],
        };
        let folder = client
            .mkdir_at(&root, &folder_name, &owner, 0o770)
            .await
            .unwrap();
        let NamespaceReply::Inode(inode) = client.read_inode(folder.file()).await.unwrap() else {
            panic!("directory inode")
        };
        assert_eq!(inode.parent, Some(root.file()));
        assert_eq!((inode.metadata.uid, inode.metadata.gid), (123, 0));
        assert_ne!(inode.metadata.mode & libc::S_ISGID, 0);
        let before: Vec<_> = runtimes
            .iter()
            .map(|r| r.mesh.as_ref().map(|m| m.counters().0).unwrap_or(0))
            .collect();
        for round in 0..2 {
            let creates = (0..count).map(|id| {
                let name = (0..1000)
                    .map(|n| format!("child-{round}-{n}").into_bytes())
                    .find(|name| image.manifest.route(folder.file(), name).unwrap().authority == id)
                    .unwrap();
                let client = &client;
                let folder = &folder;
                async move { client.create_at(folder, &name, &Cred::root(), 0o600).await }
            });
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                futures::future::try_join_all(creates),
            )
            .await
            .unwrap()
            .unwrap();
            for (id, runtime) in runtimes.iter().enumerate() {
                let calls = runtime.mesh.as_ref().map(|m| m.counters().0).unwrap_or(0);
                assert_eq!(
                    calls - before[id],
                    u64::from(id as u32 != folder.file().home_authority)
                );
            }
        }
        assert_eq!(
            client
                .directory_stat(&folder, &Cred::root())
                .await
                .unwrap()
                .entries,
            2 * count as u64
        );
        drop(client);
        for runtime in runtimes {
            runtime.shutdown().await;
        }
        // Existing application WAL cannot silently be replayed as fresh genesis.
        assert!(
            NamespaceRuntime::open_genesis(image.configs[0].clone(), ObserverHandle::off())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn startup_membership_failure_precedes_mutable_region_open() {
    let image = Image::new(2);
    let mut config = image.configs[0].clone();
    config.authority_count = 1;
    // An invalid device makes the order observable: the error must come from
    // membership verification, not from attempting to open a shared mapping.
    config.device = image.directory.join("missing-device");
    let result = NamespaceRuntime::open_genesis(config, ObserverHandle::off()).await;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("mismatch accepted"),
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!image.directory.join("missing-device").exists());
    let journal =
        NamespaceJournal::open(&image.configs[0].journal, image.manifest.clone(), 0).unwrap();
    assert_eq!(journal.state().unwrap().sequence(), 1);
}

struct OwnedServer {
    child: std::process::Child,
    log: PathBuf,
}
impl Drop for OwnedServer {
    fn drop(&mut self) {
        // Another thread/process may exit between try_wait and kill. Always
        // reap this exact child, including during a failing test's unwinding.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl OwnedServer {
    async fn address(&mut self) -> String {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let log = std::fs::read_to_string(&self.log).unwrap();
                assert!(
                    self.child.try_wait().unwrap().is_none(),
                    "server exited: {log}"
                );
                if let Some(line) = log
                    .lines()
                    .find(|line| line.starts_with("BADFS_NAMESPACE_READY "))
                {
                    return line.split("address=").nth(1).unwrap().to_owned();
                }
                // Observe readiness of this exact live child; no bootstrap
                // request is retried and no process is restarted.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn separate_server_processes_start_through_product_entrypoint() {
    for count in [1, 2, 4] {
        let image = Image::new(count).with_data();
        let mut servers = Vec::new();
        for config in &image.configs {
            let path = image
                .directory
                .join(format!("server-{}.json", config.authority));
            std::fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
            let log = image
                .directory
                .join(format!("server-{}.log", config.authority));
            let child = std::process::Command::new(env!("CARGO_BIN_EXE_badfs-server"))
                .env("BADFS_SERVING_TRANSPORT", "namespace-cxl-genesis")
                .env("BADFS_NAMESPACE_CONFIG", &path)
                .env("BADFS_SERVER_ADDR", "127.0.0.1:0")
                .env("BADFS_SERVER_RUNTIME_WORKERS", "1")
                .env("BADFS_OBSERVATION_MODE", "off")
                .stdout(std::process::Stdio::null())
                .stderr(std::fs::File::create(&log).unwrap())
                .spawn()
                .unwrap();
            servers.push(OwnedServer { child, log });
        }
        let mut endpoints = Vec::new();
        for (id, server) in servers.iter_mut().enumerate() {
            let address = server.address().await;
            let config = &image.configs[id];
            let layout = ServingRegionLayout::new(
                id as u64 * PARTITION,
                PARTITION,
                24,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let endpoint = CxlServingClient::bootstrap_namespace(
                &address,
                config.device.to_str().unwrap(),
                &image.manifest,
                NamespaceBootstrapRequest {
                    manifest: image.manifest.fingerprint(),
                    authority: id as u32,
                    format_generation: 3,
                    region: config.region,
                    layout_digest: layout.layout_digest(),
                    lane_id: 0,
                    process_id: std::process::id(),
                    exec_incarnation: 25,
                },
                4096,
            )
            .await
            .unwrap();
            endpoints.push((id as u32, Arc::new(endpoint)));
        }
        let client = NamespaceClient::new(image.manifest.clone(), endpoints.clone()).unwrap();
        let root = client.root_handle().await.unwrap();
        for id in 0..count {
            let name = (0..1000)
                .map(|n| format!("process-{n}").into_bytes())
                .find(|name| image.manifest.route(root.file(), name).unwrap().authority == id)
                .unwrap();
            let created = client
                .create_at(&root, &name, &Cred::root(), 0o600)
                .await
                .unwrap();
            let NamespaceReply::Entry { file, .. } = created else {
                panic!("not created")
            };
            assert_eq!(file.home_authority, id);
            assert!(
                matches!(client.lookup_at(&root, &name, &Cred::root()).await.unwrap(), NamespaceReply::Entry { file: found, .. } if found == file)
            );
        }
        assert_eq!(
            client
                .directory_stat(&root, &Cred::root())
                .await
                .unwrap()
                .entries,
            count as u64
        );
        for (id, endpoint) in &endpoints {
            let evidence = endpoint.evidence(*id).unwrap();
            assert_eq!(evidence.bootstrap_tcp_connections, 1);
            assert_eq!(evidence.sqe_submitted, evidence.cqe_consumed);
        }
        let mut directory = client.open_directory(&root).unwrap();
        let mut names = std::collections::BTreeSet::new();
        while !directory.is_complete() {
            for entry in client
                .read_directory_batch(&mut directory, &Cred::root(), 1)
                .await
                .unwrap()
            {
                assert!(names.insert(entry.name));
            }
        }
        assert_eq!(names.len(), count as usize);
        let folder = client
            .mkdir_at(&root, b"subdirectory", &Cred::root(), 0o755)
            .await
            .unwrap();
        for id in 0..count {
            let name = (0..1000)
                .map(|n| format!("child-{n}").into_bytes())
                .find(|name| image.manifest.route(folder.file(), name).unwrap().authority == id)
                .unwrap();
            client
                .create_at(&folder, &name, &Cred::root(), 0o600)
                .await
                .unwrap();
        }
        let mut directory = client.open_directory(&folder).unwrap();
        let mut count_entries = 0;
        while !directory.is_complete() {
            count_entries += client
                .read_directory_batch(&mut directory, &Cred::root(), 1)
                .await
                .unwrap()
                .len();
        }
        assert_eq!(count_entries, count as usize);
        exercise_byte_paths(&client, &root).await;
        let before: u64 = endpoints
            .iter()
            .map(|(_, endpoint)| endpoint.counters().sqe_submitted)
            .sum();
        let context = badfs_client::namespace::NamespacePathContext {
            root: root.clone(),
            start: root.clone(),
        };
        client
            .resolve_path(&context, b"subdirectory", &Cred::root(), true)
            .await
            .unwrap();
        let after: u64 = endpoints
            .iter()
            .map(|(_, endpoint)| endpoint.counters().sqe_submitted)
            .sum();
        assert_eq!(
            after - before,
            1,
            "ordinary path lookup must not prepend a root-home RPC"
        );
        // Kill/wait only exact owned children. This checks process isolation,
        // not clean-stop durability or crash recovery after their exits.
        drop((client, endpoints, servers));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_startup_with_missing_peer_closes_admission() {
    use badfs_common::{
        fabric_mapping::{FabricMapAccess, FabricRegionMapping},
        serving_transport::gate::{CxlServingGate, ServingGateState},
    };
    let image = Image::new(2);
    let config = image.configs[1].clone();
    let layout =
        ServingRegionLayout::new(PARTITION, PARTITION, 24, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(
            &config.device,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap(),
    );
    let task = tokio::spawn(NamespaceRuntime::open_genesis(
        config,
        ObserverHandle::off(),
    ));
    let gate = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            assert!(
                !task.is_finished(),
                "startup should wait for the missing root authority"
            );
            if let Ok(gate) = CxlServingGate::open(mapping.clone(), layout, 1, 3) {
                if gate
                    .current()
                    .is_ok_and(|current| current.state == ServingGateState::Serving)
                {
                    break gate;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    assert_eq!(
        gate.current().unwrap().state,
        ServingGateState::AdmissionClosed
    );
}

async fn exercise_byte_paths(
    client: &NamespaceClient,
    root: &badfs_common::namespace::DirectoryHandle,
) {
    use badfs_client::namespace::{NamespaceClientError, NamespacePathContext};
    use badfs_common::error::Error;
    let context = NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    let dir = client
        .mkdir_at(root, b"paths", &Cred::root(), 0o755)
        .await
        .unwrap();
    let NamespaceReply::Entry { file, .. } = client
        .create_at(&dir, b"v\xff", &Cred::root(), 0o600)
        .await
        .unwrap()
    else {
        panic!("file")
    };
    client
        .symlink_at(root, b"relative", b"paths/v\xff", &Cred::root())
        .await
        .unwrap();
    client
        .symlink_at(root, b"absolute", b"/paths/v\xff", &Cred::root())
        .await
        .unwrap();
    client
        .symlink_at(&dir, b"inner", b"v\xff", &Cred::root())
        .await
        .unwrap();
    client
        .symlink_at(root, b"linkdir", b"paths", &Cred::root())
        .await
        .unwrap();
    for path in [
        b"/paths//./v\xff".as_slice(),
        b"paths/../relative",
        b"absolute",
        b"paths/inner",
    ] {
        assert_eq!(
            client
                .resolve_path(&context, path, &Cred::root(), true)
                .await
                .unwrap()
                .file,
            file
        );
    }
    let link = client
        .resolve_path(&context, b"relative", &Cred::root(), false)
        .await
        .unwrap();
    assert!(link.inode.metadata.is_symlink());
    assert_eq!(
        link.inode.symlink_target.as_deref(),
        Some(b"paths/v\xff".as_slice())
    );
    assert_eq!(
        client
            .resolve_path(&context, b"linkdir/", &Cred::root(), false)
            .await
            .unwrap()
            .file,
        dir.file()
    );
    assert!(matches!(
        client
            .resolve_path(&context, b"relative/", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotDir))
    ));
    assert!(matches!(
        client
            .resolve_path(&context, b"paths/v\xff/..", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotDir))
    ));
    assert!(matches!(
        client
            .resolve_path(&context, b"missing/../relative", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    let blocked = client
        .mkdir_at(root, b"blocked", &Cred::root(), 0)
        .await
        .unwrap();
    let user = Cred {
        uid: 900,
        gid: 900,
        groups: vec![],
    };
    assert_eq!(
        client
            .resolve_path(&context, b"blocked", &user, true)
            .await
            .unwrap()
            .file,
        blocked.file()
    );
    assert!(matches!(
        client
            .resolve_path(&context, b"blocked/../relative", &user, true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::PermissionDenied))
    ));
    let relative = NamespacePathContext {
        root: root.clone(),
        start: dir,
    };
    assert_eq!(
        client
            .resolve_path(&relative, b"../relative", &Cred::root(), true)
            .await
            .unwrap()
            .file,
        file
    );
    assert_eq!(
        client
            .resolve_path(&relative, b"/../../", &Cred::root(), true)
            .await
            .unwrap()
            .file,
        root.file()
    );
    client
        .symlink_at(root, b"cycle", b"cycle", &Cred::root())
        .await
        .unwrap();
    assert!(matches!(
        client
            .resolve_path(&context, b"cycle", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::ELOOP)))
    ));
    assert!(matches!(
        client
            .resolve_path(&context, b"", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    assert!(matches!(
        client
            .resolve_path(&context, b"bad\0name", &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Invalid))
    ));
    assert!(matches!(
        client
            .resolve_path(&context, &vec![b'x'; 256], &Cred::root(), true)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(
            libc::ENAMETOOLONG
        )))
    ));
}

#[tokio::test]
async fn data_binding_rejection_precedes_mutable_serving_publication() {
    let image = Image::new(1).with_data();
    let mut config = image.configs[0].clone();
    config.data.as_mut().unwrap().small_segments = Some(3);
    use std::io::Read;
    let mut before = [0u8; 4096];
    std::fs::File::open(&config.device)
        .unwrap()
        .read_exact(&mut before)
        .unwrap();
    let wal = config.data.as_ref().unwrap().storage.join("state.wal");
    let state = std::fs::read(&wal).unwrap();
    assert!(
        NamespaceRuntime::open_genesis(config.clone(), ObserverHandle::off())
            .await
            .is_err()
    );
    let mut after = [0u8; 4096];
    std::fs::File::open(&config.device)
        .unwrap()
        .read_exact(&mut after)
        .unwrap();
    assert_eq!(before, after);
    assert_eq!(state, std::fs::read(wal).unwrap());
}

#[tokio::test]
async fn rejected_second_genesis_never_runs_lifecycle_recovery() {
    let image = Image::new(1).with_data();
    let config = image.configs[0].clone();
    let runtime = NamespaceRuntime::open_genesis(config.clone(), ObserverHandle::off())
        .await
        .unwrap();
    runtime.shutdown().await;
    let wal = config.data.as_ref().unwrap().storage.join("state.wal");
    let before = std::fs::read(&wal).unwrap();
    assert!(
        NamespaceRuntime::open_genesis(config, ObserverHandle::off())
            .await
            .is_err()
    );
    assert_eq!(before, std::fs::read(wal).unwrap());
}

#[tokio::test]
async fn startup_does_not_format_an_unformatted_data_pool() {
    let mut image = Image::new(1);
    let config = &mut image.configs[0];
    let layout = ServingRegionLayout::new(
        0,
        PARTITION,
        config.max_clients,
        DEFAULT_LANE_DEPTH,
        config.alignment,
    )
    .unwrap();
    let data = badfs_server::namespace_data::NamespaceDataConfig {
        storage: image.directory.join("data"),
        max_general_extents: 32,
        small_segments: Some(2),
    };
    let binding = data
        .binding(config.region, config.region_size, layout, config.alignment)
        .unwrap();
    badfs_common::namespace::NamespaceLifecycleStorage::format_new(
        &data.storage,
        &image.manifest,
        0,
        binding,
    )
    .unwrap();
    config.data = Some(data.clone());
    assert!(
        NamespaceRuntime::open_genesis(config.clone(), ObserverHandle::off())
            .await
            .is_err()
    );
    assert!(!data.storage.join("state.wal").exists());
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(&config.device).unwrap();
    file.seek(SeekFrom::Start(layout.data_pool_offset)).unwrap();
    let mut header = [0u8; 4096];
    file.read_exact(&mut header).unwrap();
    assert_eq!(header, [0; 4096]);
}
