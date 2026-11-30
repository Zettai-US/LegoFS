use legofs_client::{cxl_serving::CxlServingClient, namespace::NamespaceClient};
use legofs_common::{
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
use legofs_server::namespace_runtime::{NamespaceGenesisConfig, NamespaceRuntime};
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
            let data = legofs_server::namespace_data::NamespaceDataConfig {
                storage: self.directory.join(format!("data-{}", config.authority)),
                max_general_extents: 32,
                small_segments: Some(2),
                publication:
                    legofs_server::namespace_data::NamespacePublicationPolicy::WriterReceipt,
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
        let mut listeners = Vec::new();
        for (id, runtime) in runtimes.iter().enumerate() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.push(legofs_client::namespace::NamespaceClientEndpoint {
                authority: id as u32,
                address: listener.local_addr().unwrap(),
            });
            let registrar = runtime.registrar.clone();
            listeners.push(tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                registrar.serve_connection(stream).await.unwrap();
            }));
        }
        endpoints.reverse();
        let config = legofs_client::namespace::NamespaceClientConfig {
            version: 1,
            manifest: image.directory.join("manifest"),
            device: image.configs[0].device.clone(),
            region_size: PARTITION * u64::from(count),
            max_clients: 24,
            alignment: 4096,
            lane_id: 0,
            exec_incarnation: 21,
            endpoints,
        };
        let config_path = image.directory.join("client.json");
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let config = legofs_client::namespace::NamespaceClientConfig::open(config_path).unwrap();
        let mut invalid = config.clone();
        invalid.endpoints.push(invalid.endpoints[0].clone());
        assert!(matches!(
            invalid.connect().await,
            Err(legofs_client::namespace::NamespaceClientError::Configuration)
        ));
        let client = config.connect().await.unwrap();
        for listener in listeners {
            listener.await.unwrap();
        }
        let root = client.root_handle().await.unwrap();
        exercise_descriptor_syscalls(&client, &root).await;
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
        exercise_ofds(&client, &root, &image.manifest).await;
        exercise_writes(&client, &root, &image.manifest).await;
        exercise_descriptors(&client, &root, &image.manifest).await;
        exercise_dirents(&client, &root, &image.manifest).await;
        exercise_file_links(&client, &root, &image.manifest).await;
        exercise_file_rename(&client, &root, &image.manifest).await;
        exercise_linkat(&client, &root).await;
        exercise_renameat(&client, &root).await;
        exercise_directory_rename(&client, &root).await;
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
                    .find(|line| line.starts_with("LEGOFS_NAMESPACE_READY "))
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
            let child = std::process::Command::new(env!("CARGO_BIN_EXE_legofs-server"))
                .env("LEGOFS_SERVING_TRANSPORT", "namespace-cxl-genesis")
                .env("LEGOFS_NAMESPACE_CONFIG", &path)
                .env("LEGOFS_SERVING_AUTHORITY_WAIT_MODE", "cooperative_yield")
                .env("LEGOFS_SERVER_ADDR", "127.0.0.1:0")
                .env("LEGOFS_SERVER_RUNTIME_WORKERS", "1")
                .env("LEGOFS_OBSERVATION_MODE", "off")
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
        exercise_ofds(&client, &root, &image.manifest).await;
        exercise_writes(&client, &root, &image.manifest).await;
        for (id, endpoint) in &endpoints {
            let pool = endpoint
                .evidence(*id)
                .unwrap()
                .namespace_read_mapping_pool
                .unwrap();
            assert_eq!(pool.mmap_calls, 1);
            assert_eq!(pool.view_munmap_calls, 0);
            assert!(pool.acquired_views > 1);
            assert_eq!(pool.acquired_views, pool.released_views);
            assert_eq!(pool.live_views, 0);
            assert!(!pool.failed);
        }
        exercise_descriptors(&client, &root, &image.manifest).await;
        exercise_dirents(&client, &root, &image.manifest).await;
        exercise_file_links(&client, &root, &image.manifest).await;
        exercise_file_rename(&client, &root, &image.manifest).await;
        exercise_linkat(&client, &root).await;
        exercise_renameat(&client, &root).await;
        exercise_directory_rename(&client, &root).await;
        let before: u64 = endpoints
            .iter()
            .map(|(_, endpoint)| endpoint.counters().sqe_submitted)
            .sum();
        let context = legofs_client::namespace::NamespacePathContext {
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
        for server in &servers {
            assert!(std::fs::read_to_string(&server.log)
                .unwrap()
                .contains("idle_wait_mode=cooperative_yield"));
        }
        drop((client, endpoints, servers));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_startup_with_missing_peer_closes_admission() {
    use legofs_common::{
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
    root: &legofs_common::namespace::DirectoryHandle,
) {
    use legofs_client::namespace::{NamespaceClientError, NamespacePathContext};
    use legofs_common::error::Error;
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
    for path in [
        b"/paths//./v\xff".as_slice(),
        b"/paths/../relative",
        b"/absolute",
        b"/paths/inner",
    ] {
        assert_eq!(
            client
                .canonicalize_path(&context, path, &Cred::root())
                .await
                .unwrap(),
            b"/paths/v\xff"
        );
    }
    assert!(matches!(
        client
            .canonicalize_path(&context, b"/missing/../paths", &Cred::root())
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    assert!(matches!(
        client
            .canonicalize_path(&context, b"/paths/v\xff/..", &Cred::root())
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotDir))
    ));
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
    let data = legofs_server::namespace_data::NamespaceDataConfig {
        storage: image.directory.join("data"),
        max_general_extents: 32,
        small_segments: Some(2),
        publication: Default::default(),
    };
    let binding = data
        .binding(config.region, config.region_size, layout, config.alignment)
        .unwrap();
    legofs_common::namespace::NamespaceLifecycleStorage::format_new(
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

async fn exercise_ofds(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &NamespaceManifest,
) {
    use legofs_client::namespace::NamespaceClientError as ClientError;
    use legofs_common::{error::Error, namespace::NamespaceOpenAccess as Access};
    for &owner in manifest.authorities() {
        let name = (0..1000)
            .map(|n| format!("ofd-{owner}-{n}").into_bytes())
            .find(|name| manifest.route(root.file(), name).unwrap().authority == owner)
            .unwrap();
        let NamespaceReply::Entry { file, .. } = client
            .create_at(root, &name, &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("file")
        };
        let stranger = Cred {
            uid: 999,
            gid: 999,
            groups: vec![],
        };
        assert!(matches!(
            client.open_file(file, &stranger, Access::Read).await,
            Err(ClientError::Filesystem(Error::Errno(libc::EACCES)))
        ));
        let first = client
            .open_file(file, &Cred::root(), Access::ReadWrite)
            .await
            .unwrap();
        for forged in [
            legofs_common::namespace::NamespaceOpenFile {
                session: legofs_common::namespace::NamespaceSession {
                    session_generation: first.session.session_generation + 1,
                    ..first.session
                },
                ..first
            },
            legofs_common::namespace::NamespaceOpenFile {
                access: Access::Read,
                ..first
            },
            legofs_common::namespace::NamespaceOpenFile {
                serving_incarnation: first.serving_incarnation + 1,
                ..first
            },
        ] {
            assert!(matches!(
                client.close_file(forged).await,
                Err(ClientError::Filesystem(Error::Errno(libc::EBADF)))
            ));
        }
        let holes = client
            .acquire_reads(
                first,
                &[legofs_common::lifecycle::LogicalRange {
                    start: 0,
                    length: 4096,
                }],
            )
            .await
            .unwrap();
        assert_eq!(holes, vec![None]);
        let write_only = client
            .open_file(file, &Cred::root(), Access::Write)
            .await
            .unwrap();
        assert!(matches!(
            client
                .acquire_reads(
                    write_only,
                    &[legofs_common::lifecycle::LogicalRange {
                        start: 0,
                        length: 4096
                    }]
                )
                .await,
            Err(ClientError::Filesystem(Error::Errno(libc::EBADF)))
        ));
        client.close_file(write_only).await.unwrap();
        let second = client
            .open_file(file, &Cred::root(), Access::Read)
            .await
            .unwrap();
        assert!(second.ofd_id > first.ofd_id);
        client.close_file(first).await.unwrap();
        assert!(matches!(
            client.close_file(first).await,
            Err(ClientError::Filesystem(Error::Errno(libc::EBADF)))
        ));
        client.unlink_at(root, &name, &Cred::root()).await.unwrap();
        assert!(matches!(
            client.open_file(file, &Cred::root(), Access::Read).await,
            Err(ClientError::Filesystem(Error::NotFound))
        ));
        client.close_file(second).await.unwrap();
    }
}

async fn exercise_writes(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &NamespaceManifest,
) {
    use legofs_common::{lifecycle::LogicalRange, namespace::NamespaceOpenAccess as Access};
    for &owner in manifest.authorities() {
        let name = (0..1000)
            .map(|n| format!("write-{owner}-{n}").into_bytes())
            .find(|name| manifest.route(root.file(), name).unwrap().authority == owner)
            .unwrap();
        let NamespaceReply::Entry { file, .. } = client
            .create_at(root, &name, &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("create")
        };
        let reader = client
            .open_file(file, &Cred::root(), Access::Read)
            .await
            .unwrap();
        assert!(client.acquire_write_arena(reader, 1, 4096).await.is_err());
        let writer = client
            .open_file(file, &Cred::root(), Access::ReadWrite)
            .await
            .unwrap();
        assert!(client.acquire_write_arena(writer, 1, 12288).await.is_err());
        let tickets = client.acquire_write_arena(writer, 3, 4096).await.unwrap();
        let dense_unused = client.acquire_write_arena(writer, 1, 8192).await.unwrap();
        assert!(client
            .stage_write(
                reader,
                tickets[0],
                LogicalRange {
                    start: 0,
                    length: 4096
                },
                0,
                &[1]
            )
            .await
            .is_err());
        assert!(client
            .stage_write(
                writer,
                tickets[0],
                LogicalRange {
                    start: 0,
                    length: 4096
                },
                4095,
                &[1, 2]
            )
            .await
            .is_err());
        let mut writes = Vec::new();
        for i in 0..2 {
            writes.push(
                client
                    .stage_write(
                        writer,
                        tickets[i],
                        LogicalRange {
                            start: i as u64 * 4096,
                            length: 4096,
                        },
                        0,
                        &vec![if i == 0 { 0x11 } else { 0x22 }; 4096],
                    )
                    .await
                    .unwrap(),
            );
        }
        client.close_file(writer).await.unwrap();
        assert!(client.acquire_write_arena(writer, 1, 4096).await.is_err());
        let mut forged = writes[0].clone();
        forged.ticket.operation_id += 999;
        assert!(client.commit_writes(writer, &[forged]).await.is_err());
        assert!(client
            .commit_writes(writer, &[writes[0].clone(), writes[0].clone()])
            .await
            .is_err());
        let outcomes = client.commit_writes(writer, &writes).await.unwrap();
        assert!(client
            .stage_write(writer, tickets[0], writes[0].range, 0, &[0xff])
            .await
            .is_err());
        assert!(outcomes.iter().all(|outcome| outcome.persistence.is_some()));
        client
            .release_write_arena(writer, &dense_unused)
            .await
            .unwrap();
        let other_writer = client
            .open_file(file, &Cred::root(), Access::Write)
            .await
            .unwrap();
        let third = client
            .acquire_write_arena(other_writer, 1, 4096)
            .await
            .unwrap()[0];
        let third_range = LogicalRange {
            start: 8192,
            length: 4096,
        };
        let third_write = client
            .stage_write(other_writer, third, third_range, 0, &vec![0x44; 4096])
            .await
            .unwrap();
        let third_result = client
            .commit_writes(other_writer, &[third_write])
            .await
            .unwrap();
        assert!(third_result[0].persistence.is_some());
        // One sync drains both the already-closed writer and this other OFD,
        // using the client's retained mapping/provider and batched proofs.
        client.sync_file(reader).await.unwrap();
        client.close_file(other_writer).await.unwrap();
        let third_read = client.acquire_reads(reader, &[third_range]).await.unwrap()[0].unwrap();
        let mut bytes = vec![0; 4096];
        client
            .copy_read(reader, third_read, 0, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, vec![0x44; 4096]);
        let overlap = client.acquire_reads(reader, &[third_range]).await.unwrap()[0].unwrap();
        client
            .copy_read(reader, overlap, 0, &mut bytes)
            .await
            .unwrap();
        assert!(client
            .copy_read(other_writer, third_read, 0, &mut bytes)
            .await
            .is_err());
        assert!(client
            .copy_read(reader, third_read, 1, &mut bytes)
            .await
            .is_err());
        let mut forged = third_read;
        forged.mapping_offset += 4096;
        assert!(client
            .copy_read(reader, forged, 0, &mut bytes)
            .await
            .is_err());
        client
            .release_reads(reader, &[third_read.lease], true)
            .await
            .unwrap();
        assert!(client
            .copy_read(reader, third_read, 0, &mut bytes)
            .await
            .is_err());
        client
            .copy_read(reader, overlap, 0, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, vec![0x44; 4096]);
        client
            .release_reads(reader, &[overlap.lease], true)
            .await
            .unwrap();
        client
            .release_write_arena(writer, &[tickets[2]])
            .await
            .unwrap();
        assert!(client.commit_writes(writer, &writes).await.is_err());
        assert_eq!(
            client
                .file_info(reader)
                .await
                .unwrap()
                .attributes
                .unwrap()
                .size,
            12288
        );
        let NamespaceReply::Inode(inode) = client.read_inode(file).await.unwrap() else {
            panic!("inode")
        };
        assert_eq!(inode.metadata.size, 12288);
        let NamespaceReply::Entry {
            inode: Some(inode), ..
        } = client.lookup_at(root, &name, &Cred::root()).await.unwrap()
        else {
            panic!("lookup")
        };
        assert_eq!(inode.metadata.size, 12288);
        let ranges = [
            LogicalRange {
                start: 0,
                length: 4096,
            },
            LogicalRange {
                start: 4096,
                length: 4096,
            },
        ];
        let grants = client.acquire_reads(reader, &ranges).await.unwrap();
        for (i, grant) in grants.iter().enumerate() {
            client
                .copy_read(reader, grant.unwrap(), 0, &mut bytes)
                .await
                .unwrap();
            assert_eq!(bytes, vec![if i == 0 { 0x11 } else { 0x22 }; 4096]);
        }
        // Keep the old immutable read generation mapped across a partial COW write.
        let writer2 = client
            .open_file(file, &Cred::root(), Access::Write)
            .await
            .unwrap();
        let ticket = client.acquire_write_arena(writer2, 1, 4096).await.unwrap()[0];
        let partial = client
            .stage_write(writer2, ticket, ranges[0], 512, &vec![0x33; 512])
            .await
            .unwrap();
        let merged = client.commit_writes(writer2, &[partial]).await.unwrap();
        assert!(merged.iter().all(|outcome| outcome.persistence.is_none()));
        client.sync_file(writer2).await.unwrap();
        client.close_file(writer2).await.unwrap();
        let old = grants[0].unwrap();
        client.copy_read(reader, old, 0, &mut bytes).await.unwrap();
        assert_eq!(bytes, vec![0x11; 4096]);
        let leases = grants
            .into_iter()
            .flatten()
            .map(|g| g.lease)
            .collect::<Vec<_>>();
        client.release_reads(reader, &leases, true).await.unwrap();
        assert!(client.copy_read(reader, old, 0, &mut bytes).await.is_err());
        client.unlink_at(root, &name, &Cred::root()).await.unwrap();
        let grant = client.acquire_reads(reader, &[ranges[0]]).await.unwrap()[0].unwrap();
        let mut expected = vec![0x11; 4096];
        expected[512..1024].fill(0x33);
        client
            .copy_read(reader, grant, 0, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, expected);
        let mut partial_read = [0; 512];
        client
            .copy_read(reader, grant, 512, &mut partial_read)
            .await
            .unwrap();
        assert_eq!(partial_read, [0x33; 512]);
        client
            .release_reads(reader, &[grant.lease], true)
            .await
            .unwrap();
        assert_eq!(
            client
                .file_info(reader)
                .await
                .unwrap()
                .attributes
                .unwrap()
                .size,
            12288
        );
        client.close_file(reader).await.unwrap();
        // Pending proofs must be drained before the next arena acquisition,
        // not only before commit: 80+80 pending plus128 new slots exceeds the
        // server's256 outstanding capability limit without pre-acquire drain.
        let NamespaceReply::Entry {
            file: refill_file, ..
        } = client
            .create_at(root, &name, &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("refill create")
        };
        let refill = client
            .open_file(refill_file, &Cred::root(), Access::ReadWrite)
            .await
            .unwrap();
        let mut block = 0u64;
        for count in [80, 80, 128] {
            let grants = client
                .acquire_write_arena(refill, count, 4096)
                .await
                .unwrap();
            let mut batch = Vec::new();
            for ticket in grants {
                batch.push(
                    client
                        .stage_write(
                            refill,
                            ticket,
                            LogicalRange {
                                start: block * 4096,
                                length: 4096,
                            },
                            0,
                            &vec![block as u8; 4096],
                        )
                        .await
                        .unwrap(),
                );
                block += 1;
            }
            client.commit_writes(refill, &batch).await.unwrap();
        }
        client.sync_file(refill).await.unwrap();
        assert_eq!(
            client
                .file_info(refill)
                .await
                .unwrap()
                .attributes
                .unwrap()
                .size,
            block * 4096
        );
        let last = client
            .acquire_reads(
                refill,
                &[LogicalRange {
                    start: (block - 1) * 4096,
                    length: 4096,
                }],
            )
            .await
            .unwrap()[0]
            .unwrap();
        client.copy_read(refill, last, 0, &mut bytes).await.unwrap();
        assert_eq!(bytes, vec![(block - 1) as u8; 4096]);
        client
            .release_reads(refill, &[last.lease], true)
            .await
            .unwrap();
        // Offset API crosses more than one grant/release frame and clips EOF.
        let mut offset_bytes = vec![0xcc; block as usize * 4096 + 99];
        let read = client.read_at(refill, 17, &mut offset_bytes).await.unwrap();
        assert_eq!(read, block as usize * 4096 - 17);
        for (index, byte) in offset_bytes[..read].iter().enumerate() {
            assert_eq!(*byte, ((index + 17) / 4096) as u8);
        }
        assert!(offset_bytes[read..].iter().all(|byte| *byte == 0xcc));
        assert_eq!(
            client
                .read_at(refill, block * 4096, &mut offset_bytes)
                .await
                .unwrap(),
            0
        );
        assert!(client
            .read_at(refill, u64::MAX, &mut offset_bytes)
            .await
            .is_err());
        let replacement = vec![0x6b; 65 * 4096 + 99];
        assert_eq!(
            client.write_at(refill, 17, &replacement).await.unwrap(),
            replacement.len()
        );
        assert_eq!(client.file_info(refill).await.unwrap().range_length, 4096);
        let mut after_write = vec![0; replacement.len() + 34];
        assert_eq!(
            client.read_at(refill, 0, &mut after_write).await.unwrap(),
            after_write.len()
        );
        assert_eq!(&after_write[..17], &[0; 17]);
        assert_eq!(&after_write[17..17 + replacement.len()], &replacement);
        assert!(after_write[17 + replacement.len()..]
            .iter()
            .all(|byte| *byte == 65));
        assert!(client.write_at(refill, u64::MAX, &[1]).await.is_err());
        client.sync_file(refill).await.unwrap();
        client.close_file(refill).await.unwrap();
        assert!(client.write_at(refill, 0, &[]).await.is_err());
        client.unlink_at(root, &name, &Cred::root()).await.unwrap();
        // Non-power-of-two semantic ranges use a larger physical arena cell;
        // holes and dirty offsets must follow semantic bytes, not that envelope.
        let sparse_name = [name.as_slice(), b"-sparse"].concat();
        let NamespaceReply::Entry {
            file: sparse_file, ..
        } = client
            .create_at(root, &sparse_name, &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("create")
        };
        let sparse = client
            .open_file(sparse_file, &Cred::root(), Access::ReadWrite)
            .await
            .unwrap();
        assert_eq!(
            client.read_at(sparse, 0, &mut offset_bytes).await.unwrap(),
            0
        );
        assert_eq!(
            client.select_write_geometry(sparse, 47008).await.unwrap(),
            47008
        );
        assert_eq!(
            client.select_write_geometry(sparse, 4096).await.unwrap(),
            47008
        );
        assert_eq!(
            client.read_at(sparse, 0, &mut offset_bytes).await.unwrap(),
            0
        );
        let ticket = client.acquire_write_arena(sparse, 1, 65536).await.unwrap()[0];
        let range = LogicalRange {
            start: 47008 * 2,
            length: 47008,
        };
        let write = client
            .stage_write(sparse, ticket, range, 17, &[0x71; 99])
            .await
            .unwrap();
        client.commit_writes(sparse, &[write]).await.unwrap();
        let mut sparse_bytes = vec![0xcc; range.start as usize + 256];
        let count = client.read_at(sparse, 0, &mut sparse_bytes).await.unwrap();
        assert_eq!(count, range.start as usize + 116);
        assert!(sparse_bytes[..range.start as usize + 17]
            .iter()
            .all(|byte| *byte == 0));
        assert!(sparse_bytes[range.start as usize + 17..count]
            .iter()
            .all(|byte| *byte == 0x71));
        assert!(sparse_bytes[count..].iter().all(|byte| *byte == 0xcc));
        let replacement = [0x52; 31];
        assert_eq!(
            client
                .write_at(sparse, range.start + 25, &replacement)
                .await
                .unwrap(),
            31
        );
        assert_eq!(
            client.read_at(sparse, 0, &mut sparse_bytes).await.unwrap(),
            count
        );
        assert!(
            sparse_bytes[range.start as usize + 17..range.start as usize + 25]
                .iter()
                .all(|byte| *byte == 0x71)
        );
        assert_eq!(
            &sparse_bytes[range.start as usize + 25..range.start as usize + 56],
            &replacement
        );
        assert!(sparse_bytes[range.start as usize + 56..count]
            .iter()
            .all(|byte| *byte == 0x71));
        // One large immutable grant can serve disjoint small copies. Moving
        // the local protected window must retain the exact server lease and
        // revoke the previous window before its eventual completed release.
        let ticket = client.acquire_write_arena(sparse, 1, 65536).await.unwrap()[0];
        let full = vec![0x63; range.length as usize];
        let write = client
            .stage_write(sparse, ticket, range, 0, &full)
            .await
            .unwrap();
        client.commit_writes(sparse, &[write]).await.unwrap();
        let moving = client.acquire_reads(sparse, &[range]).await.unwrap()[0].unwrap();
        for offset in [0, 32768, 4090, 0] {
            let mut part = [0; 4096];
            client
                .copy_read(sparse, moving, offset, &mut part)
                .await
                .unwrap();
            assert_eq!(part, [0x63; 4096]);
        }
        client
            .release_reads(sparse, &[moving.lease], true)
            .await
            .unwrap();
        assert!(client
            .copy_read(sparse, moving, 0, &mut [0; 1])
            .await
            .is_err());
        client.close_file(sparse).await.unwrap();
        assert!(client.read_at(sparse, 0, &mut sparse_bytes).await.is_err());
        assert!(client.read_at(sparse, 0, &mut []).await.is_err());
        client
            .unlink_at(root, &sparse_name, &Cred::root())
            .await
            .unwrap();
    }
}

async fn exercise_descriptors(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &NamespaceManifest,
) {
    let mut stat_inodes = std::collections::BTreeSet::new();
    for &owner in manifest.authorities() {
        let name = (0..1000)
            .map(|n| format!("descriptor-{owner}-{n}").into_bytes())
            .find(|name| manifest.route(root.file(), name).unwrap().authority == owner)
            .unwrap();
        let create_flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR;
        let private_parent = client
            .mkdir_at(
                root,
                &[name.as_slice(), b"-parent"].concat(),
                &Cred::root(),
                0o777,
            )
            .await
            .unwrap();
        let user = Cred {
            uid: 1001,
            gid: 1001,
            groups: vec![],
        };
        let (first, second) = tokio::join!(
            client.create_open_at(&private_parent, b"zero-mode", &user, 0, create_flags),
            client.create_open_at(&private_parent, b"zero-mode", &user, 0, create_flags)
        );
        let (zero_fd, rejected) = match (first, second) {
            (Ok(fd), Err(error)) | (Err(error), Ok(fd)) => (fd, error),
            outcomes => panic!("exclusive create outcomes: {outcomes:?}"),
        };
        assert!(matches!(
            rejected,
            legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Exists
            )
        ));
        assert_eq!(client.write_fd(zero_fd, b"created").await.unwrap(), 7);
        let NamespaceReply::Entry {
            file: zero_file, ..
        } = client
            .lookup_at(&private_parent, b"zero-mode", &user)
            .await
            .unwrap()
        else {
            panic!("created identity")
        };
        assert!(matches!(
            client.open_identity(zero_file, &user, libc::O_RDWR).await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Errno(libc::EACCES)
            ))
        ));
        client
            .unlink_at(&private_parent, b"zero-mode", &user)
            .await
            .unwrap();
        let mut created = [0; 7];
        assert_eq!(client.pread_fd(zero_fd, 0, &mut created).await.unwrap(), 7);
        assert_eq!(&created, b"created");
        client.close_fd(zero_fd).await.unwrap();

        let fd = client
            .create_open_at(root, &name, &Cred::root(), 0o600, create_flags)
            .await
            .unwrap();
        let NamespaceReply::Entry { file, .. } =
            client.lookup_at(root, &name, &Cred::root()).await.unwrap()
        else {
            panic!("lookup created file")
        };
        assert!(matches!(
            client
                .create_open_at(root, &name, &Cred::root(), 0o600, create_flags)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Exists
            ))
        ));
        let alias = client.dup_fd(fd).unwrap();
        let initial_stat = client.stat_fd(fd).await.unwrap();
        assert_eq!(initial_stat.file, file);
        assert_eq!(initial_stat.metadata.size, 0);
        assert_eq!(initial_stat.metadata.nlink, 1);
        assert!(stat_inodes.insert(initial_stat.inode_number));
        assert_eq!(
            client.stat_fd(alias).await.unwrap().inode_number,
            initial_stat.inode_number
        );

        let context = legofs_client::namespace::NamespacePathContext {
            root: root.clone(),
            start: root.clone(),
        };
        let parent_name = [name.as_slice(), b"-parent"].concat();
        let parent_link = [name.as_slice(), b"-parent-link"].concat();
        client
            .symlink_at(root, &parent_link, &parent_name, &Cred::root())
            .await
            .unwrap();
        let through_link = [parent_link.as_slice(), b"//./path-\xff"].concat();
        let path_fd = client
            .create_open_path(&context, &through_link, &user, 0o600, create_flags)
            .await
            .unwrap();
        assert_eq!(client.write_fd(path_fd, b"path").await.unwrap(), 4);
        client.close_fd(path_fd).await.unwrap();
        let existing_flags = libc::O_CREAT | libc::O_NOFOLLOW | libc::O_RDWR;
        let existing_fd = client
            .create_open_path(&context, &through_link, &user, 0, existing_flags)
            .await
            .unwrap();
        let mut existing_data = [0; 4];
        assert_eq!(
            client
                .read_fd(existing_fd, &mut existing_data)
                .await
                .unwrap(),
            4
        );
        assert_eq!(&existing_data, b"path");
        assert!(client
            .create_open_path(
                &context,
                &through_link,
                &user,
                0,
                libc::O_CREAT | libc::O_NOFOLLOW | libc::O_RDONLY | libc::O_TRUNC
            )
            .await
            .is_err());
        assert_eq!(
            client
                .seek_fd(existing_fd, 0, libc::SEEK_END)
                .await
                .unwrap(),
            4
        );
        let truncated = client
            .create_open_path(
                &context,
                &through_link,
                &user,
                0,
                existing_flags | libc::O_TRUNC | libc::O_SYNC,
            )
            .await
            .unwrap();
        assert_eq!(
            client.seek_fd(truncated, 0, libc::SEEK_END).await.unwrap(),
            0
        );
        assert_eq!(
            client
                .seek_fd(existing_fd, 0, libc::SEEK_CUR)
                .await
                .unwrap(),
            4
        );
        assert_eq!(client.write_fd(truncated, b"new").await.unwrap(), 3);
        client.close_fd(truncated).await.unwrap();
        assert_eq!(
            client
                .pread_fd(existing_fd, 0, &mut existing_data)
                .await
                .unwrap(),
            3
        );
        assert_eq!(&existing_data[..3], b"new");
        client.close_fd(existing_fd).await.unwrap();
        let created_path = [parent_link.as_slice(), b"/nonexclusive"].concat();
        let (one, two) = tokio::join!(
            client.create_open_path(&context, &created_path, &user, 0o600, existing_flags),
            client.create_open_path(&context, &created_path, &user, 0o600, existing_flags),
        );
        let one = one.unwrap();
        let two = two.unwrap();
        assert_eq!(client.write_fd(one, b"same").await.unwrap(), 4);
        assert_eq!(client.read_fd(two, &mut existing_data).await.unwrap(), 4);
        assert_eq!(&existing_data, b"same");
        client.close_fd(one).await.unwrap();
        client.close_fd(two).await.unwrap();

        let mut relative = context.clone();
        relative.start = private_parent.clone();
        let absolute = [b"/".as_slice(), parent_link.as_slice(), b"/absolute"].concat();
        let absolute_fd = client
            .create_open_path(&relative, &absolute, &user, 0o600, create_flags)
            .await
            .unwrap();
        client.close_fd(absolute_fd).await.unwrap();
        let dangling = [name.as_slice(), b"-dangling"].concat();
        client
            .symlink_at(root, &dangling, b"does-not-exist", &Cred::root())
            .await
            .unwrap();
        assert!(matches!(
            client
                .create_open_path(
                    &context,
                    &dangling,
                    &Cred::root(),
                    0o600,
                    libc::O_CREAT | libc::O_NOFOLLOW | libc::O_RDWR
                )
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Errno(libc::ELOOP)
            ))
        ));
        for flags in [create_flags, create_flags | libc::O_NOFOLLOW] {
            assert!(matches!(
                client
                    .create_open_path(&context, &dangling, &Cred::root(), 0o600, flags)
                    .await,
                Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                    legofs_common::error::Error::Exists
                ))
            ));
        }
        let follow_flags = libc::O_CREAT | libc::O_RDWR;
        let followed_fd = client
            .create_open_path(&context, &dangling, &Cred::root(), 0o600, follow_flags)
            .await
            .unwrap();
        assert_eq!(client.write_fd(followed_fd, b"follow").await.unwrap(), 6);
        client.close_fd(followed_fd).await.unwrap();
        client
            .symlink_at(&private_parent, b"relative", b"fresh-\xff", &user)
            .await
            .unwrap();
        let relative_fd = client
            .create_open_at(&private_parent, b"relative", &user, 0o600, follow_flags)
            .await
            .unwrap();
        assert_eq!(client.write_fd(relative_fd, b"relative").await.unwrap(), 8);
        client.close_fd(relative_fd).await.unwrap();
        assert!(client
            .lookup_at(&private_parent, b"fresh-\xff", &user)
            .await
            .is_ok());
        let absolute_target =
            [b"/".as_slice(), parent_link.as_slice(), b"/follow-absolute"].concat();
        client
            .symlink_at(&private_parent, b"absolute-link", &absolute_target, &user)
            .await
            .unwrap();
        let absolute_link_fd = client
            .create_open_at(
                &private_parent,
                b"absolute-link",
                &user,
                0o600,
                follow_flags,
            )
            .await
            .unwrap();
        client.close_fd(absolute_link_fd).await.unwrap();
        assert!(client
            .lookup_at(&private_parent, b"follow-absolute", &user)
            .await
            .is_ok());
        client
            .symlink_at(&private_parent, b"hop", b".", &user)
            .await
            .unwrap();
        client
            .symlink_at(&private_parent, b"last", b"budget-target", &user)
            .await
            .unwrap();
        let mut forty = b"hop/".repeat(39);
        forty.extend_from_slice(b"last");
        let budget_fd = client
            .create_open_path(&relative, &forty, &user, 0o600, follow_flags)
            .await
            .unwrap();
        client.close_fd(budget_fd).await.unwrap();
        let mut forty_one = b"hop/".repeat(40);
        forty_one.extend_from_slice(b"last");
        assert!(matches!(
            client
                .create_open_path(&relative, &forty_one, &user, 0o600, follow_flags)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Errno(libc::ELOOP)
            ))
        ));
        client
            .symlink_at(&private_parent, b"cycle", b"./cycle", &user)
            .await
            .unwrap();
        assert!(matches!(
            client
                .create_open_at(&private_parent, b"cycle", &user, 0o600, follow_flags)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Errno(libc::ELOOP)
            ))
        ));
        for path in [b"missing/".as_slice(), b"/", b"./"] {
            assert!(matches!(
                client
                    .create_open_path(&relative, path, &user, 0o600, create_flags)
                    .await,
                Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                    legofs_common::error::Error::IsDir
                ))
            ));
        }
        for path in [b"absent/child/".as_slice(), b"absent/../child"] {
            assert!(matches!(
                client
                    .create_open_path(&relative, path, &user, 0o600, create_flags)
                    .await,
                Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                    legofs_common::error::Error::NotFound
                ))
            ));
        }
        assert!(matches!(
            client
                .create_open_path(&relative, b".", &user, 0o600, create_flags)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Exists
            ))
        ));
        let through_file = [name.as_slice(), b"/child"].concat();
        assert!(matches!(
            client
                .create_open_path(&context, &through_file, &Cred::root(), 0o600, create_flags)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::NotDir
            ))
        ));
        let reader = client
            .open_path(&context, &name, &Cred::root(), libc::O_RDONLY)
            .await
            .unwrap();
        let link_name = [name.as_slice(), b"-link-\xff"].concat();
        client
            .symlink_at(root, &link_name, &name, &Cred::root())
            .await
            .unwrap();
        assert!(matches!(
            client
                .open_path(
                    &context,
                    &link_name,
                    &Cred::root(),
                    libc::O_RDONLY | libc::O_NOFOLLOW
                )
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                legofs_common::error::Error::Errno(libc::ELOOP)
            ))
        ));
        let link_fd = client
            .open_path(&context, &link_name, &Cred::root(), libc::O_RDONLY)
            .await
            .unwrap();
        client.close_fd(link_fd).await.unwrap();
        client
            .unlink_at(root, &link_name, &Cred::root())
            .await
            .unwrap();
        assert!(client
            .open_identity(file, &Cred::root(), libc::O_RDWR | libc::O_APPEND)
            .await
            .is_err());
        assert!(client.write_fd(reader, &[1]).await.is_err());
        let (a, b) = tokio::join!(
            client.write_fd(fd, &[0x31; 4096]),
            client.write_fd(alias, &[0x72; 4096])
        );
        assert_eq!(a.unwrap(), 4096);
        assert_eq!(b.unwrap(), 4096);
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8192
        );
        assert_eq!(client.seek_fd(reader, 0, libc::SEEK_CUR).await.unwrap(), 0);
        client.seek_fd(alias, 0, libc::SEEK_SET).await.unwrap();
        let left = [
            std::io::IoSlice::new(&[0x31; 2048]),
            std::io::IoSlice::new(&[0x31; 2048]),
        ];
        let right = [
            std::io::IoSlice::new(&[0x72; 2048]),
            std::io::IoSlice::new(&[0x72; 2048]),
        ];
        let (a, b) = tokio::join!(client.writev_fd(fd, &left), client.writev_fd(alias, &right));
        assert_eq!(a.unwrap(), 4096);
        assert_eq!(b.unwrap(), 4096);
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8192
        );
        let excessive = vec![std::io::IoSlice::new(&[]); 1025];
        assert!(client.writev_fd(alias, &excessive).await.is_err());
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8192
        );
        client.sync_fd(fd).await.unwrap();
        let mut bytes = vec![0; 8192];
        assert_eq!(client.pread_fd(alias, 0, &mut bytes).await.unwrap(), 8192);
        assert!(
            (bytes[..4096] == [0x31; 4096] && bytes[4096..] == [0x72; 4096])
                || (bytes[..4096] == [0x72; 4096] && bytes[4096..] == [0x31; 4096])
        );
        assert_eq!(client.pwrite_fd(alias, 17, &[0x55; 63]).await.unwrap(), 63);
        bytes[17..80].fill(0x55);
        let patch = [
            std::io::IoSlice::new(&[0x81; 13]),
            std::io::IoSlice::new(&[]),
            std::io::IoSlice::new(&[0x92; 29]),
        ];
        assert_eq!(client.pwritev_fd(alias, 4090, &patch).await.unwrap(), 42);
        bytes[4090..4103].fill(0x81);
        bytes[4103..4132].fill(0x92);
        let mut first = [0; 13];
        let mut second = [0; 29];
        let mut positioned = [
            std::io::IoSliceMut::new(&mut first),
            std::io::IoSliceMut::new(&mut second),
        ];
        assert_eq!(
            client.preadv_fd(fd, 4090, &mut positioned).await.unwrap(),
            42
        );
        assert_eq!(first, [0x81; 13]);
        assert_eq!(second, [0x92; 29]);
        assert!(client.pwritev_fd(alias, -1, &patch).await.is_err());
        assert!(client.pwritev_fd(alias, i64::MAX, &patch).await.is_err());
        let mut tail = [0xcc; 9];
        let mut tail_vectors = [std::io::IoSliceMut::new(&mut tail)];
        assert!(client.preadv_fd(fd, -1, &mut tail_vectors).await.is_err());
        assert_eq!(
            client.preadv_fd(fd, 8190, &mut tail_vectors).await.unwrap(),
            2
        );
        assert_eq!(&tail[..2], &bytes[8190..]);
        assert_eq!(&tail[2..], &[0xcc; 7]);
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8192
        );
        assert!(client
            .open_identity(file, &Cred::root(), libc::O_RDONLY | libc::O_TRUNC)
            .await
            .is_err());
        let truncating = client
            .open_path(
                &context,
                &name,
                &Cred::root(),
                libc::O_RDWR | libc::O_TRUNC | libc::O_SYNC,
            )
            .await
            .unwrap();
        assert_eq!(
            client.seek_fd(truncating, 0, libc::SEEK_END).await.unwrap(),
            0
        );
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8192
        );
        assert_eq!(client.seek_fd(reader, 0, libc::SEEK_CUR).await.unwrap(), 0);
        let mut empty = [0xcc; 1];
        assert_eq!(client.pread_fd(reader, 0, &mut empty).await.unwrap(), 0);
        assert_eq!(empty, [0xcc]);
        // Restore bytes through the new OFD; original aliases retain position.
        assert_eq!(client.pwrite_fd(truncating, 0, &bytes).await.unwrap(), 8192);
        client.close_fd(truncating).await.unwrap();
        client.unlink_at(root, &name, &Cred::root()).await.unwrap();
        let unlinked_stat = client.stat_fd(alias).await.unwrap();
        let empty_stat = client
            .statat_fd(
                alias,
                &context,
                b"",
                &Cred::root(),
                libc::AT_EMPTY_PATH | libc::AT_SYMLINK_NOFOLLOW | libc::AT_NO_AUTOMOUNT,
            )
            .await
            .unwrap();
        assert_eq!(empty_stat.file, unlinked_stat.file);
        assert_eq!(empty_stat.metadata, unlinked_stat.metadata);
        assert!(client
            .statat_fd(alias, &context, b"", &Cred::root(), 0)
            .await
            .is_err());
        assert!(client
            .statat_fd(-99, &context, b"", &Cred::root(), libc::AT_EMPTY_PATH)
            .await
            .is_err());

        let native_stat = unlinked_stat.to_stat().unwrap();
        assert_eq!(native_stat.st_ino, initial_stat.inode_number);
        assert_eq!(native_stat.st_nlink, 0);
        assert_eq!(native_stat.st_size, 8192);
        assert_eq!(native_stat.st_mode & libc::S_IFMT, libc::S_IFREG);
        assert_eq!(unlinked_stat.to_statx().stx_ino, native_stat.st_ino);

        assert_eq!(
            client.seek_fd(alias, -1, libc::SEEK_END).await.unwrap(),
            8191
        );
        assert!(client.seek_fd(alias, -8193, libc::SEEK_END).await.is_err());
        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8191
        );
        client.close_fd(fd).await.unwrap();
        assert!(client.dup_fd(fd).is_err());
        let mut actual = vec![0xcc; 8193];
        let (first, rest) = actual.split_at_mut(4096);
        let mut vectors = [
            std::io::IoSliceMut::new(first),
            std::io::IoSliceMut::new(&mut []),
            std::io::IoSliceMut::new(rest),
        ];
        assert_eq!(client.readv_fd(reader, &mut vectors).await.unwrap(), 8192);
        assert_eq!(&actual[..8192], &bytes);
        assert_eq!(actual[8192], 0xcc);
        assert_eq!(client.read_fd(reader, &mut actual).await.unwrap(), 0);
        assert!(client.truncate_fd(alias, -1).await.is_err());
        assert!(client.truncate_fd(reader, 0).await.is_err());
        client.truncate_fd(alias, 17).await.unwrap();
        client.truncate_fd(alias, 512).await.unwrap();
        let truncated_stat = client.stat_fd(alias).await.unwrap();
        assert_eq!(truncated_stat.metadata.size, 512);
        assert_eq!(truncated_stat.metadata.nlink, 0);
        assert_eq!(truncated_stat.inode_number, initial_stat.inode_number);

        assert_eq!(
            client.seek_fd(alias, 0, libc::SEEK_CUR).await.unwrap(),
            8191
        );
        let mut tail = [0xcc; 513];
        assert_eq!(client.pread_fd(alias, 0, &mut tail).await.unwrap(), 512);
        assert_eq!(&tail[..17], &bytes[..17]);
        assert!(tail[17..512].iter().all(|byte| *byte == 0));
        assert_eq!(tail[512], 0xcc);
        client.sync_fd(alias).await.unwrap();
        client.close_fd(alias).await.unwrap();
        assert!(client.close_fd(alias).await.is_err());
        assert!(client.stat_fd(alias).await.is_err());
        client.close_fd(reader).await.unwrap();
        assert_eq!(
            client
                .readlink_path(&relative, b"relative", &user)
                .await
                .unwrap(),
            b"fresh-\xff"
        );
        let link_stat = client
            .stat_path(&relative, b"relative", &user, false)
            .await
            .unwrap();
        assert!(link_stat.metadata.is_symlink());
        assert_eq!(link_stat.metadata.size, b"fresh-\xff".len());
        let followed_stat = client
            .stat_path(&relative, b"relative", &user, true)
            .await
            .unwrap();
        let target_stat = client
            .stat_path(&relative, b"fresh-\xff", &user, true)
            .await
            .unwrap();
        assert_eq!(followed_stat.inode_number, target_stat.inode_number);
        assert_ne!(link_stat.inode_number, target_stat.inode_number);
        assert_eq!(target_stat.metadata.size, 8);
        assert!(client
            .readlink_path(&relative, b"fresh-\xff", &user)
            .await
            .is_err());
        let locked = client
            .mkdir_at(&private_parent, b"stat-only", &Cred::root(), 0)
            .await
            .unwrap();
        for &child_owner in manifest.authorities() {
            let child = (0..1000)
                .map(|n| format!("subdir-{child_owner}-{n}").into_bytes())
                .find(|name| manifest.route(locked.file(), name).unwrap().authority == child_owner)
                .unwrap();
            client
                .mkdir_at(&locked, &child, &Cred::root(), 0o755)
                .await
                .unwrap();
        }
        let stat_only = client
            .stat_path(&relative, b"stat-only", &user, true)
            .await
            .unwrap();
        assert_eq!(stat_only.file, locked.file());
        assert_eq!(stat_only.metadata.mode & 0o777, 0);
        let locked_cwd = legofs_client::namespace::NamespacePathContext {
            root: root.clone(),
            start: locked.clone(),
        };
        let cwd_stat = client
            .statat_fd(
                i64::from(libc::AT_FDCWD),
                &locked_cwd,
                b"",
                &user,
                libc::AT_EMPTY_PATH,
            )
            .await
            .unwrap();
        assert_eq!(cwd_stat.inode_number, stat_only.inode_number);
        assert_eq!(cwd_stat.metadata.nlink, stat_only.metadata.nlink);

        assert_eq!(
            stat_only.metadata.nlink,
            2 + manifest.authorities().len() as u32
        );
        assert!(client.directory_stat(&locked, &user).await.is_err());
        assert!(client
            .stat_path(&relative, b"stat-only/child", &user, true)
            .await
            .is_err());
    }
}

async fn exercise_dirents(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &NamespaceManifest,
) {
    use std::convert::TryInto;
    {
        use legofs_client::namespace::{NamespaceClientError, NamespacePathContext};
        use legofs_common::error::Error;
        let context = NamespacePathContext {
            root: root.clone(),
            start: root.clone(),
        };
        let user = Cred {
            uid: 200,
            gid: 200,
            groups: vec![],
        };
        for (name, mode) in [
            (b"rmdir-denied".as_slice(), 0),
            (b"rmdir-searchable".as_slice(), 0o555),
        ] {
            client
                .mkdir_at(root, name, &Cred::root(), mode)
                .await
                .unwrap();
            for (suffix, dot_error) in [
                (b"/.".as_slice(), Error::Invalid),
                (b"/..".as_slice(), Error::NotEmpty),
                (b"/./".as_slice(), Error::Invalid),
            ] {
                let mut path = name.to_vec();
                path.extend_from_slice(suffix);
                let expected = if mode == 0 {
                    Error::PermissionDenied
                } else {
                    dot_error
                };
                assert!(
                    matches!(client.unlinkat_fd(libc::AT_FDCWD as i64, &context, &path, &user, libc::AT_REMOVEDIR).await,
                    Err(NamespaceClientError::Filesystem(error)) if error == expected)
                );
            }
            client.rmdir_at(root, name, &Cred::root()).await.unwrap();
        }
        assert!(matches!(
            client
                .unlinkat_fd(-999, &context, b"///", &user, libc::AT_REMOVEDIR)
                .await,
            Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBUSY)))
        ));
        assert!(matches!(
            client
                .unlinkat_fd(
                    libc::AT_FDCWD as i64,
                    &context,
                    b"",
                    &user,
                    libc::AT_REMOVEDIR
                )
                .await,
            Err(NamespaceClientError::Filesystem(Error::NotFound))
        ));
    }

    let directory = client
        .mkdir_at(root, b"abi-directory", &Cred::root(), 0o700)
        .await
        .unwrap();
    let directory_fd = client
        .open_identity(
            directory.file(),
            &Cred::root(),
            libc::O_RDONLY | libc::O_DIRECTORY,
        )
        .await
        .unwrap();
    let directory_alias = client.dup_fd(directory_fd).unwrap();
    assert!(client.read_fd(directory_fd, &mut [0; 1]).await.is_err());
    assert!(client.write_fd(directory_fd, b"x").await.is_err());
    assert!(client.truncate_fd(directory_fd, 0).await.is_err());
    assert!(client
        .seek_fd(directory_fd, 1, libc::SEEK_SET)
        .await
        .is_err());
    assert_eq!(
        client
            .seek_fd(directory_fd, 0, libc::SEEK_CUR)
            .await
            .unwrap(),
        0
    );
    let directory_stat = client.stat_fd(directory_alias).await.unwrap();
    assert_eq!(directory_stat.file, directory.file());
    assert!(directory_stat.metadata.is_dir());
    client.close_fd(directory_fd).await.unwrap();
    assert!(client.stat_fd(directory_fd).await.is_err());
    assert_eq!(
        client.stat_fd(directory_alias).await.unwrap().inode_number,
        directory_stat.inode_number
    );
    let context = legofs_client::namespace::NamespacePathContext {
        root: root.clone(),
        start: directory.clone(),
    };
    let implicit_directory = client
        .open_path(&context, b".", &Cred::root(), libc::O_RDONLY)
        .await
        .unwrap();
    assert_eq!(
        client
            .stat_fd(implicit_directory)
            .await
            .unwrap()
            .inode_number,
        directory_stat.inode_number
    );
    client.close_fd(implicit_directory).await.unwrap();
    let mut expected = std::collections::BTreeMap::new();
    expected.insert(
        b".".to_vec(),
        client
            .stat_path(&context, b".", &Cred::root(), true)
            .await
            .unwrap()
            .inode_number,
    );
    expected.insert(
        b"..".to_vec(),
        client
            .stat_path(&context, b"..", &Cred::root(), true)
            .await
            .unwrap()
            .inode_number,
    );
    let mut empty_stream = client
        .open_directory_stream(&directory, &Cred::root())
        .await
        .unwrap();
    assert_eq!(
        client
            .read_directory_bytes(&mut empty_stream, &Cred::root(), &mut [0; 48])
            .await
            .unwrap(),
        48
    );
    assert_eq!(empty_stream.position(), 2);
    assert_eq!(
        client
            .read_directory_bytes(&mut empty_stream, &Cred::root(), &mut [])
            .await
            .unwrap(),
        0
    );
    // Force more than one64-entry page at a single authority, including raw names.
    for i in 0..65 {
        let name = (0..1000)
            .map(|n| [format!("entry-{i:03}-{n}").as_bytes(), &[0xff]].concat())
            .find(|name| manifest.route(directory.file(), name).unwrap().authority == 0)
            .unwrap();
        client
            .create_at(&directory, &name, &Cred::root(), 0o600)
            .await
            .unwrap();
        let inode = client
            .stat_path(&context, &name, &Cred::root(), true)
            .await
            .unwrap()
            .inode_number;
        expected.insert(name, inode);
    }
    let mut stream = client
        .open_directory_stream(&directory, &Cred::root())
        .await
        .unwrap();
    let mut tiny = [0xcc; 1];
    assert!(client
        .read_directory_bytes(&mut stream, &Cred::root(), &mut tiny)
        .await
        .is_err());
    assert_eq!(tiny, [0xcc]);
    assert_eq!(stream.position(), 0);
    let mut found = std::collections::BTreeMap::new();
    let mut cookie = 0;
    for _ in 0..2 {
        let mut dot = [0; 24];
        assert_eq!(
            client
                .read_directory_bytes(&mut stream, &Cred::root(), &mut dot)
                .await
                .unwrap(),
            24
        );
        cookie += 1;
        assert_eq!(i64::from_ne_bytes(dot[8..16].try_into().unwrap()), cookie);
        assert_eq!(dot[18], libc::DT_DIR);
        let end = dot[19..].iter().position(|byte| *byte == 0).unwrap() + 19;
        found.insert(
            dot[19..end].to_vec(),
            u64::from_ne_bytes(dot[..8].try_into().unwrap()),
        );
    }
    let denied = Cred {
        uid: 1001,
        gid: 1001,
        groups: vec![],
    };
    assert!(client
        .rewind_directory_stream(&mut stream, &denied)
        .await
        .is_err());
    assert_eq!(stream.position(), 2);
    let mut too_small = [0xcc; 24];
    assert!(client
        .read_directory_bytes(&mut stream, &Cred::root(), &mut too_small)
        .await
        .is_err());
    assert_eq!(too_small, [0xcc; 24]);
    assert_eq!(stream.position(), 2);
    loop {
        let mut buffer = [0xcc; 512];
        let count = client
            .read_directory_bytes(&mut stream, &Cred::root(), &mut buffer)
            .await
            .unwrap();
        if count == 0 {
            break;
        }
        assert!(buffer[count..].iter().all(|byte| *byte == 0xcc));
        let mut offset = 0;
        while offset < count {
            let record = &buffer[offset..count];
            let length = u16::from_ne_bytes(record[16..18].try_into().unwrap()) as usize;
            assert_eq!(length % 8, 0);
            assert!(length >= 24 && length <= record.len());
            cookie += 1;
            assert_eq!(
                i64::from_ne_bytes(record[8..16].try_into().unwrap()),
                cookie
            );
            assert_eq!(record[18], libc::DT_UNKNOWN);
            let end = record[19..length]
                .iter()
                .position(|byte| *byte == 0)
                .unwrap()
                + 19;
            assert!(record[end..length].iter().all(|byte| *byte == 0));
            let name = record[19..end].to_vec();
            let inode = u64::from_ne_bytes(record[..8].try_into().unwrap());
            assert!(found.insert(name, inode).is_none());
            offset += length;
        }
        assert_eq!(stream.position(), cookie);
    }
    assert_eq!(found, expected);
    assert_eq!(cookie, 67);
    assert_eq!(
        client
            .read_directory_bytes(&mut stream, &Cred::root(), &mut [0; 64])
            .await
            .unwrap(),
        0
    );
    client
        .create_at(&directory, b"after-rewind-\xff", &Cred::root(), 0o600)
        .await
        .unwrap();
    expected.insert(
        b"after-rewind-\xff".to_vec(),
        client
            .stat_path(&context, b"after-rewind-\xff", &Cred::root(), true)
            .await
            .unwrap()
            .inode_number,
    );
    client
        .rewind_directory_stream(&mut stream, &Cred::root())
        .await
        .unwrap();
    assert_eq!(stream.position(), 0);
    let mut replay = std::collections::BTreeMap::new();
    loop {
        let mut buffer = [0; 512];
        let count = client
            .read_directory_bytes(&mut stream, &Cred::root(), &mut buffer)
            .await
            .unwrap();
        if count == 0 {
            break;
        }
        let mut offset = 0;
        while offset < count {
            let record = &buffer[offset..count];
            let length = u16::from_ne_bytes(record[16..18].try_into().unwrap()) as usize;
            let end = record[19..length]
                .iter()
                .position(|byte| *byte == 0)
                .unwrap()
                + 19;
            assert!(replay
                .insert(
                    record[19..end].to_vec(),
                    u64::from_ne_bytes(record[..8].try_into().unwrap())
                )
                .is_none());
            offset += length;
        }
    }
    assert_eq!(replay, expected);
    assert_eq!(stream.position(), 68);
    let peer_fd = client.dup_fd(directory_alias).unwrap();
    let mut dot_one = [0; 24];
    let mut dot_two = [0; 24];
    let root_cred = Cred::root();
    let (one, two) = tokio::join!(
        client.getdents_fd(directory_alias, &root_cred, &mut dot_one),
        client.getdents_fd(peer_fd, &root_cred, &mut dot_two),
    );
    assert_eq!(one.unwrap(), 24);
    assert_eq!(two.unwrap(), 24);
    assert_eq!(client.seek_fd(peer_fd, 0, libc::SEEK_CUR).await.unwrap(), 2);
    let mut fd_entries = std::collections::BTreeMap::new();
    for record in [&dot_one, &dot_two] {
        let end = record[19..].iter().position(|byte| *byte == 0).unwrap() + 19;
        assert!(fd_entries
            .insert(
                record[19..end].to_vec(),
                u64::from_ne_bytes(record[..8].try_into().unwrap())
            )
            .is_none());
    }
    assert!(client
        .getdents_fd(peer_fd, &root_cred, &mut [0; 1])
        .await
        .is_err());
    assert!(client.rewind_directory_fd(peer_fd, &denied).await.is_err());
    assert_eq!(
        client
            .seek_fd(directory_alias, 0, libc::SEEK_CUR)
            .await
            .unwrap(),
        2
    );
    client.close_fd(peer_fd).await.unwrap();
    loop {
        let mut buffer = [0; 512];
        let count = client
            .getdents_fd(directory_alias, &root_cred, &mut buffer)
            .await
            .unwrap();
        if count == 0 {
            break;
        }
        let mut offset = 0;
        while offset < count {
            let record = &buffer[offset..count];
            let length = u16::from_ne_bytes(record[16..18].try_into().unwrap()) as usize;
            let end = record[19..length]
                .iter()
                .position(|byte| *byte == 0)
                .unwrap()
                + 19;
            assert!(fd_entries
                .insert(
                    record[19..end].to_vec(),
                    u64::from_ne_bytes(record[..8].try_into().unwrap())
                )
                .is_none());
            offset += length;
        }
    }
    assert_eq!(fd_entries, expected);
    assert_eq!(
        client
            .seek_fd(directory_alias, 0, libc::SEEK_CUR)
            .await
            .unwrap(),
        68
    );
    client
        .rewind_directory_fd(directory_alias, &root_cred)
        .await
        .unwrap();
    assert_eq!(
        client
            .seek_fd(directory_alias, 0, libc::SEEK_CUR)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        client
            .getdents_fd(directory_alias, &root_cred, &mut dot_one)
            .await
            .unwrap(),
        24
    );
    assert_eq!(&dot_one[19..21], b".\0");
    let fallback = legofs_client::namespace::NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    let child = client
        .openat_fd(
            directory_alias,
            &fallback,
            b"relative-fd-\xff",
            &root_cred,
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        )
        .await
        .unwrap();
    assert_eq!(client.write_fd(child, b"dirfd").await.unwrap(), 5);
    let child_stat = client.stat_fd(child).await.unwrap();
    assert_eq!(
        client
            .statat_fd(
                directory_alias,
                &fallback,
                b"relative-fd-\xff",
                &root_cred,
                0
            )
            .await
            .unwrap()
            .inode_number,
        child_stat.inode_number
    );
    client
        .symlink_at(&directory, b"fd-link", b"relative-fd-\xff", &root_cred)
        .await
        .unwrap();
    assert_eq!(
        client
            .readlinkat_fd(directory_alias, &fallback, b"fd-link", &root_cred)
            .await
            .unwrap(),
        b"relative-fd-\xff"
    );
    assert!(client
        .statat_fd(
            directory_alias,
            &fallback,
            b"fd-link",
            &root_cred,
            libc::AT_SYMLINK_NOFOLLOW
        )
        .await
        .unwrap()
        .metadata
        .is_symlink());
    assert!(client
        .openat_fd(
            child,
            &fallback,
            b"relative-fd-\xff",
            &root_cred,
            libc::O_RDONLY,
            0
        )
        .await
        .is_err());
    assert!(client
        .openat_fd(
            -99,
            &fallback,
            b"relative-fd-\xff",
            &root_cred,
            libc::O_RDONLY,
            0
        )
        .await
        .is_err());
    assert!(matches!(
        client
            .openat_fd(-99, &fallback, b"", &root_cred, libc::O_RDONLY, 0)
            .await,
        Err(legofs_client::namespace::NamespaceClientError::Filesystem(
            legofs_common::error::Error::NotFound
        ))
    ));
    let absolute = client
        .openat_fd(
            -99,
            &fallback,
            b"/abi-directory/relative-fd-\xff",
            &root_cred,
            libc::O_RDONLY,
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        client.stat_fd(absolute).await.unwrap().inode_number,
        child_stat.inode_number
    );
    client.close_fd(absolute).await.unwrap();
    let cwd = client
        .openat_fd(
            i64::from(libc::AT_FDCWD),
            &context,
            b"relative-fd-\xff",
            &root_cred,
            libc::O_RDONLY,
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        client.stat_fd(cwd).await.unwrap().inode_number,
        child_stat.inode_number
    );
    client.close_fd(cwd).await.unwrap();
    let nested = client
        .mkdirat_fd(
            directory_alias,
            &fallback,
            b"nested-dir/",
            &root_cred,
            0o700,
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .statat_fd(directory_alias, &fallback, b"nested-dir", &root_cred, 0)
            .await
            .unwrap()
            .file,
        nested.file()
    );
    client
        .symlinkat_fd(
            b"nested-dir",
            directory_alias,
            &fallback,
            b"nested-link",
            &root_cred,
        )
        .await
        .unwrap();
    let nested_file = client
        .openat_fd(
            directory_alias,
            &fallback,
            b"nested-link/child-\xff",
            &root_cred,
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        )
        .await
        .unwrap();
    assert_eq!(client.write_fd(nested_file, b"keep").await.unwrap(), 4);
    let removed_dir_fd = client
        .openat_fd(
            directory_alias,
            &fallback,
            b"nested-dir",
            &root_cred,
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .unlinkat_fd(
                directory_alias,
                &fallback,
                b"nested-dir",
                &root_cred,
                libc::AT_REMOVEDIR
            )
            .await,
        Err(legofs_client::namespace::NamespaceClientError::Filesystem(
            legofs_common::error::Error::Errno(libc::ENOTEMPTY)
        ))
    ));
    assert!(matches!(
        client
            .unlinkat_fd(
                directory_alias,
                &fallback,
                b"nested-link",
                &root_cred,
                libc::AT_REMOVEDIR
            )
            .await,
        Err(legofs_client::namespace::NamespaceClientError::Filesystem(
            legofs_common::error::Error::NotDir
        ))
    ));
    client
        .unlinkat_fd(
            directory_alias,
            &fallback,
            b"nested-link/child-\xff",
            &root_cred,
            0,
        )
        .await
        .unwrap();
    let mut kept = [0; 4];
    assert_eq!(client.pread_fd(nested_file, 0, &mut kept).await.unwrap(), 4);
    assert_eq!(&kept, b"keep");
    assert_eq!(client.stat_fd(nested_file).await.unwrap().metadata.nlink, 0);
    client.close_fd(nested_file).await.unwrap();
    client
        .unlinkat_fd(directory_alias, &fallback, b"nested-link", &root_cred, 0)
        .await
        .unwrap();
    assert!(client
        .statat_fd(directory_alias, &fallback, b"nested-dir", &root_cred, 0)
        .await
        .unwrap()
        .metadata
        .is_dir());
    client
        .unlinkat_fd(
            directory_alias,
            &fallback,
            b"nested-dir/",
            &root_cred,
            libc::AT_REMOVEDIR,
        )
        .await
        .unwrap();
    assert_eq!(
        client.stat_fd(removed_dir_fd).await.unwrap().metadata.nlink,
        0
    );
    assert!(client
        .statat_fd(directory_alias, &fallback, b"nested-dir", &root_cred, 0)
        .await
        .is_err());
    assert!(client
        .openat_fd(
            removed_dir_fd,
            &fallback,
            b"resurrect",
            &root_cred,
            libc::O_CREAT | libc::O_RDWR,
            0o600
        )
        .await
        .is_err());
    client.close_fd(removed_dir_fd).await.unwrap();
    assert!(client
        .unlinkat_fd(directory_alias, &fallback, b"nested-dir/", &root_cred, 0)
        .await
        .is_err());
    assert!(client
        .symlinkat_fd(
            b"target",
            directory_alias,
            &fallback,
            b"missing-link/",
            &root_cred
        )
        .await
        .is_err());
    assert!(client
        .statat_fd(
            directory_alias,
            &fallback,
            b"missing-link",
            &root_cred,
            libc::AT_SYMLINK_NOFOLLOW
        )
        .await
        .is_err());
    assert!(client
        .mkdirat_fd(
            directory_alias,
            &fallback,
            b"absent/../invalid",
            &root_cred,
            0o700
        )
        .await
        .is_err());
    let absolute_dir = client
        .mkdirat_fd(
            -99,
            &fallback,
            b"/absolute-dirfd-directory",
            &root_cred,
            0o700,
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .statat_fd(-99, &fallback, b"/absolute-dirfd-directory", &root_cred, 0)
            .await
            .unwrap()
            .file,
        absolute_dir.file()
    );
    client.close_fd(child).await.unwrap();
    client.close_fd(directory_alias).await.unwrap();
}

async fn exercise_file_links(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &legofs_common::namespace::NamespaceManifest,
) {
    use legofs_client::namespace::NamespaceClientError;
    use legofs_common::{error::Error, namespace::NamespaceOpenAccess};
    let home = manifest.authorities()[0];
    let peer = *manifest.authorities().last().unwrap();
    let name = |owner, prefix: &str| -> Vec<u8> {
        (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| manifest.route(root.file(), name).unwrap().authority == owner)
            .unwrap()
    };
    let source = name(home, "link-source");
    let destination = name(peer, "link-destination");
    let NamespaceReply::Entry { file, .. } = client
        .create_at(root, &source, &Cred::root(), 0o640)
        .await
        .unwrap()
    else {
        panic!("create");
    };
    let handle = client
        .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
        .await
        .unwrap();
    assert!(
        matches!(client.link_at(root, &source, root, &destination, &Cred::root()).await.unwrap(), NamespaceReply::Entry { file: linked, .. } if linked == file)
    );
    assert!(
        matches!(client.read_inode(file).await.unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 2)
    );
    assert!(matches!(
        client
            .link_at(root, &source, root, &destination, &Cred::root())
            .await,
        Err(NamespaceClientError::Filesystem(Error::Exists))
    ));
    client
        .unlink_at(root, &source, &Cred::root())
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(root, &destination, &Cred::root()).await.unwrap(), NamespaceReply::Entry { file: linked, .. } if linked == file)
    );
    // Final link can belong to a different authority from its inode/OFD home.
    client
        .unlink_at(root, &destination, &Cred::root())
        .await
        .unwrap();
    assert!(matches!(
        client.lookup_at(root, &destination, &Cred::root()).await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    assert!(
        matches!(client.read_inode(file).await.unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 0)
    );
    client.file_info(handle).await.unwrap();
    client.close_file(handle).await.unwrap();
    let NamespaceReply::Entry {
        file: replacement, ..
    } = client
        .create_at(root, &destination, &Cred::root(), 0o600)
        .await
        .unwrap()
    else {
        panic!("replace");
    };
    assert_ne!(replacement, file);
    client
        .unlink_at(root, &destination, &Cred::root())
        .await
        .unwrap();
}

async fn exercise_linkat(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
) {
    use legofs_client::namespace::{NamespaceClientError, NamespacePathContext};
    use legofs_common::error::Error;
    let cred = Cred::root();
    let left = client
        .mkdir_at(root, b"linkat-left", &cred, 0o755)
        .await
        .unwrap();
    let right = client
        .mkdir_at(root, b"linkat-right", &cred, 0o755)
        .await
        .unwrap();
    let NamespaceReply::Entry { file, .. } = client
        .create_at(&left, b"raw\xff", &cred, 0o640)
        .await
        .unwrap()
    else {
        panic!("file");
    };
    let symlink = client
        .symlink_at(&left, b"alias", b"raw\xff", &cred)
        .await
        .unwrap();
    let source_fd = client
        .open_identity(left.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let target_fd = client
        .open_identity(right.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let context = NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    client
        .linkat_fd(source_fd, b"alias", target_fd, b"plain", &context, &cred, 0)
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&right, b"plain", &cred).await.unwrap(), NamespaceReply::Entry { file, .. } if file == symlink)
    );
    client
        .linkat_fd(
            source_fd,
            b"alias",
            target_fd,
            b"follow",
            &context,
            &cred,
            libc::AT_SYMLINK_FOLLOW,
        )
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&right, b"follow", &cred).await.unwrap(), NamespaceReply::Entry { file: found, .. } if found == file)
    );
    assert!(matches!(
        client
            .link_at(&left, b"raw\xff", &left, b"raw\xff", &cred)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Exists))
    ));
    assert!(matches!(
        client
            .link_at(root, b"linkat-left", &right, b"directory", &cred)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::EPERM)))
    ));
    assert!(matches!(
        client
            .linkat_fd(
                source_fd,
                b"raw\xff/",
                target_fd,
                b"bad-source",
                &context,
                &cred,
                0
            )
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotDir))
    ));
    assert!(matches!(
        client
            .linkat_fd(source_fd, b"raw\xff", target_fd, b"absent/", &context, &cred, 0)
            .await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    client
        .symlink_at(&left, b"loop", b"loop", &cred)
        .await
        .unwrap();
    assert!(matches!(
        client
            .linkat_fd(
                source_fd,
                b"loop",
                target_fd,
                b"bad-loop",
                &context,
                &cred,
                libc::AT_SYMLINK_FOLLOW
            )
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::ELOOP)))
    ));
    assert!(matches!(
        client
            .linkat_fd(-123, b"alias", target_fd, b"bad-fd", &context, &cred, 0)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBADF)))
    ));
    // Absolute paths ignore invalid dirfds, with root/start context unchanged.
    client
        .linkat_fd(
            -123,
            b"/linkat-left/alias",
            -123,
            b"/linkat-right/absolute",
            &context,
            &cred,
            libc::AT_SYMLINK_FOLLOW,
        )
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&right, b"absolute", &cred).await.unwrap(), NamespaceReply::Entry { file: found, .. } if found == file)
    );
    client.close_fd(source_fd).await.unwrap();
    client.close_fd(target_fd).await.unwrap();
    for name in [b"plain".as_slice(), b"follow", b"absolute"] {
        client.unlink_at(&right, name, &cred).await.unwrap();
    }
    for name in [b"alias".as_slice(), b"loop", b"raw\xff"] {
        client.unlink_at(&left, name, &cred).await.unwrap();
    }
    client.rmdir_at(root, b"linkat-left", &cred).await.unwrap();
    client.rmdir_at(root, b"linkat-right", &cred).await.unwrap();
}

async fn exercise_file_rename(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
    manifest: &legofs_common::namespace::NamespaceManifest,
) {
    use legofs_client::namespace::NamespaceClientError;
    use legofs_common::{error::Error, namespace::NamespaceOpenAccess};
    let home = manifest.authorities()[0];
    let peer = *manifest.authorities().last().unwrap();
    let name = |owner, prefix: &str| -> Vec<u8> {
        (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| manifest.route(root.file(), name).unwrap().authority == owner)
            .unwrap()
    };
    let source = name(home, "rename-source");
    let target = name(peer, "rename-target");
    let alias = name(peer, "rename-alias");
    let moved = name(home, "rename-moved");
    let NamespaceReply::Entry { file, .. } = client
        .create_at(root, &source, &Cred::root(), 0o640)
        .await
        .unwrap()
    else {
        panic!("source")
    };
    let NamespaceReply::Entry { file: victim, .. } = client
        .create_at(root, &target, &Cred::root(), 0o640)
        .await
        .unwrap()
    else {
        panic!("victim")
    };
    let source_fd = client
        .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
        .await
        .unwrap();
    let victim_fd = client
        .open_file(victim, &Cred::root(), NamespaceOpenAccess::ReadWrite)
        .await
        .unwrap();
    assert_eq!(
        client
            .write_at(source_fd, 0, b"source bytes")
            .await
            .unwrap(),
        12
    );
    assert_eq!(
        client
            .write_at(victim_fd, 0, b"victim bytes")
            .await
            .unwrap(),
        12
    );
    client
        .rename_at(root, &source, root, &source, &Cred::root())
        .await
        .unwrap();
    client
        .link_at(root, &source, root, &alias, &Cred::root())
        .await
        .unwrap();
    // Two aliases of one inode are a no-op, including both names remaining.
    client
        .rename_at(root, &source, root, &alias, &Cred::root())
        .await
        .unwrap();
    for name in [&source, &alias] {
        assert!(
            matches!(client.lookup_at(root, name, &Cred::root()).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
        );
    }
    assert!(
        matches!(client.rename_at(root, &source, root, &target, &Cred::root()).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
    );
    assert!(matches!(
        client.lookup_at(root, &source, &Cred::root()).await,
        Err(NamespaceClientError::Filesystem(Error::NotFound))
    ));
    assert!(
        matches!(client.read_inode(victim).await.unwrap(), NamespaceReply::Inode(i) if i.metadata.nlink == 0)
    );
    let target_fd = client
        .open_file(file, &Cred::root(), NamespaceOpenAccess::Read)
        .await
        .unwrap();
    for (fd, expected) in [
        (source_fd, b"source bytes"),
        (target_fd, b"source bytes"),
        (victim_fd, b"victim bytes"),
    ] {
        let mut actual = [0; 12];
        assert_eq!(client.read_at(fd, 0, &mut actual).await.unwrap(), 12);
        assert_eq!(&actual, expected);
    }
    client.close_file(target_fd).await.unwrap();
    // The remaining remote alias moves back without changing the inode home.
    client.unlink_at(root, &alias, &Cred::root()).await.unwrap();
    client
        .rename_at(root, &target, root, &moved, &Cred::root())
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(root, &moved, &Cred::root()).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
    );
    assert!(
        matches!(client.read_inode(file).await.unwrap(), NamespaceReply::Inode(i) if i.metadata.nlink == 1)
    );
    client.unlink_at(root, &moved, &Cred::root()).await.unwrap();
    client.close_file(source_fd).await.unwrap();
    client.close_file(victim_fd).await.unwrap();
}

async fn exercise_renameat(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
) {
    use legofs_client::namespace::{NamespaceClientError, NamespacePathContext};
    use legofs_common::error::Error;
    let cred = Cred::root();
    let left = client
        .mkdir_at(root, b"renameat-left", &cred, 0o755)
        .await
        .unwrap();
    let right = client
        .mkdir_at(root, b"renameat-right", &cred, 0o755)
        .await
        .unwrap();
    let left_fd = client
        .open_identity(left.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let right_fd = client
        .open_identity(right.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let context = NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    let NamespaceReply::Entry { file, .. } = client
        .create_at(&left, b"raw\xff", &cred, 0o640)
        .await
        .unwrap()
    else {
        panic!("file")
    };
    let link = client
        .symlink_at(&left, b"link", b"raw\xff", &cred)
        .await
        .unwrap();
    client
        .symlink_at(&left, b"dirlink", b"../renameat-right", &cred)
        .await
        .unwrap();
    for (source, target, expected) in [
        (b"raw\xff/".as_slice(), b"new".as_slice(), Error::NotDir),
        (b"link/", b"new", Error::NotDir),
        (b"dirlink/", b"new", Error::NotDir),
        (b"absent/", b"new", Error::NotFound),
        (b"raw\xff", b"absent/", Error::NotDir),
        (b"absent", b"absent/", Error::NotFound),
        (b"absent", b".", Error::Errno(libc::EBUSY)),
        (b".", b"new", Error::Errno(libc::EBUSY)),
        (b"..", b"new", Error::Errno(libc::EBUSY)),
    ] {
        assert!(
            matches!(client.renameat_fd(left_fd, source, right_fd, target, &context, &cred).await,
            Err(NamespaceClientError::Filesystem(error)) if error == expected),
            "{source:?} -> {target:?}"
        );
    }
    client
        .renameat_fd(left_fd, b"link", right_fd, b"moved-link", &context, &cred)
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&right, b"moved-link", &cred).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == link)
    );
    // The moved relative symlink is dangling here; its original text is retained.
    assert_eq!(
        client
            .readlinkat_fd(right_fd, &context, b"moved-link", &cred)
            .await
            .unwrap(),
        b"raw\xff"
    );
    client
        .renameat_fd(
            left_fd,
            b"raw\xff",
            right_fd,
            b"moved-link",
            &context,
            &cred,
        )
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&right, b"moved-link", &cred).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
    );
    assert!(matches!(
        client
            .renameat_fd(-999, b"relative", right_fd, b"new", &context, &cred)
            .await,
        Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBADF)))
    ));
    client
        .renameat_fd(
            -999,
            b"/renameat-right/moved-link",
            -999,
            b"/renameat-left/final",
            &context,
            &cred,
        )
        .await
        .unwrap();
    assert!(
        matches!(client.lookup_at(&left, b"final", &cred).await.unwrap(), NamespaceReply::Entry {file: actual,..} if actual == file)
    );
    client.unlink_at(&left, b"final", &cred).await.unwrap();
    client.unlink_at(&left, b"dirlink", &cred).await.unwrap();
    client.close_fd(left_fd).await.unwrap();
    client.close_fd(right_fd).await.unwrap();
    client
        .rmdir_at(root, b"renameat-left", &cred)
        .await
        .unwrap();
    client
        .rmdir_at(root, b"renameat-right", &cred)
        .await
        .unwrap();
}

async fn exercise_directory_rename(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
) {
    use legofs_client::namespace::NamespacePathContext;
    let cred = Cred::root();
    let context = NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    let left = client
        .mkdir_at(root, b"move-left", &cred, 0o755)
        .await
        .unwrap();
    let right = client
        .mkdir_at(root, b"move-right", &cred, 0o755)
        .await
        .unwrap();
    let moved = client
        .mkdir_at(&left, b"moving\xff", &cred, 0o755)
        .await
        .unwrap();
    let victim = client
        .mkdir_at(&right, b"victim", &cred, 0o755)
        .await
        .unwrap();
    let left_fd = client
        .open_identity(left.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let right_fd = client
        .open_identity(right.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let moved_fd = client
        .open_identity(moved.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let victim_fd = client
        .open_identity(victim.file(), &cred, libc::O_RDONLY | libc::O_DIRECTORY)
        .await
        .unwrap();
    let child = client
        .openat_fd(
            moved_fd,
            &context,
            b"child",
            &cred,
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        )
        .await
        .unwrap();
    assert_eq!(client.write_fd(child, b"move payload").await.unwrap(), 12);
    let child_stat = client.stat_fd(child).await.unwrap();
    let moved_stat = client.stat_fd(moved_fd).await.unwrap();
    client
        .renameat_fd(
            left_fd,
            b"moving\xff/",
            right_fd,
            b"victim/",
            &context,
            &cred,
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .statat_fd(right_fd, &context, b"victim/child", &cred, 0)
            .await
            .unwrap()
            .inode_number,
        child_stat.inode_number
    );
    assert_eq!(
        client.stat_fd(moved_fd).await.unwrap().inode_number,
        moved_stat.inode_number
    );
    assert!(
        matches!(client.read_inode(victim.file()).await.unwrap(), NamespaceReply::Inode(inode) if inode.metadata.nlink == 0)
    );
    assert_eq!(client.stat_fd(victim_fd).await.unwrap().metadata.nlink, 0);
    assert_eq!(
        client
            .statat_fd(moved_fd, &context, b"..", &cred, 0)
            .await
            .unwrap()
            .inode_number,
        client.stat_fd(right_fd).await.unwrap().inode_number
    );
    let mut payload = [0; 12];
    assert_eq!(client.pread_fd(child, 0, &mut payload).await.unwrap(), 12);
    assert_eq!(&payload, b"move payload");
    // The existing dirfd and unchanged directory epoch still reach the child.
    assert_eq!(
        client
            .statat_fd(moved_fd, &context, b"child", &cred, 0)
            .await
            .unwrap()
            .inode_number,
        child_stat.inode_number
    );
    client
        .renameat_fd(right_fd, b"victim", left_fd, b"returned", &context, &cred)
        .await
        .unwrap();
    assert_eq!(
        client
            .statat_fd(left_fd, &context, b"returned/child", &cred, 0)
            .await
            .unwrap()
            .inode_number,
        child_stat.inode_number
    );
    assert_eq!(
        client
            .statat_fd(moved_fd, &context, b"..", &cred, 0)
            .await
            .unwrap()
            .inode_number,
        client.stat_fd(left_fd).await.unwrap().inode_number
    );
    client.unlink_at(&moved, b"child", &cred).await.unwrap();
    client.close_fd(child).await.unwrap();
    client.rmdir_at(&left, b"returned", &cred).await.unwrap();
    for fd in [moved_fd, victim_fd, left_fd, right_fd] {
        client.close_fd(fd).await.unwrap();
    }
    client.rmdir_at(root, b"move-left", &cred).await.unwrap();
    client.rmdir_at(root, b"move-right", &cred).await.unwrap();
}

async fn exercise_descriptor_syscalls(
    client: &NamespaceClient,
    root: &legofs_common::namespace::DirectoryHandle,
) {
    use legofs_client::namespace::NamespacePathContext;
    use legofs_common::error::Error;
    let cred = Cred::root();
    let context = NamespacePathContext {
        root: root.clone(),
        start: root.clone(),
    };
    let filename = std::ffi::CString::new(b"/abi-file\xff".to_vec()).unwrap();
    let renamed = std::ffi::CString::new(b"/abi-renamed\xfe".to_vec()).unwrap();
    let at = libc::AT_FDCWD as i64;
    let fd = unsafe {
        client
            .dispatch_at_syscall(
                libc::SYS_openat,
                [
                    at,
                    filename.as_ptr() as i64,
                    (libc::O_CREAT | libc::O_RDWR) as i64,
                    0o600,
                    0,
                    0,
                ],
                &context,
                &cred,
            )
            .await
            .unwrap()
    };
    let bytes = b"namespace ABI";
    unsafe {
        assert_eq!(
            client
                .dispatch_fd_syscall(
                    libc::SYS_write,
                    [fd, bytes.as_ptr() as i64, bytes.len() as i64, 0, 0, 0],
                    &cred
                )
                .await
                .unwrap(),
            bytes.len() as i64
        );
        assert_eq!(
            client
                .dispatch_fd_syscall(
                    libc::SYS_lseek,
                    [fd, 0, libc::SEEK_SET as i64, 0, 0, 0],
                    &cred
                )
                .await
                .unwrap(),
            0
        );
        let mut output = [0u8; 13];
        assert_eq!(
            client
                .dispatch_fd_syscall(
                    libc::SYS_read,
                    [fd, output.as_mut_ptr() as i64, 13, 0, 0, 0],
                    &cred
                )
                .await
                .unwrap(),
            13
        );
        assert_eq!(&output, bytes);
        let mut stat: libc::stat = std::mem::zeroed();
        assert_eq!(
            client
                .dispatch_fd_syscall(
                    libc::SYS_fstat,
                    [fd, &mut stat as *mut _ as i64, 0, 0, 0, 0],
                    &cred
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(stat.st_size, 13);
        assert!(matches!(
            client
                .dispatch_fd_syscall(libc::SYS_read, [fd, 0, 1, 0, 0, 0], &cred)
                .await,
            Err(Error::Errno(libc::EFAULT))
        ));
        assert!(matches!(
            client
                .dispatch_fd_syscall(libc::SYS_ioctl, [fd, 0, 0, 0, 0, 0], &cred)
                .await,
            Err(Error::NotSupported)
        ));
        client
            .dispatch_fd_syscall(libc::SYS_close, [fd, 0, 0, 0, 0, 0], &cred)
            .await
            .unwrap();
    }
    unsafe {
        client
            .dispatch_at_syscall(
                libc::SYS_renameat,
                [
                    at,
                    filename.as_ptr() as i64,
                    at,
                    renamed.as_ptr() as i64,
                    0,
                    0,
                ],
                &context,
                &cred,
            )
            .await
            .unwrap();
        let mut stat: libc::stat = std::mem::zeroed();
        client
            .dispatch_at_syscall(
                libc::SYS_newfstatat,
                [
                    at,
                    renamed.as_ptr() as i64,
                    &mut stat as *mut _ as i64,
                    0,
                    0,
                    0,
                ],
                &context,
                &cred,
            )
            .await
            .unwrap();
        assert_eq!(stat.st_size, 13);
        client
            .dispatch_at_syscall(
                libc::SYS_unlinkat,
                [at, renamed.as_ptr() as i64, 0, 0, 0, 0],
                &context,
                &cred,
            )
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicitly built native preload library"]
async fn real_preload_process_uses_one_two_four_namespace_servers() {
    let library = std::fs::canonicalize(
        legofs_common::env_compat::var_os("LEGOFS_TEST_INTERCEPT_LIBRARY").expect("preload library"),
    )
    .unwrap();
    for count in [1, 2, 4] {
        let image = Image::formatted(count);
        let program = image.directory.join("preload-client");
        let compiled = std::process::Command::new("cc")
            .arg("-O0")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/namespace_preload.c"
            ))
            .arg("-o")
            .arg(&program)
            .output()
            .unwrap();
        assert!(
            compiled.status.success(),
            "{}",
            String::from_utf8_lossy(&compiled.stderr)
        );
        let mut servers = Vec::new();
        for config in &image.configs {
            let path = image
                .directory
                .join(format!("server-{}.json", config.authority));
            std::fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
            let log = image
                .directory
                .join(format!("server-{}.log", config.authority));
            let child = std::process::Command::new(env!("CARGO_BIN_EXE_legofs-server"))
                .env("LEGOFS_SERVING_TRANSPORT", "namespace-cxl-genesis")
                .env("LEGOFS_NAMESPACE_CONFIG", &path)
                .env("LEGOFS_SERVER_ADDR", "127.0.0.1:0")
                .env("LEGOFS_SERVER_RUNTIME_WORKERS", "1")
                .env("LEGOFS_OBSERVATION_MODE", "off")
                .stdout(std::process::Stdio::null())
                .stderr(std::fs::File::create(&log).unwrap())
                .spawn()
                .unwrap();
            servers.push(OwnedServer { child, log });
        }
        let mut endpoints = Vec::new();
        for (id, server) in servers.iter_mut().enumerate() {
            endpoints.push(legofs_client::namespace::NamespaceClientEndpoint {
                authority: id as u32,
                address: server.address().await.parse().unwrap(),
            });
        }
        let config = legofs_client::namespace::NamespaceClientConfig {
            version: 1,
            manifest: image.configs[0].manifest.clone(),
            device: image.configs[0].device.clone(),
            region_size: PARTITION * u64::from(count),
            max_clients: 24,
            alignment: 4096,
            lane_id: 0,
            exec_incarnation: 31,
            endpoints,
        };
        let config_path = image.directory.join("client.json");
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let mount = format!("/legofs-preload-{}-{count}", std::process::id());
        assert!(!std::path::Path::new(&mount).exists());
        let child = tokio::process::Command::new(&program)
            .arg(&mount)
            .env("LD_PRELOAD", &library)
            .env("LEGOFS_NAMESPACE_CLIENT_CONFIG", &config_path)
            .env("LEGOFS_NAMESPACE_ROOT", &mount)
            .env("LEGOFS_NAMESPACE_EVIDENCE_DIR", &image.directory)
            .env("LEGOFS_INTERCEPT_EXECUTABLE", &program)
            .env("LEGOFS_OBSERVATION_MODE", "off")
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let client_pid = child.id().unwrap();
        let output =
            tokio::time::timeout(std::time::Duration::from_secs(30), child.wait_with_output())
                .await
                .unwrap()
                .unwrap();
        assert!(
            output.status.success(),
            "count={count} stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("namespace-preload=accepted"));
        let evidence: serde_json::Value = serde_json::from_slice(
            &std::fs::read(
                image
                    .directory
                    .join(format!("namespace-serving-{client_pid}.json")),
            )
            .unwrap(),
        )
        .unwrap();
        let authorities = evidence["authorities"].as_array().unwrap();
        assert_eq!(authorities.len(), count as usize);
        for endpoint in authorities {
            assert_eq!(endpoint["bootstrap_tcp_connections"], 1);
            assert!(endpoint["sqe_submitted"].as_u64().unwrap() > 0);
            assert_eq!(endpoint["sqe_submitted"], endpoint["cqe_consumed"]);
        }
        assert!(
            !std::path::Path::new(&mount).exists(),
            "host filesystem fallback created mount"
        );
        eprintln!("namespace-preload authorities={count} accepted");
        drop(servers);
    }
}

impl Image {
    fn formatted(count: u32) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "legofs-format-process-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let root = directory.join("image");
        let input = directory.join("format.json");
        let config = serde_json::json!({"version": 1, "cluster_id": ([6u8; 16].to_vec()),
            "format_generation": 3, "provisioner_generation": 1,
            "root": root, "device": root.join("region"), "region_size": PARTITION * u64::from(count),
            "authority_count": count, "max_clients": 24, "alignment": 4096,
            "cluster_generation": 7, "log_stream_generation": 1, "dispatch_workers": 1,
            "max_general_extents": 32, "small_segments": 2});
        std::fs::write(&input, serde_json::to_vec(&config).unwrap()).unwrap();
        let format = || {
            std::process::Command::new(env!("CARGO_BIN_EXE_legofs-namespace-format"))
                .arg(&input)
                .output()
                .unwrap()
        };
        let output = format();
        assert!(
            output.status.success(),
            "formatter stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let manifest_path = root.join("manifest");
        let before = std::fs::read(&manifest_path).unwrap();
        assert!(
            !format().status.success(),
            "formatter reused existing image"
        );
        assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
        let manifest = NamespaceManifest::open(&manifest_path).unwrap();
        let configs = (0..count)
            .map(|id| {
                serde_json::from_slice(
                    &std::fs::read(root.join(format!("server-{id}.json"))).unwrap(),
                )
                .unwrap()
            })
            .collect();
        Self {
            directory,
            manifest,
            configs,
        }
    }
}
