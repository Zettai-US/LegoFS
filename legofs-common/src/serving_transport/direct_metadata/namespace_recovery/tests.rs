use super::*;
use crate::fabric_mapping::FabricMapAccess;
use crate::namespace::{DentryUpdate, InodeUpdate, NamespaceBatch, NamespaceInode};
use crate::serving_transport::{
    bootstrap::ServingLaneRole,
    clean_restart::{CleanDurablePrefixCut, CleanRestartAuthorization, CleanStopCertificate},
    gate::ServingGateSnapshot,
    lane::ServingRegionOwner,
    layout::DEFAULT_LANE_DEPTH,
    recovery::{RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain},
};
use std::fs::OpenOptions;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn manifest() -> NamespaceManifest {
    NamespaceManifest::new([4; 16], 3, &[0]).unwrap()
}
fn layout() -> ServingRegionLayout {
    ServingRegionLayout::new(0, 256 * 1024 * 1024, 24, DEFAULT_LANE_DEPTH, 4096).unwrap()
}
fn mapping(path: &Path) -> Arc<FabricRegionMapping> {
    Arc::new(
        FabricRegionMapping::open(
            path.join("region"),
            0,
            layout().region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    )
}

struct Fixture {
    path: PathBuf,
    certificate: CleanStopCertificate,
    authorization: CleanRestartAuthorization,
    recovering: ServingGateSnapshot,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "legofs-namespace-resume-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path.join("region"))
            .unwrap()
            .set_len(layout().region_length)
            .unwrap();
        let map = mapping(&path);
        let gate =
            CxlServingGate::initialize_genesis(map.clone(), layout(), 0, 3, 5, 1, 1).unwrap();
        let owner =
            ServingRegionOwner::initialize(map.clone(), layout(), 3, layout().layout_digest())
                .unwrap();
        owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 1, 1)
            .unwrap();
        let mut journal =
            NamespaceJournal::create_new(&path.join("namespace.wal"), manifest(), 0).unwrap();
        let root = manifest().root();
        let file = FileId {
            local_ino: 2,
            ..root
        };
        let mut directory = Metadata::new_dir(0o777, 0, 0, 1);
        directory.ino = 1;
        directory.home_authority = Some(0);
        directory.home_generation = 3;
        let mut metadata = Metadata::new_file(0o640, 0, 0, 1);
        metadata.ino = 2;
        metadata.home_authority = Some(0);
        metadata.home_generation = 3;
        journal
            .append(&NamespaceBatch {
                control: None,
                truncate: None,
                inodes: vec![
                    InodeUpdate {
                        file: root,
                        expected_version: None,
                        after: Some(NamespaceInode {
                            symlink_target: None,
                            metadata: directory,
                            parent: Some(root),
                            control_epoch: 1,
                        }),
                    },
                    InodeUpdate {
                        file,
                        expected_version: None,
                        after: Some(NamespaceInode {
                            symlink_target: None,
                            metadata,
                            parent: None,
                            control_epoch: 1,
                        }),
                    },
                ],
                dentries: vec![DentryUpdate {
                    parent: root,
                    name: b"retained".to_vec(),
                    expected_version: None,
                    after: Some(file),
                    after_is_directory: false,
                    modified_at: 1,
                }],
            })
            .unwrap();
        let mut publisher =
            CxlDirectMetadataStore::initialize_namespace(map.clone(), layout(), 0, 1, manifest())
                .unwrap();
        publisher
            .rebuild_namespace(journal.state().unwrap())
            .unwrap();
        let serving = gate
            .transition(gate.current().unwrap(), ServingGateState::Serving, 5)
            .unwrap();
        // This lane has never submitted an operation or retained an object.
        assert!(owner
            .retire_lane(0, ServingLaneRole::CLIENT_FS, 1, 1)
            .unwrap());
        let closed = gate
            .transition(serving, ServingGateState::AdmissionClosed, 5)
            .unwrap();
        let certificate = CleanStopCertificate::seal(
            closed,
            RecoveryCheckpoint {
                identity: RecoveryControlIdentity {
                    authority: 0,
                    serving_incarnation: 5,
                },
                data_domain: RecoveryDataDomain::Lifecycle,
                metadata_lsn: 1,
                data_lsn: 0,
                lifecycle_lsn: 1,
            },
            CleanDurablePrefixCut {
                log_stream_generation: 1,
                durable_seq: 0,
                anchor_generation: 1,
                digest: [7; 32],
            },
            1,
            0,
            1,
            1,
            1,
        )
        .unwrap();
        let authorization = CleanRestartAuthorization::seal(
            &certificate,
            6,
            closed.publication_generation + 2,
            2,
            2,
            1,
            11,
        )
        .unwrap();
        let records = CxlCleanRestartStore::open(map.clone(), layout(), 0, 3).unwrap();
        records.persist_certificate(certificate).unwrap();
        records.persist_authorization(authorization).unwrap();
        let stopped = gate
            .transition(closed, ServingGateState::CleanStopped, 5)
            .unwrap();
        let recovering = gate.transition_recovering(stopped, 6, 2, 2).unwrap();
        Self {
            path,
            certificate,
            authorization,
            recovering,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.path).unwrap();
    }
}

#[test]
#[ignore = "child process entry point, exercised by recovery_crashes_resume_from_durable_intent"]
fn recovery_worker() {
    let path = PathBuf::from(crate::env_compat::var_os("LEGOFS_RECOVERY_FIXTURE").unwrap());
    let stage = crate::env_compat::var("LEGOFS_RECOVERY_STAGE").unwrap();
    let mut journal = NamespaceJournal::open(&path.join("namespace.wal"), manifest(), 0).unwrap();
    CxlDirectMetadataStore::open_namespace_successor_inner(
        mapping(&path),
        layout(),
        0,
        manifest(),
        &mut journal,
        |_| Ok(()),
        |point| {
            if format!("{point:?}") == stage {
                std::fs::write(path.join("ready"), stage.as_bytes()).unwrap();
                loop {
                    std::thread::park();
                }
            }
            Ok(())
        },
    )
    .unwrap();
    panic!("requested crash point was not reached");
}

#[test]
fn recovery_crashes_resume_from_durable_intent() {
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut previous_generation = 0;
    for stage in [
        "IntentPersisted",
        "RootClaimed",
        "RecordsCleared",
        "RootPublished",
    ] {
        let ready = fixture.path.join("ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "serving_transport::direct_metadata::namespace_recovery::tests::recovery_worker",
                "--ignored",
            ])
            .env("LEGOFS_RECOVERY_FIXTURE", &fixture.path)
            .env("LEGOFS_RECOVERY_STAGE", stage)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while !ready.exists() && Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let reached = ready.exists();
        let exclusive =
            NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).is_err();
        let _ = child.kill();
        let exit = child.wait().unwrap();
        assert!(reached, "child did not reach {}", stage);
        assert!(exclusive, "live recovery must retain the WAL lock");
        assert_eq!(exit.signal(), Some(libc::SIGKILL));
        std::fs::remove_file(ready).unwrap();
        let journal =
            NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
        assert_eq!(journal.state().unwrap().sequence(), 1);
        drop(journal);
        let saved = intent::read(&map, layout()).unwrap().unwrap();
        assert!(saved.generation > previous_generation);
        previous_generation = saved.generation;
        if stage == "RootClaimed" {
            // A process can stop during the next descriptor copy. Recovery
            // must use the durable intent even when no runtime root decodes.
            map.write(
                layout().metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
                &[0xff; 32],
            )
            .unwrap();
        }
        if stage == "RecordsCleared" {
            // A torn latest intent must leave the previous slot usable.
            let offset = layout().metadata_anchor_offset + 512 + (saved.generation % 2) * 640;
            map.write(offset, &[0xff; 8]).unwrap();
            previous_generation = intent::read(&map, layout()).unwrap().unwrap().generation;
        }
    }
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let mut publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    publisher
        .rebuild_namespace(journal.state().unwrap())
        .unwrap();
    let owner = ServingRegionOwner::open_clean_successor(
        map.clone(),
        layout(),
        3,
        layout().layout_digest(),
        fixture.certificate,
        fixture.authorization,
        fixture.recovering,
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 2, 2)
        .unwrap();
    let gate = CxlServingGate::open(map.clone(), layout(), 0, 3).unwrap();
    gate.transition(fixture.recovering, ServingGateState::Serving, 6)
        .unwrap();
    let lane = ClientLane::open(
        map.clone(),
        layout(),
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout().layout_digest(),
        2,
        2,
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(map.clone(), layout(), 0, 3).unwrap();
    assert_eq!(
        reader
            .lookup_component(&lane, &manifest(), manifest().root(), b"retained")
            .unwrap(),
        namespace::DirectNamespaceRead::Hit(FileId {
            local_ino: 2,
            ..manifest().root()
        })
    );
    assert!(CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal
    )
    .is_err());
    drop((reader, lane, gate, owner, publisher, journal, map));
}

#[test]
fn intent_identity_and_wal_floor_reject_without_root_mutation() {
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    drop(publisher);
    // Accepted control replay may advance the WAL while admission is closed.
    let root = manifest().root();
    let inode = journal
        .state()
        .unwrap()
        .inode(root)
        .unwrap()
        .unwrap()
        .clone();
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![],
            inodes: vec![InodeUpdate {
                file: root,
                expected_version: Some(inode.version),
                after: Some(inode.value),
            }],
        })
        .unwrap();
    let publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    drop(publisher);
    assert_eq!(
        intent::read(&map, layout()).unwrap().unwrap().wal_sequence,
        journal.state().unwrap().sequence()
    );
    let root_bytes = map.read(layout().metadata_anchor_offset, 256).unwrap();
    let mut future = intent::read(&map, layout()).unwrap().unwrap();
    future.generation += 1;
    future.wal_sequence += 1;
    intent::persist(&map, layout(), future).unwrap();
    assert!(CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal
    )
    .is_err());
    assert_eq!(
        map.read(layout().metadata_anchor_offset, 256).unwrap(),
        root_bytes
    );
    future.generation += 1;
    future.wal_sequence -= 1;
    future.old.namespace_fingerprint = Some([0x44; 32]);
    future.next.namespace_fingerprint = Some([0x44; 32]);
    intent::persist(&map, layout(), future).unwrap();
    assert!(CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal
    )
    .is_err());
    assert_eq!(
        map.read(layout().metadata_anchor_offset, 256).unwrap(),
        root_bytes
    );
    drop((journal, map));
}

#[test]
fn corrupt_first_intent_is_repairable_only_before_root_claim() {
    for claimed in [false, true] {
        let fixture = Fixture::new();
        let map = mapping(&fixture.path);
        let mut journal =
            NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
        let stop = if claimed {
            RecoveryStage::RootClaimed
        } else {
            RecoveryStage::IntentPersisted
        };
        assert!(CxlDirectMetadataStore::open_namespace_successor_inner(
            map.clone(),
            layout(),
            0,
            manifest(),
            &mut journal,
            |_| Ok(()),
            |stage| {
                if stage == stop {
                    return Err(invalid("injected recovery interruption"));
                }
                Ok(())
            }
        )
        .is_err());
        let saved = intent::read(&map, layout()).unwrap().unwrap();
        let offset = layout().metadata_anchor_offset + 512 + (saved.generation % 2) * 640;
        map.write(offset, &[0xff; 8]).unwrap();
        let before = map.read(layout().metadata_anchor_offset, 256).unwrap();
        let result = CxlDirectMetadataStore::open_namespace_successor(
            map.clone(),
            layout(),
            0,
            manifest(),
            &mut journal,
        );
        assert_eq!(result.is_err(), claimed);
        if claimed {
            assert_eq!(
                map.read(layout().metadata_anchor_offset, 256).unwrap(),
                before
            );
        }
        drop((result, journal, map));
    }
}

#[test]
fn different_valid_wal_at_same_cut_is_rejected_before_mutation() {
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    drop(publisher);
    let accepted = journal.prefix_digest(1).unwrap();
    let root = manifest().root();
    let file = FileId {
        local_ino: 2,
        ..root
    };
    let inodes = [root, file]
        .iter()
        .copied()
        .map(|file| InodeUpdate {
            file,
            expected_version: None,
            after: Some(
                journal
                    .state()
                    .unwrap()
                    .inode(file)
                    .unwrap()
                    .unwrap()
                    .value
                    .clone(),
            ),
        })
        .collect();
    let mut divergent =
        NamespaceJournal::create_new(&fixture.path.join("divergent.wal"), manifest(), 0).unwrap();
    divergent
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            inodes,
            dentries: vec![DentryUpdate {
                parent: root,
                name: b"different".to_vec(),
                expected_version: None,
                after: Some(file),
                after_is_directory: false,
                modified_at: 1,
            }],
        })
        .unwrap();
    assert_eq!(divergent.state().unwrap().sequence(), 1);
    assert_ne!(divergent.prefix_digest(1).unwrap(), accepted);
    drop(divergent);
    let mut divergent =
        NamespaceJournal::open(&fixture.path.join("divergent.wal"), manifest(), 0).unwrap();
    let before = map
        .read(
            layout().metadata_anchor_offset,
            layout().metadata_anchor_length as usize,
        )
        .unwrap();
    let error = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut divergent,
    )
    .err()
    .unwrap();
    assert!(error.to_string().contains("recorded rebuild prefix"));
    assert_eq!(
        map.read(layout().metadata_anchor_offset, before.len())
            .unwrap(),
        before
    );
    // A rejected replacement does not prevent the original owner from resuming.
    let publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    drop(publisher);
    assert_eq!(journal.prefix_digest(1).unwrap(), accepted);
}

#[test]
fn unbound_old_intent_is_not_treated_as_repairable_first_tear() {
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    map.write(layout().metadata_anchor_offset + 512, b"LGNRST01")
        .unwrap();
    let before = map
        .read(
            layout().metadata_anchor_offset,
            layout().metadata_anchor_length as usize,
        )
        .unwrap();
    let error = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    assert_eq!(
        map.read(layout().metadata_anchor_offset, before.len())
            .unwrap(),
        before
    );
}

#[test]
fn data_replay_follows_durable_acceptance_and_precedes_root_mutation() {
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let before = map.read(layout().metadata_anchor_offset, 256).unwrap();
    let error = CxlDirectMetadataStore::open_namespace_successor_with_replay(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
        |journal| {
            let saved = intent::read(&map, layout())?.unwrap();
            assert_eq!(saved.gate, fixture.recovering);
            assert_eq!(saved.wal_digest, journal.prefix_digest(saved.wal_sequence)?);
            assert_eq!(map.read(layout().metadata_anchor_offset, 256)?, before);
            Err(invalid("injected data replay failure"))
        },
    )
    .err()
    .unwrap();
    assert!(error.to_string().contains("injected data replay failure"));
    assert_eq!(
        map.read(layout().metadata_anchor_offset, 256).unwrap(),
        before
    );
    let gate = CxlServingGate::open(map.clone(), layout(), 0, 3).unwrap();
    assert_eq!(gate.current().unwrap(), fixture.recovering);
    let mut called = false;
    let publisher = CxlDirectMetadataStore::open_namespace_successor_with_replay(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
        |_| {
            called = true;
            assert_eq!(map.read(layout().metadata_anchor_offset, 256)?, before);
            Ok(())
        },
    )
    .unwrap();
    assert!(called);
    assert_ne!(
        map.read(layout().metadata_anchor_offset, 256).unwrap(),
        before
    );
    drop(publisher);
    gate.transition(fixture.recovering, ServingGateState::Serving, 6)
        .unwrap();
    assert!(
        CxlDirectMetadataStore::open_namespace_successor_with_replay(
            map.clone(),
            layout(),
            0,
            manifest(),
            &mut journal,
            |_| panic!("data replay must not run without exact Recovering admission"),
        )
        .is_err()
    );
}

#[test]
fn recovered_truncate_attributes_reach_shared_inode_before_serving() {
    use crate::{
        backend::MmapFileBackend,
        lifecycle::LifecycleFileAttributes,
        namespace::{NamespaceLifecycleStorage, NamespaceTruncate},
    };
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let data_path = fixture.path.join("lifecycle");
    NamespaceLifecycleStorage::format_new(&data_path, &manifest(), 0, [9; 32]).unwrap();
    let open_data = || {
        NamespaceLifecycleStorage::open(&data_path, manifest(), 0, [9; 32], 32, || {
            Ok(Arc::new(MmapFileBackend::new(fixture.path.join("blocks"))?))
        })
        .unwrap()
    };
    let data = open_data();
    data.replay_truncates_before_serving(&journal).unwrap();
    let file = FileId {
        local_ino: 2,
        ..manifest().root()
    };
    data.materialize(&journal, file).unwrap();
    for (previous, size) in [(None, 17), (Some(2), 512)] {
        journal
            .append(&NamespaceBatch {
                control: None,
                truncate: Some(NamespaceTruncate {
                    file,
                    expected_inode_version: 1,
                    previous,
                    attributes: LifecycleFileAttributes {
                        size,
                        mtime: 101,
                        ctime: 102,
                    },
                }),
                ..Default::default()
            })
            .unwrap();
    }
    // A later namespace-owned inode change must retain its newer ctime when
    // data-owned EOF/mtime are projected after recovery.
    let mut changed = journal
        .state()
        .unwrap()
        .inode(file)
        .unwrap()
        .unwrap()
        .value
        .clone();
    changed.metadata.ctime = 200;
    journal
        .append(&NamespaceBatch {
            inodes: vec![InodeUpdate {
                file,
                expected_version: Some(1),
                after: Some(changed),
            }],
            ..Default::default()
        })
        .unwrap();
    drop((data, journal));
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let data = open_data();
    data.validate_replay_journal(&journal).unwrap();
    let mut publisher = CxlDirectMetadataStore::open_namespace_successor_with_replay(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
        |journal| {
            assert_eq!(data.replay_truncates_before_serving(journal).unwrap(), 3);
            Ok(())
        },
    )
    .unwrap();
    publisher
        .rebuild_namespace_with_data(journal.state().unwrap(), |id| {
            // Directory attributes must never be looked up in lifecycle storage.
            assert_eq!(id, file);
            Ok(data.file_info(id).unwrap().attributes)
        })
        .unwrap();
    let owner = ServingRegionOwner::open_clean_successor(
        map.clone(),
        layout(),
        3,
        layout().layout_digest(),
        fixture.certificate,
        fixture.authorization,
        fixture.recovering,
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 2, 2)
        .unwrap();
    let gate = CxlServingGate::open(map.clone(), layout(), 0, 3).unwrap();
    gate.transition(fixture.recovering, ServingGateState::Serving, 6)
        .unwrap();
    let lane = ClientLane::open(
        map.clone(),
        layout(),
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout().layout_digest(),
        2,
        2,
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(map, layout(), 0, 3).unwrap();
    let inode = match reader
        .read_namespace_inode(&lane, &manifest(), file)
        .unwrap()
    {
        namespace::DirectNamespaceRead::Hit(inode) => inode,
        result => panic!("missing recovered inode: {:?}", result),
    };
    assert_eq!(inode.metadata.size, 512);
    assert_eq!(inode.metadata.mtime, 101);
    assert_eq!(inode.metadata.ctime, 200);
    assert_eq!(inode.metadata.mode, libc::S_IFREG as u32 | 0o640);
    // The original namespace inode is still the namespace-owned record.
    assert_eq!(
        journal
            .state()
            .unwrap()
            .inode(file)
            .unwrap()
            .unwrap()
            .value
            .metadata
            .size,
        0
    );
}

#[test]
fn delayed_data_completion_preserves_new_eof_and_namespace_permissions() {
    use crate::lifecycle::LifecycleFileAttributes;
    use std::sync::atomic::AtomicU64;
    let fixture = Fixture::new();
    let map = mapping(&fixture.path);
    let mut journal =
        NamespaceJournal::open(&fixture.path.join("namespace.wal"), manifest(), 0).unwrap();
    let mut publisher = CxlDirectMetadataStore::open_namespace_successor(
        map.clone(),
        layout(),
        0,
        manifest(),
        &mut journal,
    )
    .unwrap();
    publisher
        .rebuild_namespace(journal.state().unwrap())
        .unwrap();
    let file = FileId {
        local_ino: 2,
        ..manifest().root()
    };
    let size = AtomicU64::new(4096);
    let attributes = |_| {
        Ok(Some(LifecycleFileAttributes {
            size: size.load(Ordering::Acquire),
            mtime: 101,
            ctime: 102,
        }))
    };
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let publisher = &publisher;
    let size = &size;
    std::thread::scope(|scope| {
        let delayed = scope.spawn(move || {
            // A completion exists for the old data cut, but has not reached
            // the publisher. Its notification carries only the FileId.
            assert_eq!(size.load(Ordering::Acquire), 4096);
            started_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            publisher
                .publish_namespace_batch_with_data(&[], &[file], attributes)
                .unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        size.store(8192, Ordering::Release);
        publisher
            .publish_namespace_batch_with_data(&[], &[file], attributes)
            .unwrap();
        let mut metadata = journal
            .state()
            .unwrap()
            .inode(file)
            .unwrap()
            .unwrap()
            .value
            .metadata
            .clone();
        assert_eq!(metadata.size, 0);
        metadata.mode = libc::S_IFREG as u32 | 0o600;
        publisher
            .publish_namespace_batch_with_data(
                &[DirectMetadataMutation::Inode {
                    file,
                    metadata,
                    layout_root: 0,
                }],
                &[],
                attributes,
            )
            .unwrap();
        resume_tx.send(()).unwrap();
        delayed.join().unwrap();
    });
    let offset = inode_record_offset(layout(), file.local_ino).unwrap();
    let record = DirectInodeRecord::decode_le(
        &map.read(offset, DIRECT_METADATA_INODE_BYTES as usize)
            .unwrap(),
        offset,
    )
    .unwrap();
    assert_eq!(record.metadata.size, 8192);
    assert_eq!(record.metadata.mode, libc::S_IFREG as u32 | 0o600);
}
