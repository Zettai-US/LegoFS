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
    let path = PathBuf::from(std::env::var_os("LEGOFS_RECOVERY_FIXTURE").unwrap());
    let stage = std::env::var("LEGOFS_RECOVERY_STAGE").unwrap();
    let mut journal = NamespaceJournal::open(&path.join("namespace.wal"), manifest(), 0).unwrap();
    CxlDirectMetadataStore::open_namespace_successor_inner(
        mapping(&path),
        layout(),
        0,
        manifest(),
        &mut journal,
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
