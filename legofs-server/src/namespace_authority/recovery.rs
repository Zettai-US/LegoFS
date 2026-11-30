//! Data-bearing authority recovery through the product constructor.
use super::*;
use crate::namespace_data::{NamespaceDataConfig, NamespacePublicationPolicy};
use legofs_common::{
    fabric::FabricRegionId,
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    lifecycle::LifecycleFileAttributes,
    namespace::NamespaceTruncate,
    serving_transport::{
        bootstrap::ServingLaneRole,
        clean_restart::{
            CleanDurablePrefixCut, CleanRestartAuthorization, CleanStopCertificate,
            CxlCleanRestartStore,
        },
        direct_metadata::{CxlDirectMetadataReader, DirectNamespaceRead},
        lane::{ClientLane, ServingRegionOwner},
        layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
        recovery::{RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain},
    },
};

#[test]
fn truncate_bearing_authority_reopens_data_and_repeats_before_serving() {
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
    let temp = Temp(std::env::temp_dir().join(format!(
        "namespace-authority-recovery-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),
    )));
    std::fs::create_dir(&temp.0).unwrap();
    let manifest = NamespaceManifest::new([42; 16], 3, &[0]).unwrap();
    let length = 256 * 1024 * 1024;
    let layout = ServingRegionLayout::new(0, length, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let device = temp.0.join("region");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&device)
        .unwrap()
        .set_len(length)
        .unwrap();
    let region = FabricRegionId::derive_from_local_path(&device).unwrap();
    let mapping = Arc::new(
        FabricRegionMapping::open(&device, 0, layout.region_length, FabricMapAccess::ReadWrite)
            .unwrap(),
    );
    let gate = CxlServingGate::initialize_genesis(mapping.clone(), layout, 0, 3, 5, 1, 1).unwrap();
    let owner =
        ServingRegionOwner::initialize(mapping.clone(), layout, 3, layout.layout_digest()).unwrap();
    let config = NamespaceDataConfig {
        storage: temp.0.join("data"),
        max_general_extents: 32,
        small_segments: Some(2),
        publication: NamespacePublicationPolicy::WriterReceipt,
    };
    config
        .format_functional_model_new(&manifest, 0, &device, region, length, layout, 4096, 1)
        .unwrap();
    let open_data = || {
        config
            .prepare(manifest.clone(), 0, &device, region, length, layout, 4096)
            .unwrap()
            .open()
            .unwrap()
    };
    let wal = temp.0.join("namespace.wal");
    let mut journal = NamespaceJournal::create_new(&wal, manifest.clone(), 0).unwrap();
    let root = manifest.root();
    let file = FileId {
        local_ino: 2,
        ..root
    };
    let inodes = [root, file]
        .iter()
        .copied()
        .map(|id| {
            let mut metadata = if id == root {
                Metadata::new_dir(0o777, 0, 0, 1)
            } else {
                Metadata::new_file(0o640, 0, 0, 1)
            };
            metadata.ino = id.local_ino;
            metadata.home_authority = Some(0);
            metadata.home_generation = 3;
            InodeUpdate {
                file: id,
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    parent: (id == root).then_some(root),
                    control_epoch: 1,
                    symlink_target: None,
                }),
            }
        })
        .collect();
    journal
        .append(&NamespaceBatch {
            inodes,
            ..Default::default()
        })
        .unwrap();
    let service = NamespaceAuthority::from_journal_with_data(
        journal,
        mapping.clone(),
        layout,
        5,
        Some(open_data()),
    )
    .unwrap();
    {
        let mut state = service.state().unwrap();
        service
            .data
            .get()
            .unwrap()
            .storage
            .materialize(&state.journal, file)
            .unwrap();
        let storage = &service.data.get().unwrap().storage;
        let operation = storage.grant_operation_ids(11, 1).unwrap().first;
        let grant = storage.acquire_write_arena(11, 1, 4096, region).unwrap()[0];
        let writer = FabricRegionMapping::open_aligned(
            &device,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
            4096,
        )
        .unwrap();
        writer
            .write(
                grant.mapping_offset + u64::from(grant.data_offset),
                &[0x5a; 4096],
            )
            .unwrap();
        writer.unmap().unwrap();
        storage
            .commit_write_batch(
                file,
                11,
                &[legofs_common::lifecycle::LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: legofs_common::lifecycle::LifecycleReserveRequest {
                        op_id: operation,
                        owner: 11,
                        file_id: file.local_ino,
                        range: legofs_common::lifecycle::LogicalRange::new(0, 4096).unwrap(),
                        precondition:
                            legofs_common::lifecycle::LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![legofs_common::lifecycle::LifecycleDirtySpan {
                        offset: 0,
                        length: 4096,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }],
                LifecycleFileAttributes {
                    size: 4096,
                    mtime: 1,
                    ctime: 1,
                },
            )
            .unwrap();
        // Stop after durable namespace decisions, before their data application.
        for (previous, size) in [(None, 17), (Some(2), 512)] {
            state
                .journal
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
    }
    drop(service);
    let serving = gate
        .transition(gate.current().unwrap(), ServingGateState::Serving, 5)
        .unwrap();
    let closed = gate
        .transition(serving, ServingGateState::AdmissionClosed, 5)
        .unwrap();
    // No lane has been opened and no client capability exists in this fixture.
    let certificate = CleanStopCertificate::seal(
        closed,
        RecoveryCheckpoint {
            identity: RecoveryControlIdentity {
                authority: 0,
                serving_incarnation: 5,
            },
            data_domain: RecoveryDataDomain::Lifecycle,
            metadata_lsn: 0,
            data_lsn: 0,
            lifecycle_lsn: 0,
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
    let records = CxlCleanRestartStore::open(mapping.clone(), layout, 0, 3).unwrap();
    records.persist_certificate(certificate).unwrap();
    records.persist_authorization(authorization).unwrap();
    let stopped = gate
        .transition(closed, ServingGateState::CleanStopped, 5)
        .unwrap();
    let recovering = gate.transition_recovering(stopped, 6, 2, 2).unwrap();
    drop(owner);
    let before = mapping.read(layout.metadata_anchor_offset, 256).unwrap();
    assert!(NamespaceAuthority::from_journal(
        NamespaceJournal::open(&wal, manifest.clone(), 0).unwrap(),
        mapping.clone(),
        layout,
        6,
    )
    .is_err());
    assert_eq!(
        mapping.read(layout.metadata_anchor_offset, 256).unwrap(),
        before
    );
    for _ in 0..2 {
        let service = NamespaceAuthority::from_journal_with_data(
            NamespaceJournal::open(&wal, manifest.clone(), 0).unwrap(),
            mapping.clone(),
            layout,
            6,
            Some(open_data()),
        )
        .unwrap();
        assert_eq!(
            service.data_file_info(file).unwrap().attributes.unwrap(),
            LifecycleFileAttributes {
                size: 512,
                mtime: 101,
                ctime: 102
            }
        );
        let storage = &service.data.get().unwrap().storage;
        let grant = storage
            .acquire_reads(
                file,
                22,
                &[legofs_common::lifecycle::LogicalRange::new(0, 4096).unwrap()],
                region,
            )
            .unwrap()[0]
            .unwrap();
        let read_mapping = FabricRegionMapping::open_aligned(
            &device,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadOnly,
            4096,
        )
        .unwrap();
        let bytes = read_mapping
            .read(grant.mapping_offset + u64::from(grant.data_offset), 512)
            .unwrap();
        assert_eq!(&bytes[..17], &[0x5a; 17]);
        assert!(bytes[17..].iter().all(|byte| *byte == 0));
        read_mapping.unmap().unwrap();
        storage
            .release_reads(file, 22, &[grant.lease], true)
            .unwrap();
        assert_eq!(gate.current().unwrap(), recovering);
        drop(service);
    }
    let owner = ServingRegionOwner::open_clean_successor(
        mapping.clone(),
        layout,
        3,
        layout.layout_digest(),
        certificate,
        authorization,
        recovering,
    )
    .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 2, 2)
        .unwrap();
    gate.transition(recovering, ServingGateState::Serving, 6)
        .unwrap();
    let lane = ClientLane::open(
        mapping.clone(),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        3,
        layout.layout_digest(),
        2,
        2,
    )
    .unwrap();
    let reader = CxlDirectMetadataReader::open(mapping, layout, 0, 3).unwrap();
    match reader.read_namespace_inode(&lane, &manifest, file).unwrap() {
        DirectNamespaceRead::Hit(inode) => {
            assert_eq!(inode.metadata.size, 512);
            assert_eq!(inode.metadata.mtime, 101);
            assert_eq!(inode.metadata.ctime, 102);
        }
        other => panic!("missing successor data attributes: {:?}", other),
    }
}
