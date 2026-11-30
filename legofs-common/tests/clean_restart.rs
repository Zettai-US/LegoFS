use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::clean_restart::{
    CleanDurablePrefixCut, CleanRestartAuthorization, CleanRestartError, CleanStopCertificate,
    CxlCleanRestartStore,
};
use legofs_common::serving_transport::gate::{
    CxlServingGate, ServingGateSnapshot, ServingGateState, CLEAN_SERVING_GATE_BYTES,
};
use legofs_common::serving_transport::lane::{ClientLane, ServingRegionOwner};
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use legofs_common::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain,
};
use legofs_common::{
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    serving_transport::gate::ServingGateError,
};
use std::fs::OpenOptions;
use std::sync::Arc;

fn genesis_closed() -> ServingGateSnapshot {
    ServingGateSnapshot::genesis_closed(2, 7, 0xfeed_beef, 11, 3, 5).unwrap()
}

fn clean_cut() -> (
    ServingGateSnapshot,
    RecoveryCheckpoint,
    CleanDurablePrefixCut,
) {
    let serving = genesis_closed()
        .transition(ServingGateState::Serving, 11)
        .unwrap();
    let closed = serving
        .transition(ServingGateState::AdmissionClosed, 11)
        .unwrap();
    let checkpoint = RecoveryCheckpoint {
        identity: RecoveryControlIdentity {
            authority: 2,
            serving_incarnation: 11,
        },
        data_domain: RecoveryDataDomain::Lifecycle,
        metadata_lsn: 19,
        data_lsn: 0,
        lifecycle_lsn: 23,
    };
    let prefix = CleanDurablePrefixCut {
        log_stream_generation: 4,
        durable_seq: 17,
        anchor_generation: 9,
        digest: [0x5a; 32],
    };
    (closed, checkpoint, prefix)
}

#[test]
fn gate_is_fixed_width_and_allows_only_the_clean_forward_chain() {
    let closed = genesis_closed();
    let encoded = closed.encode_le();
    assert_eq!(encoded.len(), CLEAN_SERVING_GATE_BYTES);
    assert_eq!(ServingGateSnapshot::decode_le(&encoded).unwrap(), closed);

    let serving = closed.transition(ServingGateState::Serving, 11).unwrap();
    let admission_closed = serving
        .transition(ServingGateState::AdmissionClosed, 11)
        .unwrap();
    let clean_stopped = admission_closed
        .transition(ServingGateState::CleanStopped, 11)
        .unwrap();
    let recovering = clean_stopped.transition_recovering(12, 4, 7).unwrap();
    assert_eq!(
        recovering
            .transition(ServingGateState::Serving, 12)
            .unwrap()
            .state,
        ServingGateState::Serving
    );

    assert!(serving
        .transition(ServingGateState::Recovering, 12)
        .is_err());
    assert!(admission_closed
        .transition(ServingGateState::CleanStopped, 12)
        .is_err());
    assert!(clean_stopped.transition_recovering(11, 4, 7).is_err());
}

#[test]
fn clean_certificate_binds_zero_active_lanes_and_exact_durable_cut() {
    let (closed, checkpoint, prefix) = clean_cut();
    let certificate =
        CleanStopCertificate::seal(closed, checkpoint, prefix, 5, 0, 3, 5, 1).unwrap();
    let encoded = certificate.encode_le();
    assert_eq!(
        CleanStopCertificate::decode_le(&encoded).unwrap(),
        certificate
    );

    assert_eq!(
        CleanStopCertificate::seal(closed, checkpoint, prefix, 5, 1, 3, 5, 1),
        Err(CleanRestartError::NotQuiescent)
    );
    let stale_checkpoint = RecoveryCheckpoint {
        identity: RecoveryControlIdentity {
            serving_incarnation: 10,
            ..checkpoint.identity
        },
        ..checkpoint
    };
    assert_eq!(
        CleanStopCertificate::seal(closed, stale_checkpoint, prefix, 5, 0, 3, 5, 1),
        Err(CleanRestartError::Identity)
    );

    let mut corrupt = encoded.to_vec();
    corrupt[17] ^= 1;
    assert_eq!(
        CleanStopCertificate::decode_le(&corrupt),
        Err(CleanRestartError::Corrupt)
    );
    corrupt.push(0);
    assert_eq!(
        CleanStopCertificate::decode_le(&corrupt),
        Err(CleanRestartError::Corrupt)
    );
}

#[test]
fn clean_authorization_is_one_target_and_not_a_certificate_decoder_alias() {
    let (closed, checkpoint, prefix) = clean_cut();
    let certificate =
        CleanStopCertificate::seal(closed, checkpoint, prefix, 5, 0, 3, 5, 1).unwrap();
    let authorization = CleanRestartAuthorization::seal(
        &certificate,
        12,
        closed.publication_generation + 2,
        4,
        7,
        1,
        0x1234,
    )
    .unwrap();
    let encoded = authorization.encode_le();
    assert_eq!(
        CleanRestartAuthorization::decode_le(&encoded).unwrap(),
        authorization
    );
    authorization.validate_for(&certificate, closed).unwrap();

    assert_eq!(
        CleanRestartAuthorization::seal(
            &certificate,
            11,
            closed.publication_generation + 2,
            4,
            7,
            1,
            0x1234,
        ),
        Err(CleanRestartError::Generation)
    );
    assert_eq!(
        CleanStopCertificate::decode_le(&encoded),
        Err(CleanRestartError::Corrupt)
    );
    assert_eq!(
        CleanRestartAuthorization::decode_le(&certificate.encode_le()),
        Err(CleanRestartError::Corrupt)
    );
}

#[test]
fn cxl_gate_publication_is_compare_bound_and_crash_closed() {
    let path = std::env::temp_dir().join(format!(
        "legofs-clean-gate-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let layout =
        ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(layout.region_length).unwrap();
    drop(file);
    let mapping = Arc::new(
        FabricRegionMapping::open(
            &path,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let gate =
        CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 2, 7, 11, 3, 5).unwrap();
    let closed = gate.current().unwrap();
    let serving = gate
        .transition(closed, ServingGateState::Serving, 11)
        .unwrap();
    assert_eq!(gate.current().unwrap(), serving);
    assert_eq!(
        gate.transition(closed, ServingGateState::AdmissionClosed, 11),
        Err(ServingGateError::Stale)
    );
    let reopened = CxlServingGate::open(Arc::clone(&mapping), layout, 2, 7).unwrap();
    assert_eq!(reopened.current().unwrap(), serving);
    assert!(CxlServingGate::open(mapping, layout, 1, 7).is_err());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn clean_records_survive_reopen_and_keep_the_previous_generation_slot() {
    let path = std::env::temp_dir().join(format!(
        "legofs-clean-records-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let layout =
        ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(layout.region_length).unwrap();
    drop(file);
    let mapping = Arc::new(
        FabricRegionMapping::open(
            &path,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    );
    let owner =
        ServingRegionOwner::initialize(Arc::clone(&mapping), layout, 7, layout.layout_digest())
            .unwrap();
    owner
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 17, 19)
        .unwrap();
    assert!(owner
        .retire_lane(0, ServingLaneRole::CLIENT_FS, 17, 19)
        .unwrap());
    let closed = ServingGateSnapshot::genesis_closed(2, 7, layout.layout_digest(), 11, 3, 5)
        .unwrap()
        .transition(ServingGateState::Serving, 11)
        .unwrap()
        .transition(ServingGateState::AdmissionClosed, 11)
        .unwrap();
    let checkpoint = RecoveryCheckpoint {
        identity: RecoveryControlIdentity {
            authority: 2,
            serving_incarnation: 11,
        },
        data_domain: RecoveryDataDomain::Lifecycle,
        metadata_lsn: 19,
        data_lsn: 0,
        lifecycle_lsn: 23,
    };
    let prefix = CleanDurablePrefixCut {
        log_stream_generation: 4,
        durable_seq: 17,
        anchor_generation: 9,
        digest: [0x5a; 32],
    };
    let first = CleanStopCertificate::seal(closed, checkpoint, prefix, 5, 0, 3, 5, 1).unwrap();
    let second = CleanStopCertificate::seal(closed, checkpoint, prefix, 5, 0, 3, 5, 2).unwrap();
    let store = CxlCleanRestartStore::open(Arc::clone(&mapping), layout, 2, 7).unwrap();
    store.persist_certificate(first).unwrap();
    store.persist_certificate(first).unwrap();
    store.persist_certificate(second).unwrap();
    assert_eq!(store.read_certificate().unwrap(), Some(second));

    let authorization = CleanRestartAuthorization::seal(
        &second,
        12,
        closed.publication_generation + 2,
        4,
        7,
        1,
        0x1234,
    )
    .unwrap();
    store.persist_authorization(authorization).unwrap();
    let conflicting = CleanRestartAuthorization::seal(
        &second,
        13,
        closed.publication_generation + 2,
        5,
        9,
        2,
        0x5678,
    )
    .unwrap();
    assert_eq!(
        store.persist_authorization(conflicting),
        Err(CleanRestartError::Generation)
    );
    let reopened = CxlCleanRestartStore::open(mapping, layout, 2, 7).unwrap();
    assert_eq!(reopened.read_certificate().unwrap(), Some(second));
    assert_eq!(
        reopened.read_authorization(&second).unwrap(),
        Some(authorization)
    );
    let recovering = closed
        .transition(ServingGateState::CleanStopped, 11)
        .unwrap()
        .transition_recovering(12, 4, 7)
        .unwrap();
    let successor = ServingRegionOwner::open_clean_successor(
        Arc::clone(&reopened_mapping(&path, layout)),
        layout,
        7,
        layout.layout_digest(),
        second,
        authorization,
        recovering,
    )
    .unwrap();
    successor
        .initialize_lane(0, ServingLaneRole::CLIENT_FS, 18, 20)
        .unwrap();
    assert!(ClientLane::open(
        reopened_mapping(&path, layout),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        7,
        layout.layout_digest(),
        17,
        19,
    )
    .is_err());
    ClientLane::open(
        reopened_mapping(&path, layout),
        layout,
        0,
        ServingLaneRole::CLIENT_FS,
        7,
        layout.layout_digest(),
        18,
        20,
    )
    .unwrap();
    std::fs::remove_file(path).unwrap();
}

fn reopened_mapping(
    path: &std::path::Path,
    layout: ServingRegionLayout,
) -> Arc<FabricRegionMapping> {
    Arc::new(
        FabricRegionMapping::open(
            path,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap(),
    )
}
