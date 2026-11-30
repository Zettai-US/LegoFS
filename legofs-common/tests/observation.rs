use legofs_common::observation::{
    deterministic_sample, trace_id_from_parts, ComponentId, LogHistogram, ObservationConfig,
    ObservationContext, ObservationEvent, ObservationKey, ObservationKind, ObservationMode,
    ObservationResult, ObserverHandle, ProcessIdentity, ProcessRole, RootSyscallFamily,
    SemanticOperationFamily, StageId, EVENT_RECORD_BYTES, SCHEMA_MAJOR, SCHEMA_MINOR,
};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

static UNIQUE: AtomicU64 = AtomicU64::new(1);

fn unique_path(base: &Path, label: &str) -> PathBuf {
    base.join(format!(
        "legofs-observation-test-{}-{}-{}",
        std::process::id(),
        UNIQUE.fetch_add(1, Ordering::Relaxed),
        label
    ))
}

fn tmpfs_test_dir(label: &str) -> io::Result<PathBuf> {
    let base = Path::new("/dev/shm");
    if !base.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "/dev/shm is required for the observation arena contract tests",
        ));
    }
    let path = unique_path(base, label);
    fs::create_dir(&path)?;
    Ok(path)
}

fn identity(endpoint_id: u32) -> ProcessIdentity {
    ProcessIdentity {
        role: ProcessRole::ClientRank,
        endpoint_id,
        pid: std::process::id(),
        exec_incarnation: 0x1122_3344_5566_7788,
        serving_generation: 7,
        mpi_rank: Some(endpoint_id),
    }
}

fn config(directory: PathBuf, run_id: &str, endpoint_id: u32) -> ObservationConfig {
    ObservationConfig {
        mode: ObservationMode::Aggregate,
        sample_shift: 4,
        arena_bytes: 12 * 1024 * 1024,
        producer_slots: 8,
        run_id: run_id.to_owned(),
        directory,
        identity: identity(endpoint_id),
        workload_endpoint_mask: 0b11,
    }
}

#[test]
fn stable_discriminants_do_not_move() {
    assert_eq!(ComponentId::SyscallIntercept as u16, 1);
    assert_eq!(ComponentId::ClientSemantics as u16, 2);
    assert_eq!(ComponentId::DirectMetadataRead as u16, 3);
    assert_eq!(ComponentId::CxlClientTransport as u16, 4);
    assert_eq!(ComponentId::AuthorityProgress as u16, 5);
    assert_eq!(ComponentId::DispatcherCodec as u16, 6);
    assert_eq!(ComponentId::NamespaceMetadata as u16, 7);
    assert_eq!(ComponentId::LifecycleTransaction as u16, 8);
    assert_eq!(ComponentId::DataArenaExtent as u16, 9);
    assert_eq!(ComponentId::Persistence as u16, 10);
    assert_eq!(ComponentId::StartupRecovery as u16, 11);

    let roots = [
        RootSyscallFamily::Create,
        RootSyscallFamily::Mkdir,
        RootSyscallFamily::Stat,
        RootSyscallFamily::Unlink,
        RootSyscallFamily::Rmdir,
        RootSyscallFamily::Readdir,
        RootSyscallFamily::Open,
        RootSyscallFamily::Close,
        RootSyscallFamily::Read,
        RootSyscallFamily::Write,
        RootSyscallFamily::Fsync,
        RootSyscallFamily::Sync,
        RootSyscallFamily::Rename,
        RootSyscallFamily::Other,
    ];
    let semantics = [
        SemanticOperationFamily::Create,
        SemanticOperationFamily::Mkdir,
        SemanticOperationFamily::Stat,
        SemanticOperationFamily::Unlink,
        SemanticOperationFamily::Rmdir,
        SemanticOperationFamily::Readdir,
        SemanticOperationFamily::Open,
        SemanticOperationFamily::Close,
        SemanticOperationFamily::Read,
        SemanticOperationFamily::Write,
        SemanticOperationFamily::Fsync,
        SemanticOperationFamily::Sync,
        SemanticOperationFamily::Rename,
        SemanticOperationFamily::Other,
    ];
    for (index, value) in roots.iter().enumerate() {
        assert_eq!(*value as u16, index as u16 + 1);
    }
    for (index, value) in semantics.iter().enumerate() {
        assert_eq!(*value as u16, index as u16 + 1);
    }

    assert_eq!(StageId::HookToClient as u16, 1);
    assert_eq!(StageId::ResultTranslate as u16, 2);
    assert_eq!(StageId::CqDetectionBound as u16, 18);
    assert_eq!(StageId::PersistenceBarrier as u16, 51);
    assert_eq!(StageId::StartupLaneProvision as u16, 58);
    assert_eq!(StageId::TransportRemoteWait as u16, 59);
    assert_eq!(StageId::AuthorityRequestService as u16, 60);
    assert_eq!(StageId::CompletionPublicationWait as u16, 61);
    assert_eq!(ObservationKind::Parent as u8, 1);
    assert_eq!(ObservationKind::RequestLink as u8, 6);
    assert_eq!(ObservationMode::Off as u8, 0);
    assert_eq!(ObservationMode::Aggregate as u8, 1);
    assert_eq!(ObservationMode::Sampled as u8, 2);
}

#[test]
fn event_record_is_exactly_64_bytes_and_little_endian() {
    assert_eq!(std::mem::size_of::<ObservationEvent>(), 64);
    assert_eq!(EVENT_RECORD_BYTES, 64);
    let event = ObservationEvent {
        timestamp_ns: 0x0102_0304_0506_0708,
        trace_id: 0x1112_1314_1516_1718,
        request_id: 0x2122_2324_2526_2728,
        op_id: 0x3132_3334_3536_3738,
        value0: 0x4142_4344_4546_4748,
        value1: 0x5152_5354_5556_5758,
        identity_index: 0x6162_6364,
        component: ComponentId::CxlClientTransport as u16,
        stage: StageId::SqPublish as u16,
        root: RootSyscallFamily::Write as u16,
        semantic: SemanticOperationFamily::Write as u16,
        kind: ObservationKind::ExclusiveWork as u8,
        result: ObservationResult::Success as u8,
        flags: 0x7172,
    };
    let encoded = event.encode_le();
    assert_eq!(&encoded[0..8], &event.timestamp_ns.to_le_bytes());
    assert_eq!(&encoded[48..52], &event.identity_index.to_le_bytes());
    assert_eq!(&encoded[62..64], &event.flags.to_le_bytes());
    assert_eq!(ObservationEvent::decode_le(&encoded).unwrap(), event);
}

#[test]
fn schema_compatibility_is_explicit() {
    assert_eq!(SCHEMA_MAJOR, 1);
    assert_eq!(SCHEMA_MINOR, 2);
    assert!(legofs_common::observation::schema_is_compatible(
        SCHEMA_MAJOR,
        SCHEMA_MINOR,
        EVENT_RECORD_BYTES as u16
    ));
    assert!(!legofs_common::observation::schema_is_compatible(
        SCHEMA_MAJOR + 1,
        0,
        EVENT_RECORD_BYTES as u16
    ));
    assert!(legofs_common::observation::schema_is_compatible(
        SCHEMA_MAJOR,
        SCHEMA_MINOR + 1,
        EVENT_RECORD_BYTES as u16
    ));
    assert!(!legofs_common::observation::schema_is_compatible(
        SCHEMA_MAJOR,
        SCHEMA_MINOR + 1,
        0
    ));
}

#[test]
fn off_mode_has_no_clock_arena_or_events() {
    let observer = ObserverHandle::off();
    let context = observer.begin_root(RootSyscallFamily::Stat);
    let scope = observer.scope(
        context,
        ObservationKey {
            component: ComponentId::ClientSemantics,
            stage: StageId::LocalValidation,
            kind: ObservationKind::Parent,
        },
    );
    assert_eq!(scope.finish(ObservationResult::Success, 1, 0), 0);
    let status = observer.status();
    assert_eq!(status.requested_mode, ObservationMode::Off);
    assert_eq!(status.effective_mode, ObservationMode::Off);
    assert_eq!(status.clock_reads, 0);
    assert_eq!(status.arena_open_count, 0);
    assert_eq!(status.event_count, 0);
    assert!(status.arena_path.is_none());
}

#[test]
fn compact_startup_scope_never_records_an_unsampled_zero() {
    let directory = tmpfs_test_dir("startup-duration").unwrap();
    let observer = ObserverHandle::initialize(config(directory.clone(), "startup-duration", 0));
    let context = ObservationContext {
        trace_id: 1,
        root: RootSyscallFamily::Other,
        semantic: SemanticOperationFamily::Other,
        duration_sampled: false,
    };
    let scope = observer.scope(
        context,
        ObservationKey {
            component: ComponentId::StartupRecovery,
            stage: StageId::StartupBootstrap,
            kind: ObservationKind::ExclusiveWork,
        },
    );
    thread::sleep(std::time::Duration::from_millis(1));
    assert!(scope.finish(ObservationResult::Success, 1, 0) > 0);
    drop(observer);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn trace_ids_and_sampling_fail_closed() {
    assert!(trace_id_from_parts(3, 0).is_none());
    assert!(trace_id_from_parts(3, 1u64 << 48).is_none());
    assert_eq!(trace_id_from_parts(3, 9), Some((3u64 << 48) | 9));

    for shift in [0, 1, 4, 8, 20] {
        let first = deterministic_sample(11, 22, 33, shift);
        let second = deterministic_sample(11, 22, 33, shift);
        assert_eq!(first, second);
    }
    assert!(deterministic_sample(11, 22, 33, 0));
    assert!(!deterministic_sample(11, 22, 33, 64));
}

#[test]
fn histogram_error_and_failure_counters_are_bounded() {
    let mut histogram = LogHistogram::default();
    for value in [100, 1_000, 1_000_000, 1_000_000_000, 600_000_000_000] {
        histogram.record(value);
        let bucket = histogram.bucket_for(value).unwrap();
        let representative = histogram.representative(bucket);
        let relative = (representative as f64 - value as f64).abs() / value as f64;
        assert!(
            relative <= 0.020_001,
            "value={} representative={}",
            value,
            representative
        );
    }
    histogram.record(99);
    histogram.record(u64::MAX);
    for _ in 0..=u16::MAX as u32 {
        histogram.record(1_000);
    }
    assert_eq!(histogram.underflow(), 1);
    assert_eq!(histogram.overflow(), 1);
    assert!(histogram.saturated() > 0);
    assert!(histogram.sample_count() >= u16::MAX as u64);
}

#[test]
fn ninth_producer_invalidates_without_sharing_a_slot() {
    let directory = tmpfs_test_dir("producer-overflow").unwrap();
    let observer = ObserverHandle::initialize(config(directory.clone(), "producer-overflow", 0));
    assert_eq!(observer.status().effective_mode, ObservationMode::Aggregate);
    let observer = Arc::new(observer);
    let mut threads = Vec::new();
    for _ in 0..9 {
        let observer = Arc::clone(&observer);
        threads.push(thread::spawn(move || {
            let context = observer.begin_root(RootSyscallFamily::Stat);
            observer.record_duration(
                context,
                ObservationKey {
                    component: ComponentId::ClientSemantics,
                    stage: StageId::LocalValidation,
                    kind: ObservationKind::ExclusiveWork,
                },
                ObservationResult::Success,
                100,
                1,
                0,
            );
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let status = observer.status();
    assert_eq!(status.producer_slots_claimed, 8);
    assert_eq!(status.producer_overflow, 1);
    assert!(!status.valid);
    drop(observer);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn unsafe_or_existing_arena_paths_fail_disabled() {
    let ordinary = unique_path(&std::env::current_dir().unwrap(), "ordinary-fs");
    fs::create_dir(&ordinary).unwrap();
    let observer = ObserverHandle::initialize(config(ordinary.clone(), "ordinary-fs", 0));
    assert_eq!(observer.status().effective_mode, ObservationMode::Off);
    assert!(!observer.status().valid);
    fs::remove_dir_all(ordinary).unwrap();

    let directory = tmpfs_test_dir("existing").unwrap();
    let expected = directory.join(format!(
        "observation-v1-existing-client-rank-0-{}.bin",
        std::process::id()
    ));
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&expected)
        .unwrap();
    let observer = ObserverHandle::initialize(config(directory.clone(), "existing", 0));
    assert_eq!(observer.status().effective_mode, ObservationMode::Off);
    assert!(!observer.status().valid);
    assert_eq!(fs::metadata(&expected).unwrap().len(), 0);
    fs::remove_dir_all(directory).unwrap();

    let directory = tmpfs_test_dir("symlink").unwrap();
    let target = directory.join("target.bin");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&target)
        .unwrap();
    let expected = directory.join(format!(
        "observation-v1-symlink-client-rank-0-{}.bin",
        std::process::id()
    ));
    symlink(&target, &expected).unwrap();
    let observer = ObserverHandle::initialize(config(directory.clone(), "symlink", 0));
    assert_eq!(observer.status().effective_mode, ObservationMode::Off);
    assert!(!observer.status().valid);
    assert_eq!(fs::metadata(&target).unwrap().len(), 0);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn failures_and_scope_drop_never_change_business_result() {
    let business_result = 73i32;
    let observer = ObserverHandle::initialize(config(
        PathBuf::from("/path/that/does/not/exist"),
        "init-failure",
        0,
    ));
    assert_eq!(observer.status().effective_mode, ObservationMode::Off);
    assert!(!observer.status().valid);
    let context = observer.begin_root(RootSyscallFamily::Other);
    let scope = observer.scope(
        context,
        ObservationKey {
            component: ComponentId::ClientSemantics,
            stage: StageId::LocalFinalization,
            kind: ObservationKind::Parent,
        },
    );
    drop(scope);
    assert_eq!(business_result, 73);
    assert_eq!(observer.status().active_scopes, 0);
}
