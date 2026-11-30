use legofs_common::backend::{
    atomic_write, BlockBackend, CxlDaxBackend, CxlFreshPoolAuthorization, CxlPgasBackend,
    CxlPoolGeometry, CxlPoolOpenIntent, InMemoryBackend, MmapFileBackend,
};
use legofs_common::cred::Cred;
use legofs_common::error::Error;
use legofs_common::fabric::{
    fabric_batch_limit, fabric_checksum, negotiate_fabric, CxlBufferRef, FabricCapabilities,
    FabricDataPath, FabricEndpoint, FabricIoDirection, FabricKind, FabricLeaseError,
    FabricPartitionRange, FabricPathCounters, FabricPathStats, FabricRegionId, FabricServerOffer,
    FabricSession, FABRIC_PROTOCOL_VERSION, FABRIC_STAGING_ALIGNMENT,
};
use legofs_common::fabric_mapping::{FabricStagingServer, FabricTransferError};
use legofs_common::lifecycle::{
    lifecycle_remote_shard_identity, HostPersistReceipt, LifecycleAudit,
    LifecycleAuditExtentStatesPage, LifecycleDirectGrant, LifecycleDirectPrepareResult,
    LifecycleDirectWriteBatchItem, LifecycleDirectWriteOutcome, LifecycleDurabilityProfile,
    LifecycleFailpointSpec, LifecycleFileAttributes, LifecycleFileInfo, LifecycleLease,
    LifecycleNamespaceEntry, LifecycleOperationIdGrant, LifecycleOperationResult,
    LifecycleOperationStatus, LifecyclePublicationMode, LifecycleReadGrant, LifecycleReadLease,
    LifecycleReadRelease, LifecycleReadResult, LifecycleReadSnapshotGrant,
    LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease, LifecycleReadValidation,
    LifecycleReserveRequest, LifecycleStore, LifecycleVisibilityDurabilityAudit,
    LifecycleWritePrecondition, LogicalRange, PayloadPersistenceOwner, PayloadPublicationIdentity,
    LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS, LIFECYCLE_DIRECT_ARENA_MAX_SLOTS,
    LIFECYCLE_READ_SNAPSHOT_MAX_RANGES, LIFECYCLE_RECOVERY_OWNER,
};
use legofs_common::locks::{LockError, LockKind, LockManager, LockScope};
use legofs_common::metadata::metadata_storage::{
    DashMapMetadataStorage, MetadataPublicationSink, MetadataStorage,
};
use legofs_common::metadata::metadata_wrapper::RWLockMetadataWrapper;
use legofs_common::observation::{ObservationStatus, ObserverHandle};
use legofs_common::openset::{OpenRelease, OpenSet};
use legofs_common::persistence::{
    read_snapshot, read_wal, MetaOp, PersistenceFaults, WalRecord, WalWriter,
};
use legofs_common::range_persist::{
    ExternalCommandRangePersistProvider, MsyncRangePersistProvider, RangePersistAdmission,
    RangePersistProvider, RangePersistTrace, DEFAULT_EXTERNAL_TIMEOUT_MS, MAX_EXTERNAL_TIMEOUT_MS,
    MIN_EXTERNAL_TIMEOUT_MS,
};

use legofs_common::data::data::BLOCK_SIZE;
use legofs_common::data::data_storage::{DashMapDataStorage, DataStorage};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::rpc::*;
use legofs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataStore, DirectFileLayoutResolver, DirectMetadataHint,
};
use legofs_common::serving_transport::direct_mutation::DirectWriteDeltaBody;
use legofs_common::serving_transport::direct_write::DirectWriteRingRecord;
use legofs_common::serving_transport::internal::{
    AuthorityInternalOp, AuthorityInternalResponse, DentryKey, DentryPublication, FileId,
    NamespaceMutationIntent, NamespaceMutationKind, NamespaceParticipantPublication,
    ParticipantPrepareReceipt, PreparedParticipant, TxId, TxnMarker, TxnMarkerState, TxnRef,
};
use legofs_common::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryControlIdentity, RecoveryDataDomain,
};

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::convert::TryFrom;
use std::ops::Bound;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant, SystemTime};
use tarpc::context::Context;

use crate::direct_mutation::{
    DirectMutationApplyCreate, DirectMutationApplyFileVersion, DirectMutationApplyUnlink,
    DirectMutationApplyWriteDelta, DirectMutationApplyWriterRelease,
};

use log::{info, trace, warn};
use serde::{Deserialize, Serialize};

use crate::authority_mesh::AuthorityMesh;
use crate::authority_transaction::{AuthorityTransactionError, AuthorityTransactionStore};

static SESSION_ID: AtomicU64 = AtomicU64::new(1);
static SERVER_EPOCH_NONCE: AtomicU64 = AtomicU64::new(1);
const STORAGE_EXECUTOR_QUEUE_DEPTH: usize = 64;

type StorageJob = Box<dyn FnOnce() + Send + 'static>;

/// Runs synchronous lifecycle storage work away from the Tokio network
/// executor. One worker preserves the store's current global serialization;
/// the bounded queue applies async backpressure without occupying Tokio core
/// threads while an earlier checksum or persistence request is blocked.
#[derive(Clone)]
struct StorageExecutor {
    sender: tokio::sync::mpsc::Sender<StorageJob>,
    #[cfg(test)]
    probe: Arc<StorageExecutorProbe>,
}

#[cfg(test)]
#[derive(Default)]
struct StorageExecutorProbe {
    submitted: AtomicUsize,
    started: AtomicUsize,
    changed: tokio::sync::Notify,
}

#[cfg(test)]
impl StorageExecutorProbe {
    fn counts(&self) -> (usize, usize) {
        (
            self.submitted.load(Ordering::SeqCst),
            self.started.load(Ordering::SeqCst),
        )
    }

    async fn wait_for_counts(&self, submitted: usize, started: usize) -> bool {
        loop {
            let changed = self.changed.notified();
            let counts = self.counts();
            if counts == (submitted, started) {
                return true;
            }
            if counts.0 > submitted || counts.1 > started {
                return false;
            }
            changed.await;
        }
    }
}

impl StorageExecutor {
    fn new() -> Self {
        let (sender, mut receiver) =
            tokio::sync::mpsc::channel::<StorageJob>(STORAGE_EXECUTOR_QUEUE_DEPTH);
        #[cfg(test)]
        let probe = Arc::new(StorageExecutorProbe::default());
        #[cfg(test)]
        let worker_probe = probe.clone();
        std::thread::Builder::new()
            .name("legofs-storage".to_owned())
            .spawn(move || {
                while let Some(job) = receiver.blocking_recv() {
                    #[cfg(test)]
                    {
                        worker_probe.started.fetch_add(1, Ordering::SeqCst);
                        worker_probe.changed.notify_waiters();
                    }
                    job();
                }
            })
            .expect("start lifecycle executor");
        Self {
            sender,
            #[cfg(test)]
            probe,
        }
    }

    async fn run<T, F>(&self, operation: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (complete, result) = tokio::sync::oneshot::channel();
        self.submit(Box::new(move || {
            let _ = complete.send(operation());
        }))
        .await?;
        result.await.map_err(|_| Error::Io)
    }

    async fn submit(&self, job: StorageJob) -> Result<(), Error> {
        let permit = self.sender.reserve().await.map_err(|_| Error::Io)?;
        #[cfg(test)]
        {
            self.probe.submitted.fetch_add(1, Ordering::SeqCst);
            self.probe.changed.notify_waiters();
        }
        permit.send(job);
        Ok(())
    }

    fn schedule<F>(&self, operation: F) -> Result<(), F>
    where
        F: FnOnce() + Send + 'static,
    {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return Err(operation);
        };
        let executor = self.clone();
        runtime.spawn(async move {
            if executor.submit(Box::new(operation)).await.is_err() {
                log::error!("storage executor stopped before detached cleanup was queued");
            }
        });
        Ok(())
    }
}

/// Configuration sourced from environment variables at server start time.
pub struct ServerConfig {
    pub backend_kind: BackendKind,
    pub data_dir: Option<PathBuf>,
    pub cxl_device: Option<String>,
    pub cxl_pool_size: u64,
    pub cxl_window_size_blocks: usize,
    pub cxl_max_windows: usize,
    pub cxl_map_alignment: usize,
    pub cxl_persist_mode: CxlPersistMode,
    pub cxl_persist_helper: Option<PathBuf>,
    pub cxl_persist_timeout_ms: u64,
    pub cxl_persist_trace_path: Option<PathBuf>,
    pub fabric_region_id: Option<FabricRegionId>,
    pub fabric_region_size: u64,
    pub fabric_device: Option<String>,
    pub fabric_slot_size: u64,
    pub staged_io: bool,
    pub batched_io: bool,
    pub lifecycle_blob: bool,
    pub lifecycle_direct_final: bool,
    pub lifecycle_direct_read: bool,
    pub lifecycle_coherent_read_cache: bool,
    pub lifecycle_packed_small_segments: bool,
    pub lifecycle_small_segment_count: u32,
    /// Visibility/durability ordering selected for lifecycle publications.
    /// D-before-V remains the fail-closed default; either coherent profile is
    /// accepted only with the direct coherent publication capability.
    pub lifecycle_durability_profile: LifecycleDurabilityProfile,
    pub payload_persistence_owner: PayloadPersistenceOwner,
    pub lifecycle_device: Option<String>,
    /// Full client-visible CXL address-space length.
    pub lifecycle_region_size: u64,
    /// Start of this server's exclusive allocator partition in that region.
    pub lifecycle_pool_offset: u64,
    pub lifecycle_pool_size: u64,
    pub lifecycle_max_extents: usize,
    pub lifecycle_clean_free_pool: bool,
    pub lifecycle_failpoints: bool,
    pub lifecycle_trace_path: Option<PathBuf>,
    pub lifecycle_run_id: String,
    pub lifecycle_device_required: bool,
    pub lifecycle_direct_required: bool,
    pub lifecycle_direct_read_required: bool,
    pub persistent_cxl_g3_required: bool,
    pub persistent_cxl_g3_contract: Option<PathBuf>,
    pub root_uid: u32,
    pub root_gid: u32,
    pub root_mode: u32,
    pub snapshot_after: usize,
    pub wal_enabled: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CxlPersistMode {
    Msync,
    External,
}

#[derive(Debug, Clone, Copy)]
pub enum BackendKind {
    Memory,
    Mmap,
    Cxl,
    CxlPgas,
}

impl ServerConfig {
    #[doc(hidden)]
    pub fn memory_for_test() -> Self {
        Self {
            backend_kind: BackendKind::Memory,
            data_dir: None,
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 1,
            cxl_map_alignment: 4096,
            cxl_persist_mode: CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: DEFAULT_EXTERNAL_TIMEOUT_MS,
            cxl_persist_trace_path: None,
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            lifecycle_device: None,
            lifecycle_region_size: 0,
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_clean_free_pool: false,
            lifecycle_failpoints: false,
            lifecycle_trace_path: None,
            lifecycle_run_id: "test".to_owned(),
            lifecycle_device_required: false,
            lifecycle_direct_required: false,
            lifecycle_direct_read_required: false,
            persistent_cxl_g3_required: false,
            persistent_cxl_g3_contract: None,
            root_uid: 0,
            root_gid: 0,
            root_mode: 0o755,
            snapshot_after: usize::MAX,
            wal_enabled: false,
        }
    }

    pub fn from_env() -> Self {
        reject_retired_trusted_direct_final_from_env().unwrap_or_else(|error| panic!("{error}"));
        let backend_kind = match legofs_common::env_compat::var("LEGOFS_BACKEND")
            .unwrap_or_else(|_| "memory".into())
            .to_lowercase()
            .as_str()
        {
            "mmap" => BackendKind::Mmap,
            "cxl" => BackendKind::Cxl,
            "cxl-pgas" | "cxl_pgas" | "pgas" => BackendKind::CxlPgas,
            _ => BackendKind::Memory,
        };
        let data_dir = legofs_common::env_compat::var("LEGOFS_DATA_DIR").ok().map(PathBuf::from);
        let cxl_device = legofs_common::env_compat::var("LEGOFS_CXL_DEVICE").ok();
        let cxl_pool_size =
            parse_size(&legofs_common::env_compat::var("LEGOFS_CXL_POOL_SIZE").unwrap_or_else(|_| "1G".into()));
        let cxl_window_size_blocks = legofs_common::env_compat::var("LEGOFS_CXL_WINDOW_BLOCKS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(64);
        let cxl_max_windows = legofs_common::env_compat::var("LEGOFS_CXL_MAX_WINDOWS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1024);
        let cxl_map_alignment = legofs_common::env_compat::var("LEGOFS_CXL_MAP_ALIGNMENT")
            .ok()
            .map(|value| parse_size(&value))
            .map(|value| {
                usize::try_from(value)
                    .ok()
                    .filter(|value| *value > 0)
                    .unwrap_or_else(|| {
                        panic!("LEGOFS_CXL_MAP_ALIGNMENT must be a positive native-size value")
                    })
            })
            .unwrap_or(4096);
        let cxl_persist_mode = match legofs_common::env_compat::var("LEGOFS_CXL_PERSIST_MODE")
            .unwrap_or_else(|_| "msync".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "msync" => CxlPersistMode::Msync,
            "external" => CxlPersistMode::External,
            _ => panic!("LEGOFS_CXL_PERSIST_MODE must be msync or external"),
        };
        let cxl_persist_helper = legofs_common::env_compat::var("LEGOFS_CXL_PERSIST_HELPER")
            .ok()
            .map(PathBuf::from);
        let cxl_persist_timeout_ms = legofs_common::env_compat::var("LEGOFS_CXL_PERSIST_TIMEOUT_MS")
            .ok()
            .map(|value| {
                value.parse::<u64>().unwrap_or_else(|_| {
                    panic!("LEGOFS_CXL_PERSIST_TIMEOUT_MS must be an unsigned integer")
                })
            })
            .unwrap_or(DEFAULT_EXTERNAL_TIMEOUT_MS);
        assert!(
            (MIN_EXTERNAL_TIMEOUT_MS..=MAX_EXTERNAL_TIMEOUT_MS)
                .contains(&cxl_persist_timeout_ms),
            "LEGOFS_CXL_PERSIST_TIMEOUT_MS must be between {MIN_EXTERNAL_TIMEOUT_MS} and {MAX_EXTERNAL_TIMEOUT_MS}"
        );
        let cxl_persist_trace_path = legofs_common::env_compat::var("LEGOFS_CXL_PERSIST_TRACE")
            .ok()
            .map(PathBuf::from);
        let fabric_region_id = env_region_id("LEGOFS_FABRIC_REGION_ID");
        let fabric_region_size = legofs_common::env_compat::var("LEGOFS_FABRIC_REGION_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(0);
        let fabric_device = legofs_common::env_compat::var("LEGOFS_FABRIC_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let fabric_slot_size = legofs_common::env_compat::var("LEGOFS_FABRIC_SLOT_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(BLOCK_SIZE as u64);
        let staged_io = env_bool("LEGOFS_FABRIC_STAGED_IO", false);
        let batched_io = staged_io && env_bool("LEGOFS_FABRIC_BATCHED_IO", false);
        let lifecycle_device = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let lifecycle_device_required = env_bool_strict("LEGOFS_LIFECYCLE_DEVICE_REQUIRED", false);
        let lifecycle_direct_required = env_bool_strict("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", false);
        let lifecycle_regular_file_model =
            env_bool_strict("LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL", false);
        if lifecycle_regular_file_model
            && legofs_common::env_compat::var("LEGOFS_SERVING_TRANSPORT")
                .map(|value| !value.trim().eq_ignore_ascii_case("cxl"))
                .unwrap_or(true)
        {
            panic!("LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL requires CXL serving transport");
        }
        let lifecycle_direct_final =
            env_bool("LEGOFS_LIFECYCLE_DIRECT_FINAL", false) || lifecycle_direct_required;
        let lifecycle_direct_read_required =
            env_bool_strict("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED", false);
        let lifecycle_coherent_read_cache =
            env_bool_strict("LEGOFS_LIFECYCLE_COHERENT_READ_CACHE", false);
        let lifecycle_packed_small_segments =
            env_bool_strict("LEGOFS_LIFECYCLE_PACKED_SMALL_SEGMENTS", false);
        let lifecycle_small_segment_count = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_SMALL_SEGMENT_COUNT")
            .ok()
            .map(|value| {
                value.parse::<u32>().unwrap_or_else(|_| {
                    panic!("LEGOFS_LIFECYCLE_SMALL_SEGMENT_COUNT must be an unsigned integer")
                })
            })
            .unwrap_or(0);
        let lifecycle_durability_profile = match legofs_common::env_compat::var(
            "LEGOFS_LIFECYCLE_DURABILITY_PROFILE",
        )
        .unwrap_or_else(|_| "d_before_v".to_owned())
        .trim()
        .to_ascii_lowercase()
        .replace('-', "_")
        .as_str()
        {
            "d_before_v" => LifecycleDurabilityProfile::DBeforeV,
            "coherent_seal_no_writeback" => {
                LifecycleDurabilityProfile::CoherentSealNoWriteback
            }
            "coherent_seal_needs_writeback" => {
                LifecycleDurabilityProfile::CoherentSealNeedsWriteback
            }
            _ => panic!(
                "LEGOFS_LIFECYCLE_DURABILITY_PROFILE must be d_before_v, coherent_seal_no_writeback, or coherent_seal_needs_writeback"
            ),
        };
        let payload_persistence_owner = legofs_common::env_compat::var("LEGOFS_PAYLOAD_PERSISTENCE_OWNER")
            .ok()
            .map(|value| {
                PayloadPersistenceOwner::parse(&value).unwrap_or_else(|_| {
                    panic!(
                        "LEGOFS_PAYLOAD_PERSISTENCE_OWNER must be authority_bi_acquire, writer_receipt, placement_routed, or writer_before_visibility"
                    )
                })
            })
            .unwrap_or_else(|| PayloadPersistenceOwner::default_for(lifecycle_durability_profile));
        payload_persistence_owner
            .validate_for(lifecycle_durability_profile)
            .unwrap_or_else(|_| {
                panic!(
                    "payload persistence owner is incompatible with lifecycle durability profile"
                )
            });
        let lifecycle_direct_read = env_bool("LEGOFS_LIFECYCLE_DIRECT_READ", false)
            || lifecycle_direct_read_required
            || lifecycle_coherent_read_cache;
        assert!(
            !lifecycle_packed_small_segments
                || (lifecycle_small_segment_count != 0
                    && lifecycle_direct_final
                    && lifecycle_direct_read
                    && lifecycle_coherent_read_cache),
            "packed small segments require a non-zero segment count plus direct-final, direct-read, and coherent read cache"
        );
        assert!(
            lifecycle_durability_profile == LifecycleDurabilityProfile::DBeforeV
                || (lifecycle_direct_final
                    && lifecycle_direct_read
                    && lifecycle_coherent_read_cache),
            "V-before-D requires direct-final, direct-read, and coherent publication capabilities"
        );
        let lifecycle_blob = env_bool("LEGOFS_LIFECYCLE_BLOB", false)
            || lifecycle_direct_final
            || lifecycle_direct_read
            || lifecycle_device_required
            || lifecycle_device.is_some()
            || env_bool("LEGOFS_LIFECYCLE_DEFAULT_CUTOVER", false);
        let lifecycle_pool_size = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_POOL_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(256 * 1024 * 1024);
        let lifecycle_pool_offset = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_POOL_OFFSET")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(0);
        let lifecycle_region_size = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_REGION_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or_else(|| {
                lifecycle_pool_offset
                    .checked_add(lifecycle_pool_size)
                    .unwrap_or_else(|| panic!("lifecycle pool range overflows"))
            });
        assert!(
            lifecycle_pool_offset
                .checked_add(lifecycle_pool_size)
                .is_some_and(|end| end <= lifecycle_region_size),
            "LEGOFS lifecycle pool partition exceeds LEGOFS_LIFECYCLE_REGION_SIZE"
        );
        let lifecycle_max_extents = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_MAX_EXTENTS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(128);
        let lifecycle_clean_free_pool = env_bool_strict("LEGOFS_LIFECYCLE_CLEAN_FREE_POOL", false)
            || lifecycle_coherent_read_cache;
        let lifecycle_failpoints = env_bool("LEGOFS_LIFECYCLE_FAILPOINTS", false);
        let lifecycle_trace_path = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_TRACE")
            .ok()
            .map(PathBuf::from);
        let lifecycle_run_id = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_RUN_ID")
            .unwrap_or_else(|_| "legofs-lifecycle".to_owned());
        let persistent_cxl_g3_required = env_bool("LEGOFS_REQUIRE_PERSISTENT_CXL_G3", false);
        assert!(
            !(lifecycle_regular_file_model && persistent_cxl_g3_required),
            "regular-file CXL model cannot claim persistent CXL G3"
        );
        let persistent_cxl_g3_contract = legofs_common::env_compat::var("LEGOFS_PERSISTENT_CXL_G3_CONTRACT")
            .ok()
            .map(PathBuf::from);
        let root_uid = env_u32("LEGOFS_ROOT_UID", 0);
        let root_gid = env_u32("LEGOFS_ROOT_GID", 0);
        let root_mode = env_mode("LEGOFS_ROOT_MODE", 0o755);
        let snapshot_after = legofs_common::env_compat::var("LEGOFS_SNAPSHOT_EVERY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000);
        let wal_enabled = env_bool("LEGOFS_WAL", true) && !env_bool("LEGOFS_DISABLE_WAL", false);
        Self {
            backend_kind,
            data_dir,
            cxl_device,
            cxl_pool_size,
            cxl_window_size_blocks,
            cxl_max_windows,
            cxl_map_alignment,
            cxl_persist_mode,
            cxl_persist_helper,
            cxl_persist_timeout_ms,
            cxl_persist_trace_path,
            fabric_region_id,
            fabric_region_size,
            fabric_device,
            fabric_slot_size,
            staged_io,
            batched_io,
            lifecycle_blob,
            lifecycle_direct_final,
            lifecycle_direct_read,
            lifecycle_coherent_read_cache,
            lifecycle_packed_small_segments,
            lifecycle_small_segment_count,
            lifecycle_durability_profile,
            payload_persistence_owner,
            lifecycle_device,
            lifecycle_region_size,
            lifecycle_pool_offset,
            lifecycle_pool_size,
            lifecycle_max_extents,
            lifecycle_clean_free_pool,
            lifecycle_failpoints,
            lifecycle_trace_path,
            lifecycle_run_id,
            lifecycle_device_required,
            lifecycle_direct_required,
            lifecycle_direct_read_required,
            persistent_cxl_g3_required,
            persistent_cxl_g3_contract,
            root_uid,
            root_gid,
            root_mode,
            snapshot_after,
            wal_enabled,
        }
    }
}

const RETIRED_TRUSTED_DIRECT_MESSAGE: &str =
    "LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED: LEGOFS_TRUSTED_DIRECT_FINAL is retired; use LEGOFS_LIFECYCLE_DIRECT_REQUIRED and LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED";

fn validate_retired_trusted_direct_final(value: Option<&str>) -> Result<(), &'static str> {
    match value.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("0" | "false" | "no" | "off") => Ok(()),
        Some(_) => Err(RETIRED_TRUSTED_DIRECT_MESSAGE),
    }
}

/// Reject the retired whole-pool direct configuration before server-side I/O.
pub fn reject_retired_trusted_direct_final_from_env() -> Result<(), &'static str> {
    let value = match legofs_common::env_compat::var("LEGOFS_TRUSTED_DIRECT_FINAL") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(RETIRED_TRUSTED_DIRECT_MESSAGE);
        }
    };
    validate_retired_trusted_direct_final(value.as_deref())
}

fn env_bool(name: &str, default: bool) -> bool {
    match legofs_common::env_compat::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

fn env_bool_strict(name: &str, default: bool) -> bool {
    match legofs_common::env_compat::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => panic!("{name} must be a boolean"),
        },
        Err(_) => default,
    }
}

fn lifecycle_regular_file_model_enabled() -> bool {
    env_bool_strict("LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL", false)
}

fn required_direct_file_type_allowed(
    is_character_device: bool,
    is_regular_file: bool,
    required: bool,
    regular_file_model: bool,
) -> bool {
    !required || is_character_device || (regular_file_model && is_regular_file)
}

pub fn build_range_persist_provider(
    cfg: &ServerConfig,
) -> Result<Arc<dyn RangePersistProvider>, String> {
    let strict_trace = cfg.lifecycle_device_required
        || cfg.lifecycle_direct_required
        || cfg.lifecycle_direct_read_required
        || cfg.lifecycle_coherent_read_cache
        || cfg.cxl_persist_mode == CxlPersistMode::External;
    let trace = cfg
        .cxl_persist_trace_path
        .as_ref()
        .map(|path| RangePersistTrace::new(path, strict_trace).map(Arc::new))
        .transpose()
        .map_err(|error| format!("range persistence trace initialization failed: {error}"))?;
    match cfg.cxl_persist_mode {
        CxlPersistMode::Msync => MsyncRangePersistProvider::for_system_pages(trace)
            .map(|provider| Arc::new(provider) as Arc<dyn RangePersistProvider>)
            .map_err(|error| format!("msync persistence provider initialization failed: {error}")),
        CxlPersistMode::External => {
            let helper = cfg.cxl_persist_helper.as_ref().ok_or_else(|| {
                "LEGOFS_CXL_PERSIST_MODE=external requires LEGOFS_CXL_PERSIST_HELPER".to_owned()
            })?;
            ExternalCommandRangePersistProvider::new(
                helper,
                Duration::from_millis(cfg.cxl_persist_timeout_ms),
                trace,
            )
            .map(|provider| Arc::new(provider) as Arc<dyn RangePersistProvider>)
            .map_err(|error| format!("range persistence helper initialization failed: {error}"))
        }
    }
}

fn packed_v7_open_intent_from_env(
    cfg: &ServerConfig,
    region_size: u64,
    geometry: &CxlPoolGeometry,
) -> Result<CxlPoolOpenIntent, String> {
    let start_mode = legofs_common::env_compat::var("LEGOFS_START_MODE")
        .unwrap_or_else(|_| "genesis".to_owned())
        .trim()
        .to_ascii_lowercase();
    let evidence = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_FRESH_PROVISIONED")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    let generation = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_PROVISIONING_GENERATION").ok();
    match start_mode.as_str() {
        "clean_restart" => {
            if evidence.is_some() || generation.is_some() {
                return Err(
                    "clean_restart must not carry fresh layout-v7 provisioning authorization"
                        .to_owned(),
                );
            }
            Ok(CxlPoolOpenIntent::OpenExisting)
        }
        "genesis" => {
            if evidence.as_deref() != Some("functional_model_only") {
                return Err("layout-v7 genesis requires LEGOFS_LIFECYCLE_FRESH_PROVISIONED=functional_model_only".to_owned());
            }
            let generation = generation
                .ok_or_else(|| {
                    "layout-v7 genesis requires LEGOFS_LIFECYCLE_PROVISIONING_GENERATION".to_owned()
                })?
                .parse::<u64>()
                .map_err(|_| {
                    "LEGOFS_LIFECYCLE_PROVISIONING_GENERATION must be a non-zero unsigned integer"
                        .to_owned()
                })?;
            let authorization = CxlFreshPoolAuthorization::functional_model_only(
                generation,
                region_size,
                cfg.lifecycle_pool_offset,
                cfg.lifecycle_pool_size,
                geometry,
            )
            .map_err(|error| error.to_string())?;
            Ok(CxlPoolOpenIntent::FormatProvisionedFresh(authorization))
        }
        _ => Err("LEGOFS_START_MODE must be genesis or clean_restart".to_owned()),
    }
}

fn env_u32(name: &str, default: u32) -> u32 {
    match legofs_common::env_compat::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned 32-bit integer")),
        Err(_) => default,
    }
}

fn env_mode(name: &str, default: u32) -> u32 {
    match legofs_common::env_compat::var(name) {
        Ok(value) => {
            let digits = value.strip_prefix("0o").unwrap_or(&value);
            let mode = u32::from_str_radix(digits, 8)
                .unwrap_or_else(|_| panic!("{name} must be an octal mode"));
            assert!(mode <= 0o7777, "{name} exceeds the POSIX permission bits");
            mode
        }
        Err(_) => default,
    }
}

fn env_region_id(name: &str) -> Option<FabricRegionId> {
    let value = legofs_common::env_compat::var(name).ok()?;
    match value.parse() {
        Ok(region) => Some(region),
        Err(error) => {
            warn!("legofs: ignoring invalid {}: {}", name, error);
            None
        }
    }
}

fn parse_size(s: &str) -> u64 {
    let s = s.trim();
    if s.is_empty() {
        return 0;
    }
    let (num_part, suffix) = match s.chars().last() {
        Some(c) if c.is_ascii_alphabetic() => s.split_at(s.len() - 1),
        _ => (s, ""),
    };
    let n: u64 = num_part.parse().unwrap_or(0);
    match suffix.to_ascii_uppercase().as_str() {
        "K" => n * 1024,
        "M" => n * 1024 * 1024,
        "G" => n * 1024 * 1024 * 1024,
        "T" => n * 1024u64.pow(4),
        _ => n,
    }
}

fn derived_region_id_for_path(
    path: &std::path::Path,
    expected: Option<FabricRegionId>,
    label: &str,
) -> Option<FabricRegionId> {
    match FabricRegionId::derive_from_local_path(path) {
        Ok(derived) => {
            if let Some(expected) = expected {
                if expected != derived {
                    warn!(
                        "legofs: {} disabled because LEGOFS_FABRIC_REGION_ID {} does not match locally derived region {} for {}",
                        label,
                        expected,
                        derived,
                        path.display()
                    );
                    return None;
                }
            }
            Some(derived)
        }
        Err(error) => {
            warn!(
                "legofs: {} disabled because region identity could not be derived from {}: {}",
                label,
                path.display(),
                error
            );
            None
        }
    }
}

fn persistent_cxl_g3_candidate_paths(cfg: &ServerConfig) -> Vec<String> {
    let mut paths = Vec::new();
    if cfg.lifecycle_direct_final {
        if let Some(path) = &cfg.lifecycle_device {
            paths.push(path.clone());
        }
    }
    if matches!(cfg.backend_kind, BackendKind::Cxl) {
        if let Some(path) = &cfg.cxl_device {
            paths.push(path.clone());
        }
    }
    paths.sort();
    paths.dedup();
    paths
}

fn json_string<'a>(value: &'a serde_json::Value, field: &str) -> Result<&'a str, String> {
    value
        .get(field)
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("persistent CXL G3 contract missing non-empty {field}"))
}

fn reject_ambiguous_persistence_text(field: &str, value: &str) -> Result<(), String> {
    let lowered = value.to_ascii_lowercase();
    for rejected in [
        "volatile",
        "simulator",
        "file-backed",
        "file backed",
        "mmap",
        "tmpfs",
    ] {
        if lowered.contains(rejected) {
            return Err(format!(
                "persistent CXL G3 contract {field} is not a hardware persistence domain: {value}"
            ));
        }
    }
    Ok(())
}

fn validate_persistent_cxl_g3_contract(cfg: &ServerConfig) -> Result<(), String> {
    if !cfg.persistent_cxl_g3_required {
        return Ok(());
    }
    if matches!(cfg.backend_kind, BackendKind::CxlPgas) {
        return Err(
            "LEGOFS_REQUIRE_PERSISTENT_CXL_G3 rejects cxl-pgas/CXLMemSim simulator backends"
                .to_owned(),
        );
    }
    let candidate_paths = persistent_cxl_g3_candidate_paths(cfg);
    if candidate_paths.is_empty() {
        return Err(
            "LEGOFS_REQUIRE_PERSISTENT_CXL_G3 requires a selected CXL/DAX final-storage device"
                .to_owned(),
        );
    }
    let contract_path = cfg.persistent_cxl_g3_contract.as_ref().ok_or_else(|| {
        "LEGOFS_REQUIRE_PERSISTENT_CXL_G3 requires LEGOFS_PERSISTENT_CXL_G3_CONTRACT".to_owned()
    })?;
    let bytes = std::fs::read(contract_path).map_err(|error| {
        format!(
            "failed to read LEGOFS_PERSISTENT_CXL_G3_CONTRACT {}: {error}",
            contract_path.display()
        )
    })?;
    let contract: serde_json::Value = serde_json::from_slice(&bytes).map_err(|error| {
        format!(
            "invalid LEGOFS_PERSISTENT_CXL_G3_CONTRACT JSON {}: {error}",
            contract_path.display()
        )
    })?;
    if contract
        .get("schema_version")
        .and_then(|value| value.as_u64())
        != Some(1)
    {
        return Err("persistent CXL G3 contract requires schema_version=1".to_owned());
    }
    if json_string(&contract, "claim_id")? != "LEGOFS-PERSISTENT-CXL-G3" {
        return Err("persistent CXL G3 contract has wrong claim_id".to_owned());
    }
    if json_string(&contract, "guarantee_domain")? != "G3" {
        return Err("persistent CXL G3 contract must declare guarantee_domain=G3".to_owned());
    }
    let device_path = json_string(&contract, "device_path")?;
    if !candidate_paths
        .iter()
        .any(|candidate| paths_refer_to_same_object(candidate, device_path))
    {
        return Err(format!(
            "persistent CXL G3 contract device_path {device_path} does not match selected backend devices {:?}",
            candidate_paths
        ));
    }
    let metadata = std::fs::metadata(device_path).map_err(|error| {
        format!("persistent CXL G3 contract device_path {device_path} is not readable: {error}")
    })?;
    let file_type = metadata.file_type();
    if !(file_type.is_char_device() || file_type.is_block_device()) {
        return Err(format!(
            "persistent CXL G3 contract device_path {device_path} is not a DAX/PMEM character or block device"
        ));
    }
    let device_path_obj = Path::new(device_path);
    let path_text = device_path_obj.to_string_lossy();
    if !(path_text.starts_with("/dev/dax") || path_text.starts_with("/dev/pmem")) {
        return Err(format!(
            "persistent CXL G3 contract device_path {device_path} is not an accepted /dev/dax* or /dev/pmem* device"
        ));
    }
    for field in [
        "device_kind",
        "persistence_domain",
        "flush_fence_path",
        "failure_procedure",
    ] {
        let text = json_string(&contract, field)?;
        reject_ambiguous_persistence_text(field, text)?;
    }
    if contract
        .get("data_before_metadata_ordering")
        .and_then(|value| value.as_bool())
        != Some(true)
    {
        return Err(
            "persistent CXL G3 contract must set data_before_metadata_ordering=true".to_owned(),
        );
    }
    if contract
        .get("owner_approved_failure_domain_test")
        .and_then(|value| value.as_bool())
        != Some(true)
    {
        return Err(
            "persistent CXL G3 contract must record owner_approved_failure_domain_test=true"
                .to_owned(),
        );
    }
    Ok(())
}

fn staging_partition_ranges(
    region_size: u64,
    slot_size: u64,
) -> Option<(FabricPartitionRange, FabricPartitionRange)> {
    if slot_size == 0
        || slot_size > u64::from(u32::MAX)
        || !slot_size.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
    {
        return None;
    }
    let partition_length = (region_size / 2 / slot_size).checked_mul(slot_size)?;
    if partition_length < slot_size {
        return None;
    }
    let client_end = partition_length.checked_mul(2)?;
    if client_end > region_size {
        return None;
    }
    Some((
        FabricPartitionRange {
            offset: 0,
            length: partition_length,
        },
        FabricPartitionRange {
            offset: partition_length,
            length: partition_length,
        },
    ))
}

fn paths_refer_to_same_object(first: &str, second: &str) -> bool {
    use std::os::unix::fs::MetadataExt;

    if first == second {
        return true;
    }
    match (std::fs::metadata(first), std::fs::metadata(second)) {
        (Ok(first_meta), Ok(second_meta)) => {
            first_meta.dev() == second_meta.dev() && first_meta.ino() == second_meta.ino()
        }
        _ => match (std::fs::canonicalize(first), std::fs::canonicalize(second)) {
            (Ok(first_path), Ok(second_path)) => first_path == second_path,
            _ => false,
        },
    }
}

fn disable_staged_session(session: &mut FabricSession) {
    session.capabilities = session.capabilities
        & (FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
            | FabricCapabilities::LIFECYCLE_DIRECT_READ
            | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION
            | FabricCapabilities::DIRECT_METADATA_READ
            | FabricCapabilities::PACKED_SMALL_SEGMENTS
            | FabricCapabilities::AUTHORITY_BI_PERSIST
            | FabricCapabilities::WRITER_PERSIST_RECEIPT);
    session.client_partition = None;
    session.server_partition = None;
    session.staging_slot_size = 0;
}

fn fabric_session_evidence(session: &FabricSession) -> serde_json::Value {
    serde_json::json!({
        "schema_version": "legofs.fabric-session.v1",
        "session_id": session.session_id,
        "client_owner": session.client_owner,
        "protocol_version": session.protocol_version,
        "selected_region": session.selected_region.map(|region| region.to_string()),
        "trusted_local_path_present": session.trusted_local_path.is_some(),
        "capabilities": {
            "rpc_blob": session.capabilities.contains(FabricCapabilities::RPC_BLOB),
            "shared_region": session.capabilities.contains(FabricCapabilities::SHARED_REGION),
            "staged_io": session.capabilities.contains(FabricCapabilities::STAGED_IO),
            "retired_trusted_direct_final": session
                .capabilities
                .contains(FabricCapabilities::TRUSTED_DIRECT_FINAL),
            "lifecycle_blob": session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_BLOB),
            "lifecycle_direct_write": session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL),
            "lifecycle_direct_read": session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ),
        "direct_metadata_read": session
            .capabilities
            .contains(FabricCapabilities::DIRECT_METADATA_READ),
        "packed_small_segments": session
            .capabilities
            .contains(FabricCapabilities::PACKED_SMALL_SEGMENTS),
        "authority_bi_persist": session
            .capabilities
            .contains(FabricCapabilities::AUTHORITY_BI_PERSIST),
        "writer_persist_receipt": session
            .capabilities
            .contains(FabricCapabilities::WRITER_PERSIST_RECEIPT),
        },
    })
}

fn map_fabric_transfer_error(error: FabricTransferError) -> Error {
    match error {
        FabricTransferError::InvalidSession => Error::Invalid,
        FabricTransferError::Backend(error) => error,
        FabricTransferError::Lease(FabricLeaseError::NoSpace) => Error::NoSpace,
        FabricTransferError::Lease(FabricLeaseError::Poisoned)
        | FabricTransferError::Mapping(_)
        | FabricTransferError::ChecksumMismatch
        | FabricTransferError::ShortWrite => Error::Io,
        FabricTransferError::Lease(_) => Error::Invalid,
    }
}

fn next_server_epoch() -> u64 {
    let timestamp = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let nonce = SERVER_EPOCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let epoch = timestamp ^ (u64::from(std::process::id()) << 32) ^ nonce;
    epoch.max(1)
}

const DATA_DOMAIN_MARKER_FILE: &str = "data-domain.json";
const DATA_DOMAIN_MARKER_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum DataDomainOwner {
    Legacy,
    Migrating,
    Lifecycle,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct DataDomainMarker {
    version: u16,
    owner: DataDomainOwner,
    metadata_lsn: u64,
}

impl DataDomainMarker {
    fn new(owner: DataDomainOwner, metadata_lsn: u64) -> Self {
        Self {
            version: DATA_DOMAIN_MARKER_VERSION,
            owner,
            metadata_lsn,
        }
    }
}

fn data_domain_marker_path(data_dir: &std::path::Path) -> PathBuf {
    data_dir.join(DATA_DOMAIN_MARKER_FILE)
}

fn read_data_domain_marker(data_dir: &std::path::Path) -> Result<Option<DataDomainMarker>, Error> {
    let path = data_domain_marker_path(data_dir);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = std::fs::read(&path).map_err(|_| Error::Io)?;
    let marker: DataDomainMarker = serde_json::from_slice(&bytes).map_err(|_| Error::Io)?;
    if marker.version != DATA_DOMAIN_MARKER_VERSION {
        return Err(Error::Invalid);
    }
    Ok(Some(marker))
}

fn write_data_domain_marker(
    data_dir: &std::path::Path,
    owner: DataDomainOwner,
    metadata_lsn: u64,
) -> Result<(), Error> {
    let marker = DataDomainMarker::new(owner, metadata_lsn);
    let bytes = serde_json::to_vec_pretty(&marker).map_err(|_| Error::Io)?;
    atomic_write(data_domain_marker_path(data_dir), &bytes).map_err(|_| Error::Io)
}

fn prepare_legacy_data_domain(data_dir: &std::path::Path, metadata_lsn: u64) -> DataDomainOwner {
    match read_data_domain_marker(data_dir).expect("read data-domain marker") {
        None => {
            write_data_domain_marker(data_dir, DataDomainOwner::Legacy, metadata_lsn)
                .expect("write legacy data-domain marker");
            DataDomainOwner::Legacy
        }
        Some(marker) if marker.owner == DataDomainOwner::Legacy => DataDomainOwner::Legacy,
        Some(_) => panic!("lifecycle-owned data directory requires LEGOFS_LIFECYCLE_BLOB=1"),
    }
}

fn prepare_lifecycle_data_domain(
    data_dir: &std::path::Path,
    data_storage: &DashMapDataStorage,
    lifecycle: &LifecycleStore,
    entries: &[LifecycleNamespaceEntry],
    metadata_lsn: u64,
) -> Result<DataDomainOwner, Error> {
    let marker = read_data_domain_marker(data_dir)?;
    let needs_migration = match marker.as_ref().map(|marker| marker.owner) {
        None => data_storage.has_persistent_windows(),
        Some(DataDomainOwner::Legacy | DataDomainOwner::Migrating) => true,
        Some(DataDomainOwner::Lifecycle) => {
            for entry in entries {
                if entry.size == 0 || !data_storage.has_persistent_windows_for_path(&entry.name) {
                    continue;
                }
                if !lifecycle.published_prefix_covers(entry.file_id, entry.size)? {
                    return Err(Error::Invalid);
                }
            }
            false
        }
    };
    if !needs_migration {
        if marker.is_none() {
            write_data_domain_marker(data_dir, DataDomainOwner::Lifecycle, metadata_lsn)?;
        }
        return Ok(DataDomainOwner::Lifecycle);
    }

    write_data_domain_marker(data_dir, DataDomainOwner::Migrating, metadata_lsn)?;
    migrate_legacy_data_to_lifecycle(data_storage, lifecycle, entries)?;
    write_data_domain_marker(data_dir, DataDomainOwner::Lifecycle, metadata_lsn)?;
    Ok(DataDomainOwner::Lifecycle)
}

fn migrate_legacy_data_to_lifecycle(
    data_storage: &DashMapDataStorage,
    lifecycle: &LifecycleStore,
    entries: &[LifecycleNamespaceEntry],
) -> Result<(), Error> {
    for entry in entries {
        lifecycle.ensure_file(entry.file_id, entry.name.clone())?;
        let mut offset = 0usize;
        let size = usize::try_from(entry.size).map_err(|_| Error::Invalid)?;
        while offset < size {
            let copy_len = (size - offset).min(BLOCK_SIZE);
            let legacy = data_storage.read_logical_range(&entry.name, offset, copy_len)?;
            let mut full_range = vec![0u8; BLOCK_SIZE];
            full_range[..legacy.len()].copy_from_slice(&legacy);
            let range = LogicalRange::new(offset as u64, BLOCK_SIZE as u32)?;
            if let Ok(existing) = lifecycle.read(entry.file_id, range) {
                if existing.data == full_range {
                    offset = offset.checked_add(copy_len).ok_or(Error::Invalid)?;
                    continue;
                }
            }
            if full_range.iter().all(|byte| *byte == 0) {
                offset = offset.checked_add(copy_len).ok_or(Error::Invalid)?;
                continue;
            }
            let generation = lifecycle.range_generation(entry.file_id, range)?;
            let op_id = lifecycle
                .grant_operation_ids(LIFECYCLE_RECOVERY_OWNER, 1)?
                .first;
            let result = lifecycle.reserve(LifecycleReserveRequest {
                op_id,
                owner: LIFECYCLE_RECOVERY_OWNER,
                file_id: entry.file_id,
                range,
                precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                failpoint: None,
            })?;
            let lease = result.lease().ok_or(Error::Io)?;
            let prepared = lifecycle.prepare(lease, None)?;
            if prepared.status.is_terminal() {
                return Err(Error::Io);
            }
            lifecycle.store_blob(lease, 0, &full_range, None)?;
            lifecycle.persist(lease, None)?;
            lifecycle.commit(lease, fabric_checksum(&full_range), None)?;
            let published = lifecycle.publish(lease, None)?;
            if published.status != LifecycleOperationStatus::Success {
                return Err(Error::Io);
            }
            offset = offset.checked_add(copy_len).ok_or(Error::Invalid)?;
        }
    }
    Ok(())
}

fn lifecycle_namespace_entries_from_storage(
    metadata_storage: &DashMapMetadataStorage<RWLockMetadataWrapper>,
) -> Result<Vec<LifecycleNamespaceEntry>, Error> {
    metadata_storage
        .snapshot()
        .entries
        .into_iter()
        .filter(|entry| {
            entry.metadata.home_authority.is_none()
                && !entry.metadata.is_dir()
                && !entry.metadata.is_symlink()
        })
        .map(|entry| {
            Ok(LifecycleNamespaceEntry {
                file_id: entry.metadata.ino,
                name: entry.path,
                size: u64::try_from(entry.metadata.size).map_err(|_| Error::Invalid)?,
                mtime: entry.metadata.mtime,
                ctime: entry.metadata.ctime,
            })
        })
        .collect()
}

fn lifecycle_file_exists_for_recovery(
    lifecycle: &LifecycleStore,
    file_id: u64,
) -> Result<bool, Error> {
    match lifecycle.file_info(file_id) {
        Ok(info) => Ok(info.exists),
        Err(Error::NotFound) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Replay the metadata operations that change lifecycle-owned identities,
/// extents, or file attributes. At restart no open descriptions survive, so
/// a final unlink can retire immediately.
fn apply_recovered_lifecycle_record(
    lifecycle: &LifecycleStore,
    record: &WalRecord,
) -> Result<(), Error> {
    if record.lsn <= lifecycle.metadata_lsn() {
        return Ok(());
    }
    let mut watermark_committed = false;
    match &record.op {
        MetaOp::Create { path, metadata }
            if metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink() =>
        {
            lifecycle.ensure_file_at_metadata_lsn(metadata.ino, path.clone(), record.lsn)?;
            watermark_committed = true;
        }
        MetaOp::SetMetadata { metadata, .. } | MetaOp::SetInodeMetadata { metadata, .. }
            if metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink()
                && lifecycle_file_exists_for_recovery(lifecycle, metadata.ino)? =>
        {
            lifecycle.update_file_attributes_at_metadata_lsn(
                metadata.ino,
                LifecycleFileAttributes {
                    size: u64::try_from(metadata.size).map_err(|_| Error::Invalid)?,
                    mtime: metadata.mtime,
                    ctime: metadata.ctime,
                },
                record.lsn,
            )?;
            watermark_committed = true;
        }
        MetaOp::TruncateWithMetadata { metadata, .. }
        | MetaOp::TruncateInodeWithMetadata { metadata, .. }
            if metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink()
                && lifecycle_file_exists_for_recovery(lifecycle, metadata.ino)? =>
        {
            lifecycle.truncate_file_at_metadata_lsn(
                metadata.ino,
                LifecycleFileAttributes {
                    size: u64::try_from(metadata.size).map_err(|_| Error::Invalid)?,
                    mtime: metadata.mtime,
                    ctime: metadata.ctime,
                },
                record.lsn,
            )?;
            watermark_committed = true;
        }
        MetaOp::RemoveWithMetadata { metadata, .. }
            if metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink()
                && metadata.nlink <= 1
                && lifecycle_file_exists_for_recovery(lifecycle, metadata.ino)? =>
        {
            lifecycle.unlink_file_at_metadata_lsn(metadata.ino, record.lsn)?;
            watermark_committed = true;
        }
        MetaOp::DetachNamespace { metadata, .. } | MetaOp::RemoveInode { metadata, .. }
            if metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink()
                && metadata.nlink == 0
                && lifecycle_file_exists_for_recovery(lifecycle, metadata.ino)? =>
        {
            lifecycle.unlink_file_at_metadata_lsn(metadata.ino, record.lsn)?;
            watermark_committed = true;
        }
        MetaOp::RenameWithMetadata {
            from,
            to,
            flags,
            source,
            replaced,
        } => {
            const RENAME_EXCHANGE: u32 = 2;
            if source.home_authority.is_none()
                && !source.is_dir()
                && !source.is_symlink()
                && lifecycle_file_exists_for_recovery(lifecycle, source.ino)?
            {
                lifecycle.rename_file(source.ino, to.clone())?;
            }
            if flags & RENAME_EXCHANGE != 0 {
                if let Some(peer) = replaced {
                    if peer.home_authority.is_none()
                        && !peer.is_dir()
                        && !peer.is_symlink()
                        && lifecycle_file_exists_for_recovery(lifecycle, peer.ino)?
                    {
                        lifecycle.rename_file(peer.ino, from.clone())?;
                    }
                }
            } else if let Some(old_destination) = replaced {
                if old_destination.home_authority.is_none()
                    && old_destination.ino != source.ino
                    && !old_destination.is_dir()
                    && !old_destination.is_symlink()
                    && old_destination.nlink <= 1
                    && lifecycle_file_exists_for_recovery(lifecycle, old_destination.ino)?
                {
                    lifecycle.unlink_file(old_destination.ino)?;
                }
            }
        }
        _ => {}
    }
    if watermark_committed {
        Ok(())
    } else {
        lifecycle.advance_metadata_lsn(record.lsn)
    }
}

fn project_lifecycle_attributes(
    metadata_storage: &DashMapMetadataStorage<RWLockMetadataWrapper>,
    lifecycle: &LifecycleStore,
    entries: &[LifecycleNamespaceEntry],
) -> Result<(), Error> {
    let mut attributes = BTreeMap::new();
    for entry in entries {
        let info = lifecycle.file_info(entry.file_id)?;
        if info.exists {
            if let Some(value) = info.attributes {
                attributes.insert(
                    entry.file_id,
                    (
                        usize::try_from(value.size).map_err(|_| Error::Invalid)?,
                        value.mtime,
                        value.ctime,
                    ),
                );
            }
        }
    }
    let attributes = attributes
        .into_iter()
        .map(|(file_id, (size, mtime, ctime))| (file_id, size, mtime, ctime))
        .collect::<Vec<_>>();
    metadata_storage.project_file_attributes_by_inode(&attributes)
}

type LifecycleAdmissionKey = (u64, LogicalRange);

#[derive(Default)]
struct LifecycleWriteAdmission {
    state: Mutex<LifecycleWriteAdmissionState>,
}

#[derive(Default)]
struct LifecycleWriteAdmissionState {
    gates: HashMap<LifecycleAdmissionKey, Arc<tokio::sync::Mutex<()>>>,
    active: HashMap<u64, ActiveLifecycleWrite>,
}

struct ActiveLifecycleWrite {
    owner: u64,
    key: LifecycleAdmissionKey,
    _gate: Arc<tokio::sync::Mutex<()>>,
    _permit: tokio::sync::OwnedMutexGuard<()>,
}

impl LifecycleWriteAdmission {
    async fn acquire(&self, request: &LifecycleReserveRequest) -> Result<(), Error> {
        if request.op_id == 0 || request.owner == 0 || request.file_id == 0 {
            return Err(Error::Invalid);
        }
        let key = (request.file_id, request.range);
        let gate = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(active) = state.active.get(&request.op_id) {
                return if active.owner == request.owner && active.key == key {
                    Ok(())
                } else {
                    Err(Error::Invalid)
                };
            }
            state
                .gates
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };

        // Tokio mutex waiters are FIFO. Waiting happens on an async executor,
        // never on the single lifecycle storage worker.
        let permit = gate.clone().lock_owned().await;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(active) = state.active.get(&request.op_id) {
            return if active.owner == request.owner && active.key == key {
                Ok(())
            } else {
                Err(Error::Invalid)
            };
        }
        state.active.insert(
            request.op_id,
            ActiveLifecycleWrite {
                owner: request.owner,
                key,
                _gate: gate,
                _permit: permit,
            },
        );
        Ok(())
    }

    fn release_operation(&self, op_id: u64) -> bool {
        let active = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .remove(&op_id);
        let Some(active) = active else {
            return false;
        };
        let key = active.key;
        drop(active);

        // Drop idle keys so the admission table follows active/queued ranges
        // instead of every range ever written.
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let unused = state
            .gates
            .get(&key)
            .is_some_and(|gate| Arc::strong_count(gate) == 1);
        if unused {
            state.gates.remove(&key);
        }
        true
    }

    fn release_owner(&self, owner: u64) {
        let operation_ids: Vec<u64> = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .iter()
            .filter_map(|(op_id, active)| (active.owner == owner).then_some(*op_id))
            .collect();
        for op_id in operation_ids {
            self.release_operation(op_id);
        }
    }

    fn release_range(&self, file_id: u64, range: LogicalRange) {
        let operation_ids: Vec<u64> = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .iter()
            .filter_map(|(op_id, active)| (active.key == (file_id, range)).then_some(*op_id))
            .collect();
        for op_id in operation_ids {
            self.release_operation(op_id);
        }
    }

    fn release_file(&self, file_id: u64) {
        let operation_ids: Vec<u64> = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .iter()
            .filter_map(|(op_id, active)| (active.key.0 == file_id).then_some(*op_id))
            .collect();
        for op_id in operation_ids {
            self.release_operation(op_id);
        }
    }

    #[cfg(test)]
    fn active_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .len()
    }
}

pub(crate) trait DirectOfdPinInspector: Send + Sync {
    fn active_local_pins(&self) -> Result<HashSet<u64>, Error>;

    fn validate_live_pin(
        &self,
        _lane_id: u32,
        _session_generation: u64,
        _lane_generation: u64,
        _owner: u64,
        _ofd_id: u64,
        _file: FileId,
        _slot_index: u32,
        _slot_generation: u64,
    ) -> Result<bool, Error> {
        Ok(false)
    }
}

struct LegofsServerInner {
    metadata_storage: DashMapMetadataStorage<RWLockMetadataWrapper>,
    data_storage: DashMapDataStorage,
    lifecycle_store: Option<Arc<LifecycleStore>>,
    storage_executor: Option<StorageExecutor>,
    data_domain: DataDomainOwner,
    backend: Arc<dyn BlockBackend>,
    op_counter: AtomicUsize,
    snapshot_after: usize,
    data_dir: Option<PathBuf>,
    /// Readers are semantic publication groups; the sole writer is a
    /// recovery/checkpoint cut. This is never held per payload cacheline or
    /// per syscall, only around one already-coalesced authority mutation.
    durability_publication: RwLock<()>,
    namespace_layout: Mutex<()>,
    fabric_offer: FabricServerOffer,
    fabric_staging_device: Option<PathBuf>,
    fabric_staging_session: Mutex<Option<Arc<ServerStagingSession>>>,
    fabric_counters: FabricPathCounters,
    lifecycle_write_admission: LifecycleWriteAdmission,
    lifecycle_write_group: tokio::sync::Mutex<LifecycleWriteGroupState>,
    lifecycle_create_group: tokio::sync::Mutex<LifecycleCreateGroupState>,
    lifecycle_remove_group: tokio::sync::Mutex<LifecycleRemoveGroupState>,
    lifecycle_durability: LifecycleDurabilityCoordinator,
    visibility_durability: Arc<VisibilityDurabilityCounters>,
    locks: LockManager,
    opens: OpenSet,
    authority_control: Mutex<Option<AuthorityControl>>,
    direct_metadata: RwLock<Option<Arc<CxlDirectMetadataStore>>>,
    direct_ofd_pins: RwLock<Option<Arc<dyn DirectOfdPinInspector>>>,
    pending_direct_ofd_reclaims: Mutex<BTreeSet<u64>>,
    /// A release-table observation is only a doorbell. The CXL progress loop
    /// must never run the corresponding namespace/lifecycle reclaim inline:
    /// reclaim may wait for a real durability dependency, while that same
    /// progress loop is the only path by which writer receipts arrive.
    /// These bits provide one bounded, sticky storage-executor job.
    direct_ofd_reap_requested: AtomicBool,
    direct_ofd_reap_scheduled: AtomicBool,
}

#[derive(Clone)]
struct AuthorityControl {
    authority_id: u32,
    mesh: Option<Arc<AuthorityMesh>>,
    transactions: Arc<AuthorityTransactionStore>,
    next_transaction: Arc<AtomicU64>,
    namespace_publications: Arc<RwLock<NamespacePublicationIndex>>,
}

#[derive(Clone)]
struct IndexedDentryPublication {
    txid: TxId,
    mutation_digest: [u8; 32],
    coordinator_marker: TxnRef,
    publication: DentryPublication,
}

#[derive(Clone)]
struct IndexedInodePublication {
    txid: TxId,
    mutation_digest: [u8; 32],
    coordinator_marker: TxnRef,
    publication: legofs_common::serving_transport::internal::InodePublication,
}

#[derive(Default)]
struct NamespacePublicationIndex {
    dentries: HashMap<String, IndexedDentryPublication>,
    inodes: HashMap<FileId, IndexedInodePublication>,
    directory_members: HashMap<String, HashSet<String>>,
}

impl NamespacePublicationIndex {
    fn insert(
        &mut self,
        txid: TxId,
        mutation_digest: [u8; 32],
        coordinator_marker: TxnRef,
        dentries: &[(String, DentryPublication)],
        inodes: &[legofs_common::serving_transport::internal::InodePublication],
    ) -> Result<(), Error> {
        if dentries.iter().any(|(path, _)| {
            self.dentries
                .get(path)
                .is_some_and(|existing| existing.txid != txid)
        }) || inodes.iter().any(|entry| {
            self.inodes
                .get(&entry.file)
                .is_some_and(|existing| existing.txid != txid)
        }) {
            return Err(Error::Invalid);
        }
        for (path, entry) in dentries {
            let (parent, _) = parent_path_and_name(path)?;
            self.directory_members
                .entry(parent.to_owned())
                .or_default()
                .insert(path.clone());
            self.dentries.insert(
                path.clone(),
                IndexedDentryPublication {
                    txid,
                    mutation_digest,
                    coordinator_marker,
                    publication: entry.clone(),
                },
            );
        }
        for entry in inodes {
            self.inodes.insert(
                entry.file,
                IndexedInodePublication {
                    txid,
                    mutation_digest,
                    coordinator_marker,
                    publication: *entry,
                },
            );
        }
        Ok(())
    }

    fn remove_transaction(&mut self, txid: TxId) {
        let removed = self
            .dentries
            .iter()
            .filter_map(|(path, entry)| (entry.txid == txid).then_some(path.clone()))
            .collect::<Vec<_>>();
        self.dentries.retain(|_, entry| entry.txid != txid);
        for path in removed {
            if let Ok((parent, _)) = parent_path_and_name(&path) {
                if let Some(members) = self.directory_members.get_mut(parent) {
                    members.remove(&path);
                    if members.is_empty() {
                        self.directory_members.remove(parent);
                    }
                }
            }
        }
        self.inodes.retain(|_, entry| entry.txid != txid);
    }
}

struct LifecycleWriteGroupRequest {
    cred: Cred,
    file_id: u64,
    new_file_size: Option<usize>,
    dirty_bytes: usize,
    items: Vec<LifecycleDirectWriteBatchItem>,
    publication_identities: Vec<(u64, PayloadPublicationIdentity)>,
}

type DirectWriteRingExpectation = (DirectWriteDeltaBody, LifecycleDirectWriteBatchItem);

fn prepare_direct_write_ring_groups(
    lane_id: u32,
    lane_generation: u64,
    records: &[DirectWriteRingRecord],
) -> RPCResult<(
    Vec<LifecycleWriteGroupRequest>,
    Vec<Vec<DirectWriteRingExpectation>>,
)> {
    if records.is_empty() || records.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
        return Err(Error::Invalid);
    }
    let mut requests: Vec<LifecycleWriteGroupRequest> = Vec::new();
    let mut expected: Vec<Vec<DirectWriteRingExpectation>> = Vec::new();
    for record in records {
        let body = record.body;
        let item = body.lifecycle_item().map_err(|_| Error::Invalid)?;
        let dirty_bytes = usize::try_from(body.dirty_span.length).map_err(|_| Error::Invalid)?;
        let new_file_size = (body.new_file_size != 0)
            .then(|| usize::try_from(body.new_file_size).map_err(|_| Error::Invalid))
            .transpose()?;
        let publication_identity = PayloadPublicationIdentity::DirectWriteRing {
            lane_id,
            lane_generation,
            record_sequence: record.sequence,
        };
        let append = requests.last().is_some_and(|request| {
            request.file_id == body.file.local_ino
                && request.cred.uid == record.cred_uid
                && request.cred.gid == record.cred_gid
        });
        if append {
            let request = requests.last_mut().expect("checked last request");
            request.dirty_bytes = request
                .dirty_bytes
                .checked_add(dirty_bytes)
                .ok_or(Error::Invalid)?;
            if let Some(size) = new_file_size {
                request.new_file_size = Some(request.new_file_size.unwrap_or(0).max(size));
            }
            request.items.push(item.clone());
            request
                .publication_identities
                .push((item.request.op_id, publication_identity));
            expected
                .last_mut()
                .expect("request and expectation are paired")
                .push((body, item));
        } else {
            requests.push(LifecycleWriteGroupRequest {
                cred: Cred {
                    uid: record.cred_uid,
                    gid: record.cred_gid,
                    groups: Vec::new(),
                },
                file_id: body.file.local_ino,
                new_file_size,
                dirty_bytes,
                items: vec![item.clone()],
                publication_identities: vec![(item.request.op_id, publication_identity)],
            });
            expected.push(vec![(body, item)]);
        }
    }
    Ok((requests, expected))
}

/// Constant-space stage timing; Drop also emits the completed stages when a
/// storage operation fails early. Values are disjoint wall-time intervals.
struct LifecycleGroupTiming {
    kind: &'static str,
    requests: usize,
    started: Instant,
    previous: Instant,
    stages: [(&'static str, u128); 12],
    count: usize,
}

impl LifecycleGroupTiming {
    fn new(kind: &'static str, requests: usize) -> Self {
        let started = Instant::now();
        Self {
            kind,
            requests,
            started,
            previous: started,
            stages: [("", 0); 12],
            count: 0,
        }
    }
    fn mark(&mut self, name: &'static str) {
        let now = Instant::now();
        if self.count < self.stages.len() {
            self.stages[self.count] = (name, now.duration_since(self.previous).as_nanos());
            self.count += 1;
        }
        self.previous = now;
    }
}

impl Drop for LifecycleGroupTiming {
    fn drop(&mut self) {
        if self.started.elapsed().as_millis() >= 100 {
            self.mark("finish");
            eprintln!(
                "LEGOFS_LIFECYCLE_STATE_TIMING kind={} requests={} total_ns={} stages_ns={:?}",
                self.kind,
                self.requests,
                self.started.elapsed().as_nanos(),
                &self.stages[..self.count]
            );
        }
    }
}

struct LifecycleWriteGroupEntry {
    request: LifecycleWriteGroupRequest,
    reply: tokio::sync::oneshot::Sender<RPCResult<Vec<LifecycleDirectWriteOutcome>>>,
    enqueued_at: Instant,
}

#[derive(Default)]
struct LifecycleWriteGroupState {
    leader_active: bool,
    pending: VecDeque<LifecycleWriteGroupEntry>,
}

struct LifecycleCreateGroupRequest {
    cred: Cred,
    path: String,
    metadata: Metadata,
    open_pin: Option<LifecycleCreateOpenPin>,
}

#[derive(Clone, Copy)]
struct LifecycleCreateOpenPin {
    owner: u64,
    ofd_id: u64,
}

struct LifecycleCreateGroupEntry {
    request: LifecycleCreateGroupRequest,
    reply: tokio::sync::oneshot::Sender<RPCResult<Metadata>>,
    enqueued_at: Instant,
}

#[derive(Default)]
struct LifecycleCreateGroupState {
    leader_active: bool,
    pending: VecDeque<LifecycleCreateGroupEntry>,
}

struct LifecycleRemoveGroupRequest {
    cred: Cred,
    path: String,
}

struct LifecycleRemoveGroupEntry {
    request: LifecycleRemoveGroupRequest,
    reply: tokio::sync::oneshot::Sender<RPCResult<()>>,
    enqueued_at: Instant,
}

#[derive(Default)]
struct LifecycleRemoveGroupState {
    leader_active: bool,
    pending: VecDeque<LifecycleRemoveGroupEntry>,
}

struct VisibilityDurabilityCounters {
    provider_profile: LifecycleDurabilityProfile,
    logical_mutations: AtomicU64,
    published_v: AtomicU64,
    durable_d: AtomicU64,
    visible_sequence: AtomicU64,
    durable_sequence: AtomicU64,
    max_v_to_d_lag: AtomicU64,
    foreground_d_waits: AtomicU64,
    foreground_d_wait_ns: AtomicU64,
    semantic_batches: AtomicU64,
    semantic_batch_operations: AtomicU64,
    semantic_batch_bytes: AtomicU64,
    persistence_batches: AtomicU64,
    persistence_batch_operations: AtomicU64,
    persistence_metadata_records: AtomicU64,
    persistence_metadata_bytes: AtomicU64,
    persistence_worker_ns: AtomicU64,
    persistence_worker_metadata_ns: AtomicU64,
    persistence_worker_lifecycle_ns: AtomicU64,
    dependency_closure_waits: AtomicU64,
    dependency_closure_wait_ns: AtomicU64,
}

impl VisibilityDurabilityCounters {
    fn new(provider_profile: LifecycleDurabilityProfile) -> Self {
        Self {
            provider_profile,
            logical_mutations: AtomicU64::new(0),
            published_v: AtomicU64::new(0),
            durable_d: AtomicU64::new(0),
            visible_sequence: AtomicU64::new(0),
            durable_sequence: AtomicU64::new(0),
            max_v_to_d_lag: AtomicU64::new(0),
            foreground_d_waits: AtomicU64::new(0),
            foreground_d_wait_ns: AtomicU64::new(0),
            semantic_batches: AtomicU64::new(0),
            semantic_batch_operations: AtomicU64::new(0),
            semantic_batch_bytes: AtomicU64::new(0),
            persistence_batches: AtomicU64::new(0),
            persistence_batch_operations: AtomicU64::new(0),
            persistence_metadata_records: AtomicU64::new(0),
            persistence_metadata_bytes: AtomicU64::new(0),
            persistence_worker_ns: AtomicU64::new(0),
            persistence_worker_metadata_ns: AtomicU64::new(0),
            persistence_worker_lifecycle_ns: AtomicU64::new(0),
            dependency_closure_waits: AtomicU64::new(0),
            dependency_closure_wait_ns: AtomicU64::new(0),
        }
    }

    fn record_d_before_v_batch(&self, operations: usize, bytes: usize) -> u64 {
        if operations == 0 {
            return self.visible_sequence.load(Ordering::Acquire);
        }
        let operations = operations as u64;
        self.logical_mutations
            .fetch_add(operations, Ordering::Relaxed);
        // This increment intentionally records D before V. A later provider-
        // gated profile will use separate seal, publish and durable-worker
        // transitions instead of calling this compatibility helper.
        self.durable_d.fetch_add(operations, Ordering::Release);
        self.durable_sequence
            .fetch_add(operations, Ordering::Release);
        self.published_v.fetch_add(operations, Ordering::Release);
        let target = self
            .visible_sequence
            .fetch_add(operations, Ordering::AcqRel)
            .saturating_add(operations);
        self.semantic_batches.fetch_add(1, Ordering::Relaxed);
        self.semantic_batch_operations
            .fetch_add(operations, Ordering::Relaxed);
        self.semantic_batch_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        target
    }

    fn record_v_before_d_batch(&self, operations: usize, bytes: usize) -> u64 {
        if operations == 0 {
            return self.visible_sequence.load(Ordering::Acquire);
        }
        let operations = operations as u64;
        self.logical_mutations
            .fetch_add(operations, Ordering::Relaxed);
        self.published_v.fetch_add(operations, Ordering::Release);
        let target = self
            .visible_sequence
            .fetch_add(operations, Ordering::AcqRel)
            .saturating_add(operations);
        let lag = target.saturating_sub(self.durable_sequence.load(Ordering::Acquire));
        self.max_v_to_d_lag.fetch_max(lag, Ordering::Relaxed);
        self.semantic_batches.fetch_add(1, Ordering::Relaxed);
        self.semantic_batch_operations
            .fetch_add(operations, Ordering::Relaxed);
        self.semantic_batch_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        target
    }

    fn record_durable_prefix(&self, target: u64) {
        let previous = self.durable_sequence.load(Ordering::Acquire);
        if target <= previous {
            return;
        }
        self.durable_d
            .fetch_add(target.saturating_sub(previous), Ordering::Release);
        self.durable_sequence.store(target, Ordering::Release);
    }

    fn record_persistence_batch(
        &self,
        operations: u64,
        metadata_records: u64,
        metadata_bytes: u64,
        worker_ns: u64,
        metadata_ns: u64,
        lifecycle_ns: u64,
    ) {
        self.persistence_batches.fetch_add(1, Ordering::Relaxed);
        self.persistence_batch_operations
            .fetch_add(operations, Ordering::Relaxed);
        self.persistence_metadata_records
            .fetch_add(metadata_records, Ordering::Relaxed);
        self.persistence_metadata_bytes
            .fetch_add(metadata_bytes, Ordering::Relaxed);
        self.persistence_worker_ns
            .fetch_add(worker_ns, Ordering::Relaxed);
        self.persistence_worker_metadata_ns
            .fetch_add(metadata_ns, Ordering::Relaxed);
        self.persistence_worker_lifecycle_ns
            .fetch_add(lifecycle_ns, Ordering::Relaxed);
    }

    fn record_foreground_d_wait(&self, elapsed: Duration) {
        let elapsed_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.foreground_d_waits.fetch_add(1, Ordering::Relaxed);
        self.foreground_d_wait_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        // In the compatibility profile each successful syscall waits for its
        // complete local durability dependency closure before V is returned.
        self.dependency_closure_waits
            .fetch_add(1, Ordering::Relaxed);
        self.dependency_closure_wait_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
    }

    fn snapshot(&self) -> LifecycleVisibilityDurabilityAudit {
        let visible_sequence = self.visible_sequence.load(Ordering::Acquire);
        let durable_sequence = self.durable_sequence.load(Ordering::Acquire);
        LifecycleVisibilityDurabilityAudit {
            provider_profile: self.provider_profile,
            logical_mutations: self.logical_mutations.load(Ordering::Relaxed),
            published_v: self.published_v.load(Ordering::Acquire),
            durable_d: self.durable_d.load(Ordering::Acquire),
            visible_sequence,
            durable_sequence,
            v_to_d_lag: visible_sequence.saturating_sub(durable_sequence),
            max_v_to_d_lag: self.max_v_to_d_lag.load(Ordering::Relaxed),
            foreground_d_waits: self.foreground_d_waits.load(Ordering::Relaxed),
            foreground_d_wait_ns: self.foreground_d_wait_ns.load(Ordering::Relaxed),
            semantic_batches: self.semantic_batches.load(Ordering::Relaxed),
            semantic_batch_operations: self.semantic_batch_operations.load(Ordering::Relaxed),
            semantic_batch_bytes: self.semantic_batch_bytes.load(Ordering::Relaxed),
            persistence_batches: self.persistence_batches.load(Ordering::Relaxed),
            persistence_batch_operations: self.persistence_batch_operations.load(Ordering::Relaxed),
            persistence_metadata_records: self.persistence_metadata_records.load(Ordering::Relaxed),
            persistence_metadata_bytes: self.persistence_metadata_bytes.load(Ordering::Relaxed),
            persistence_worker_ns: self.persistence_worker_ns.load(Ordering::Relaxed),
            persistence_worker_metadata_ns: self
                .persistence_worker_metadata_ns
                .load(Ordering::Relaxed),
            persistence_worker_lifecycle_ns: self
                .persistence_worker_lifecycle_ns
                .load(Ordering::Relaxed),
            dependency_closure_waits: self.dependency_closure_waits.load(Ordering::Relaxed),
            dependency_closure_wait_ns: self.dependency_closure_wait_ns.load(Ordering::Relaxed),
            ..LifecycleVisibilityDurabilityAudit::default()
        }
    }
}

impl Default for VisibilityDurabilityCounters {
    fn default() -> Self {
        Self::new(LifecycleDurabilityProfile::DBeforeV)
    }
}

const LIFECYCLE_DURABILITY_BATCH_MUTATIONS: u64 = 64;

#[derive(Default)]
struct LifecycleDurabilityState {
    file_visible_sequences: HashMap<u64, u64>,
    forced_target: u64,
    flush_in_flight: bool,
    receipt_progress_pending: bool,
    failed: bool,
}

/// Authority-local persistence coordinator. Ordinary coherent publications
/// only advance V. A bounded mutation threshold or an explicit fsync/sync
/// dependency wakes one dedicated persistence worker, which collapses the
/// complete visible suffix into one lifecycle-state log barrier.
struct LifecycleDurabilityCoordinator {
    profile: LifecycleDurabilityProfile,
    counters: Arc<VisibilityDurabilityCounters>,
    state: Arc<Mutex<LifecycleDurabilityState>>,
    state_changed: Arc<std::sync::Condvar>,
    wake: Option<std::sync::mpsc::SyncSender<()>>,
    durable_watch: tokio::sync::watch::Sender<u64>,
    layout_publisher: Arc<RwLock<Option<Weak<CxlDirectMetadataStore>>>>,
}

impl LifecycleDurabilityCoordinator {
    fn new(
        profile: LifecycleDurabilityProfile,
        lifecycle: Option<Arc<LifecycleStore>>,
        metadata_wal: Option<Arc<WalWriter>>,
    ) -> Self {
        let counters = Arc::new(VisibilityDurabilityCounters::new(profile));
        let state = Arc::new(Mutex::new(LifecycleDurabilityState::default()));
        let state_changed = Arc::new(std::sync::Condvar::new());
        let (durable_watch, _) = tokio::sync::watch::channel(0u64);
        let layout_publisher = Arc::new(RwLock::new(None));
        if profile == LifecycleDurabilityProfile::DBeforeV || lifecycle.is_none() {
            return Self {
                profile,
                counters,
                state,
                state_changed,
                wake: None,
                durable_watch,
                layout_publisher,
            };
        }

        let lifecycle = lifecycle.expect("coherent durability profile requires lifecycle store");
        let (wake, receiver) = std::sync::mpsc::sync_channel::<()>(1);
        let worker_counters = counters.clone();
        let worker_state = state.clone();
        let worker_state_changed = state_changed.clone();
        let worker_watch = durable_watch.clone();
        let worker_layout_publisher = layout_publisher.clone();
        std::thread::Builder::new()
            .name("legofs-durable-prefix".to_owned())
            .spawn(move || {
                while receiver.recv().is_ok() {
                    loop {
                        let target = worker_counters.visible_sequence.load(Ordering::Acquire);
                        let durable = worker_counters.durable_sequence.load(Ordering::Acquire);
                        if target <= durable {
                            let mut state = worker_state
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            state.flush_in_flight = false;
                            worker_watch.send_replace(durable);
                            worker_state_changed.notify_all();
                            break;
                        }

                        let flush_started = Instant::now();
                        // A durable namespace/metadata prefix must never name
                        // payload that is still only visible. Close the
                        // lifecycle payload->state dependency first; metadata
                        // may then expose that already durable generation.
                        let lifecycle_started = Instant::now();
                        let persisted_target = match lifecycle.persist_ready_deferred_state(target)
                        {
                            Ok(Some(persisted_target)) => persisted_target,
                            Ok(None) => {
                                let mut state = worker_state
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                if state.receipt_progress_pending {
                                    state.receipt_progress_pending = false;
                                    drop(state);
                                    continue;
                                }
                                state.flush_in_flight = false;
                                worker_watch.send_replace(durable);
                                worker_state_changed.notify_all();
                                break;
                            }
                            Err(error) => {
                                eprintln!(
                                    "LEGOFS_DURABLE_WORKER_FAILURE stage=lifecycle target={} durable={} error={:?}",
                                    target,
                                    durable,
                                    error,
                                );
                                let mut state = worker_state
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                state.failed = true;
                                state.flush_in_flight = false;
                                worker_watch.send_replace(durable);
                                worker_state_changed.notify_all();
                                break;
                            }
                        };
                        let lifecycle_ns = u64::try_from(lifecycle_started.elapsed().as_nanos())
                            .unwrap_or(u64::MAX);
                        let metadata_started = Instant::now();
                        let metadata = match metadata_wal
                            .as_ref()
                            .map(|wal| wal.persist_deferred())
                            .transpose()
                        {
                            Ok(result) => result.unwrap_or_default(),
                            Err(error) => {
                                eprintln!(
                                    "LEGOFS_DURABLE_WORKER_FAILURE stage=metadata_wal target={} durable={} persisted_target={} error={:?}",
                                    target,
                                    durable,
                                    persisted_target,
                                    error,
                                );
                                let mut state = worker_state
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                state.failed = true;
                                state.flush_in_flight = false;
                                worker_watch.send_replace(durable);
                                worker_state_changed.notify_all();
                                break;
                            }
                        };
                        let metadata_ns = u64::try_from(metadata_started.elapsed().as_nanos())
                            .unwrap_or(u64::MAX);
                        let worker_ns =
                            u64::try_from(flush_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        worker_counters.record_persistence_batch(
                            persisted_target.saturating_sub(durable),
                            metadata.records,
                            metadata.bytes,
                            worker_ns,
                            metadata_ns,
                            lifecycle_ns,
                        );
                        worker_counters.record_durable_prefix(persisted_target);
                        worker_watch.send_replace(persisted_target);
                        if let Some(publisher) = worker_layout_publisher
                            .read()
                            .ok()
                            .and_then(|publisher| publisher.as_ref().and_then(Weak::upgrade))
                        {
                            let _ = publisher.notify_layout_progress();
                        }

                        let mut state = worker_state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let visible = worker_counters.visible_sequence.load(Ordering::Acquire);
                        let durable = worker_counters.durable_sequence.load(Ordering::Acquire);
                        if state.forced_target > durable
                            || visible.saturating_sub(durable)
                                >= LIFECYCLE_DURABILITY_BATCH_MUTATIONS
                        {
                            worker_state_changed.notify_all();
                            continue;
                        }
                        state.flush_in_flight = false;
                        worker_state_changed.notify_all();
                        break;
                    }
                }
            })
            .expect("start lifecycle durable-prefix worker");
        Self {
            profile,
            counters,
            state,
            state_changed,
            wake: Some(wake),
            durable_watch,
            layout_publisher,
        }
    }

    fn install_layout_publisher(
        &self,
        publisher: Weak<CxlDirectMetadataStore>,
    ) -> Result<(), Error> {
        let mut current = self.layout_publisher.write().map_err(|_| Error::Io)?;
        if current.is_some() {
            return Err(Error::Exists);
        }
        *current = Some(publisher);
        Ok(())
    }

    fn is_v_before_d(&self) -> bool {
        self.profile != LifecycleDurabilityProfile::DBeforeV
    }

    fn publication_mode(&self) -> LifecyclePublicationMode {
        match self.profile {
            LifecycleDurabilityProfile::DBeforeV => LifecyclePublicationMode::Durable,
            LifecycleDurabilityProfile::CoherentSealNeedsWriteback => {
                LifecyclePublicationMode::DeferredState
            }
            LifecycleDurabilityProfile::CoherentSealNoWriteback => {
                LifecyclePublicationMode::DeferredPayloadAndState
            }
        }
    }

    fn request_flush(&self, forced_target: Option<u64>) -> Result<(), Error> {
        if !self.is_v_before_d() {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failed {
            eprintln!(
                "LEGOFS_DURABLE_FRONTEND_FAILURE stage=request_flush_failed_state forced_target={:?} visible={} durable={}",
                forced_target,
                self.counters.visible_sequence.load(Ordering::Acquire),
                self.counters.durable_sequence.load(Ordering::Acquire),
            );
            return Err(Error::Io);
        }
        if let Some(target) = forced_target {
            state.forced_target = state.forced_target.max(target);
        }
        let visible = self.counters.visible_sequence.load(Ordering::Acquire);
        let durable = self.counters.durable_sequence.load(Ordering::Acquire);
        let should_flush = state.forced_target > durable
            || visible.saturating_sub(durable) >= LIFECYCLE_DURABILITY_BATCH_MUTATIONS;
        if !should_flush || state.flush_in_flight {
            return Ok(());
        }
        state.flush_in_flight = true;
        let wake = self.wake.as_ref().ok_or(Error::Io)?;
        match wake.try_send(()) {
            Ok(()) | Err(std::sync::mpsc::TrySendError::Full(())) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Disconnected(())) => {
                eprintln!(
                    "LEGOFS_DURABLE_FRONTEND_FAILURE stage=request_flush_disconnected forced_target={:?} visible={} durable={}",
                    forced_target,
                    visible,
                    durable,
                );
                state.failed = true;
                state.flush_in_flight = false;
                self.state_changed.notify_all();
                Err(Error::Io)
            }
        }
    }

    /// Wake a prefix that previously stopped at missing writer-host evidence.
    /// The sticky bit closes the race where the receipt is accepted while the
    /// worker still owns `flush_in_flight`; the worker consumes it before
    /// deciding to sleep. Receipt progress below the normal batch threshold
    /// does not manufacture a new durability boundary.
    fn notify_payload_receipt_progress(&self) -> Result<(), Error> {
        if !self.is_v_before_d() {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failed {
            eprintln!(
                "LEGOFS_DURABLE_FRONTEND_FAILURE stage=receipt_progress_failed_state visible={} durable={}",
                self.counters.visible_sequence.load(Ordering::Acquire),
                self.counters.durable_sequence.load(Ordering::Acquire),
            );
            return Err(Error::Io);
        }
        let visible = self.counters.visible_sequence.load(Ordering::Acquire);
        let durable = self.counters.durable_sequence.load(Ordering::Acquire);
        let should_flush = state.forced_target > durable
            || visible.saturating_sub(durable) >= LIFECYCLE_DURABILITY_BATCH_MUTATIONS;
        if !should_flush {
            return Ok(());
        }
        if state.flush_in_flight {
            state.receipt_progress_pending = true;
            return Ok(());
        }
        state.flush_in_flight = true;
        let wake = self.wake.as_ref().ok_or(Error::Io)?;
        match wake.try_send(()) {
            Ok(()) | Err(std::sync::mpsc::TrySendError::Full(())) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Disconnected(())) => {
                eprintln!(
                    "LEGOFS_DURABLE_FRONTEND_FAILURE stage=receipt_progress_disconnected visible={} durable={}",
                    visible,
                    durable,
                );
                state.failed = true;
                state.flush_in_flight = false;
                self.state_changed.notify_all();
                Err(Error::Io)
            }
        }
    }

    fn record_visible_batch(&self, file_ids: &[u64], operations: usize, bytes: usize) -> u64 {
        if operations == 0 {
            return self.counters.visible_sequence.load(Ordering::Acquire);
        }
        let target = if self.is_v_before_d() {
            self.counters.record_v_before_d_batch(operations, bytes)
        } else {
            self.counters.record_d_before_v_batch(operations, bytes)
        };
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for file_id in file_ids {
                state.file_visible_sequences.insert(*file_id, target);
            }
        }
        if self.is_v_before_d() {
            let _ = self.request_flush(None);
        }
        target
    }

    /// Return the publication sequence assigned to the latest mutation of an
    /// exact FileId. This is an authority-local identity lookup, not a wait
    /// and not durability evidence. Direct-mutation cursors retain this value
    /// so later D advancement never has to wait again merely to rediscover a
    /// record's dependency.
    fn visible_target(&self, file_id: u64) -> Result<u64, Error> {
        if file_id == 0 {
            return Err(Error::Invalid);
        }
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failed {
            return Err(Error::Io);
        }
        state
            .file_visible_sequences
            .get(&file_id)
            .copied()
            .filter(|target| *target != 0)
            .ok_or(Error::Io)
    }

    /// Nonblocking observation of the already accepted continuous D prefix.
    /// It cannot request persistence and therefore is safe in background lane
    /// progress. Acquire pairs with `record_durable_prefix` publication.
    fn durable_through(&self, target: u64) -> Result<bool, Error> {
        if target == 0 {
            return Err(Error::Invalid);
        }
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failed {
            return Err(Error::Io);
        }
        drop(state);
        Ok(self.counters.durable_sequence.load(Ordering::Acquire) >= target)
    }

    /// A background compactor may snapshot only an already closed V=D cut.
    /// It must never force external writer receipts while occupying the sole
    /// storage executor: clients can need a later commit to fill and submit
    /// their receipt cohort, which would otherwise form a progress cycle.
    fn visible_prefix_is_durable(&self) -> Result<bool, Error> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failed {
            return Err(Error::Io);
        }
        Ok(self.counters.visible_sequence.load(Ordering::Acquire)
            == self.counters.durable_sequence.load(Ordering::Acquire))
    }

    /// Request one already-published authority target without waiting in the
    /// serving dispatcher. Resource rollover can therefore return Retry while
    /// the dedicated worker closes D; only the worker's durable prefix, never
    /// a retry count or timeout, permits physical lane reuse.
    fn request_target_durable(&self, target: u64) -> Result<(), Error> {
        let visible = self.counters.visible_sequence.load(Ordering::Acquire);
        if target == 0 || target > visible {
            return Err(Error::Invalid);
        }
        if self.counters.durable_sequence.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        self.request_flush(Some(target))
    }

    async fn wait_durable(&self, file_id: Option<u64>) -> Result<(), Error> {
        if !self.is_v_before_d() {
            return Ok(());
        }
        let target = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.failed {
                eprintln!(
                    "LEGOFS_DURABLE_FRONTEND_FAILURE stage=wait_durable_entry file={:?} visible={} durable={}",
                    file_id,
                    self.counters.visible_sequence.load(Ordering::Acquire),
                    self.counters.durable_sequence.load(Ordering::Acquire),
                );
                return Err(Error::Io);
            }
            match file_id {
                Some(file_id) => state
                    .file_visible_sequences
                    .get(&file_id)
                    .copied()
                    .unwrap_or(0),
                None => self.counters.visible_sequence.load(Ordering::Acquire),
            }
        };
        if target == 0 || self.counters.durable_sequence.load(Ordering::Acquire) >= target {
            return Ok(());
        }

        let started = Instant::now();
        let mut durable = self.durable_watch.subscribe();
        self.request_flush(Some(target))?;
        loop {
            {
                let state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.failed {
                    eprintln!(
                        "LEGOFS_DURABLE_FRONTEND_FAILURE stage=wait_durable_loop file={:?} target={} visible={} durable={}",
                        file_id,
                        target,
                        self.counters.visible_sequence.load(Ordering::Acquire),
                        self.counters.durable_sequence.load(Ordering::Acquire),
                    );
                    return Err(Error::Io);
                }
            }
            if self.counters.durable_sequence.load(Ordering::Acquire) >= target {
                self.counters.record_foreground_d_wait(started.elapsed());
                return Ok(());
            }
            durable.changed().await.map_err(|_| Error::Io)?;
        }
    }

    /// Close one exact authority-local durable prefix from a blocking
    /// checkpoint worker. Callers must exclude new runtime publications while
    /// this method captures V; otherwise a snapshot could include a later
    /// publication that is not part of the waited dependency cut.
    fn wait_recovery_cut_blocking(&self) -> Result<(), Error> {
        if !self.is_v_before_d() {
            return Ok(());
        }
        let target = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.failed {
                return Err(Error::Io);
            }
            self.counters.visible_sequence.load(Ordering::Acquire)
        };
        if target == 0 || self.counters.durable_sequence.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        self.request_flush(Some(target))?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if state.failed {
                return Err(Error::Io);
            }
            if self.counters.durable_sequence.load(Ordering::Acquire) >= target {
                return Ok(());
            }
            state = self
                .state_changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

#[derive(Debug)]
struct ServerStagingSession {
    session_id: u64,
    client_owner: u64,
    closed: AtomicBool,
    batch_limit: usize,
    transport: FabricStagingServer,
}

#[derive(Debug, Clone, Copy)]
struct ConnectionRegistration {
    owner: u64,
    staged_session_id: Option<u64>,
    lifecycle_blob: bool,
    lifecycle_direct: bool,
    lifecycle_direct_read: bool,
    direct_metadata_read: bool,
    selected_region: Option<FabricRegionId>,
    region_size: u64,
}

#[derive(Debug)]
struct ServerConnectionState {
    server: Weak<LegofsServerInner>,
    registration: Mutex<Option<ConnectionRegistration>>,
    audit_snapshot_sequence: AtomicU64,
    audit_snapshot: Mutex<Option<ConnectionLifecycleAuditSnapshot>>,
}

#[derive(Debug)]
struct ConnectionLifecycleAuditSnapshot {
    audit_snapshot_id: u64,
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    metadata_lsn: u64,
    extent_states: BTreeMap<u64, legofs_common::lifecycle::ExtentLifecycleState>,
}

impl ServerConnectionState {
    fn install_audit_snapshot(&self, audit: &mut LifecycleAudit) -> Result<(), Error> {
        let audit_snapshot_id = self
            .audit_snapshot_sequence
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .map_err(|_| Error::NoSpace)?;
        if audit_snapshot_id == 0 {
            return Err(Error::Io);
        }
        let snapshot = ConnectionLifecycleAuditSnapshot {
            audit_snapshot_id,
            server_epoch: audit.server_epoch,
            layout_epoch: audit.layout_epoch,
            namespace_epoch: audit.namespace_epoch,
            metadata_lsn: audit.metadata_lsn,
            extent_states: std::mem::take(&mut audit.extent_states),
        };
        audit.audit_snapshot_id = audit_snapshot_id;
        *self.audit_snapshot.lock().map_err(|_| Error::Io)? = Some(snapshot);
        Ok(())
    }

    fn audit_extent_states_page(
        &self,
        audit_snapshot_id: u64,
        after_extent_id: Option<u64>,
        limit: u32,
    ) -> Result<LifecycleAuditExtentStatesPage, Error> {
        if audit_snapshot_id == 0 || limit == 0 || limit > LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS {
            return Err(Error::Invalid);
        }
        let mut slot = self.audit_snapshot.lock().map_err(|_| Error::Io)?;
        let snapshot = slot
            .as_ref()
            .filter(|snapshot| snapshot.audit_snapshot_id == audit_snapshot_id)
            .ok_or(Error::Invalid)?;
        let lower = after_extent_id.map_or(Bound::Unbounded, Bound::Excluded);
        let mut entries = snapshot
            .extent_states
            .range((lower, Bound::Unbounded))
            .take(limit as usize + 1)
            .map(|(extent_id, state)| (*extent_id, *state))
            .collect::<Vec<_>>();
        let has_more = entries.len() > limit as usize;
        entries.truncate(limit as usize);
        let next_after_extent_id = if has_more {
            Some(entries.last().ok_or(Error::Io)?.0)
        } else {
            None
        };
        let page = LifecycleAuditExtentStatesPage {
            audit_snapshot_id,
            server_epoch: snapshot.server_epoch,
            layout_epoch: snapshot.layout_epoch,
            namespace_epoch: snapshot.namespace_epoch,
            metadata_lsn: snapshot.metadata_lsn,
            total_extent_states: snapshot.extent_states.len(),
            extent_states: entries.into_iter().collect(),
            next_after_extent_id,
        };
        if !has_more {
            slot.take();
        }
        Ok(page)
    }

    fn register(&self, session: &FabricSession) {
        let mut registration = self
            .registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let next = ConnectionRegistration {
            owner: session.client_owner,
            staged_session_id: session
                .capabilities
                .contains(FabricCapabilities::STAGED_IO)
                .then_some(session.session_id),
            lifecycle_blob: session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_BLOB),
            lifecycle_direct: session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL),
            lifecycle_direct_read: session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ),
            direct_metadata_read: session
                .capabilities
                .contains(FabricCapabilities::DIRECT_METADATA_READ),
            selected_region: session.selected_region,
            region_size: session.region_size,
        };
        match registration.as_mut() {
            Some(current) if current.owner == next.owner => {
                if current.staged_session_id.is_none() {
                    current.staged_session_id = next.staged_session_id;
                }
                current.lifecycle_blob |= next.lifecycle_blob;
                if current.selected_region == next.selected_region
                    && current.region_size == next.region_size
                {
                    current.lifecycle_direct |= next.lifecycle_direct;
                    current.lifecycle_direct_read |= next.lifecycle_direct_read;
                    current.direct_metadata_read |= next.direct_metadata_read;
                }
            }
            Some(_) => {}
            None => *registration = Some(next),
        }
    }

    fn owner(&self) -> Option<u64> {
        self.registration().map(|registration| registration.owner)
    }

    fn registration(&self) -> Option<ConnectionRegistration> {
        *self
            .registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn take_registration(&self) -> Option<ConnectionRegistration> {
        self.registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }

    fn finish_owner_release(&self, owner: u64) {
        let mut registration = self
            .registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if registration
            .as_ref()
            .is_some_and(|registration| registration.owner == owner)
        {
            registration.take();
        }
    }
}

impl Drop for ServerConnectionState {
    fn drop(&mut self) {
        let registration = self.take_registration();
        if let (Some(server), Some(registration)) = (self.server.upgrade(), registration) {
            let cleanup_server = server.clone();
            let cleanup = move || cleanup_server.release_connection(registration);
            match &server.storage_executor {
                Some(executor) => {
                    if let Err(cleanup) = executor.schedule(cleanup) {
                        cleanup();
                    }
                }
                None => cleanup(),
            }
        }
    }
}

impl LegofsServerInner {
    pub fn new(cfg: &ServerConfig) -> Self {
        Self::new_with_faults(cfg, None, None)
    }

    fn new_with_faults(
        cfg: &ServerConfig,
        persistence_faults: Option<Arc<PersistenceFaults>>,
        lifecycle_persist_provider_override: Option<Arc<dyn RangePersistProvider>>,
    ) -> Self {
        // This guard must precede mutable backend opens and root creation.
        // Identity namespace operations are activated separately once their
        // dispatcher/recovery gates pass; never fall back to path-keyed state.
        let namespace_directory = cfg.data_dir.clone().or_else(|| {
            matches!(cfg.backend_kind, BackendKind::Mmap).then(|| PathBuf::from("/tmp/legofs"))
        });
        if let Some(directory) = namespace_directory {
            legofs_common::namespace::validate_legacy_namespace_directory(&directory)
                .expect("namespace format validation failed before backend open");
        }
        validate_persistent_cxl_g3_contract(cfg)
            .expect("persistent CXL G3 contract validation failed");
        let (backend, data_dir): (Arc<dyn BlockBackend>, Option<PathBuf>) = match cfg.backend_kind {
            BackendKind::Memory => (Arc::new(InMemoryBackend::new()), cfg.data_dir.clone()),
            BackendKind::Mmap => {
                let dir = cfg
                    .data_dir
                    .clone()
                    .unwrap_or_else(|| PathBuf::from("/tmp/legofs"));
                let blocks_dir = dir.join("blocks");
                std::fs::create_dir_all(&blocks_dir).expect("create blocks dir");
                (
                    Arc::new(MmapFileBackend::new(&blocks_dir).expect("mmap backend init")),
                    Some(dir),
                )
            }
            BackendKind::Cxl => {
                let dev = cfg
                    .cxl_device
                    .clone()
                    .expect("LEGOFS_CXL_DEVICE must be set for cxl backend");
                let backend = CxlDaxBackend::open(
                    &dev,
                    cfg.cxl_pool_size,
                    cfg.cxl_window_size_blocks,
                    cfg.cxl_max_windows,
                )
                .expect("cxl backend init");
                (Arc::new(backend), cfg.data_dir.clone())
            }
            BackendKind::CxlPgas => {
                let dev = cfg
                    .cxl_device
                    .clone()
                    .expect("LEGOFS_CXL_DEVICE must be set for cxl-pgas backend");
                let backend = CxlPgasBackend::open(
                    &dev,
                    cfg.cxl_pool_size,
                    cfg.cxl_window_size_blocks,
                    cfg.cxl_max_windows,
                )
                .expect("cxl-pgas backend init");
                (Arc::new(backend), cfg.data_dir.clone())
            }
        };

        // Programmatic test/embedding configurations created before pool
        // partitioning used zero to mean "the pool is the whole region".
        // Preserve that unambiguous form while production environment parsing
        // always records the explicit region length.
        let lifecycle_region_size = if cfg.lifecycle_region_size == 0 {
            cfg.lifecycle_pool_offset
                .checked_add(cfg.lifecycle_pool_size)
                .expect("lifecycle pool range overflows")
        } else {
            cfg.lifecycle_region_size
        };
        let mut metadata_storage = DashMapMetadataStorage::<RWLockMetadataWrapper>::new();
        let data_storage = match &data_dir {
            Some(dir) => {
                std::fs::create_dir_all(dir).expect("create data dir");
                DashMapDataStorage::with_persistent_layout(backend.clone(), dir.join("windows.bin"))
                    .expect("recover durable layout")
            }
            None => DashMapDataStorage::with_backend(backend.clone()),
        };
        let mut lifecycle_direct_region_size = 0;
        let mut lifecycle_direct_region_id = None;
        let mut lifecycle_backend_bounded = false;
        let lifecycle_store = if cfg.lifecycle_blob {
            data_dir.as_ref().map(|dir| {
                let wants_device_backend = cfg.lifecycle_device.is_some()
                    || cfg.lifecycle_device_required
                    || cfg.lifecycle_direct_final
                    || cfg.lifecycle_direct_read
                    || cfg.lifecycle_coherent_read_cache;
                let strict_backend = cfg.lifecycle_device_required
                    || cfg.lifecycle_direct_required
                    || cfg.lifecycle_direct_read_required
                    || cfg.lifecycle_coherent_read_cache
                    || cfg.lifecycle_packed_small_segments;
                let lifecycle_backend: Arc<dyn BlockBackend> = if wants_device_backend {
                    let attempt = (|| -> Result<(CxlDaxBackend, String), String> {
                        if cfg.staged_io {
                            return Err(
                                "lifecycle device backend cannot share the staging region"
                                    .to_owned(),
                            );
                        }
                        if cfg.lifecycle_pool_size == 0 || cfg.lifecycle_max_extents == 0 {
                            return Err(
                                "lifecycle device backend requires non-zero bounded pool geometry"
                                    .to_owned(),
                            );
                        }
                        let path = match &cfg.lifecycle_device {
                            Some(path) => path.clone(),
                            None if cfg.lifecycle_device_required => {
                                return Err(
                                    "LEGOFS_LIFECYCLE_DEVICE_REQUIRED requires LEGOFS_LIFECYCLE_DEVICE"
                                        .to_owned(),
                                );
                            }
                            None => dir.join("lifecycle-v3.pool").display().to_string(),
                        };
                        if cfg.lifecycle_device_required
                            || cfg.lifecycle_direct_required
                            || cfg.lifecycle_direct_read_required
                        {
                            let metadata = std::fs::metadata(&path).map_err(|error| {
                                format!("required lifecycle device {path} cannot be inspected: {error}")
                            })?;
                            let file_type = metadata.file_type();
                            if !required_direct_file_type_allowed(
                                file_type.is_char_device(),
                                file_type.is_file(),
                                true,
                                lifecycle_regular_file_model_enabled(),
                            ) {
                                return Err(format!(
                                    "required lifecycle device {path} is not a character device"
                                ));
                            }
                        }
                        let provider = match &lifecycle_persist_provider_override {
                            Some(provider) => provider.clone(),
                            None => build_range_persist_provider(cfg)?,
                        };
                        let backend = if cfg.lifecycle_packed_small_segments {
                            let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
                                cfg.lifecycle_pool_size,
                                cfg.lifecycle_max_extents,
                                Some(cfg.lifecycle_small_segment_count),
                                cfg.cxl_map_alignment,
                            )
                            .map_err(|error| error.to_string())?;
                            let open_intent = packed_v7_open_intent_from_env(
                                cfg,
                                lifecycle_region_size,
                                &geometry,
                            )?;
                            CxlDaxBackend::open_packed_coherent_publication_at(
                                &path,
                                lifecycle_region_size,
                                cfg.lifecycle_pool_offset,
                                cfg.lifecycle_pool_size,
                                cfg.lifecycle_max_extents,
                                Some(cfg.lifecycle_small_segment_count),
                                cfg.cxl_map_alignment,
                                open_intent,
                                provider,
                            )
                        } else if cfg.lifecycle_coherent_read_cache {
                            CxlDaxBackend::open_variable_coherent_publication_at(
                                &path,
                                lifecycle_region_size,
                                cfg.lifecycle_pool_offset,
                                cfg.lifecycle_pool_size,
                                1,
                                cfg.lifecycle_max_extents,
                                cfg.cxl_map_alignment,
                                provider,
                            )
                        } else if cfg.lifecycle_clean_free_pool {
                            if cfg.lifecycle_pool_offset != 0
                                || lifecycle_region_size != cfg.lifecycle_pool_size
                            {
                                return Err(
                                    "partitioned lifecycle pools require coherent variable layout"
                                        .to_owned(),
                                );
                            }
                            CxlDaxBackend::open_clean_aligned(
                                &path,
                                cfg.lifecycle_pool_size,
                                1,
                                cfg.lifecycle_max_extents,
                                cfg.cxl_map_alignment,
                                provider,
                            )
                        } else {
                            if cfg.lifecycle_pool_offset != 0
                                || lifecycle_region_size != cfg.lifecycle_pool_size
                            {
                                return Err(
                                    "partitioned lifecycle pools require coherent variable layout"
                                        .to_owned(),
                                );
                            }
                            CxlDaxBackend::open_aligned(
                                &path,
                                cfg.lifecycle_pool_size,
                                1,
                                cfg.lifecycle_max_extents,
                                cfg.cxl_map_alignment,
                                provider,
                            )
                        };
                        backend
                        .map(|backend| (backend, path))
                        .map_err(|error| format!("lifecycle device backend init failed: {error}"))
                    })();
                    match attempt {
                        Ok((backend, path)) => {
                            let metadata = std::fs::metadata(&path)
                                .expect("inspect initialized lifecycle backend");
                            let file_type = if metadata.file_type().is_char_device() {
                                "character-device"
                            } else if metadata.file_type().is_file() {
                                "regular-file"
                            } else {
                                "other"
                            };
                            if cfg.lifecycle_direct_final || cfg.lifecycle_direct_read {
                                lifecycle_direct_region_id = derived_region_id_for_path(
                                    std::path::Path::new(&path),
                                    cfg.fabric_region_id,
                                    "lifecycle direct data",
                                );
                                if lifecycle_direct_region_id.is_some() {
                                    lifecycle_direct_region_size = backend.device_size();
                                } else if cfg.lifecycle_direct_required
                                    || cfg.lifecycle_direct_read_required
                                {
                                    panic!(
                                        "required lifecycle direct mode could not establish region identity"
                                    );
                                }
                            }
                            let geometry = backend.geometry();
                            let identity = backend.device_identity();
                            info!(
                                "LEGOFS_LIFECYCLE_BACKEND={}",
                                serde_json::json!({
                                    "schema_version": "legofs.lifecycle-backend.v1",
                                    "backend_kind": "cxl-dax",
                                    "file_type": file_type,
                                    "device_major": identity.major,
                                    "device_minor": identity.minor,
                                    "pool_length": backend.device_size(),
                                    "pool_offset": backend.pool_offset(),
                                    "pool_partition_length": backend.pool_size(),
                                    "layout_version": geometry.layout_version,
                                    "header_bytes": geometry.header_bytes,
                                    "logical_data_bytes": geometry.logical_data_bytes,
                                    "physical_data_bytes": geometry.data_bytes,
                                    "descriptor_count": geometry.descriptor_count,
                                    "publication_descriptor_offset": geometry.publication_descriptor_offset,
                                    "publication_descriptor_count": geometry.publication_descriptor_count,
                                    "map_alignment": geometry.map_alignment,
                                    "logical_block_size": geometry.logical_block_size,
                                    "slot_size": geometry.slot_size,
                                    "persist_provider_kind": backend.persist_provider_kind(),
                                    "direct_capability": lifecycle_direct_region_id.is_some(),
                                    "direct_write_capability": cfg.lifecycle_direct_final && lifecycle_direct_region_id.is_some(),
                                    "direct_read_capability": cfg.lifecycle_direct_read && lifecycle_direct_region_id.is_some(),
                                    "coherent_publication_capability": cfg.lifecycle_coherent_read_cache && lifecycle_direct_region_id.is_some(),
                                    "packed_small_segments_capability": cfg.lifecycle_packed_small_segments && lifecycle_direct_region_id.is_some(),
                                    "small_segment_count": geometry.small_segment_count,
                                    "small_cell_count": geometry.small_cell_count,
                                    "small_area_offset": geometry.small_area_offset,
                                    "small_area_bytes": geometry.small_area_bytes,
                                    "general_data_offset": geometry.general_data_offset,
                                })
                            );
                            lifecycle_backend_bounded = true;
                            Arc::new(backend)
                        }
                        Err(error) if strict_backend => {
                            panic!("required lifecycle device backend unavailable: {error}")
                        }
                        Err(error) => {
                            warn!(
                                "legofs: lifecycle device backend unavailable; using mmap backend: {}",
                                error
                            );
                            info!(
                                "LEGOFS_LIFECYCLE_BACKEND={}",
                                serde_json::json!({
                                    "schema_version": "legofs.lifecycle-backend.v1",
                                    "backend_kind": "mmap-file",
                                    "fallback_reason": error,
                                    "direct_capability": false,
                                })
                            );
                            Arc::new(
                                MmapFileBackend::new(dir.join("lifecycle-blocks"))
                                    .expect("lifecycle mmap backend init"),
                            )
                        }
                    }
                } else {
                    info!(
                        "LEGOFS_LIFECYCLE_BACKEND={}",
                        serde_json::json!({
                            "schema_version": "legofs.lifecycle-backend.v1",
                            "backend_kind": "mmap-file",
                            "direct_capability": false,
                        })
                    );
                    Arc::new(
                        MmapFileBackend::new(dir.join("lifecycle-blocks"))
                            .expect("lifecycle mmap backend init"),
                    )
                };
                let trace_path = cfg
                    .lifecycle_trace_path
                    .clone()
                    .unwrap_or_else(|| dir.join("lifecycle-trace.jsonl"));
                let store = if lifecycle_backend_bounded {
                    LifecycleStore::open_bounded(
                        lifecycle_backend,
                        dir.join("lifecycle-state.bin"),
                        trace_path,
                        cfg.lifecycle_run_id.clone(),
                        cfg.lifecycle_failpoints,
                        cfg.lifecycle_max_extents,
                    )
                } else {
                    LifecycleStore::open(
                        lifecycle_backend,
                        dir.join("lifecycle-state.bin"),
                        trace_path,
                        cfg.lifecycle_run_id.clone(),
                        cfg.lifecycle_failpoints,
                    )
                };
                let mut store = store.expect("recover lifecycle state");
                store.set_payload_persistence_owner(cfg.payload_persistence_owner);
                Arc::new(store)
            })
        } else {
            None
        };
        if cfg.lifecycle_blob && lifecycle_store.is_none() {
            if cfg.lifecycle_device_required
                || cfg.lifecycle_direct_required
                || cfg.lifecycle_direct_read_required
                || cfg.lifecycle_coherent_read_cache
            {
                panic!("required lifecycle backend needs LEGOFS_DATA_DIR");
            }
            warn!("legofs: lifecycle Blob disabled because LEGOFS_DATA_DIR is unset");
        }
        if cfg.lifecycle_direct_required
            && (lifecycle_direct_region_id.is_none() || lifecycle_direct_region_size == 0)
        {
            panic!("LEGOFS_LIFECYCLE_DIRECT_REQUIRED could not enable direct capability");
        }
        if cfg.lifecycle_direct_read_required
            && (lifecycle_direct_region_id.is_none() || lifecycle_direct_region_size == 0)
        {
            panic!("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED could not enable direct capability");
        }
        if cfg.lifecycle_coherent_read_cache
            && (lifecycle_direct_region_id.is_none() || lifecycle_direct_region_size == 0)
        {
            panic!("LEGOFS_LIFECYCLE_COHERENT_READ_CACHE could not enable coherent publication");
        }

        // Recover persisted state. Root bootstrap applies only when neither
        // the snapshot nor WAL contains an existing namespace.
        let mut recovered_namespace = false;
        let mut recovered_wal_tail = Vec::new();
        if let Some(dir) = &data_dir {
            std::fs::create_dir_all(dir).ok();
            let snap_path = dir.join("metadata.snap");
            let wal_path = dir.join("metadata.wal");

            if let Some(snap) = read_snapshot(&snap_path).unwrap_or(None) {
                recovered_namespace = true;
                info!(
                    "recovering metadata snapshot ({} entries)",
                    snap.entries.len()
                );
                metadata_storage.restore_snapshot(&snap);
            }
            if cfg.wal_enabled {
                let tail = read_wal(&wal_path).unwrap_or_default();
                if !tail.is_empty() {
                    recovered_namespace = true;
                    info!("replaying {} WAL records", tail.len());
                    for record in &tail {
                        metadata_storage.replay_record(record);
                        data_storage
                            .apply_wal_record(record)
                            .expect("replay durable layout record");
                    }
                }
                recovered_wal_tail = tail;
            }

            if cfg.wal_enabled {
                let wal = match persistence_faults.clone() {
                    Some(faults) => WalWriter::open_after_with_faults(
                        &wal_path,
                        metadata_storage.last_applied_lsn(),
                        faults,
                    ),
                    None => WalWriter::open_after(&wal_path, metadata_storage.last_applied_lsn()),
                }
                .expect("wal open");
                let wal = Arc::new(wal);
                metadata_storage.attach_wal(wal);
            }
        }

        if !recovered_namespace {
            if cfg.root_uid != 0 || cfg.root_gid != 0 {
                metadata_storage
                    .chown_logged("/", cfg.root_uid, cfg.root_gid)
                    .expect("initialize root ownership");
            }
            if cfg.root_mode != 0o755 {
                metadata_storage
                    .chmod_logged("/", cfg.root_mode)
                    .expect("initialize root mode");
            }
        }

        let mut entries = lifecycle_namespace_entries_from_storage(&metadata_storage)
            .expect("build lifecycle namespace view");

        info!(
            "LEGOFS_SERVER_INIT_STAGE={} entries={} metadata_lsn={}",
            "namespace_snapshot",
            entries.len(),
            metadata_storage.last_applied_lsn()
        );

        let data_domain = if let Some(lifecycle) = &lifecycle_store {
            for record in &recovered_wal_tail {
                apply_recovered_lifecycle_record(lifecycle, record)
                    .expect("replay metadata WAL into lifecycle state");
            }
            // A restart invalidates every old runtime OFD pin. Finish durable
            // reclamation of zero-link inode homes before reopening serving;
            // this O(number of inodes) scan is recovery-only, never a syscall
            // hot-path operation.
            for file_id in metadata_storage.zero_link_inode_ids() {
                if let Some(record) = metadata_storage
                    .remove_inode_logged(file_id)
                    .expect("record recovered zero-link inode reclamation")
                {
                    apply_recovered_lifecycle_record(lifecycle, &record)
                        .expect("reclaim recovered zero-link lifecycle file");
                }
            }
            entries = lifecycle_namespace_entries_from_storage(&metadata_storage)
                .expect("refresh namespace after zero-link recovery");
            lifecycle
                .reconcile_namespace(&entries, metadata_storage.last_applied_lsn())
                .expect("reconcile lifecycle namespace with recovered metadata");
            project_lifecycle_attributes(&metadata_storage, lifecycle, &entries)
                .expect("project lifecycle file attributes into metadata cache");
            entries = lifecycle_namespace_entries_from_storage(&metadata_storage)
                .expect("refresh lifecycle namespace view");
            info!(
                "LEGOFS_SERVER_INIT_STAGE={}",
                "lifecycle_namespace_reconciled"
            );
            match data_dir.as_ref() {
                Some(dir) => prepare_lifecycle_data_domain(
                    dir,
                    &data_storage,
                    lifecycle,
                    &entries,
                    metadata_storage.last_applied_lsn(),
                )
                .expect("prepare lifecycle data-domain"),
                None => DataDomainOwner::Legacy,
            }
        } else {
            match data_dir.as_ref() {
                Some(dir) => prepare_legacy_data_domain(dir, metadata_storage.last_applied_lsn()),
                None => DataDomainOwner::Legacy,
            }
        };
        info!(
            "LEGOFS_SERVER_INIT_STAGE={} owner={:?}",
            "data_domain_prepared", data_domain
        );

        let server_epoch = next_server_epoch();
        let mut region_size = cfg.fabric_region_size;
        let staging_device = if cfg.staged_io
            && region_size > 0
            && cfg.fabric_device.is_some()
            && backend
                .device_path()
                .map(|path| !paths_refer_to_same_object(path, cfg.fabric_device.as_ref().unwrap()))
                .unwrap_or(true)
        {
            cfg.fabric_device.clone().map(PathBuf::from)
        } else {
            if cfg.staged_io {
                warn!(
                    "legofs: staged fabric disabled; require a region ID, explicit size, separate local device, and valid slot geometry"
                );
            }
            None
        };
        let staging_region_id = staging_device.as_ref().and_then(|path| {
            derived_region_id_for_path(path, cfg.fabric_region_id, "staged fabric")
        });
        let staging_ranges = staging_device
            .as_ref()
            .and_then(|_| staging_region_id)
            .and_then(|_| staging_partition_ranges(region_size, cfg.fabric_slot_size));
        let staging_device = if staging_ranges.is_some() && staging_region_id.is_some() {
            staging_device
        } else {
            if cfg.staged_io && staging_device.is_some() {
                warn!("legofs: staged fabric disabled by invalid partition geometry");
            }
            None
        };

        if lifecycle_direct_region_size > 0
            && staging_device.is_none()
            && lifecycle_direct_region_id.is_some()
        {
            if region_size == 0 || region_size == lifecycle_direct_region_size {
                region_size = lifecycle_direct_region_size;
            } else {
                warn!(
                    "legofs: lifecycle direct-final disabled because configured fabric size {} differs from lifecycle pool size {}",
                    region_size, lifecycle_direct_region_size
                );
                lifecycle_direct_region_size = 0;
            }
        }
        if (cfg.lifecycle_direct_required
            || cfg.lifecycle_direct_read_required
            || cfg.lifecycle_coherent_read_cache)
            && lifecycle_direct_region_size == 0
        {
            panic!("required lifecycle direct mode lost its negotiated region geometry");
        }

        let shared_region_id = lifecycle_direct_region_id.or(staging_region_id);
        let has_shared_region = shared_region_id.is_some() && region_size > 0;
        let mut fabric_capabilities = FabricCapabilities::RPC_BLOB;
        if lifecycle_store.is_some() {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::LIFECYCLE_BLOB;
        }
        if lifecycle_store.is_some() && cfg.wal_enabled {
            fabric_capabilities =
                fabric_capabilities | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
        }
        if has_shared_region {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::SHARED_REGION;
        }
        if has_shared_region && lifecycle_direct_region_size > 0 && cfg.lifecycle_direct_final {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
        }
        if has_shared_region && lifecycle_direct_region_size > 0 && cfg.lifecycle_direct_read {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::LIFECYCLE_DIRECT_READ;
        }
        if has_shared_region
            && lifecycle_direct_region_size > 0
            && cfg.lifecycle_coherent_read_cache
        {
            fabric_capabilities =
                fabric_capabilities | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION;
        }
        if has_shared_region
            && lifecycle_direct_region_size > 0
            && cfg.lifecycle_packed_small_segments
        {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::PACKED_SMALL_SEGMENTS;
        }
        if has_shared_region
            && lifecycle_direct_region_size > 0
            && cfg.lifecycle_durability_profile
                == LifecycleDurabilityProfile::CoherentSealNoWriteback
        {
            fabric_capabilities = fabric_capabilities
                | match cfg.payload_persistence_owner {
                    PayloadPersistenceOwner::AuthorityBiAcquire => {
                        FabricCapabilities::AUTHORITY_BI_PERSIST
                    }
                    PayloadPersistenceOwner::WriterReceipt => {
                        FabricCapabilities::WRITER_PERSIST_RECEIPT
                    }
                    PayloadPersistenceOwner::PlacementRouted => {
                        FabricCapabilities::AUTHORITY_BI_PERSIST
                            | FabricCapabilities::WRITER_PERSIST_RECEIPT
                    }
                    PayloadPersistenceOwner::WriterBeforeVisibility => FabricCapabilities::NONE,
                };
        }
        // Protocol-v1 has one server-partition field. Lifecycle direct access
        // uses it as allocator-partition attestation; do not advertise the
        // unrelated staged transport in the same negotiated session.
        let staging_enabled = staging_device.is_some() && lifecycle_direct_region_size == 0;
        if staging_device.is_some() && !staging_enabled {
            warn!(
                "legofs: staged fabric disabled because lifecycle direct owns the negotiated region partition"
            );
        }
        if staging_enabled {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::STAGED_IO;
            if cfg.batched_io {
                fabric_capabilities = fabric_capabilities | FabricCapabilities::BATCHED_IO;
            }
        }
        let lifecycle_partition =
            (lifecycle_direct_region_size > 0).then_some(FabricPartitionRange {
                offset: cfg.lifecycle_pool_offset,
                length: cfg.lifecycle_pool_size,
            });
        let (server_partition, client_partition) = if staging_enabled {
            staging_ranges
                .map(|(server, client)| (Some(server), Some(client)))
                .unwrap_or((None, None))
        } else {
            (lifecycle_partition, None)
        };
        let fabric_offer = FabricServerOffer {
            endpoint: FabricEndpoint {
                protocol_version: FABRIC_PROTOCOL_VERSION,
                owner: server_epoch,
                kind: FabricKind::Cxl,
                supported_region_ids: if has_shared_region {
                    vec![shared_region_id.unwrap()]
                } else {
                    Vec::new()
                },
                capabilities: fabric_capabilities,
            },
            server_epoch,
            region_size: if has_shared_region { region_size } else { 0 },
            client_partition,
            server_partition,
            staging_slot_size: if staging_enabled {
                cfg.fabric_slot_size
            } else {
                0
            },
        };
        let storage_executor = lifecycle_store.as_ref().map(|_| StorageExecutor::new());
        let lifecycle_durability = LifecycleDurabilityCoordinator::new(
            cfg.lifecycle_durability_profile,
            lifecycle_store.clone(),
            metadata_storage.wal().cloned(),
        );
        let visibility_durability = lifecycle_durability.counters.clone();

        info!("LEGOFS_SERVER_INIT_STAGE={}", "server_inner_ready");

        Self {
            metadata_storage,
            data_storage,
            lifecycle_store,
            storage_executor,
            data_domain,
            backend,
            op_counter: AtomicUsize::new(0),
            snapshot_after: cfg.snapshot_after,
            data_dir,
            durability_publication: RwLock::new(()),
            namespace_layout: Mutex::new(()),
            fabric_offer,
            fabric_staging_device: staging_enabled.then_some(staging_device).flatten(),
            fabric_staging_session: Mutex::new(None),
            fabric_counters: FabricPathCounters::default(),
            lifecycle_write_admission: LifecycleWriteAdmission::default(),
            lifecycle_write_group: tokio::sync::Mutex::new(LifecycleWriteGroupState::default()),
            lifecycle_create_group: tokio::sync::Mutex::new(LifecycleCreateGroupState::default()),
            lifecycle_remove_group: tokio::sync::Mutex::new(LifecycleRemoveGroupState::default()),
            lifecycle_durability,
            visibility_durability,
            authority_control: Mutex::new(None),
            direct_metadata: RwLock::new(None),
            direct_ofd_pins: RwLock::new(None),
            pending_direct_ofd_reclaims: Mutex::new(BTreeSet::new()),
            direct_ofd_reap_requested: AtomicBool::new(false),
            direct_ofd_reap_scheduled: AtomicBool::new(false),
            locks: LockManager::new(),
            opens: OpenSet::new(),
        }
    }

    pub fn connect_fabric(&self, endpoint: FabricEndpoint) -> FabricSession {
        let session_id = SESSION_ID.fetch_add(1, Ordering::Relaxed);
        let mut offer = self.fabric_offer.clone();
        if self
            .direct_metadata
            .read()
            .map(|store| store.is_some())
            .unwrap_or(false)
        {
            offer.endpoint.capabilities =
                offer.endpoint.capabilities | FabricCapabilities::DIRECT_METADATA_READ;
        }
        let mut session = negotiate_fabric(&endpoint, &offer, session_id);
        if session.capabilities.contains(FabricCapabilities::STAGED_IO) {
            let mut active = self
                .fabric_staging_session
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if active.is_some() {
                disable_staged_session(&mut session);
            } else if let Some(path) = &self.fabric_staging_device {
                match FabricStagingServer::open(path, &session) {
                    Ok(transport) => {
                        let batch_limit = fabric_batch_limit(&session);
                        *active = Some(Arc::new(ServerStagingSession {
                            session_id,
                            client_owner: session.client_owner,
                            closed: AtomicBool::new(false),
                            batch_limit,
                            transport,
                        }));
                    }
                    Err(error) => {
                        warn!("legofs: staged fabric mapping disabled: {}", error);
                        disable_staged_session(&mut session);
                    }
                }
            } else {
                disable_staged_session(&mut session);
            }
        }
        session
    }

    fn staging_session(&self, session_id: u64) -> Result<Arc<ServerStagingSession>, Error> {
        self.fabric_staging_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|session| {
                session.session_id == session_id && !session.closed.load(Ordering::Acquire)
            })
            .cloned()
            .ok_or(Error::Invalid)
    }

    fn staging_batch_session(
        &self,
        session_id: u64,
        item_count: usize,
    ) -> Result<Arc<ServerStagingSession>, Error> {
        let session = self.staging_session(session_id)?;
        if item_count == 0 || item_count > session.batch_limit || session.batch_limit < 2 {
            return Err(Error::Invalid);
        }
        Ok(session)
    }

    fn release_connection(&self, registration: ConnectionRegistration) {
        if let Some(session_id) = registration.staged_session_id {
            self.disconnect_staging_session(session_id, registration.owner);
        } else {
            // Staged transports account for teardown while quarantining their
            // leases. Lifecycle-direct/blob connections have no staging
            // transport, so account for their ungraceful disconnect here.
            self.fabric_counters.record_owner_teardown();
        }
        self.release_owner_resources(registration.owner);
    }

    fn release_owner_state(
        &self,
        owner: u64,
        never_mapped_arena_leases: &[LifecycleLease],
    ) -> Result<(), Error> {
        let staged_session_id = self
            .fabric_staging_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|session| session.client_owner == owner)
            .map(|session| session.session_id);
        if let Some(session_id) = staged_session_id {
            self.disconnect_staging_session(session_id, owner);
        }
        if let Some(lifecycle) = &self.lifecycle_store {
            lifecycle.release_owner_gracefully_with_unmapped(owner, never_mapped_arena_leases)?;
        }
        self.release_owner_non_lifecycle_resources(owner);
        Ok(())
    }

    fn release_owner_state_by_op_ids(
        &self,
        owner: u64,
        never_mapped_arena_op_ids: &[u64],
    ) -> Result<(), Error> {
        let staged_session_id = self
            .fabric_staging_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|session| session.client_owner == owner)
            .map(|session| session.session_id);
        if let Some(session_id) = staged_session_id {
            self.disconnect_staging_session(session_id, owner);
        }
        if let Some(lifecycle) = &self.lifecycle_store {
            lifecycle
                .release_owner_gracefully_with_unmapped_op_ids(owner, never_mapped_arena_op_ids)?;
        }
        self.release_owner_non_lifecycle_resources(owner);
        Ok(())
    }

    fn release_owner_resources(&self, owner: u64) {
        if let Some(lifecycle) = &self.lifecycle_store {
            if let Err(error) = lifecycle.owner_died(owner) {
                log::error!("lifecycle owner cleanup failed for {}: {}", owner, error);
            }
        }
        self.release_owner_non_lifecycle_resources(owner);
    }

    fn release_owner_non_lifecycle_resources(&self, owner: u64) {
        self.locks.release_owner(owner);
        self.lifecycle_write_admission.release_owner(owner);
        for release in self.opens.release_owner(owner) {
            let release_path = release.path.clone();
            if let Err(error) = self.release_open_storage(release) {
                log::error!(
                    "deferred data removal failed for {}: {}",
                    release_path,
                    error
                );
            }
        }
    }

    fn disconnect_staging_session(&self, session_id: u64, owner: u64) {
        let session = self
            .fabric_staging_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|session| session.session_id == session_id && session.client_owner == owner)
            .cloned();
        let Some(session) = session else {
            return;
        };
        if session.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Err(error) = session.transport.quarantine_all() {
            warn!(
                "legofs: failed to quarantine staged session {} for owner {}: {}",
                session_id, owner, error
            );
        }
    }

    fn fabric_stats(&self) -> FabricPathStats {
        let base = self.fabric_counters.snapshot(0, 0);
        let staged = self
            .fabric_staging_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|session| session.transport.stats())
            .unwrap_or_default();
        let mut stats = base.merged(staged);
        if let Some(control) = self
            .authority_control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            if let Some(mesh) = &control.mesh {
                (
                    stats.authority_internal_submitted,
                    stats.authority_internal_completed,
                ) = mesh.counters();
            }
            let transactions = control.transactions.stats();
            stats.authority_prepare_receipts = transactions.prepare_receipts;
            stats.authority_committed_transactions = transactions.committed_transactions;
            stats.authority_aborted_transactions = transactions.aborted_transactions;
            stats.authority_marker_publications = transactions.marker_publications;
            stats.authority_durable_prefix = transactions.durable_prefix;
            stats.authority_journal_record_persists = transactions.journal_record_persists;
            stats.authority_journal_anchor_persists = transactions.journal_anchor_persists;
        }
        stats
    }

    fn lifecycle(&self) -> Result<&Arc<LifecycleStore>, Error> {
        self.lifecycle_store.as_ref().ok_or(Error::NotSupported)
    }

    fn reserve_staged_write(&self, session_id: u64, length: u32) -> Result<CxlBufferRef, Error> {
        self.staging_session(session_id)?
            .transport
            .reserve_client_write(length)
            .map_err(map_fabric_transfer_error)
    }

    fn reserve_staged_write_batch(
        &self,
        session_id: u64,
        lengths: &[u32],
    ) -> Result<Vec<CxlBufferRef>, Error> {
        self.staging_batch_session(session_id, lengths.len())?
            .transport
            .reserve_client_writes(lengths)
            .map_err(map_fabric_transfer_error)
    }

    fn ensure_legacy_data_domain(&self) -> Result<(), Error> {
        if self.data_domain == DataDomainOwner::Legacy {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }

    fn commit_staged_write(
        &self,
        session_id: u64,
        cred: &Cred,
        path: &str,
        offset: usize,
        reference: &CxlBufferRef,
    ) -> Result<usize, Error> {
        self.ensure_legacy_data_domain()?;
        let staging = self.staging_session(session_id)?;
        let length = reference.length as usize;
        let block_offset = offset % BLOCK_SIZE;
        if length == 0 || length > BLOCK_SIZE.saturating_sub(block_offset) {
            let _ = staging.transport.quarantine(reference);
            return Err(Error::Invalid);
        }
        if self.metadata_storage.read(path).is_some() {
            if let Err(error) = self.check(path, cred, libc::W_OK as u32) {
                let _ = staging.transport.quarantine(reference);
                return Err(error);
            }
        }

        staging
            .transport
            .commit_client_write(reference, |private_copy| {
                let handles = self
                    .data_storage
                    .write_access(path, offset, private_copy.len())?;
                let handle = handles.first().ok_or(Error::Io)?;
                Ok(self
                    .data_storage
                    .write_fabric_block(handle, block_offset, private_copy))
            })
            .map_err(map_fabric_transfer_error)
    }

    fn commit_staged_write_batch(
        &self,
        session_id: u64,
        cred: &Cred,
        requests: &[StagedWriteRequest],
    ) -> Result<Vec<RPCResult<usize>>, Error> {
        self.staging_batch_session(session_id, requests.len())?;
        Ok(requests
            .iter()
            .map(|request| {
                self.commit_staged_write(
                    session_id,
                    cred,
                    &request.path,
                    request.offset,
                    &request.reference,
                )
            })
            .collect())
    }

    fn read_to_staging(
        &self,
        session_id: u64,
        path: &str,
        offset: usize,
        length: u32,
    ) -> Result<Option<CxlBufferRef>, Error> {
        self.ensure_legacy_data_domain()?;
        let staging = self.staging_session(session_id)?;
        let length = length as usize;
        let block_offset = offset % BLOCK_SIZE;
        if length == 0 || length > BLOCK_SIZE.saturating_sub(block_offset) {
            return Err(Error::Invalid);
        }
        let (available, handles) = self.data_storage.read_access(path, offset, length);
        let Some(handle) = handles.first() else {
            return Ok(None);
        };
        let read_length = available.min(length);
        if read_length == 0 {
            return Ok(None);
        }
        let private_copy = self
            .data_storage
            .read_fabric_block(handle, block_offset, read_length);
        if private_copy.is_empty() {
            return Ok(None);
        }
        staging
            .transport
            .stage_server_read(&private_copy)
            .map(Some)
            .map_err(map_fabric_transfer_error)
    }

    fn read_to_staging_batch(
        &self,
        session_id: u64,
        requests: &[StagedReadRequest],
    ) -> Result<Vec<RPCResult<Option<CxlBufferRef>>>, Error> {
        self.staging_batch_session(session_id, requests.len())?;
        Ok(requests
            .iter()
            .map(|request| {
                self.read_to_staging(session_id, &request.path, request.offset, request.length)
            })
            .collect())
    }

    fn release_staged_read(&self, session_id: u64, reference: &CxlBufferRef) -> Result<(), Error> {
        self.staging_session(session_id)?
            .transport
            .release_server_read(reference)
            .map_err(map_fabric_transfer_error)
    }

    fn release_staged_read_batch(
        &self,
        session_id: u64,
        references: &[CxlBufferRef],
    ) -> Result<Vec<RPCResult<()>>, Error> {
        self.staging_batch_session(session_id, references.len())?;
        Ok(references
            .iter()
            .map(|reference| self.release_staged_read(session_id, reference))
            .collect())
    }

    fn quarantine_staged(&self, session_id: u64, reference: &CxlBufferRef) -> Result<(), Error> {
        self.staging_session(session_id)?
            .transport
            .quarantine(reference)
            .map_err(map_fabric_transfer_error)
    }

    fn quarantine_staged_batch(
        &self,
        session_id: u64,
        references: &[CxlBufferRef],
    ) -> Result<Vec<RPCResult<()>>, Error> {
        self.staging_batch_session(session_id, references.len())?;
        Ok(references
            .iter()
            .map(|reference| self.quarantine_staged(session_id, reference))
            .collect())
    }

    #[cfg(test)]
    fn staging_active_leases(&self, session_id: u64) -> Option<usize> {
        self.staging_session(session_id)
            .ok()
            .map(|session| session.transport.active_leases())
    }

    fn authority_control_snapshot(&self) -> Result<AuthorityControl, Error> {
        self.authority_control
            .lock()
            .map_err(|_| Error::Io)?
            .clone()
            .ok_or(Error::NotSupported)
    }

    fn read_publication_marker(
        &self,
        control: &AuthorityControl,
        reference: TxnRef,
    ) -> Result<TxnMarker, Error> {
        let marker = if reference.authority == control.authority_id {
            control
                .transactions
                .read_marker(reference)
                .map_err(|_| Error::Io)?
        } else {
            control
                .mesh
                .as_ref()
                .ok_or(Error::NotSupported)?
                .read_marker(reference)
                .map_err(|_| Error::Io)?
        };
        if marker.txid != reference.txid || marker.digest != reference.digest {
            return Err(Error::Io);
        }
        Ok(marker)
    }

    fn publication_is_committed(
        &self,
        control: &AuthorityControl,
        txid: TxId,
        mutation_digest: [u8; 32],
        marker: TxnRef,
    ) -> Result<bool, Error> {
        if marker.txid != txid || marker.digest != mutation_digest {
            return Err(Error::Io);
        }
        match self.read_publication_marker(control, marker)?.state {
            state if state == TxnMarkerState::COMMITTED => Ok(true),
            state if state == TxnMarkerState::PREPARED || state == TxnMarkerState::ABORTED => {
                Ok(false)
            }
            _ => Err(Error::Io),
        }
    }

    /// Resolve the short-lived conditional publication index.  Once a
    /// transaction is materialized this is exactly one ordinary DashMap read;
    /// no marker access remains on the steady-state path.
    fn read_metadata_checked(&self, path: &str) -> Result<Option<Metadata>, Error> {
        let base = self.metadata_storage.read(path);
        let Ok(control) = self.authority_control_snapshot() else {
            return Ok(base);
        };
        let dentry = control
            .namespace_publications
            .read()
            .map_err(|_| Error::Io)?
            .dentries
            .get(path)
            .cloned();
        let mut visible = match dentry {
            Some(entry)
                if self.publication_is_committed(
                    &control,
                    entry.txid,
                    entry.mutation_digest,
                    entry.coordinator_marker,
                )? =>
            {
                entry.publication.after_metadata
            }
            _ => base,
        };
        let Some(metadata) = visible.as_mut() else {
            return Ok(None);
        };
        let file = complete_file_id(
            metadata,
            control.authority_id,
            control.transactions.format_generation(),
        )?;
        let inode = control
            .namespace_publications
            .read()
            .map_err(|_| Error::Io)?
            .inodes
            .get(&file)
            .cloned();
        if let Some(entry) = inode {
            if self.publication_is_committed(
                &control,
                entry.txid,
                entry.mutation_digest,
                entry.coordinator_marker,
            )? {
                metadata.nlink = entry.publication.after_nlink;
            }
        }
        Ok(visible)
    }

    fn read_dirents_checked(&self, path: &str) -> Result<Vec<u8>, Error> {
        let mut entries = self
            .metadata_storage
            .inner_dirent_read(path)
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        let Ok(control) = self.authority_control_snapshot() else {
            return Ok(encode_dirents(entries));
        };
        let candidates = {
            let index = control
                .namespace_publications
                .read()
                .map_err(|_| Error::Io)?;
            index
                .directory_members
                .get(path)
                .into_iter()
                .flatten()
                .filter_map(|member| index.dentries.get(member).cloned())
                .collect::<Vec<_>>()
        };
        for candidate in candidates {
            if !self.publication_is_committed(
                &control,
                candidate.txid,
                candidate.mutation_digest,
                candidate.coordinator_marker,
            )? {
                continue;
            }
            let name = String::from_utf8(candidate.publication.dentry.name.clone())
                .map_err(|_| Error::Invalid)?;
            match candidate.publication.after_metadata {
                Some(metadata) => {
                    entries.insert(name, metadata.get_file_type());
                }
                None => {
                    entries.remove(&name);
                }
            }
        }
        Ok(encode_dirents(entries))
    }

    fn ensure_namespace_mutable(&self, paths: &[&str]) -> Result<(), Error> {
        let Ok(control) = self.authority_control_snapshot() else {
            return Ok(());
        };
        let index = control
            .namespace_publications
            .read()
            .map_err(|_| Error::Io)?;
        if paths.iter().any(|path| index.dentries.contains_key(*path)) {
            Err(Error::Io)
        } else {
            Ok(())
        }
    }

    fn validate_namespace_publication_locked(
        &self,
        control: &AuthorityControl,
        cred: &Cred,
        intent: &NamespaceMutationIntent,
        publication: &NamespaceParticipantPublication,
    ) -> Result<(), Error> {
        publication.validate(intent).map_err(|_| Error::Invalid)?;
        if publication.participant_authority != control.authority_id {
            return Err(Error::Invalid);
        }
        let generation = control.transactions.format_generation();
        for entry in &publication.dentries {
            let path = self.resolve_dentry_path(control, &entry.dentry)?;
            let (parent_path, _) = parent_path_and_name(&path)?;
            let parent = self
                .metadata_storage
                .read(parent_path)
                .ok_or(Error::NotFound)?;
            if complete_file_id(&parent, control.authority_id, generation)? != entry.dentry.parent
                || !cred.check_access(
                    parent.mode,
                    parent.uid,
                    parent.gid,
                    (libc::W_OK | libc::X_OK) as u32,
                )
            {
                return Err(Error::PermissionDenied);
            }
            let current = self.metadata_storage.read(&path);
            let current_file = current
                .as_ref()
                .map(|metadata| complete_file_id(metadata, control.authority_id, generation))
                .transpose()?;
            if current_file != entry.before_file {
                return Err(if entry.before_file.is_none() {
                    Error::Exists
                } else {
                    Error::NotFound
                });
            }
        }
        for entry in &publication.inodes {
            if entry.file.home_authority != control.authority_id
                || entry.file.home_generation != generation
            {
                return Err(Error::Invalid);
            }
            let metadata = self
                .metadata_storage
                .read_inode(entry.file.local_ino)
                .ok_or(Error::NotFound)?;
            if metadata.nlink != entry.before_nlink {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }

    fn register_namespace_publication(
        &self,
        control: &AuthorityControl,
        txid: TxId,
        mutation_digest: [u8; 32],
        coordinator_marker: TxnRef,
        publication: &NamespaceParticipantPublication,
    ) -> Result<(), Error> {
        let dentries = publication
            .dentries
            .iter()
            .map(|entry| {
                self.resolve_dentry_path(control, &entry.dentry)
                    .map(|path| (path, entry.clone()))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        control
            .namespace_publications
            .write()
            .map_err(|_| Error::Io)?
            .insert(
                txid,
                mutation_digest,
                coordinator_marker,
                &dentries,
                &publication.inodes,
            )
    }

    fn resolve_dentry_path(
        &self,
        control: &AuthorityControl,
        dentry: &DentryKey,
    ) -> Result<String, Error> {
        dentry.validate().map_err(|_| Error::Invalid)?;
        let (parent, _) = self
            .metadata_storage
            .read_by_file_id(
                dentry.parent,
                control.authority_id,
                control.transactions.format_generation(),
            )
            .ok_or(Error::NotFound)?;
        let name = std::str::from_utf8(&dentry.name).map_err(|_| Error::Invalid)?;
        Ok(if parent == "/" {
            format!("/{name}")
        } else {
            format!("{parent}/{name}")
        })
    }

    fn materialize_namespace_publication_locked(
        &self,
        control: &AuthorityControl,
        txid: TxId,
    ) -> Result<(), Error> {
        let Some(prepared) = control
            .transactions
            .namespace_publication(txid)
            .map_err(|_| Error::Io)?
        else {
            return Ok(());
        };
        if !self.publication_is_committed(
            control,
            prepared.txid,
            prepared.mutation_digest,
            prepared.coordinator_marker,
        )? {
            return Err(Error::Io);
        }
        let generation = control.transactions.format_generation();
        for entry in &prepared.publication.dentries {
            let path = self.resolve_dentry_path(control, &entry.dentry)?;
            let current = self.metadata_storage.read(&path);
            let current_file = current
                .as_ref()
                .map(|metadata| complete_file_id(metadata, control.authority_id, generation))
                .transpose()?;
            if current_file == entry.after_file {
                if entry.before_file == entry.after_file {
                    if let (Some(current), Some(after)) =
                        (current.as_ref(), entry.after_metadata.as_ref())
                    {
                        if current.nlink != after.nlink {
                            if let Some(record) =
                                self.metadata_storage.set_nlink_logged(&path, after.nlink)?
                            {
                                self.apply_layout_record_locked(&record)?;
                            }
                        }
                    }
                }
                continue;
            }
            if current_file != entry.before_file {
                return Err(Error::Io);
            }
            if current.is_some() {
                if entry.after_file.is_none() {
                    if let Some(record) = self.metadata_storage.detach_namespace_logged(&path)? {
                        self.apply_layout_record_locked(&record)?;
                    }
                } else {
                    if let Some(record) = self.metadata_storage.remove_logged(&path)? {
                        self.apply_layout_record_locked(&record)?;
                    }
                }
            }
            if let Some(metadata) = &entry.after_metadata {
                if let Some(record) = self
                    .metadata_storage
                    .create_logged(&path, metadata.clone())?
                {
                    self.apply_layout_record_locked(&record)?;
                }
            }
        }
        for entry in &prepared.publication.inodes {
            let metadata = self
                .metadata_storage
                .read_inode(entry.file.local_ino)
                .ok_or(Error::NotFound)?;
            if metadata.nlink == entry.after_nlink {
                continue;
            }
            if metadata.nlink != entry.before_nlink {
                return Err(Error::Io);
            }
            if let Some(record) = self
                .metadata_storage
                .set_nlink_by_inode_logged(entry.file.local_ino, entry.after_nlink)?
            {
                self.apply_layout_record_locked(&record)?;
            }
        }
        control
            .namespace_publications
            .write()
            .map_err(|_| Error::Io)?
            .remove_transaction(txid);
        Ok(())
    }

    fn reconcile_namespace_publications(&self) -> Result<(), Error> {
        let control = self.authority_control_snapshot()?;
        let publications = control.transactions.namespace_publications();
        for prepared in &publications {
            self.register_namespace_publication(
                &control,
                prepared.txid,
                prepared.mutation_digest,
                prepared.coordinator_marker,
                &prepared.publication,
            )?;
        }
        for prepared in publications {
            let marker = self.read_publication_marker(&control, prepared.coordinator_marker)?;
            match marker.state {
                state if state == TxnMarkerState::COMMITTED => {
                    control
                        .transactions
                        .commit_from_coordinator_marker(prepared.coordinator_marker, marker)
                        .map_err(map_authority_transaction_error)?;
                    let _namespace_layout = self
                        .namespace_layout
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    self.materialize_namespace_publication_locked(&control, prepared.txid)?;
                }
                state if state == TxnMarkerState::ABORTED => {
                    control
                        .namespace_publications
                        .write()
                        .map_err(|_| Error::Io)?
                        .remove_transaction(prepared.txid);
                }
                state if state == TxnMarkerState::PREPARED => {}
                _ => return Err(Error::Io),
            }
        }
        Ok(())
    }

    fn check(&self, path: &str, cred: &Cred, want: u32) -> Result<Metadata, Error> {
        let meta = self.read_metadata_checked(path)?.ok_or(Error::NotFound)?;
        if !cred.check_access(meta.mode, meta.uid, meta.gid, want) {
            return Err(Error::PermissionDenied);
        }
        Ok(meta)
    }

    fn parent_writable(&self, path: &str, cred: &Cred) -> Result<(), Error> {
        if let Some((parent, _)) =
            DashMapMetadataStorage::<RWLockMetadataWrapper>::get_parent_path(path)
        {
            let parent = if parent.is_empty() { "/" } else { parent };
            let meta = self.read_metadata_checked(parent)?.ok_or(Error::NotFound)?;
            if !cred.check_access(
                meta.mode,
                meta.uid,
                meta.gid,
                (libc::W_OK | libc::X_OK) as u32,
            ) {
                return Err(Error::PermissionDenied);
            }
        }
        Ok(())
    }

    fn bump_and_maybe_snapshot(&self) {
        let n = self.op_counter.fetch_add(1, Ordering::Relaxed) + 1;
        if n >= self.snapshot_after {
            if self
                .op_counter
                .compare_exchange(n, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                self.do_background_snapshot();
            }
        }
    }

    fn do_background_snapshot(&self) {
        match self.checkpoint_already_durable() {
            Ok(Some(_)) | Ok(None) => {}
            Err(error) => log::error!("background checkpoint failed: {}", error),
        }
    }

    fn do_snapshot(&self) {
        if let Err(error) = self.checkpoint_now() {
            log::error!("checkpoint failed: {}", error);
        }
    }

    fn checkpoint_now(&self) -> Result<(RecoveryDataDomain, u64, u64, u64), Error> {
        // Freeze new V publications before capturing the target durable cut.
        // The order (publication -> namespace) matches create/remove groups.
        let _publication = self.lifecycle_durability.is_v_before_d().then(|| {
            self.durability_publication
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        });
        let _namespace_layout = self
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.lifecycle_durability.wait_recovery_cut_blocking()?;
        self.checkpoint_locked()
    }

    /// Try one periodic/operation-count checkpoint without creating a
    /// foreground durability join. Holding publication admission across the
    /// V=D test closes the check-to-snapshot race. A visible volatile suffix
    /// is ordinary under coherent V-before-D and makes this tick a no-op.
    fn checkpoint_already_durable(
        &self,
    ) -> Result<Option<(RecoveryDataDomain, u64, u64, u64)>, Error> {
        if !self.lifecycle_durability.is_v_before_d() {
            return self.checkpoint_now().map(Some);
        }
        let _publication = match self.durability_publication.try_write() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        };
        let _namespace_layout = match self.namespace_layout.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        };
        if !self.lifecycle_durability.visible_prefix_is_durable()? {
            return Ok(None);
        }
        self.checkpoint_locked().map(Some)
    }

    /// Write one checkpoint after callers have excluded namespace and V
    /// publication changes and established the required durable cut.
    fn checkpoint_locked(&self) -> Result<(RecoveryDataDomain, u64, u64, u64), Error> {
        self.repair_layout_tail_locked()?;
        self.repair_lifecycle_tail_locked()?;
        if self.data_domain == DataDomainOwner::Lifecycle {
            // V=D and publication exclusion are established by the caller.
            // Runtime metadata replay cursors may be ahead of the last frame;
            // seal attributes and cursor together before checkpoint trims WAL.
            self.lifecycle_store
                .as_ref()
                .ok_or(Error::Io)?
                .persist_metadata_tail()?;
        }
        let dir = self.data_dir.as_ref().ok_or(Error::NotSupported)?;
        let snap_path = dir.join("metadata.snap");
        let snapshot = self
            .metadata_storage
            .checkpoint(&snap_path)
            .map_err(|_| Error::Io)?;
        match self.data_domain {
            DataDomainOwner::Legacy => {
                let data_lsn = self.data_storage.last_applied_lsn();
                if data_lsn < snapshot.covered_lsn {
                    return Err(Error::Io);
                }
                Ok((
                    RecoveryDataDomain::Legacy,
                    snapshot.covered_lsn,
                    data_lsn,
                    0,
                ))
            }
            DataDomainOwner::Lifecycle => {
                let lifecycle_lsn = self
                    .lifecycle_store
                    .as_ref()
                    .ok_or(Error::Io)?
                    .metadata_lsn();
                if lifecycle_lsn < snapshot.covered_lsn {
                    return Err(Error::Io);
                }
                Ok((
                    RecoveryDataDomain::Lifecycle,
                    snapshot.covered_lsn,
                    0,
                    lifecycle_lsn,
                ))
            }
            // A migration marker means neither layout is authoritative yet.
            DataDomainOwner::Migrating => Err(Error::Io),
        }
    }

    /// Replay every retained WAL record into the durable layout before a new
    /// namespace mutation or metadata checkpoint. This closes the interval in
    /// which WAL+metadata succeeded but an atomic layout replacement returned
    /// EIO: the repair record must not be skipped by a later LSN or trimmed by
    /// a snapshot.
    fn repair_layout_tail_locked(&self) -> Result<(), Error> {
        if self.data_domain != DataDomainOwner::Legacy {
            return Ok(());
        }
        if self.metadata_storage.wal().is_none() {
            return Ok(());
        }
        if self.data_storage.last_applied_lsn() >= self.metadata_storage.last_applied_lsn() {
            return Ok(());
        }
        let dir = match &self.data_dir {
            Some(dir) => dir,
            None => return Ok(()),
        };
        let records = read_wal(dir.join("metadata.wal")).map_err(|_| Error::Io)?;
        for record in &records {
            self.data_storage.apply_wal_record(record)?;
        }
        if self.data_storage.last_applied_lsn() < self.metadata_storage.last_applied_lsn() {
            return Err(Error::Io);
        }
        Ok(())
    }

    fn repair_lifecycle_tail_locked(&self) -> Result<(), Error> {
        let Some(lifecycle) = &self.lifecycle_store else {
            return Ok(());
        };
        let metadata_lsn = self.metadata_storage.last_applied_lsn();
        if lifecycle.metadata_lsn_hint() >= metadata_lsn {
            return Ok(());
        }
        let cursor_started = Instant::now();
        let lifecycle_lsn = lifecycle.metadata_lsn();
        let cursor_ns = cursor_started.elapsed().as_nanos();
        if lifecycle_lsn >= metadata_lsn {
            if cursor_ns >= 100_000_000 {
                eprintln!(
                    "LEGOFS_LIFECYCLE_TAIL_CHECK outcome=caught-up lifecycle_lsn={} metadata_lsn={} cursor_ns={}",
                    lifecycle_lsn, metadata_lsn, cursor_ns,
                );
            }
            return Ok(());
        }
        let recent_started = Instant::now();
        if let Some(records) = self
            .metadata_storage
            .recent_wal_records_after(lifecycle_lsn, metadata_lsn)
        {
            for record in &records {
                self.apply_lifecycle_record_locked(record)?;
            }
            let repaired_lsn = lifecycle.metadata_lsn();
            eprintln!(
                "LEGOFS_LIFECYCLE_TAIL_CHECK outcome=runtime-tail lifecycle_lsn={} metadata_lsn={} repaired_lsn={} cursor_ns={} records={} replay_ns={}",
                lifecycle_lsn,
                metadata_lsn,
                repaired_lsn,
                cursor_ns,
                records.len(),
                recent_started.elapsed().as_nanos(),
            );
            if repaired_lsn < metadata_lsn {
                return Err(Error::Io);
            }
            return Ok(());
        }
        let dir = self.data_dir.as_ref().ok_or(Error::Io)?;
        let wal_path = dir.join("metadata.wal");
        let wal_bytes = std::fs::metadata(&wal_path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        let read_started = Instant::now();
        let records = read_wal(&wal_path).map_err(|_| Error::Io)?;
        let read_ns = read_started.elapsed().as_nanos();
        let replay_started = Instant::now();
        for record in &records {
            self.apply_lifecycle_record_locked(record)?;
        }
        let replay_ns = replay_started.elapsed().as_nanos();
        let repaired_lsn = lifecycle.metadata_lsn();
        eprintln!(
            "LEGOFS_LIFECYCLE_TAIL_CHECK outcome=replayed lifecycle_lsn={} metadata_lsn={} repaired_lsn={} cursor_ns={} wal_bytes={} wal_records={} read_ns={} replay_ns={}",
            lifecycle_lsn,
            metadata_lsn,
            repaired_lsn,
            cursor_ns,
            wal_bytes,
            records.len(),
            read_ns,
            replay_ns,
        );
        if repaired_lsn < metadata_lsn {
            return Err(Error::Io);
        }
        // This is an online WAL-tail catch-up, not recovery. Namespace
        // absence cannot be treated as reclaim authority here because a
        // zero-link inode may still be protected only by a CXL direct OFD
        // pin. Full namespace reconciliation is intentionally recovery-only,
        // after old runtime pins have been invalidated by the serving gate.
        Ok(())
    }

    fn repair_all_layout_tails_locked(&self) -> Result<(), Error> {
        self.repair_layout_tail_locked()?;
        self.repair_lifecycle_tail_locked()
    }

    fn lifecycle_file_exists(lifecycle: &LifecycleStore, file_id: u64) -> Result<bool, Error> {
        match lifecycle.file_info(file_id) {
            Ok(info) => Ok(info.exists),
            Err(Error::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Apply the runtime visibility half of an ordinary namespace unlink.
    /// Coherent profiles return at V and leave the retired extent unavailable
    /// for reuse; an explicit durable boundary closes D later.  The legacy
    /// D-before-V profile retains its existing synchronous behavior.
    fn unlink_lifecycle_visible(
        &self,
        lifecycle: &LifecycleStore,
        file_id: u64,
    ) -> Result<(), Error> {
        if self.lifecycle_durability.is_v_before_d() {
            lifecycle.unlink_file_deferred(file_id)
        } else {
            lifecycle.unlink_file(file_id)
        }
    }

    fn unlink_lifecycle_visible_at_metadata_lsn(
        &self,
        lifecycle: &LifecycleStore,
        file_id: u64,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        if self.lifecycle_durability.is_v_before_d() {
            lifecycle.unlink_file_at_metadata_lsn_deferred(file_id, metadata_lsn)
        } else {
            lifecycle.unlink_file_at_metadata_lsn(file_id, metadata_lsn)
        }
    }

    fn release_open_storage(&self, release: OpenRelease) -> Result<(), Error> {
        if let (Some(lifecycle), Some(file_id)) = (&self.lifecycle_store, release.file_id) {
            let _namespace_layout = self
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.repair_all_layout_tails_locked()?;
            if let Some(metadata) = self.metadata_storage.read_inode(file_id) {
                if metadata.nlink != 0 {
                    return Err(Error::Io);
                }
                if let Some(record) = self.metadata_storage.remove_inode_logged(file_id)? {
                    self.apply_lifecycle_record_locked(&record)?;
                } else if Self::lifecycle_file_exists(lifecycle, file_id)? {
                    self.unlink_lifecycle_visible(lifecycle, file_id)?;
                }
            } else if Self::lifecycle_file_exists(lifecycle, file_id)? {
                self.unlink_lifecycle_visible(lifecycle, file_id)?;
            }
            self.lifecycle_write_admission.release_file(file_id);
            self.pending_direct_ofd_reclaims
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&file_id);
            return Ok(());
        }
        self.data_storage.remove(&release.path)
    }

    fn reap_released_direct_ofd_pins(&self) -> Result<usize, Error> {
        let candidates = self
            .pending_direct_ofd_reclaims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .copied()
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Ok(0);
        }
        let inspector = self
            .direct_ofd_pins
            .read()
            .map_err(|_| Error::Io)?
            .clone()
            .ok_or(Error::Io)?;
        let lifecycle = self.lifecycle()?.clone();
        let _namespace_layout = self
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.repair_all_layout_tails_locked()?;
        let active_direct_pins = inspector
            .active_local_pins()
            .unwrap_or_else(|_| candidates.iter().copied().collect());
        let mut reaped = 0usize;
        for file_id in candidates {
            if self.opens.has_open_file(file_id) || active_direct_pins.contains(&file_id) {
                continue;
            }
            if let Some(metadata) = self.metadata_storage.read_inode(file_id) {
                if metadata.nlink != 0 {
                    return Err(Error::Io);
                }
                if let Some(record) = self.metadata_storage.remove_inode_logged(file_id)? {
                    self.apply_lifecycle_record_locked(&record)?;
                } else if Self::lifecycle_file_exists(&lifecycle, file_id)? {
                    self.unlink_lifecycle_visible(&lifecycle, file_id)?;
                }
            } else if Self::lifecycle_file_exists(&lifecycle, file_id)? {
                self.unlink_lifecycle_visible(&lifecycle, file_id)?;
            }
            self.lifecycle_write_admission.release_file(file_id);
            self.pending_direct_ofd_reclaims
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&file_id);
            reaped = reaped.saturating_add(1);
        }
        Ok(reaped)
    }

    fn run_scheduled_direct_ofd_reaps(self: &Arc<Self>) {
        loop {
            self.direct_ofd_reap_requested
                .store(false, Ordering::Release);
            if let Err(error) = self.reap_released_direct_ofd_pins() {
                log::warn!("LEGOFS_DIRECT_OFD_REAP_FAILED error={error:?}");
            }

            if self.direct_ofd_reap_requested.load(Ordering::Acquire) {
                continue;
            }

            self.direct_ofd_reap_scheduled
                .store(false, Ordering::Release);
            if !self.direct_ofd_reap_requested.load(Ordering::Acquire) {
                return;
            }

            // Close the request-vs-retirement race.  A concurrent requester
            // either won this CAS and queued a successor, or still observes
            // `scheduled=true`; only the winner may continue this worker.
            if self
                .direct_ofd_reap_scheduled
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
        }
    }

    fn apply_lifecycle_record_locked(&self, record: &WalRecord) -> Result<(), Error> {
        let Some(lifecycle) = &self.lifecycle_store else {
            return Ok(());
        };
        if record.lsn <= lifecycle.metadata_lsn() {
            return Ok(());
        }
        let mut watermark_committed = false;
        match &record.op {
            MetaOp::Create { path, metadata }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink() =>
            {
                lifecycle.ensure_file_at_metadata_lsn(metadata.ino, path.clone(), record.lsn)?;
                watermark_committed = true;
            }
            MetaOp::SetInodeMetadata { metadata, .. }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && metadata.nlink == 0
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                if self.opens.unlink_file("", metadata.ino) {
                    self.unlink_lifecycle_visible_at_metadata_lsn(
                        lifecycle,
                        metadata.ino,
                        record.lsn,
                    )?;
                    watermark_committed = true;
                }
            }
            MetaOp::SetMetadata { metadata, .. } | MetaOp::SetInodeMetadata { metadata, .. }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                let attributes = LifecycleFileAttributes {
                    size: u64::try_from(metadata.size).map_err(|_| Error::Invalid)?,
                    mtime: metadata.mtime,
                    ctime: metadata.ctime,
                };
                if self.lifecycle_durability.is_v_before_d() {
                    lifecycle.update_file_attributes_at_metadata_lsn_deferred(
                        metadata.ino, attributes, record.lsn,
                    )?;
                } else {
                    lifecycle.update_file_attributes_at_metadata_lsn(
                        metadata.ino, attributes, record.lsn,
                    )?;
                }
                watermark_committed = true;
            }
            MetaOp::TruncateWithMetadata { metadata, .. }
            | MetaOp::TruncateInodeWithMetadata { metadata, .. }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                let attributes = LifecycleFileAttributes {
                    size: u64::try_from(metadata.size).map_err(|_| Error::Invalid)?,
                    mtime: metadata.mtime,
                    ctime: metadata.ctime,
                };
                if self.lifecycle_durability.is_v_before_d() {
                    lifecycle.truncate_file_at_metadata_lsn_deferred(
                        metadata.ino,
                        attributes,
                        record.lsn,
                    )?;
                } else {
                    lifecycle.truncate_file_at_metadata_lsn(
                        metadata.ino,
                        attributes,
                        record.lsn,
                    )?;
                }
                watermark_committed = true;
            }
            MetaOp::RemoveWithMetadata { path, metadata }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && metadata.nlink <= 1
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                if self.opens.unlink_file(path, metadata.ino) {
                    self.unlink_lifecycle_visible_at_metadata_lsn(
                        lifecycle,
                        metadata.ino,
                        record.lsn,
                    )?;
                    watermark_committed = true;
                }
            }
            MetaOp::DetachNamespace { metadata, .. }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && metadata.nlink == 0
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                // DetachNamespace is deliberately only the durable
                // name-removal / retained-inode record. It is not authority
                // to retire payload: a live OFD may be represented solely by
                // the CXL direct-pin table and therefore be absent from
                // OpenSet. Runtime tail repair must preserve that pin just as
                // the original V publication did. The later RemoveInode
                // record is the single authority for physical lifecycle
                // unlink after OpenSet and direct pins are both gone.
                if self.lifecycle_durability.is_v_before_d() {
                    lifecycle.advance_metadata_lsn_deferred(record.lsn)?;
                } else {
                    lifecycle.advance_metadata_lsn(record.lsn)?;
                }
                watermark_committed = true;
            }
            MetaOp::RemoveInode { metadata, .. }
                if metadata.home_authority.is_none()
                    && !metadata.is_dir()
                    && !metadata.is_symlink()
                    && metadata.nlink == 0
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                self.unlink_lifecycle_visible_at_metadata_lsn(lifecycle, metadata.ino, record.lsn)?;
                watermark_committed = true;
            }
            MetaOp::RenameWithMetadata {
                from,
                to,
                flags,
                source,
                replaced,
            } => {
                const RENAME_EXCHANGE: u32 = 2;
                if source.home_authority.is_none()
                    && !source.is_dir()
                    && !source.is_symlink()
                    && Self::lifecycle_file_exists(lifecycle, source.ino)?
                {
                    lifecycle.rename_file(source.ino, to.clone())?;
                }
                if flags & RENAME_EXCHANGE != 0 {
                    if let Some(peer) = replaced {
                        if peer.home_authority.is_none()
                            && !peer.is_dir()
                            && !peer.is_symlink()
                            && Self::lifecycle_file_exists(lifecycle, peer.ino)?
                        {
                            lifecycle.rename_file(peer.ino, from.clone())?;
                        }
                    }
                } else if let Some(old_destination) = replaced {
                    if old_destination.home_authority.is_none()
                        && old_destination.ino != source.ino
                        && !old_destination.is_dir()
                        && !old_destination.is_symlink()
                        && old_destination.nlink <= 1
                        && Self::lifecycle_file_exists(lifecycle, old_destination.ino)?
                    {
                        self.unlink_lifecycle_visible(lifecycle, old_destination.ino)?;
                    }
                }
            }
            _ => {}
        }
        if watermark_committed {
            Ok(())
        } else if self.lifecycle_durability.is_v_before_d() {
            lifecycle.advance_metadata_lsn_deferred(record.lsn)
        } else {
            lifecycle.advance_metadata_lsn(record.lsn)
        }
    }

    fn apply_unlogged_create_locked(&self, path: &str) -> Result<(), Error> {
        let metadata = self.metadata_storage.read(path).ok_or(Error::Io)?;
        if metadata.is_dir() || metadata.is_symlink() {
            return Ok(());
        }
        if self.data_domain == DataDomainOwner::Legacy {
            self.data_storage.ensure_path(path)
        } else {
            let lifecycle = self.lifecycle_store.as_ref().ok_or(Error::Invalid)?;
            lifecycle.ensure_file(metadata.ino, path.to_owned())
        }
    }

    fn apply_layout_record_locked(&self, record: &WalRecord) -> Result<(), Error> {
        if self.data_domain == DataDomainOwner::Legacy {
            self.data_storage.apply_wal_record(record)?;
        }
        self.apply_lifecycle_record_locked(record)
    }

    /// Commit independent owner-private DAX windows as one durability group.
    /// Payloads never enter this function: the client has already written and
    /// unmapped each private extent. Permission failures are isolated before
    /// the shared lifecycle cut; successful data, layouts, and inode
    /// high-watermarks share one recovery-authority frame.
    fn commit_lifecycle_write_group(
        &self,
        requests: &[LifecycleWriteGroupRequest],
    ) -> Vec<RPCResult<Vec<LifecycleDirectWriteOutcome>>> {
        let mut outcomes = (0..requests.len())
            .map(|_| None)
            .collect::<Vec<Option<RPCResult<Vec<LifecycleDirectWriteOutcome>>>>>();
        let mut valid = Vec::new();
        for (index, request) in requests.iter().enumerate() {
            match self.metadata_storage.read_inode(request.file_id) {
                Some(metadata) => {
                    if !request.cred.check_access(
                        metadata.mode,
                        metadata.uid,
                        metadata.gid,
                        libc::W_OK as u32,
                    ) {
                        outcomes[index] = Some(Err(Error::PermissionDenied));
                        continue;
                    }
                }
                // A marked data shard has no local namespace replica. Access
                // was checked by its home server before the fd was created;
                // this server still requires the connection's direct-CXL
                // capability and an existing durable shard identity.
                None if lifecycle_remote_shard_identity(request.file_id).is_some() => {}
                None => {
                    outcomes[index] = Some(Err(Error::NotFound));
                    continue;
                }
            }
            valid.push(index);
        }

        let lifecycle = match self.lifecycle() {
            Ok(lifecycle) => lifecycle.clone(),
            Err(error) => {
                for index in valid {
                    outcomes[index] = Some(Err(error));
                }
                return outcomes
                    .into_iter()
                    .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
                    .collect();
            }
        };
        let flat_items = valid
            .iter()
            .flat_map(|index| requests[*index].items.iter().cloned())
            .collect::<Vec<_>>();
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0);
        let mut attribute_time_floors = BTreeMap::<u64, i64>::new();
        for index in &valid {
            let file_id = requests[*index].file_id;
            if let Some(metadata) = self.metadata_storage.read_inode(file_id) {
                attribute_time_floors
                    .entry(file_id)
                    .and_modify(|floor| *floor = (*floor).max(metadata.mtime).max(metadata.ctime))
                    .or_insert_with(|| metadata.mtime.max(metadata.ctime));
            }
        }
        let mut grouped_attributes = BTreeMap::<u64, LifecycleFileAttributes>::new();
        for index in &valid {
            let request = &requests[*index];
            let Some(size) = request.new_file_size else {
                continue;
            };
            let size = match u64::try_from(size) {
                Ok(size) => size,
                Err(_) => {
                    outcomes[*index] = Some(Err(Error::Invalid));
                    continue;
                }
            };
            let write_time = attribute_time_floors
                .get(&request.file_id)
                .copied()
                .unwrap_or(0)
                .max(now);
            grouped_attributes
                .entry(request.file_id)
                .and_modify(|attributes| attributes.size = attributes.size.max(size))
                .or_insert(LifecycleFileAttributes {
                    size,
                    mtime: write_time,
                    ctime: write_time,
                });
        }
        let grouped_attributes = grouped_attributes.into_iter().collect::<Vec<_>>();
        let publication_guard = self.lifecycle_durability.is_v_before_d().then(|| {
            self.durability_publication
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        });
        let publication_mode = self.lifecycle_durability.publication_mode();
        let publication_identities = valid
            .iter()
            .flat_map(|index| requests[*index].publication_identities.iter().copied())
            .collect::<Vec<_>>();
        let grouped = if flat_items.len() <= LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
            lifecycle.commit_direct_write_arena_batch_outcomes(
                &flat_items,
                &grouped_attributes,
                publication_mode,
                &publication_identities,
            )
        } else {
            // The lifecycle cut has a correctness-bounded maximum. Do not
            // invoke a transaction shape that is known to be invalid merely
            // to discover that limit and then retry every request.
            Err(Error::Invalid)
        };
        match grouped {
            Ok(results) if results.len() == flat_items.len() => {
                let mut cursor = 0usize;
                for index in &valid {
                    let count = requests[*index].items.len();
                    outcomes[*index] = Some(Ok(results[cursor..cursor + count].to_vec()));
                    cursor += count;
                }
            }
            // A replayed request can be grouped beside a fresh request. The
            // lifecycle store deliberately rejects that mixed idempotence
            // shape, so retry each independent fd window without weakening
            // the normal grouped fast path.
            _ => {
                for index in &valid {
                    let attributes = requests[*index]
                        .new_file_size
                        .and_then(|size| u64::try_from(size).ok())
                        .map(|size| {
                            let write_time = attribute_time_floors
                                .get(&requests[*index].file_id)
                                .copied()
                                .unwrap_or(0)
                                .max(now);
                            vec![(
                                requests[*index].file_id,
                                LifecycleFileAttributes {
                                    size,
                                    mtime: write_time,
                                    ctime: write_time,
                                },
                            )]
                        })
                        .unwrap_or_default();
                    outcomes[*index] = Some(lifecycle.commit_direct_write_arena_batch_outcomes(
                        &requests[*index].items,
                        &attributes,
                        publication_mode,
                        &requests[*index].publication_identities,
                    ));
                }
            }
        }

        let successful = valid
            .iter()
            .copied()
            .filter(|index| {
                matches!(
                    outcomes[*index].as_ref(),
                    Some(Ok(results))
                        if results.len() == requests[*index].items.len()
                            && results.iter().all(|result| {
                                result.status == LifecycleOperationStatus::Success
                            })
                )
            })
            .collect::<Vec<_>>();
        let successful_file_ids = successful
            .iter()
            .map(|index| requests[*index].file_id)
            .collect::<Vec<_>>();
        let successful_bytes = successful
            .iter()
            .map(|index| requests[*index].dirty_bytes)
            .sum::<usize>();
        let successful_operations = successful
            .iter()
            .map(|index| requests[*index].items.len())
            .sum::<usize>();
        let attribute_file_ids = successful
            .iter()
            .filter_map(|index| {
                requests[*index]
                    .new_file_size
                    .filter(|_| lifecycle_remote_shard_identity(requests[*index].file_id).is_none())
                    .map(|_| requests[*index].file_id)
            })
            .collect::<HashSet<_>>();
        let mut should_bump_snapshot = false;
        if !attribute_file_ids.is_empty() {
            let metadata_result = (|| -> Result<(), Error> {
                let mut attributes = Vec::with_capacity(attribute_file_ids.len());
                for file_id in attribute_file_ids {
                    let authoritative =
                        lifecycle.file_info(file_id)?.attributes.ok_or(Error::Io)?;
                    attributes.push((
                        file_id,
                        usize::try_from(authoritative.size).map_err(|_| Error::Invalid)?,
                        authoritative.mtime,
                        authoritative.ctime,
                    ));
                }
                self.metadata_storage
                    .project_file_attributes_by_inode(&attributes)
            })();
            match metadata_result {
                Ok(()) => {
                    should_bump_snapshot = true;
                }
                Err(error) => {
                    eprintln!(
                        "legofs: direct-write group failed stage=metadata_projection error={:?} files={}",
                        error,
                        successful.len(),
                    );
                    for index in &successful {
                        outcomes[*index] = Some(Err(error));
                    }
                }
            }
        }

        // V accounting is part of publication, not a later async-drain
        // bookkeeping step. This closes the interval in which a checkpoint
        // could otherwise snapshot a mutation that was absent from its D cut.
        self.lifecycle_durability.record_visible_batch(
            &successful_file_ids,
            successful_operations,
            successful_bytes,
        );
        drop(publication_guard);
        if should_bump_snapshot {
            self.bump_and_maybe_snapshot();
        }

        outcomes
            .into_iter()
            .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
            .collect()
    }

    /// Commit independent namespace creates with one metadata WAL fsync and
    /// one lifecycle identity/watermark frame.  Data is not part of this
    /// group; later writes still use owner-private DAX extents.
    fn commit_lifecycle_create_group(
        &self,
        requests: &[LifecycleCreateGroupRequest],
    ) -> Vec<RPCResult<Metadata>> {
        let mut timing = LifecycleGroupTiming::new("create", requests.len());
        let mut outcomes = (0..requests.len())
            .map(|_| None)
            .collect::<Vec<Option<RPCResult<Metadata>>>>();
        let mut seen_paths = HashSet::new();
        let mut valid = Vec::<(usize, String, Metadata)>::new();
        for (index, request) in requests.iter().enumerate() {
            if !seen_paths.insert(request.path.clone())
                || self.metadata_storage.read(&request.path).is_some()
            {
                outcomes[index] = Some(Err(Error::Exists));
                continue;
            }
            if let Err(error) = self.parent_writable(&request.path, &request.cred) {
                outcomes[index] = Some(Err(error));
                continue;
            }
            let mut metadata = request.metadata.clone();
            if !request.cred.is_root() {
                metadata.uid = request.cred.uid;
                metadata.gid = request.cred.gid;
            }
            valid.push((index, request.path.clone(), metadata));
        }
        if valid.is_empty() {
            return outcomes
                .into_iter()
                .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
                .collect();
        }

        timing.mark("validate");
        let commit = (|| -> Result<Vec<(usize, Metadata)>, Error> {
            let _publication = self.lifecycle_durability.is_v_before_d().then(|| {
                self.durability_publication
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            });
            let _namespace_layout = self
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            timing.mark("locks");
            self.repair_all_layout_tails_locked()?;
            timing.mark("repair_layouts");
            let entries = valid
                .iter()
                .map(|(_, path, metadata)| (path.clone(), metadata.clone()))
                .collect::<Vec<_>>();
            let created = self.metadata_storage.create_logged_batch_with_durability(
                &entries,
                !self.lifecycle_durability.is_v_before_d(),
            )?;
            timing.mark("metadata");
            let lifecycle = self.lifecycle()?.clone();
            let files = valid
                .iter()
                .zip(&created)
                .filter_map(|((_, path, _), (metadata, _))| {
                    (!metadata.is_dir() && !metadata.is_symlink())
                        .then(|| (metadata.ino, path.clone()))
                })
                .collect::<Vec<_>>();
            if let Some(last) = created
                .iter()
                .filter_map(|(_, record)| record.as_ref())
                .last()
            {
                lifecycle.ensure_files_at_metadata_lsn_deferred(&files, last.lsn)?;
            } else {
                lifecycle.ensure_files_deferred(&files)?;
            }
            timing.mark("lifecycle");
            // The namespace entry and its stable FileId are now published,
            // but the namespace-layout guard is still held. Install the OFD
            // pin here so unlink can never observe a newly returned open as
            // unpinned. `OpenSet::open` is idempotent for (owner, ofd_id).
            for ((index, path, _), (metadata, _)) in valid.iter().zip(&created) {
                if let Some(pin) = requests[*index].open_pin {
                    if metadata.home_authority.is_some()
                        || metadata.is_dir()
                        || metadata.is_symlink()
                        || metadata.ino == 0
                        || metadata.nlink == 0
                    {
                        return Err(Error::Invalid);
                    }
                    self.opens
                        .open(path, pin.owner, pin.ofd_id, Some(metadata.ino));
                }
            }
            let file_ids = created
                .iter()
                .map(|(metadata, _)| metadata.ino)
                .collect::<Vec<_>>();
            timing.mark("open_pins");
            let logical_bytes = valid
                .iter()
                .zip(&created)
                .map(|((_, path, _), (metadata, _))| {
                    path.len()
                        .saturating_add(logical_metadata_bytes(metadata) as usize)
                })
                .sum::<usize>();
            self.lifecycle_durability
                .record_visible_batch(&file_ids, created.len(), logical_bytes);
            timing.mark("publish");
            Ok(valid
                .iter()
                .zip(created)
                .map(|((index, _, _), (metadata, _))| (*index, metadata))
                .collect())
        })();
        match commit {
            Ok(created) => {
                for (index, metadata) in created {
                    outcomes[index] = Some(Ok(metadata));
                }
                self.bump_and_maybe_snapshot();
            }
            Err(error) => {
                for (index, _, _) in &valid {
                    outcomes[*index] = Some(Err(error));
                }
            }
        }
        outcomes
            .into_iter()
            .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
            .collect()
    }

    /// Commit independent namespace removals with one metadata-WAL barrier
    /// and one lifecycle retirement/watermark barrier. Namespace records are
    /// still replayed individually; only their durability cut is shared.
    fn commit_lifecycle_remove_group(
        &self,
        requests: &[LifecycleRemoveGroupRequest],
    ) -> Vec<RPCResult<()>> {
        let mut outcomes = (0..requests.len())
            .map(|_| None)
            .collect::<Vec<Option<RPCResult<()>>>>();
        let mut seen_paths = HashSet::new();
        let mut valid = Vec::<(usize, String, Metadata)>::new();
        for (index, request) in requests.iter().enumerate() {
            if !seen_paths.insert(request.path.clone()) {
                outcomes[index] = Some(Err(Error::NotFound));
                continue;
            }
            let Some(metadata) = self.metadata_storage.read(&request.path) else {
                outcomes[index] = Some(Err(Error::NotFound));
                continue;
            };
            if let Err(error) = self.parent_writable(&request.path, &request.cred) {
                outcomes[index] = Some(Err(error));
                continue;
            }
            if metadata.is_dir() && !self.metadata_storage.read_dirents(&request.path).is_empty() {
                outcomes[index] = Some(Err(Error::NotEmpty));
                continue;
            }
            valid.push((index, request.path.clone(), metadata));
        }
        if valid.is_empty() {
            return outcomes
                .into_iter()
                .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
                .collect();
        }

        let commit = (|| -> Result<(), Error> {
            let _publication = self.lifecycle_durability.is_v_before_d().then(|| {
                self.durability_publication
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            });
            let _namespace_layout = self
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.repair_all_layout_tails_locked()?;
            // Every alias of one inode shares the same `Metadata` wrapper, so
            // its pre-remove nlink is already the exact authority needed to
            // decide whether this group removes the final namespace link.
            // Build that decision once for the whole group.  Looking up every
            // inode again after removal used to scan and sort the complete
            // namespace for each path, making F deletes over N entries
            // O(F * N).
            let mut removed_regular_links = BTreeMap::<u64, (usize, u32, String)>::new();
            for (_, path, metadata) in &valid {
                if metadata.home_authority.is_some() || metadata.is_dir() || metadata.is_symlink() {
                    continue;
                }
                match removed_regular_links.entry(metadata.ino) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        if metadata.nlink == 0 {
                            return Err(Error::Io);
                        }
                        entry.insert((1, metadata.nlink, path.clone()));
                    }
                    std::collections::btree_map::Entry::Occupied(mut entry) => {
                        let (removed, nlink, last_path) = entry.get_mut();
                        if *nlink != metadata.nlink {
                            return Err(Error::Io);
                        }
                        *removed = removed.checked_add(1).ok_or(Error::NoSpace)?;
                        if *removed > *nlink as usize {
                            return Err(Error::Io);
                        }
                        *last_path = path.clone();
                    }
                }
            }
            // Publish every final-link removal as DetachNamespace first. A
            // direct opener publishes its PROVISIONAL pin before its final
            // root/overlay validation; scanning before this tombstone would
            // leave an unsafe scan->pin->successful-open window.
            let mut retained_final_paths = BTreeMap::<u64, String>::new();
            for (file_id, (removed, nlink, path)) in &removed_regular_links {
                if *removed == *nlink as usize {
                    retained_final_paths.insert(*file_id, path.clone());
                }
            }
            let paths = valid
                .iter()
                .map(|(_, path, _)| path.clone())
                .collect::<Vec<_>>();
            let records = self
                .metadata_storage
                .remove_logged_batch_retaining_with_durability(
                    &paths,
                    &retained_final_paths,
                    !self.lifecycle_durability.is_v_before_d(),
                )?;
            let lifecycle = self.lifecycle()?.clone();
            // A deferred metadata append is already part of V but is not yet
            // readable from the durable WAL. Advance the matching lifecycle
            // cursor in memory before releasing publication; otherwise the
            // next online tail check searches a durable log for a deliberately
            // volatile suffix and fails with EIO. These replay paths use only
            // deferred state transitions under V-before-D. The persistence
            // worker later closes metadata and lifecycle at one D prefix.
            if self.lifecycle_durability.is_v_before_d() {
                for record in &records {
                    self.apply_lifecycle_record_locked(record)?;
                }
            }
            // The tombstones above close the successful-open admission window.
            // Snapshot every CLIENT_FS pin table once for this whole commit;
            // retaining the snapshot beyond this namespace-locked batch would
            // make a later provisional pin invisible and is therefore forbidden.
            let active_direct_pins = if retained_final_paths.is_empty() {
                HashSet::new()
            } else {
                match self.direct_ofd_pins.read() {
                    Ok(inspector) => match inspector.as_ref() {
                        Some(inspector) => inspector
                            .active_local_pins()
                            .unwrap_or_else(|_| retained_final_paths.keys().copied().collect()),
                        None => HashSet::new(),
                    },
                    Err(_) => retained_final_paths.keys().copied().collect(),
                }
            };
            {
                let mut pending = self
                    .pending_direct_ofd_reclaims
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                pending.extend(retained_final_paths.keys().copied());
            }
            let mut immediately_reclaimable = Vec::with_capacity(retained_final_paths.len());
            for (file_id, path) in &retained_final_paths {
                let authority_open = self.opens.has_open_file(*file_id);
                let direct_pin = active_direct_pins.contains(file_id);
                if authority_open {
                    if self.opens.unlink_file(path, *file_id) {
                        return Err(Error::Io);
                    }
                    continue;
                }
                if direct_pin {
                    continue;
                }
                immediately_reclaimable.push(*file_id);
            }

            // Final inode records are one continuous WAL group rather than F
            // independent fsyncs.  The namespace tombstones above must remain
            // a prior step: only after they are visible can the one-shot CXL
            // direct-pin snapshot prove which detached inodes are reclaimable.
            let inode_records = self
                .metadata_storage
                .remove_inodes_logged_batch_with_durability(
                    &immediately_reclaimable,
                    !self.lifecycle_durability.is_v_before_d(),
                )?;
            let metadata_lsn = inode_records
                .last()
                .or_else(|| records.last())
                .map(|record| record.lsn);

            if !immediately_reclaimable.is_empty() {
                // Empty files need no lifecycle durability cut: their durable
                // metadata removal is complete recovery authority.  This call
                // enters the destructive gate and revalidates every range in
                // one state lock, so a racing data publication cannot be
                // mistaken for an empty-file retirement.  A validation miss
                // falls through to the general grouped transition without
                // having changed lifecycle state.
                let namespace_only_retired = match metadata_lsn {
                    Some(lsn) => match lifecycle
                        .unlink_empty_files_at_metadata_lsn_deferred(&immediately_reclaimable, lsn)
                    {
                        Ok(()) => true,
                        Err(Error::Invalid) => false,
                        Err(error) => return Err(error),
                    },
                    None => false,
                };
                if !namespace_only_retired {
                    match metadata_lsn {
                        Some(lsn) if self.lifecycle_durability.is_v_before_d() => lifecycle
                            .unlink_files_at_metadata_lsn_deferred(&immediately_reclaimable, lsn)?,
                        Some(lsn) => {
                            lifecycle.unlink_files_at_metadata_lsn(&immediately_reclaimable, lsn)?
                        }
                        None if self.lifecycle_durability.is_v_before_d() => {
                            lifecycle.unlink_files_deferred(&immediately_reclaimable)?
                        }
                        None => lifecycle.unlink_files(&immediately_reclaimable)?,
                    }
                }

                for file_id in &immediately_reclaimable {
                    self.lifecycle_write_admission.release_file(*file_id);
                }
                let mut pending = self
                    .pending_direct_ofd_reclaims
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for file_id in &immediately_reclaimable {
                    pending.remove(file_id);
                }
            } else if let Some(lsn) = metadata_lsn {
                // A group containing only directories, surviving hardlinks,
                // or still-pinned final files has no lifecycle retirement to
                // carry the metadata watermark. Advance it once for the whole
                // namespace group, never once per request.
                if self.lifecycle_durability.is_v_before_d() {
                    lifecycle.advance_metadata_lsn_deferred(lsn)?;
                } else {
                    lifecycle.advance_metadata_lsn(lsn)?;
                }
            }
            // Retain the exact namespace-publication sequence by FileId even
            // after the final dentry is gone. Direct-mutation D cursors use
            // this stable identity; a path lookup would be both racy and
            // incapable of locating an already unlinked object.
            let visible_file_ids = valid
                .iter()
                .map(|(_, _, metadata)| metadata.ino)
                .collect::<Vec<_>>();
            self.lifecycle_durability.record_visible_batch(
                &visible_file_ids,
                valid.len(),
                valid.iter().map(|(_, path, _)| path.len()).sum(),
            );
            Ok(())
        })();
        match commit {
            Ok(()) => {
                for (index, _, _) in &valid {
                    outcomes[*index] = Some(Ok(()));
                }
                self.bump_and_maybe_snapshot();
            }
            Err(error) => {
                for (index, _, _) in &valid {
                    outcomes[*index] = Some(Err(error));
                }
            }
        }
        outcomes
            .into_iter()
            .map(|outcome| outcome.unwrap_or(Err(Error::Io)))
            .collect()
    }
}

#[derive(Clone)]
pub struct LegofsServer {
    data: Arc<LegofsServerInner>,
    connection: Option<Arc<ServerConnectionState>>,
    observer: ObserverHandle,
}

fn complete_file_id(
    metadata: &Metadata,
    local_authority: u32,
    local_generation: u32,
) -> Result<FileId, Error> {
    let (home_authority, home_generation) = match metadata.home_authority {
        Some(authority) => (authority, metadata.home_generation),
        None => (local_authority, local_generation),
    };
    let identity = FileId {
        home_authority,
        home_generation,
        local_ino: metadata.ino,
    };
    identity.validate().map_err(|_| Error::Invalid)?;
    Ok(identity)
}

fn metadata_for_name_authority(
    mut metadata: Metadata,
    file: FileId,
    name_authority: u32,
) -> Result<Metadata, Error> {
    file.validate().map_err(|_| Error::Invalid)?;
    metadata.ino = file.local_ino;
    if name_authority == file.home_authority {
        metadata.home_authority = None;
        metadata.home_generation = 0;
    } else {
        metadata.home_authority = Some(file.home_authority);
        metadata.home_generation = file.home_generation;
    }
    if complete_file_id(&metadata, name_authority, file.home_generation)? != file {
        return Err(Error::Invalid);
    }
    Ok(metadata)
}

fn parent_path_and_name(path: &str) -> Result<(&str, &[u8]), Error> {
    let normalized = path.trim_end_matches('/');
    if normalized.is_empty() || normalized == "/" {
        return Err(Error::Invalid);
    }
    let split = normalized.rfind('/').ok_or(Error::Invalid)?;
    let parent = if split == 0 {
        "/"
    } else {
        &normalized[..split]
    };
    let name = &normalized.as_bytes()[split + 1..];
    if name.is_empty() {
        return Err(Error::Invalid);
    }
    Ok((parent, name))
}

fn dentry_key(
    path: &str,
    parent_metadata: &Metadata,
    local_authority: u32,
    local_generation: u32,
) -> Result<DentryKey, Error> {
    let (_, name) = parent_path_and_name(path)?;
    DentryKey::new(
        complete_file_id(parent_metadata, local_authority, local_generation)?,
        name,
    )
    .map_err(|_| Error::Invalid)
}

impl LegofsServer {
    pub(crate) fn install_direct_ofd_pin_inspector(
        &self,
        inspector: Arc<dyn DirectOfdPinInspector>,
    ) -> Result<(), Error> {
        let mut current = self.data.direct_ofd_pins.write().map_err(|_| Error::Io)?;
        if current.is_none() {
            *current = Some(inspector);
        }
        Ok(())
    }

    pub(crate) fn reap_released_direct_ofd_pins(&self) -> Result<usize, Error> {
        self.data.reap_released_direct_ofd_pins()
    }

    /// Record a direct-OFD release doorbell and enqueue at most one reaper on
    /// the existing bounded storage executor.  In particular, this function
    /// never executes namespace or lifecycle work on the CXL progress loop.
    /// A request that arrives while the worker is running is sticky and makes
    /// that same worker scan once more before it retires.
    pub(crate) fn schedule_released_direct_ofd_pin_reap(&self) -> Result<(), Error> {
        self.data
            .direct_ofd_reap_requested
            .store(true, Ordering::Release);
        if self
            .data
            .direct_ofd_reap_scheduled
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }

        let executor = match self.data.storage_executor.clone() {
            Some(executor) => executor,
            None => {
                self.data
                    .direct_ofd_reap_scheduled
                    .store(false, Ordering::Release);
                return Err(Error::NotSupported);
            }
        };
        let worker_data = Arc::clone(&self.data);
        let failure_data = Arc::clone(&self.data);
        if executor
            .schedule(move || worker_data.run_scheduled_direct_ofd_reaps())
            .is_err()
        {
            failure_data
                .direct_ofd_reap_scheduled
                .store(false, Ordering::Release);
            return Err(Error::Io);
        }
        Ok(())
    }

    /// The direct-OFD table is a release doorbell, not a general progress
    /// source.  Avoid touching its CXL cacheline while no zero-link inode is
    /// waiting for the last pin: those loads are unnecessary on hardware and
    /// become coherence transactions in the QEMU functional model.
    pub(crate) fn has_pending_direct_ofd_reclaims(&self) -> bool {
        !self
            .data
            .pending_direct_ofd_reclaims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    }

    pub fn new(cfg: &ServerConfig) -> Self {
        Self::new_with_observer(cfg, ObserverHandle::off())
    }

    pub fn new_with_observer(cfg: &ServerConfig, observer: ObserverHandle) -> Self {
        LegofsServer {
            data: Arc::new(LegofsServerInner::new(cfg)),
            connection: None,
            observer,
        }
    }

    pub fn observation_status(&self) -> ObservationStatus {
        self.observer.status()
    }

    pub fn observer_handle(&self) -> ObserverHandle {
        self.observer.clone()
    }

    pub(crate) fn install_range_persist_admission(
        &self,
        admission: Arc<dyn RangePersistAdmission>,
    ) -> Result<(), Error> {
        self.data
            .lifecycle_store
            .as_ref()
            .ok_or(Error::NotSupported)?
            .install_range_persist_admission(admission)
    }

    pub(crate) fn install_direct_metadata_store(
        &self,
        store: Arc<CxlDirectMetadataStore>,
    ) -> Result<(), Error> {
        let mut current = self.data.direct_metadata.write().map_err(|_| Error::Io)?;
        if current.is_some() {
            return Err(Error::Exists);
        }
        if let Some(lifecycle) = &self.data.lifecycle_store {
            let resolver: Arc<dyn DirectFileLayoutResolver> = lifecycle.clone();
            store
                .install_layout_resolver(resolver)
                .map_err(|_| Error::Io)?;
        }
        self.data
            .lifecycle_durability
            .install_layout_publisher(Arc::downgrade(&store))?;
        store.spawn_layout_publisher().map_err(|_| Error::Io)?;
        let sink: Arc<dyn MetadataPublicationSink> = store.clone();
        self.data
            .metadata_storage
            .install_publication_sink_with_rebuild(sink)?;
        *current = Some(store);
        Ok(())
    }

    /// Integration-only assembly hook for a pre-mapped CXL authority. Product
    /// startup uses `start_cxl_server`, which installs the same store before
    /// opening serving admission.
    #[doc(hidden)]
    pub fn install_direct_metadata_store_for_integration(
        &self,
        store: Arc<CxlDirectMetadataStore>,
    ) -> Result<(), Error> {
        self.install_direct_metadata_store(store)
    }

    pub(crate) fn direct_metadata_hint(
        &self,
        path: &str,
        warm_layouts: bool,
    ) -> Result<Option<DirectMetadataHint>, Error> {
        let store = self
            .data
            .direct_metadata
            .read()
            .map_err(|_| Error::Io)?
            .clone();
        let Some(store) = store else {
            return Ok(None);
        };
        if warm_layouts {
            store.publish_pending_layouts().map_err(|_| Error::Io)?;
        }
        self.data
            .metadata_storage
            .with_metadata_path_after_images(path, |components| {
                store
                    .register_metadata_path(components)
                    .map_err(|_| Error::Io)
            })
    }

    pub(crate) fn direct_metadata_enabled_for_connection(&self) -> bool {
        self.connection
            .as_ref()
            .and_then(|connection| connection.registration())
            .is_some_and(|registration| registration.direct_metadata_read)
    }

    /// Resolve and authorize a directory-local mutation candidate without
    /// changing allocator or persistence state. The coordinator must claim the
    /// exact `(parent, lane)` before the separate durable reservation below.
    pub(crate) async fn inspect_direct_mutation_directory(
        &self,
        cred: Cred,
        path: String,
        authority_id: u32,
        format_generation: u32,
        require_remaining_entry: bool,
    ) -> RPCResult<Option<(FileId, String)>> {
        self.run_storage_blocking(move |data| {
            if data.metadata_storage.wal().is_none() || data.lifecycle().is_err() {
                return Ok(None);
            }
            let (parent_path, _) = parent_path_and_name(&path)?;
            data.parent_writable(&path, &cred)?;
            let parent = data
                .read_metadata_checked(parent_path)?
                .ok_or(Error::NotFound)?;
            if !parent.is_dir()
                || parent.is_symlink()
                || parent.home_authority.is_some()
                || parent.ino == 0
                || parent.nlink == 0
            {
                return Ok(None);
            }
            let parent = complete_file_id(&parent, authority_id, format_generation)?;
            if parent.home_authority != authority_id || parent.home_generation != format_generation
            {
                return Ok(None);
            }
            if require_remaining_entry && data.read_dirents_checked(parent_path)?.is_empty() {
                return Ok(None);
            }
            Ok(Some((parent, parent_path.to_owned())))
        })
        .await
    }

    /// Reserve one durable inode interval only after a side-effect-free
    /// coordinator claim has excluded lane/parent conflicts.
    pub(crate) async fn reserve_direct_mutation_inode_block(
        &self,
        inode_count: u32,
    ) -> RPCResult<Option<u64>> {
        self.run_storage_blocking(move |data| {
            if inode_count == 0
                || data.metadata_storage.wal().is_none()
                || data.lifecycle().is_err()
            {
                return Ok(None);
            }
            let (inode_start, durable_record) = data
                .metadata_storage
                .reserve_inode_block_logged(inode_count)?;
            if durable_record.is_none() {
                return Ok(None);
            }
            Ok(Some(inode_start))
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn enable_direct_metadata_for_connection_for_test(&self) {
        let connection = self
            .connection
            .as_ref()
            .expect("test direct metadata connection is missing");
        *connection
            .registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(ConnectionRegistration {
            owner: 1,
            staged_session_id: None,
            lifecycle_blob: false,
            lifecycle_direct: false,
            lifecycle_direct_read: false,
            direct_metadata_read: true,
            selected_region: None,
            region_size: 0,
        });
    }

    pub(crate) fn install_authority_control(
        &self,
        authority_id: u32,
        mesh: Option<Arc<AuthorityMesh>>,
        transactions: Arc<AuthorityTransactionStore>,
    ) -> Result<(), Error> {
        {
            let mut control = self.data.authority_control.lock().map_err(|_| Error::Io)?;
            if control.is_some() {
                return Err(Error::Exists);
            }
            *control = Some(AuthorityControl {
                authority_id,
                mesh,
                transactions,
                next_transaction: Arc::new(AtomicU64::new(1)),
                namespace_publications: Arc::new(RwLock::new(NamespacePublicationIndex::default())),
            });
        }
        self.data.reconcile_namespace_publications()
    }

    fn authority_control(&self) -> Result<AuthorityControl, Error> {
        self.data
            .authority_control
            .lock()
            .map_err(|_| Error::Io)?
            .clone()
            .ok_or(Error::NotSupported)
    }

    pub(crate) async fn recovery_checkpoint(
        &self,
        identity: RecoveryControlIdentity,
    ) -> Result<RecoveryCheckpoint, Error> {
        if self.authority_control()?.authority_id != identity.authority {
            return Err(Error::Invalid);
        }
        self.run_storage_blocking(move |data| {
            let (data_domain, metadata_lsn, data_lsn, lifecycle_lsn) = data.checkpoint_now()?;
            Ok(RecoveryCheckpoint {
                identity,
                data_domain,
                metadata_lsn,
                data_lsn,
                lifecycle_lsn,
            })
        })
        .await
    }

    pub(crate) async fn internal_read_namespace(
        &self,
        path: String,
    ) -> RPCResult<Option<Metadata>> {
        self.data.read_metadata_checked(&path)
    }

    pub(crate) async fn internal_read_inode(&self, file: FileId) -> RPCResult<Option<Metadata>> {
        let control = self.authority_control()?;
        file.validate().map_err(|_| Error::Invalid)?;
        if file.home_authority != control.authority_id
            || file.home_generation != control.transactions.format_generation()
        {
            return Err(Error::Invalid);
        }
        let metadata = self.data.metadata_storage.read_inode(file.local_ino);
        if metadata.as_ref().is_some_and(|metadata| {
            complete_file_id(
                metadata,
                control.authority_id,
                control.transactions.format_generation(),
            )
            .ok()
                != Some(file)
        }) {
            return Err(Error::Io);
        }
        Ok(metadata)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn internal_prepare_namespace(
        &self,
        txid: TxId,
        participant_authority: u32,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        namespace_intent: NamespaceMutationIntent,
        coordinator_marker: Option<TxnRef>,
        namespace_publication: NamespaceParticipantPublication,
        cred: Cred,
    ) -> RPCResult<PreparedParticipant> {
        let control = self.authority_control()?;
        if participant_authority != control.authority_id {
            return Err(Error::Invalid);
        }
        self.run_storage_blocking(move |data| {
            let _namespace_layout = data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            data.validate_namespace_publication_locked(
                &control,
                &cred,
                &namespace_intent,
                &namespace_publication,
            )?;
            let prepared = control
                .transactions
                .prepare_namespace_publication(
                    txid,
                    participant_authority,
                    participants,
                    origin_serving_incarnation,
                    mutation_digest,
                    namespace_intent,
                    coordinator_marker,
                    namespace_publication.clone(),
                )
                .map_err(map_authority_transaction_error)?;
            let publication = control
                .transactions
                .namespace_publication(txid)
                .map_err(map_authority_transaction_error)?
                .ok_or(Error::Io)?;
            data.register_namespace_publication(
                &control,
                txid,
                mutation_digest,
                publication.coordinator_marker,
                &namespace_publication,
            )?;
            Ok(prepared)
        })
        .await
    }

    pub(crate) async fn internal_commit_transaction(
        &self,
        txid: TxId,
        mutation_digest: [u8; 32],
        dependencies: Vec<ParticipantPrepareReceipt>,
    ) -> RPCResult<()> {
        let control = self.authority_control()?;
        self.run_storage_blocking(move |data| {
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                control
                    .transactions
                    .commit(txid, mutation_digest, dependencies)
                    .map_err(map_authority_transaction_error)?;
                data.materialize_namespace_publication_locked(&control, txid)?;
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    pub(crate) async fn internal_abort_transaction(
        &self,
        txid: TxId,
        mutation_digest: [u8; 32],
    ) -> RPCResult<()> {
        let control = self.authority_control()?;
        self.run_storage_blocking(move |data| {
            let _namespace_layout = data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            control
                .transactions
                .abort(txid, mutation_digest)
                .map_err(map_authority_transaction_error)?;
            control
                .namespace_publications
                .write()
                .map_err(|_| Error::Io)?
                .remove_transaction(txid);
            Ok(())
        })
        .await
    }

    async fn prepare_cross_authority_transaction(
        &self,
        mut participants: Vec<u32>,
        mutation_digest: [u8; 32],
        namespace_intent: NamespaceMutationIntent,
        publications: BTreeMap<u32, NamespaceParticipantPublication>,
        cred: Cred,
    ) -> RPCResult<(TxId, Vec<ParticipantPrepareReceipt>, TxnRef)> {
        let control = self.authority_control()?;
        participants.sort_unstable();
        participants.dedup();
        if participants.len() < 2 || !participants.contains(&control.authority_id) {
            return Err(Error::Invalid);
        }
        if namespace_intent.digest().map_err(|_| Error::Invalid)? != mutation_digest {
            return Err(Error::Invalid);
        }
        if publications.len() != participants.len()
            || participants.iter().any(|authority| {
                publications
                    .get(authority)
                    .is_none_or(|publication| publication.participant_authority != *authority)
            })
        {
            return Err(Error::Invalid);
        }
        for publication in publications.values() {
            publication
                .validate(&namespace_intent)
                .map_err(|_| Error::Invalid)?;
        }
        let mesh = control.mesh.clone().ok_or(Error::NotSupported)?;
        let sequence = control.next_transaction.fetch_add(1, Ordering::Relaxed);
        if sequence == 0 {
            return Err(Error::Io);
        }
        let coordinator_generation =
            u32::try_from(control.transactions.serving_incarnation() >> 32)
                .map_err(|_| Error::Invalid)?;
        let txid = TxId {
            coordinator_authority: control.authority_id,
            coordinator_generation,
            sequence,
        };
        let local_publication = publications
            .get(&control.authority_id)
            .cloned()
            .ok_or(Error::Invalid)?;
        let local = self
            .internal_prepare_namespace(
                txid,
                control.authority_id,
                participants.clone(),
                control.transactions.serving_incarnation(),
                mutation_digest,
                namespace_intent.clone(),
                None,
                local_publication,
                cred.clone(),
            )
            .await?;
        let coordinator_marker = local.marker;
        let mut receipts = vec![local.receipt];
        let mut prepared_authorities = vec![control.authority_id];
        for participant in participants
            .iter()
            .copied()
            .filter(|authority| *authority != control.authority_id)
        {
            let remote_incarnation = mesh
                .serving_incarnation(participant)
                .map_err(|_| Error::Invalid)?;
            let remote = mesh
                .call(
                    participant,
                    &AuthorityInternalOp::Prepare {
                        txid,
                        participant_authority: participant,
                        participants: participants.clone(),
                        origin_serving_incarnation: remote_incarnation,
                        mutation_digest,
                        namespace_intent: Some(namespace_intent.clone()),
                        coordinator_marker: Some(coordinator_marker),
                        namespace_publication: publications.get(&participant).cloned(),
                        cred: Some(cred.clone()),
                    },
                )
                .await;
            match remote {
                Ok(AuthorityInternalResponse::Prepared(Ok(prepared))) => {
                    let expected = publications
                        .get(&participant)
                        .ok_or(Error::Invalid)?
                        .digest(&namespace_intent)
                        .map_err(|_| Error::Invalid)?;
                    if prepared.receipt.publication_digest != expected {
                        self.abort_prepared_participants(
                            &mesh,
                            txid,
                            mutation_digest,
                            &prepared_authorities,
                        )
                        .await;
                        return Err(Error::Io);
                    }
                    receipts.push(prepared.receipt);
                    prepared_authorities.push(participant);
                }
                _ => {
                    self.abort_prepared_participants(
                        &mesh,
                        txid,
                        mutation_digest,
                        &prepared_authorities,
                    )
                    .await;
                    return Err(Error::Io);
                }
            }
        }
        receipts.sort_by_key(|receipt| receipt.authority);
        self.internal_commit_transaction(txid, mutation_digest, receipts.clone())
            .await?;
        for participant in participants
            .iter()
            .copied()
            .filter(|authority| *authority != control.authority_id)
        {
            let response = mesh
                .call(
                    participant,
                    &AuthorityInternalOp::Commit {
                        txid,
                        mutation_digest,
                        dependencies: receipts.clone(),
                    },
                )
                .await;
            if !matches!(response, Ok(AuthorityInternalResponse::Unit(Ok(())))) {
                // COMMIT is already dependency-closed and every participant's
                // conditional publication is durable.  The coordinator marker
                // therefore defines the POSIX result even if this eager
                // materialization hint is interrupted; recovery or a later
                // retry can finish the local base-state fold.
                warn!(
                    "authority {} deferred namespace materialization for transaction {:?}",
                    participant, txid
                );
            }
        }
        Ok((txid, receipts, coordinator_marker))
    }

    async fn abort_prepared_participants(
        &self,
        mesh: &AuthorityMesh,
        txid: TxId,
        mutation_digest: [u8; 32],
        participants: &[u32],
    ) {
        let local_authority = self
            .authority_control()
            .map(|control| control.authority_id)
            .unwrap_or(u32::MAX);
        for participant in participants.iter().rev().copied() {
            if participant == local_authority {
                let _ = self.internal_abort_transaction(txid, mutation_digest).await;
            } else {
                let _ = mesh
                    .call(
                        participant,
                        &AuthorityInternalOp::Abort {
                            txid,
                            mutation_digest,
                        },
                    )
                    .await;
            }
        }
    }

    pub(crate) async fn routed_remove_metadata(
        self,
        context: Context,
        cred: Cred,
        path: String,
    ) -> RPCResult<()> {
        let control = match self.authority_control() {
            Ok(control) => control,
            Err(Error::NotSupported) => {
                return LegofsService::remove_metadata(self, context, cred, path).await;
            }
            Err(error) => return Err(error),
        };
        let metadata = self
            .data
            .read_metadata_checked(&path)?
            .ok_or(Error::NotFound)?;
        let generation = control.transactions.format_generation();
        let source_file = complete_file_id(&metadata, control.authority_id, generation)?;
        if source_file.home_authority == control.authority_id || metadata.is_dir() {
            return LegofsService::remove_metadata(self, context, cred, path).await;
        }
        let mesh = control.mesh.clone().ok_or(Error::NotSupported)?;
        let home_metadata = match mesh
            .call(
                source_file.home_authority,
                &AuthorityInternalOp::ReadInode { file: source_file },
            )
            .await
            .map_err(|_| Error::Io)?
        {
            AuthorityInternalResponse::Metadata(Ok(Some(metadata))) => metadata,
            AuthorityInternalResponse::Metadata(Ok(None)) => return Err(Error::NotFound),
            _ => return Err(Error::Io),
        };
        if complete_file_id(
            &home_metadata,
            source_file.home_authority,
            source_file.home_generation,
        )? != source_file
            || home_metadata.nlink == 0
        {
            return Err(Error::Io);
        }
        let (parent_path, _) = parent_path_and_name(&path)?;
        let parent = self
            .data
            .metadata_storage
            .read(parent_path)
            .ok_or(Error::NotFound)?;
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Unlink,
            source: dentry_key(&path, &parent, control.authority_id, generation)?,
            destination: None,
            source_file,
            destination_file: None,
            rename_flags: 0,
        };
        let mutation_digest = intent.digest().map_err(|_| Error::Invalid)?;
        let participants = vec![control.authority_id, source_file.home_authority];
        let publications = BTreeMap::from([
            (
                control.authority_id,
                NamespaceParticipantPublication {
                    participant_authority: control.authority_id,
                    dentries: vec![DentryPublication {
                        dentry: intent.source.clone(),
                        before_file: Some(source_file),
                        after_file: None,
                        after_metadata: None,
                    }],
                    inodes: vec![],
                },
            ),
            (
                source_file.home_authority,
                NamespaceParticipantPublication {
                    participant_authority: source_file.home_authority,
                    dentries: vec![],
                    inodes: vec![
                        legofs_common::serving_transport::internal::InodePublication {
                            file: source_file,
                            before_nlink: home_metadata.nlink,
                            after_nlink: home_metadata.nlink - 1,
                        },
                    ],
                },
            ),
        ]);
        let _ = self
            .prepare_cross_authority_transaction(
                participants,
                mutation_digest,
                intent,
                publications,
                cred,
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn routed_rename(
        self,
        context: Context,
        cred: Cred,
        from: String,
        to: String,
        flags: u32,
        source_authority: u32,
        destination_authority: u32,
    ) -> RPCResult<()> {
        if source_authority == destination_authority {
            return LegofsService::rename(self, context, cred, from, to, flags).await;
        }
        let control = self.authority_control()?;
        if source_authority != control.authority_id {
            return Err(Error::Invalid);
        }
        if flags & !1 != 0 {
            return Err(Error::NotSupported);
        }
        let metadata = self
            .data
            .read_metadata_checked(&from)?
            .ok_or(Error::NotFound)?;
        // Directory descendants are still represented by authority-local
        // path keys. Moving only the directory dentry would strand that
        // subtree on the source authority, so fail closed until directory
        // identity and child-root migration are transaction participants.
        if metadata.is_dir() {
            return Err(Error::NotSupported);
        }
        let mesh = control.mesh.clone().ok_or(Error::NotSupported)?;
        let destination_metadata = match mesh
            .call(
                destination_authority,
                &AuthorityInternalOp::ReadNamespace { path: to.clone() },
            )
            .await
            .map_err(|_| Error::Io)?
        {
            AuthorityInternalResponse::Metadata(Ok(metadata)) => metadata,
            _ => return Err(Error::Io),
        };
        if destination_metadata.is_some() {
            return if flags & 1 != 0 {
                Err(Error::Exists)
            } else {
                Err(Error::NotSupported)
            };
        }
        let generation = control.transactions.format_generation();
        let (source_parent_path, _) = parent_path_and_name(&from)?;
        let source_parent = self
            .data
            .metadata_storage
            .read(source_parent_path)
            .ok_or(Error::NotFound)?;
        let (destination_parent_path, _) = parent_path_and_name(&to)?;
        let destination_parent = match mesh
            .call(
                destination_authority,
                &AuthorityInternalOp::ReadNamespace {
                    path: destination_parent_path.to_owned(),
                },
            )
            .await
            .map_err(|_| Error::Io)?
        {
            AuthorityInternalResponse::Metadata(Ok(Some(metadata))) => metadata,
            AuthorityInternalResponse::Metadata(Ok(None)) => return Err(Error::NotFound),
            _ => return Err(Error::Io),
        };
        let source_file = complete_file_id(&metadata, source_authority, generation)?;
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Rename,
            source: dentry_key(&from, &source_parent, source_authority, generation)?,
            destination: Some(dentry_key(
                &to,
                &destination_parent,
                destination_authority,
                generation,
            )?),
            source_file,
            destination_file: None,
            rename_flags: flags,
        };
        let mutation_digest = intent.digest().map_err(|_| Error::Invalid)?;
        let mut participants = vec![
            source_authority,
            destination_authority,
            source_file.home_authority,
        ];
        participants.sort_unstable();
        participants.dedup();
        let mut publications = participants
            .iter()
            .map(|authority| {
                (
                    *authority,
                    NamespaceParticipantPublication {
                        participant_authority: *authority,
                        dentries: Vec::new(),
                        inodes: Vec::new(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        publications
            .get_mut(&source_authority)
            .ok_or(Error::Invalid)?
            .dentries
            .push(DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(source_file),
                after_file: None,
                after_metadata: None,
            });
        let destination_alias =
            metadata_for_name_authority(metadata, source_file, destination_authority)?;
        publications
            .get_mut(&destination_authority)
            .ok_or(Error::Invalid)?
            .dentries
            .push(DentryPublication {
                dentry: intent.destination.clone().ok_or(Error::Invalid)?,
                before_file: None,
                after_file: Some(source_file),
                after_metadata: Some(destination_alias),
            });
        let _ = self
            .prepare_cross_authority_transaction(
                participants,
                mutation_digest,
                intent,
                publications,
                cred,
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn routed_link(
        self,
        context: Context,
        cred: Cred,
        existing: String,
        new_path: String,
        source_authority: u32,
        destination_authority: u32,
    ) -> RPCResult<()> {
        if source_authority == destination_authority {
            return LegofsService::link(self, context, cred, existing, new_path).await;
        }
        let control = self.authority_control()?;
        if source_authority != control.authority_id {
            return Err(Error::Invalid);
        }
        let metadata = self
            .data
            .read_metadata_checked(&existing)?
            .ok_or(Error::NotFound)?;
        if metadata.is_dir() {
            return Err(Error::PermissionDenied);
        }
        let mesh = control.mesh.clone().ok_or(Error::NotSupported)?;
        let destination_metadata = match mesh
            .call(
                destination_authority,
                &AuthorityInternalOp::ReadNamespace {
                    path: new_path.clone(),
                },
            )
            .await
            .map_err(|_| Error::Io)?
        {
            AuthorityInternalResponse::Metadata(Ok(metadata)) => metadata,
            _ => return Err(Error::Io),
        };
        if destination_metadata.is_some() {
            return Err(Error::Exists);
        }
        let generation = control.transactions.format_generation();
        let (source_parent_path, _) = parent_path_and_name(&existing)?;
        let source_parent = self
            .data
            .metadata_storage
            .read(source_parent_path)
            .ok_or(Error::NotFound)?;
        let (destination_parent_path, _) = parent_path_and_name(&new_path)?;
        let destination_parent = match mesh
            .call(
                destination_authority,
                &AuthorityInternalOp::ReadNamespace {
                    path: destination_parent_path.to_owned(),
                },
            )
            .await
            .map_err(|_| Error::Io)?
        {
            AuthorityInternalResponse::Metadata(Ok(Some(metadata))) => metadata,
            AuthorityInternalResponse::Metadata(Ok(None)) => return Err(Error::NotFound),
            _ => return Err(Error::Io),
        };
        let source_file = complete_file_id(&metadata, source_authority, generation)?;
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Hardlink,
            source: dentry_key(&existing, &source_parent, source_authority, generation)?,
            destination: Some(dentry_key(
                &new_path,
                &destination_parent,
                destination_authority,
                generation,
            )?),
            source_file,
            destination_file: None,
            rename_flags: 0,
        };
        let mutation_digest = intent.digest().map_err(|_| Error::Invalid)?;
        let next_nlink = metadata.nlink.checked_add(1).ok_or(Error::NoSpace)?;
        let mut participants = vec![
            source_authority,
            destination_authority,
            source_file.home_authority,
        ];
        participants.sort_unstable();
        participants.dedup();
        let mut publications = participants
            .iter()
            .map(|authority| {
                (
                    *authority,
                    NamespaceParticipantPublication {
                        participant_authority: *authority,
                        dentries: Vec::new(),
                        inodes: Vec::new(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut destination_alias =
            metadata_for_name_authority(metadata.clone(), source_file, destination_authority)?;
        destination_alias.nlink = next_nlink;
        let mut source_alias =
            metadata_for_name_authority(metadata.clone(), source_file, source_authority)?;
        source_alias.nlink = next_nlink;
        publications
            .get_mut(&source_authority)
            .ok_or(Error::Invalid)?
            .dentries
            .push(DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(source_file),
                after_file: Some(source_file),
                after_metadata: Some(source_alias),
            });
        publications
            .get_mut(&destination_authority)
            .ok_or(Error::Invalid)?
            .dentries
            .push(DentryPublication {
                dentry: intent.destination.clone().ok_or(Error::Invalid)?,
                before_file: None,
                after_file: Some(source_file),
                after_metadata: Some(destination_alias),
            });
        publications
            .get_mut(&source_file.home_authority)
            .ok_or(Error::Invalid)?
            .inodes
            .push(
                legofs_common::serving_transport::internal::InodePublication {
                    file: source_file,
                    before_nlink: metadata.nlink,
                    after_nlink: next_nlink,
                },
            );
        let _ = self
            .prepare_cross_authority_transaction(
                participants,
                mutation_digest,
                intent,
                publications,
                cred,
            )
            .await?;
        Ok(())
    }

    /// Deterministic persistence-failure constructor used by cross-crate
    /// contract tests. Production launch paths always use [`Self::new`].
    #[doc(hidden)]
    pub fn new_with_persistence_faults_for_test(
        cfg: &ServerConfig,
        faults: Arc<PersistenceFaults>,
    ) -> Self {
        LegofsServer {
            data: Arc::new(LegofsServerInner::new_with_faults(cfg, Some(faults), None)),
            connection: None,
            observer: ObserverHandle::off(),
        }
    }

    #[cfg(test)]
    fn new_with_range_persist_provider_for_test(
        cfg: &ServerConfig,
        provider: Arc<dyn RangePersistProvider>,
    ) -> Self {
        LegofsServer {
            data: Arc::new(LegofsServerInner::new_with_faults(cfg, None, Some(provider))),
            connection: None,
            observer: ObserverHandle::off(),
        }
    }

    pub(crate) fn for_connection(&self) -> Self {
        LegofsServer {
            data: self.data.clone(),
            connection: Some(Arc::new(ServerConnectionState {
                server: Arc::downgrade(&self.data),
                registration: Mutex::new(None),
                audit_snapshot_sequence: AtomicU64::new(1),
                audit_snapshot: Mutex::new(None),
            })),
            observer: self.observer.clone(),
        }
    }

    /// Cross-crate contract-test constructor. Production listeners use the
    /// private [`Self::for_connection`] path for every accepted TCP stream.
    #[doc(hidden)]
    pub fn for_connection_for_test(&self) -> Self {
        self.for_connection()
    }

    /// Completes connection-owned cleanup after the transport has stopped.
    /// The listener keeps one guard outside `serve()` so cleanup is ordered on
    /// the same storage executor as every accepted lifecycle operation.
    #[doc(hidden)]
    pub async fn finish_connection(&self) -> RPCResult<()> {
        let registration = self
            .connection
            .as_ref()
            .and_then(|connection| connection.take_registration());
        let Some(registration) = registration else {
            return Ok(());
        };
        self.run_storage_blocking(move |data| {
            data.release_connection(registration);
            Ok(())
        })
        .await
    }

    pub(crate) async fn release_owner_by_op_ids(
        self,
        owner: u64,
        never_mapped_arena_op_ids: Vec<u64>,
    ) -> RPCResult<()> {
        self.data.fabric_counters.record_control(
            logical_metadata_bytes(&owner) + logical_metadata_bytes(&never_mapped_arena_op_ids),
        );
        if self
            .connection
            .as_ref()
            .and_then(|connection| connection.owner())
            .is_some_and(|registered_owner| registered_owner != owner)
        {
            return Err(Error::Invalid);
        }
        let result = self
            .run_storage_blocking(move |data| {
                data.release_owner_state_by_op_ids(owner, &never_mapped_arena_op_ids)
            })
            .await;
        if result.is_ok() {
            if let Some(connection) = &self.connection {
                connection.finish_owner_release(owner);
            }
        }
        result
    }

    pub(crate) fn connect_fabric_for_connection(&self, endpoint: FabricEndpoint) -> FabricSession {
        let request_bytes = logical_metadata_bytes(&endpoint);
        let session = self.data.connect_fabric(endpoint);
        info!("LEGOFS_FABRIC_SESSION={}", fabric_session_evidence(&session));
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(logical_metadata_bytes(&session)));
        if let Some(connection) = &self.connection {
            connection.register(&session);
        }
        session
    }

    fn abort_staged_session_for_connection(&self, session_id: u64) -> Result<(), Error> {
        let registration = self
            .connection
            .as_ref()
            .and_then(|connection| connection.registration())
            .filter(|registration| registration.staged_session_id == Some(session_id))
            .ok_or(Error::Invalid)?;
        self.data
            .disconnect_staging_session(session_id, registration.owner);
        Ok(())
    }

    fn lifecycle_connection_owner(&self) -> Result<u64, Error> {
        self.connection
            .as_ref()
            .and_then(|connection| connection.registration())
            .filter(|registration| registration.lifecycle_blob)
            .map(|registration| registration.owner)
            .ok_or(Error::Invalid)
    }

    fn require_lifecycle_owner(&self, claimed_owner: u64) -> Result<u64, Error> {
        let registered_owner = self.lifecycle_connection_owner()?;
        if claimed_owner != registered_owner {
            return Err(Error::Invalid);
        }
        Ok(registered_owner)
    }

    fn require_lifecycle_direct(
        &self,
        claimed_owner: u64,
    ) -> Result<ConnectionRegistration, Error> {
        let registration = self
            .connection
            .as_ref()
            .and_then(|connection| connection.registration())
            .filter(|registration| {
                registration.lifecycle_blob
                    && registration.lifecycle_direct
                    && registration.owner == claimed_owner
                    && registration.selected_region.is_some()
                    && registration.region_size > 0
            })
            .ok_or(Error::Invalid)?;
        Ok(registration)
    }

    fn require_lifecycle_direct_read(
        &self,
        claimed_owner: u64,
    ) -> Result<ConnectionRegistration, Error> {
        let registration = self
            .connection
            .as_ref()
            .and_then(|connection| connection.registration())
            .filter(|registration| {
                registration.lifecycle_blob
                    && registration.lifecycle_direct_read
                    && registration.owner == claimed_owner
                    && registration.selected_region.is_some()
                    && registration.region_size > 0
            })
            .ok_or(Error::NotSupported)?;
        Ok(registration)
    }

    fn validate_lifecycle_read_snapshot_grant(
        registration: ConnectionRegistration,
        owner: u64,
        file_id: u64,
        region_id: FabricRegionId,
        grant: &LifecycleReadSnapshotGrant,
    ) -> Result<(), Error> {
        if grant.lease.read_snapshot_id == 0
            || grant.lease.owner != owner
            || grant.lease.file_id != file_id
            || grant.lease.server_epoch == 0
            || grant.region_id != region_id
            || grant.entries.iter().any(|entry| {
                entry.range.length == 0
                    || entry
                        .range
                        .start
                        .checked_add(u64::from(entry.range.length))
                        .is_none()
                    || entry.data_length != entry.range.length
                    || entry.extent_id == 0
                    || entry.extent_generation == 0
                    || entry.mapping_length < u64::from(entry.data_length)
                    || entry
                        .mapping_offset
                        .checked_add(entry.mapping_length)
                        .filter(|end| *end <= registration.region_size)
                        .is_none()
                    || entry.publication.is_none()
            })
        {
            return Err(Error::Io);
        }
        Ok(())
    }

    pub(crate) async fn commit_direct_write_outcomes(
        &self,
        cred: Cred,
        file_id: u64,
        new_file_size: Option<usize>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    ) -> RPCResult<Vec<LifecycleDirectWriteOutcome>> {
        let owner = self.lifecycle_connection_owner()?;
        self.require_lifecycle_direct(owner)?;
        let invalid_header = if file_id == 0 {
            Some("file_id")
        } else if new_file_size == Some(0) {
            Some("zero_size")
        } else if items.is_empty() {
            Some("empty_items")
        } else if items.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
            Some("item_count")
        } else {
            None
        };
        if let Some(reason) = invalid_header {
            eprintln!(
                "legofs: direct-write rpc rejected reason={} owner={} file={} size={:?} items={}",
                reason,
                owner,
                file_id,
                new_file_size,
                items.len()
            );
            return Err(Error::Invalid);
        }
        if let Some((index, item)) = items.iter().enumerate().find(|(_, item)| {
            item.request.owner != owner
                || item.request.file_id != file_id
                || item.arena_lease.owner != owner
        }) {
            eprintln!("legofs: direct-write rpc rejected reason=item_identity owner={} file={} index={} request_owner={} request_file={} arena_owner={} arena_file={}",
                owner, file_id, index, item.request.owner, item.request.file_id,
                item.arena_lease.owner, item.arena_lease.file_id);
            return Err(Error::Invalid);
        }
        let dirty_bytes = items
            .iter()
            .flat_map(|item| item.dirty_spans.iter())
            .map(|span| span.length as usize)
            .sum();
        self.enqueue_lifecycle_write_group(LifecycleWriteGroupRequest {
            cred,
            file_id,
            new_file_size,
            dirty_bytes,
            items,
            publication_identities: Vec::new(),
        })
        .await
    }

    async fn enqueue_lifecycle_write_group(
        &self,
        request: LifecycleWriteGroupRequest,
    ) -> RPCResult<Vec<LifecycleDirectWriteOutcome>> {
        let mut results = self.enqueue_lifecycle_write_groups(vec![request]).await;
        results.pop().unwrap_or(Err(Error::Io))
    }

    /// Publish one already ordered authority prefix into the group queue in a
    /// single admission. This preserves the ring's record order while letting
    /// the storage worker commit records from the same lane in one lifecycle
    /// cut instead of forcing one cut per record.
    async fn enqueue_lifecycle_write_groups(
        &self,
        requests: Vec<LifecycleWriteGroupRequest>,
    ) -> Vec<RPCResult<Vec<LifecycleDirectWriteOutcome>>> {
        if requests.is_empty() {
            return Vec::new();
        }
        let mut results = Vec::with_capacity(requests.len());
        let start_leader = {
            let mut group = self.data.lifecycle_write_group.lock().await;
            for request in requests {
                let (reply, result) = tokio::sync::oneshot::channel();
                group.pending.push_back(LifecycleWriteGroupEntry {
                    request,
                    reply,
                    enqueued_at: Instant::now(),
                });
                results.push(result);
            }
            if group.leader_active {
                false
            } else {
                group.leader_active = true;
                true
            }
        };
        if start_leader {
            let server = self.clone();
            tokio::spawn(async move {
                // Let already-runnable producers enqueue their ready cohort.
                // A timer cannot establish any additional commit precondition.
                tokio::task::yield_now().await;
                server.drain_lifecycle_write_groups().await;
            });
        }
        let mut outcomes = Vec::with_capacity(results.len());
        for result in results {
            outcomes.push(result.await.unwrap_or(Err(Error::Io)));
        }
        outcomes
    }

    async fn drain_lifecycle_write_groups(self) {
        loop {
            let entries = {
                let mut group = self.data.lifecycle_write_group.lock().await;
                if group.pending.is_empty() {
                    group.leader_active = false;
                    return;
                }
                let mut item_count = 0usize;
                let mut entries = Vec::new();
                while let Some(next) = group.pending.front() {
                    let next_count = next.request.items.len();
                    if !entries.is_empty()
                        && item_count + next_count > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize
                    {
                        break;
                    }
                    let next = group.pending.pop_front().expect("front entry exists");
                    item_count += next_count;
                    entries.push(next);
                    if item_count >= LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
                        break;
                    }
                }
                entries
            };

            let mut requests = Vec::with_capacity(entries.len());
            let mut replies = Vec::with_capacity(entries.len());
            let mut dirty_bytes = Vec::with_capacity(entries.len());
            let mut enqueued_at = Vec::with_capacity(entries.len());
            let total_items = entries
                .iter()
                .map(|entry| entry.request.items.len())
                .sum::<usize>();
            for entry in entries {
                dirty_bytes.push(entry.request.dirty_bytes);
                enqueued_at.push(entry.enqueued_at);
                requests.push(entry.request);
                replies.push(entry.reply);
            }
            let expected = requests.len();
            self.data
                .fabric_counters
                .record_direct_write_commit_group(expected, total_items);
            let queue_max_ns = enqueued_at
                .iter()
                .map(|at| at.elapsed().as_nanos())
                .max()
                .unwrap_or(0);
            let execute_started = Instant::now();
            let grouped = self
                .run_storage_blocking(move |data| Ok(data.commit_lifecycle_write_group(&requests)))
                .await;
            let execute_ns = execute_started.elapsed().as_nanos();
            if queue_max_ns + execute_ns >= 100_000_000 {
                eprintln!("LEGOFS_LIFECYCLE_GROUP_TIMING kind=write requests={} queue_max_ns={} execute_ns={} transport_ok={}", expected, queue_max_ns, execute_ns, grouped.is_ok());
            }
            let outcomes = match grouped {
                Ok(outcomes) if outcomes.len() == expected => outcomes,
                _ => (0..expected).map(|_| Err(Error::Io)).collect(),
            };
            for (((reply, outcome), bytes), enqueued_at) in replies
                .into_iter()
                .zip(outcomes)
                .zip(dirty_bytes)
                .zip(enqueued_at)
            {
                let success = matches!(
                    &outcome,
                    Ok(results)
                        if !results.is_empty()
                            && results.iter().all(|result| {
                                result.status == LifecycleOperationStatus::Success
                            })
                );
                if success {
                    self.data.fabric_counters.record_data(
                        FabricDataPath::TrustedDirect,
                        FabricIoDirection::Write,
                        bytes,
                    );
                    if !self.data.lifecycle_durability.is_v_before_d() {
                        self.data
                            .visibility_durability
                            .record_foreground_d_wait(enqueued_at.elapsed());
                    }
                }
                let _ = reply.send(outcome);
            }
        }
    }

    async fn enqueue_lifecycle_create_group(
        &self,
        request: LifecycleCreateGroupRequest,
    ) -> RPCResult<Metadata> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let start_leader = {
            let mut group = self.data.lifecycle_create_group.lock().await;
            group.pending.push_back(LifecycleCreateGroupEntry {
                request,
                reply,
                enqueued_at: Instant::now(),
            });
            if group.leader_active {
                false
            } else {
                group.leader_active = true;
                true
            }
        };
        if start_leader {
            let server = self.clone();
            tokio::spawn(async move {
                // Let already-runnable producers enqueue their ready cohort.
                // A timer cannot establish any additional commit precondition.
                tokio::task::yield_now().await;
                server.drain_lifecycle_create_groups().await;
            });
        }
        result.await.unwrap_or(Err(Error::Io))
    }

    async fn drain_lifecycle_create_groups(self) {
        loop {
            let entries = {
                let mut group = self.data.lifecycle_create_group.lock().await;
                if group.pending.is_empty() {
                    group.leader_active = false;
                    return;
                }
                let take = group
                    .pending
                    .len()
                    .min(LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize);
                group.pending.drain(..take).collect::<Vec<_>>()
            };
            let mut requests = Vec::with_capacity(entries.len());
            let mut replies = Vec::with_capacity(entries.len());
            let mut enqueued_at = Vec::with_capacity(entries.len());
            for entry in entries {
                enqueued_at.push(entry.enqueued_at);
                requests.push(entry.request);
                replies.push(entry.reply);
            }
            let expected = requests.len();
            self.data
                .fabric_counters
                .record_namespace_create_commit_group(expected);
            let queue_max_ns = enqueued_at
                .iter()
                .map(|at| at.elapsed().as_nanos())
                .max()
                .unwrap_or(0);
            let execute_started = Instant::now();
            let grouped = self
                .run_storage_blocking(move |data| Ok(data.commit_lifecycle_create_group(&requests)))
                .await;
            let execute_ns = execute_started.elapsed().as_nanos();
            if queue_max_ns + execute_ns >= 100_000_000 {
                eprintln!("LEGOFS_LIFECYCLE_GROUP_TIMING kind=create requests={} queue_max_ns={} execute_ns={} transport_ok={}", expected, queue_max_ns, execute_ns, grouped.is_ok());
            }
            let outcomes = match grouped {
                Ok(outcomes) if outcomes.len() == expected => outcomes,
                _ => (0..expected).map(|_| Err(Error::Io)).collect(),
            };
            for ((reply, outcome), enqueued_at) in
                replies.into_iter().zip(outcomes).zip(enqueued_at)
            {
                if outcome.is_ok() && !self.data.lifecycle_durability.is_v_before_d() {
                    self.data
                        .visibility_durability
                        .record_foreground_d_wait(enqueued_at.elapsed());
                }
                let _ = reply.send(outcome);
            }
        }
    }

    async fn enqueue_lifecycle_remove_group(
        &self,
        request: LifecycleRemoveGroupRequest,
    ) -> RPCResult<()> {
        let (reply, result) = tokio::sync::oneshot::channel();
        let start_leader = {
            let mut group = self.data.lifecycle_remove_group.lock().await;
            group.pending.push_back(LifecycleRemoveGroupEntry {
                request,
                reply,
                enqueued_at: Instant::now(),
            });
            if group.leader_active {
                false
            } else {
                group.leader_active = true;
                true
            }
        };
        if start_leader {
            let server = self.clone();
            tokio::spawn(async move {
                // Let already-runnable producers enqueue their ready cohort.
                // A timer cannot establish any additional commit precondition.
                tokio::task::yield_now().await;
                server.drain_lifecycle_remove_groups().await;
            });
        }
        result.await.unwrap_or(Err(Error::Io))
    }

    async fn drain_lifecycle_remove_groups(self) {
        loop {
            let entries = {
                let mut group = self.data.lifecycle_remove_group.lock().await;
                if group.pending.is_empty() {
                    group.leader_active = false;
                    return;
                }
                let take = group
                    .pending
                    .len()
                    .min(LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize);
                group.pending.drain(..take).collect::<Vec<_>>()
            };
            let mut requests = Vec::with_capacity(entries.len());
            let mut replies = Vec::with_capacity(entries.len());
            let mut enqueued_at = Vec::with_capacity(entries.len());
            for entry in entries {
                enqueued_at.push(entry.enqueued_at);
                requests.push(entry.request);
                replies.push(entry.reply);
            }
            let expected = requests.len();
            self.data
                .fabric_counters
                .record_namespace_remove_commit_group(expected);
            let queue_max_ns = enqueued_at
                .iter()
                .map(|at| at.elapsed().as_nanos())
                .max()
                .unwrap_or(0);
            let execute_started = Instant::now();
            let grouped = self
                .run_storage_blocking(move |data| Ok(data.commit_lifecycle_remove_group(&requests)))
                .await;
            let execute_ns = execute_started.elapsed().as_nanos();
            if queue_max_ns + execute_ns >= 100_000_000 {
                eprintln!("LEGOFS_LIFECYCLE_GROUP_TIMING kind=remove requests={} queue_max_ns={} execute_ns={} transport_ok={}", expected, queue_max_ns, execute_ns, grouped.is_ok());
            }
            let outcomes = match grouped {
                Ok(outcomes) if outcomes.len() == expected => outcomes,
                _ => (0..expected).map(|_| Err(Error::Io)).collect(),
            };
            for ((reply, outcome), enqueued_at) in
                replies.into_iter().zip(outcomes).zip(enqueued_at)
            {
                if outcome.is_ok() && !self.data.lifecycle_durability.is_v_before_d() {
                    self.data
                        .visibility_durability
                        .record_foreground_d_wait(enqueued_at.elapsed());
                }
                let _ = reply.send(outcome);
            }
        }
    }

    async fn run_storage_blocking<T, F>(&self, operation: F) -> RPCResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<LegofsServerInner>) -> RPCResult<T> + Send + 'static,
    {
        let data = self.data.clone();
        match &self.data.storage_executor {
            Some(executor) => executor.run(move || operation(data)).await?,
            None => operation(data),
        }
    }

    async fn run_lifecycle_blocking<T, F>(&self, operation: F) -> RPCResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<LifecycleStore>) -> RPCResult<T> + Send + 'static,
    {
        self.data.lifecycle()?;
        self.run_storage_blocking(move |data| {
            let lifecycle = data.lifecycle()?.clone();
            operation(lifecycle)
        })
        .await
    }

    fn release_lifecycle_admission_if_terminal(
        &self,
        op_id: u64,
        result: &RPCResult<LifecycleOperationResult>,
    ) {
        if matches!(result, Ok(operation) if operation.status.is_terminal()) {
            self.data.lifecycle_write_admission.release_operation(op_id);
        }
    }

    pub fn log_stats(&self) {
        let stats = self.data.data_storage.stats();
        let fabric = self.data.fabric_stats();
        info!(
            "legofs server stats: read_access_ops={} read_access_bytes={} write_access_ops={} write_access_bytes={} read_fabric_ops={} read_fabric_bytes={} write_fabric_ops={} write_fabric_bytes={}",
            stats.read_access_ops,
            stats.read_access_bytes,
            stats.write_access_ops,
            stats.write_access_bytes,
            stats.read_fabric_ops,
            stats.read_fabric_bytes,
            stats.write_fabric_ops,
            stats.write_fabric_bytes,
        );
        info!(
            "legofs fabric stats: control_ops={} control_metadata_bytes={} legacy_read_file_block_ops={} legacy_write_file_block_ops={} legacy_read_fabric_block_ops={} legacy_write_fabric_block_ops={} staged_read_ops={} staged_read_bytes={} staged_write_ops={} staged_write_bytes={} trusted_direct_read_ops={} trusted_direct_read_bytes={} trusted_direct_write_ops={} trusted_direct_write_bytes={} blob_read_ops={} blob_read_bytes={} blob_write_ops={} blob_write_bytes={} stale_ref_rejections={} epoch_rejections={} checksum_failures={} lease_rejections={} quarantine_events={} owner_teardowns={} active_leases={} quarantined_slots={}",
            fabric.control_ops,
            fabric.control_metadata_bytes,
            fabric.legacy_read_file_block_ops,
            fabric.legacy_write_file_block_ops,
            fabric.legacy_read_fabric_block_ops,
            fabric.legacy_write_fabric_block_ops,
            fabric.staged_read_ops,
            fabric.staged_read_bytes,
            fabric.staged_write_ops,
            fabric.staged_write_bytes,
            fabric.trusted_direct_read_ops,
            fabric.trusted_direct_read_bytes,
            fabric.trusted_direct_write_ops,
            fabric.trusted_direct_write_bytes,
            fabric.blob_read_ops,
            fabric.blob_read_bytes,
            fabric.blob_write_ops,
            fabric.blob_write_bytes,
            fabric.stale_ref_rejections,
            fabric.epoch_rejections,
            fabric.checksum_failures,
            fabric.lease_rejections,
            fabric.quarantine_events,
            fabric.owner_teardowns,
            fabric.active_leases,
            fabric.quarantined_slots,
        );
    }
}

fn logical_metadata_bytes<T: serde::Serialize>(value: &T) -> u64 {
    bincode::serialized_size(value).unwrap_or(0)
}

fn map_authority_transaction_error(error: AuthorityTransactionError) -> Error {
    match error {
        AuthorityTransactionError::Invalid => Error::Invalid,
        AuthorityTransactionError::Conflict => Error::Exists,
        AuthorityTransactionError::NotFound => Error::NotFound,
        AuthorityTransactionError::NotDurable
        | AuthorityTransactionError::DependencyOpen
        | AuthorityTransactionError::Io => Error::Io,
    }
}

fn encode_dirents(entries: BTreeMap<String, legofs_common::file::FileType>) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(entries.len() * 16);
    for (name, file_type) in entries {
        if name.len() > u8::MAX as usize {
            continue;
        }
        encoded.push(file_type as u8);
        encoded.push(name.len() as u8);
        encoded.extend_from_slice(name.as_bytes());
    }
    encoded
}

impl LegofsServer {
    async fn lifecycle_metadata_view_from_metadata(
        &self,
        owner: u64,
        metadata: Metadata,
        acquire_read_snapshot: bool,
    ) -> RPCResult<LifecycleMetadataView> {
        if metadata.home_authority.is_some() {
            return Ok(LifecycleMetadataView {
                metadata,
                range_length: 0,
                read_snapshot: None,
            });
        }
        let mut read_snapshot = None;
        let range_length = if !metadata.is_dir() && !metadata.is_symlink() {
            let file_id = metadata.ino;
            let direct_read = if acquire_read_snapshot && metadata.size != 0 {
                match self.require_lifecycle_direct_read(owner) {
                    Ok(registration) => Some((
                        registration,
                        registration.selected_region.ok_or(Error::Invalid)?,
                    )),
                    Err(Error::NotSupported) => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let lifecycle_view = self
                .run_lifecycle_blocking(move |lifecycle| {
                    let info = lifecycle.file_info(file_id)?;
                    let snapshot = if let Some((_, region_id)) = direct_read {
                        match lifecycle.acquire_read_snapshot(owner, file_id, region_id) {
                            Ok(snapshot) => Some(snapshot),
                            Err(Error::NotSupported) => None,
                            Err(error) => return Err(error),
                        }
                    } else {
                        None
                    };
                    Ok((info, snapshot))
                })
                .await;
            let (info, snapshot) = match lifecycle_view {
                Ok(info) => info,
                // The namespace WAL can become visible just before the grouped
                // lifecycle identity. An empty file is already complete.
                Err(Error::NotFound) if metadata.size == 0 => {
                    return Ok(LifecycleMetadataView {
                        metadata,
                        range_length: 0,
                        read_snapshot: None,
                    });
                }
                Err(error) => return Err(error),
            };
            if !info.exists {
                return Err(Error::NotFound);
            }
            if let Some(snapshot) = snapshot {
                let (registration, region_id) = direct_read.ok_or(Error::Io)?;
                if let Err(error) = Self::validate_lifecycle_read_snapshot_grant(
                    registration,
                    owner,
                    file_id,
                    region_id,
                    &snapshot,
                ) {
                    let lease = snapshot.lease;
                    if self
                        .run_lifecycle_blocking(move |lifecycle| {
                            lifecycle.release_read_snapshot(lease, &[], false)
                        })
                        .await
                        .is_err()
                    {
                        return Err(Error::Io);
                    }
                    return Err(error);
                }
                read_snapshot = Some(snapshot);
            }
            info.range_length
        } else {
            0
        };
        Ok(LifecycleMetadataView {
            metadata,
            range_length,
            read_snapshot,
        })
    }

    async fn finish_lifecycle_open_path(
        &self,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        metadata: Metadata,
        open_pinned: bool,
        acquire_read_snapshot: bool,
    ) -> RPCResult<Option<LifecycleOpenView>> {
        let file_id = metadata.ino;
        let view = match self
            .lifecycle_metadata_view_from_metadata(owner, metadata, acquire_read_snapshot)
            .await
        {
            Ok(view) => view,
            Err(error) => {
                if open_pinned
                    && self
                        .close_path_identity(cred, owner, ofd_id, path, Some(file_id))
                        .await
                        .is_err()
                {
                    return Err(Error::Io);
                }
                return match error {
                    Error::NotFound => Ok(None),
                    error => Err(error),
                };
            }
        };
        Ok(Some(LifecycleOpenView { view, open_pinned }))
    }

    /// Materialize one client-published create into the authority's in-memory
    /// namespace and lifecycle state. The grouped commit owns V/D ordering;
    /// this method returns after V for a coherent V-before-D profile.
    pub(crate) async fn apply_direct_mutation_create(
        &self,
        apply: DirectMutationApplyCreate,
    ) -> RPCResult<Metadata> {
        let metadata = apply
            .visible
            .metadata
            .to_metadata(apply.visible.file, apply.visible.file.home_authority)
            .map_err(|_| Error::Invalid)?;
        if metadata.is_dir()
            || metadata.is_symlink()
            || metadata.size != 0
            || metadata.nlink != 1
            || metadata.ino != apply.visible.file.local_ino
        {
            return Err(Error::Invalid);
        }
        let path = apply.path;
        let created = self
            .enqueue_lifecycle_create_group(LifecycleCreateGroupRequest {
                cred: apply.cred,
                path: path.clone(),
                metadata: metadata.clone(),
                open_pin: Some(LifecycleCreateOpenPin {
                    owner: apply.visible.owner,
                    ofd_id: apply.visible.ofd_id,
                }),
            })
            .await;
        let created = match created {
            Ok(created) => created,
            Err(Error::Exists) => {
                let existing = self.data.metadata_storage.read(&path);
                log::error!(
                    "LEGOFS_DIRECT_CREATE_CONFLICT path={:?} expected_ino={} existing_ino={} exact_metadata_match={}",
                    path,
                    metadata.ino,
                    existing.as_ref().map_or(0, |metadata| metadata.ino),
                    existing.as_ref() == Some(&metadata),
                );
                return Err(Error::Exists);
            }
            Err(error) => return Err(error),
        };
        if created.ino != apply.visible.file.local_ino
            || created.home_authority.is_some()
            || created.home_generation != 0
        {
            return Err(Error::Io);
        }
        Ok(created)
    }

    /// Install one command-free small-file generation through the existing
    /// lifecycle group-commit machinery, then consume the provisional OFD
    /// pin. The shared-memory record is only an input after the authority's
    /// linked-object verifier has produced `DirectMutationApplyFileVersion`.
    pub(crate) async fn apply_direct_mutation_file_version(
        &self,
        apply: DirectMutationApplyFileVersion,
    ) -> RPCResult<()> {
        let body = apply.visible.body;
        let item = body.lifecycle_item().map_err(|_| Error::Invalid)?;
        let publication_identity = PayloadPublicationIdentity::DirectMutation {
            lane_id: apply.lane_id,
            lane_generation: apply.lane_generation,
            record_sequence: apply.visible.sequence,
        };
        let size = usize::try_from(body.size).map_err(|_| Error::Invalid)?;
        let dirty_bytes = usize::try_from(body.dirty_span.length).map_err(|_| Error::Invalid)?;
        if item.request.file_id != body.file.local_ino
            || item.request.owner != body.owner
            || item.request.op_id != body.arena_lease.op_id
            || item.arena_lease != body.arena_lease
        {
            return Err(Error::Invalid);
        }
        let op_id = item.request.op_id;
        let results = self
            .enqueue_lifecycle_write_group(LifecycleWriteGroupRequest {
                cred: apply.cred.clone(),
                file_id: body.file.local_ino,
                new_file_size: Some(size),
                dirty_bytes,
                items: vec![item],
                publication_identities: vec![(op_id, publication_identity)],
            })
            .await?;
        let [result] = results.as_slice() else {
            return Err(Error::Io);
        };
        if result.status != LifecycleOperationStatus::Success
            || result.op_id != body.arena_lease.op_id
            || result.owner != body.owner
            || result.file_id != body.file.local_ino
            || result.extent_id != body.arena_lease.extent_id
            || result.extent_generation != body.arena_lease.extent_generation
        {
            return Err(Error::Io);
        }
        self.close_path_identity(
            apply.cred,
            body.owner,
            body.ofd_id,
            apply.path,
            Some(body.file.local_ino),
        )
        .await
    }

    /// Materialize one ordinary PGAS write record through the existing
    /// lifecycle group coordinator. The producer waits for the applied cursor,
    /// so this method establishes filesystem visibility without closing the
    /// OFD or replacing the direct-directory after-image.
    pub(crate) async fn apply_direct_mutation_write_delta(
        &self,
        apply: DirectMutationApplyWriteDelta,
    ) -> RPCResult<bool> {
        let body = apply.visible.body;
        let item = body.lifecycle_item().map_err(|_| Error::Invalid)?;
        let publication_identity = PayloadPublicationIdentity::DirectMutation {
            lane_id: apply.lane_id,
            lane_generation: apply.lane_generation,
            record_sequence: apply.visible.sequence,
        };
        let dirty_bytes = usize::try_from(body.dirty_span.length).map_err(|_| Error::Invalid)?;
        let new_file_size = (body.new_file_size != 0)
            .then(|| usize::try_from(body.new_file_size).map_err(|_| Error::Invalid))
            .transpose()?;
        let results = self
            .enqueue_lifecycle_write_group(LifecycleWriteGroupRequest {
                cred: apply.cred,
                file_id: body.file.local_ino,
                new_file_size,
                dirty_bytes,
                items: vec![item.clone()],
                publication_identities: vec![(item.request.op_id, publication_identity)],
            })
            .await?;
        let [result] = results.as_slice() else {
            return Err(Error::Io);
        };
        if result.status != LifecycleOperationStatus::Success
            || result.op_id != body.arena_lease.op_id
            || result.owner != body.owner
            || result.file_id != body.file.local_ino
            || result.extent_id != body.arena_lease.extent_id
            || result.extent_generation != body.arena_lease.extent_generation
        {
            return Err(Error::Io);
        }
        result.writer_receipt_for(&item.request, body.arena_lease)
    }

    /// Apply one ordered prefix from the reusable serving-lane write ring.
    /// The CXL authority validates every exact LIVE OFD pin before entering
    /// here; the lifecycle store independently validates arena capabilities
    /// and current-range transitions. One queue admission lets the existing
    /// lifecycle group engine commit the complete prefix in a single cut.
    pub(crate) async fn apply_direct_write_ring_records(
        &self,
        lane_id: u32,
        lane_generation: u64,
        records: &[DirectWriteRingRecord],
    ) -> RPCResult<Vec<bool>> {
        let (requests, expected) =
            prepare_direct_write_ring_groups(lane_id, lane_generation, records)?;
        let outcomes = self.enqueue_lifecycle_write_groups(requests).await;
        if outcomes.len() != expected.len() {
            return Err(Error::Io);
        }
        let mut dispositions = Vec::with_capacity(records.len());
        for (outcome, expected) in outcomes.into_iter().zip(expected) {
            let results = outcome?;
            if results.len() != expected.len() {
                return Err(Error::Io);
            }
            for (result, (body, item)) in results.iter().zip(expected) {
                if result.status != LifecycleOperationStatus::Success
                    || result.op_id != body.arena_lease.op_id
                    || result.owner != body.owner
                    || result.file_id != body.file.local_ino
                    || result.extent_id != body.arena_lease.extent_id
                    || result.extent_generation != body.arena_lease.extent_generation
                {
                    return Err(Error::Io);
                }
                dispositions.push(result.writer_receipt_for(&item.request, body.arena_lease)?);
            }
        }
        Ok(dispositions)
    }

    pub(crate) fn read_directory_base(&self, path: &str) -> RPCResult<Vec<u8>> {
        self.data.read_dirents_checked(path)
    }

    pub(crate) async fn apply_direct_mutation_writer_release(
        &self,
        apply: DirectMutationApplyWriterRelease,
    ) -> RPCResult<()> {
        if apply.visible.body.published_version != 1
            || apply.visible.body.file.local_ino == 0
            || apply.owner == 0
            || apply.ofd_id == 0
        {
            return Err(Error::Invalid);
        }
        self.close_path_identity(
            apply.cred,
            apply.owner,
            apply.ofd_id,
            apply.path,
            Some(apply.visible.body.file.local_ino),
        )
        .await
    }

    /// Materialize a client-published tombstone through the same grouped
    /// namespace path used by ordinary CXL commands. The immutable record is
    /// not authority: the current path must still resolve to the exact FileId
    /// captured before the tombstone became visible.
    pub(crate) async fn apply_direct_mutation_unlink(
        &self,
        apply: DirectMutationApplyUnlink,
    ) -> RPCResult<()> {
        let body = &apply.visible.body;
        if body.dentry_key().map_err(|_| Error::Invalid)? != apply.visible.dentry
            || body.file.local_ino == 0
            || body.owner == 0
        {
            return Err(Error::Invalid);
        }
        let current = self
            .data
            .read_metadata_checked(&apply.path)?
            .ok_or(Error::NotFound)?;
        let identity_matches = current.ino == body.file.local_ino
            && match current.home_authority {
                Some(authority) => {
                    authority == body.file.home_authority
                        && current.home_generation == body.file.home_generation
                }
                // `AuthorityVisibleUnlink` has already bound this FileId to
                // the lane's local authority and format generation. Local
                // metadata deliberately stores those two fields compactly.
                None => true,
            };
        if !identity_matches || current.is_dir() || current.is_symlink() || current.nlink != 1 {
            return Err(Error::Invalid);
        }
        self.enqueue_lifecycle_remove_group(LifecycleRemoveGroupRequest {
            cred: apply.cred,
            path: apply.path,
        })
        .await
    }

    pub(crate) async fn wait_direct_mutation_durable(&self, file_id: u64) -> RPCResult<()> {
        if file_id == 0 {
            return Err(Error::Invalid);
        }
        self.data
            .lifecycle_durability
            .wait_durable(Some(file_id))
            .await
    }

    pub(crate) fn direct_mutation_visible_target(&self, file_id: u64) -> RPCResult<u64> {
        self.data.lifecycle_durability.visible_target(file_id)
    }

    pub(crate) fn direct_mutation_target_is_durable(&self, target: u64) -> RPCResult<bool> {
        self.data.lifecycle_durability.durable_through(target)
    }

    pub(crate) fn request_direct_mutation_target_durable(&self, target: u64) -> RPCResult<()> {
        self.data
            .lifecycle_durability
            .request_target_durable(target)
    }

    /// Close the authority's continuous visible prefix at an explicit clean
    /// process boundary. Ordinary namespace and data syscalls still return at
    /// V; this is deliberately used only after graceful owner cleanup, where
    /// trailing namespace-only records have no FileId target through which a
    /// requester-local wait could otherwise force D.
    pub(crate) async fn wait_clean_owner_durable_prefix(&self) -> RPCResult<()> {
        self.data.lifecycle_durability.wait_durable(None).await
    }

    /// Finish a graceful requester boundary with one namespace checkpoint.
    /// D first covers the complete visible prefix; checkpoint publication then
    /// atomically replaces metadata.snap before trimming that exact WAL prefix.
    /// This is driven by the owner lifecycle event rather than a timer or a
    /// retrying size check.
    pub(crate) async fn checkpoint_clean_owner_boundary(&self) -> RPCResult<()> {
        self.wait_clean_owner_durable_prefix().await?;
        self.run_storage_blocking(move |data| {
            if data.metadata_storage.wal().is_some() {
                data.checkpoint_now()?;
            }
            data.op_counter.store(0, Ordering::Release);
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn direct_mutation_group_counters_for_test(&self) -> (u64, u64, u64) {
        let fabric = self.data.fabric_counters.snapshot(0, 0);
        let wal = self.data.metadata_storage.wal_timing_snapshot();
        (
            fabric.namespace_create_commit_groups,
            fabric.namespace_create_commit_grouped_requests,
            wal.persist_barriers,
        )
    }

    pub(crate) fn record_host_persist_receipt(
        &self,
        authority_id: u32,
        session_generation: u64,
        receipt: HostPersistReceipt,
    ) -> RPCResult<()> {
        let owner = self.lifecycle_connection_owner()?;
        if receipt.ticket.writer_domain_id != owner {
            return Err(Error::Invalid);
        }
        let inserted = self.data.lifecycle()?.record_host_persist_receipt(
            authority_id,
            session_generation,
            receipt,
        )?;
        if inserted {
            self.data
                .lifecycle_durability
                .notify_payload_receipt_progress()?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_direct_mutation_write_proof(
        &self,
        authority_id: u32,
        session_generation: u64,
        writer_domain_id: u64,
        file_id: u64,
        publication_identity: PayloadPublicationIdentity,
        op_id: u64,
        provider_generation: u64,
        completion_sequence: u64,
        evidence_digest: [u8; 32],
    ) -> RPCResult<()> {
        // The direct-mutation coordinator has already rebound this body to
        // the lease's tracked OFD owner and session generation. Unlike an SQE
        // receipt, this proof does not inherit the dispatcher connection on
        // the authority's shared background service.
        let inserted = self.data.lifecycle()?.record_direct_mutation_write_proof(
            authority_id,
            session_generation,
            writer_domain_id,
            file_id,
            publication_identity,
            op_id,
            provider_generation,
            completion_sequence,
            evidence_digest,
        )?;
        if inserted {
            self.data
                .lifecycle_durability
                .notify_payload_receipt_progress()?;
        }
        Ok(())
    }

    pub(crate) fn record_host_persist_receipts(
        &self,
        authority_id: u32,
        session_generation: u64,
        receipts: &[HostPersistReceipt],
    ) -> RPCResult<()> {
        let owner = self.lifecycle_connection_owner()?;
        if let Some((index, receipt)) = receipts
            .iter()
            .enumerate()
            .find(|(_, receipt)| receipt.ticket.writer_domain_id != owner)
        {
            eprintln!(
                "LEGOFS_HOST_RECEIPT_REJECT stage=connection_owner index={} authority={} session_generation={} expected_writer_domain={} receipt_writer_domain={} file={} sequence={} op={} extent={} extent_generation={} batch_items={}",
                index,
                authority_id,
                session_generation,
                owner,
                receipt.ticket.writer_domain_id,
                receipt.ticket.file_id,
                receipt.completion_sequence,
                receipt.ticket.op_id,
                receipt.ticket.extent_id,
                receipt.ticket.extent_generation,
                receipts.len(),
            );
            return Err(Error::Invalid);
        }
        let inserted = self
            .data
            .lifecycle()?
            .record_host_persist_receipts(authority_id, session_generation, receipts)
            .map_err(|error| {
                eprintln!(
                    "LEGOFS_HOST_RECEIPT_REJECT stage=lifecycle_store authority={} session_generation={} batch_items={} error={:?}",
                    authority_id,
                    session_generation,
                    receipts.len(),
                    error,
                );
                error
            })?;
        if inserted != 0 {
            self.data
                .lifecycle_durability
                .notify_payload_receipt_progress()
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_HOST_RECEIPT_REJECT stage=durability_notify authority={} session_generation={} inserted={} batch_items={} error={:?}",
                        authority_id,
                        session_generation,
                        inserted,
                        receipts.len(),
                        error,
                    );
                    error
                })?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn direct_mutation_allocator_next_inode_for_test(&self) -> u64 {
        self.data.metadata_storage.snapshot().next_inode
    }

    #[cfg(test)]
    pub(crate) fn direct_mutation_acquire_arena_for_test(
        &self,
        owner: u64,
        region_id: FabricRegionId,
    ) -> RPCResult<LifecycleDirectGrant> {
        let mut grants = self.data.lifecycle()?.acquire_direct_write_arena(
            owner,
            1,
            legofs_common::lifecycle::LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
            region_id,
        )?;
        grants.pop().ok_or(Error::Io)
    }

    pub(crate) async fn open_lifecycle_path(
        &self,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        acquire_read_snapshot: bool,
    ) -> RPCResult<Option<LifecycleOpenView>> {
        if ofd_id == 0 {
            return Err(Error::Invalid);
        }
        let (metadata, open_pinned) = {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(metadata) = self.data.read_metadata_checked(&path)? else {
                return Ok(None);
            };
            let local_regular = metadata.home_authority.is_none()
                && !metadata.is_dir()
                && !metadata.is_symlink()
                && metadata.ino != 0
                && metadata.nlink != 0;
            if local_regular {
                self.data
                    .opens
                    .open(&path, owner, ofd_id, Some(metadata.ino));
            }
            (metadata, local_regular)
        };
        self.finish_lifecycle_open_path(
            cred,
            owner,
            ofd_id,
            path,
            metadata,
            open_pinned,
            acquire_read_snapshot,
        )
        .await
    }

    pub(crate) async fn open_or_create_lifecycle_path(
        &self,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        metadata: Metadata,
        exclusive: bool,
        acquire_read_snapshot: bool,
    ) -> RPCResult<Option<LifecycleOpenView>> {
        if ofd_id == 0 || metadata.is_dir() || metadata.is_symlink() {
            return Err(Error::Invalid);
        }
        loop {
            let existing = {
                let _namespace_layout = self
                    .data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                match self.data.read_metadata_checked(&path)? {
                    Some(existing) => {
                        if exclusive {
                            return Err(Error::Exists);
                        }
                        let local_regular = existing.home_authority.is_none()
                            && !existing.is_dir()
                            && !existing.is_symlink()
                            && existing.ino != 0
                            && existing.nlink != 0;
                        if local_regular {
                            self.data
                                .opens
                                .open(&path, owner, ofd_id, Some(existing.ino));
                        }
                        Some((existing, local_regular))
                    }
                    None => None,
                }
            };
            if let Some((existing, open_pinned)) = existing {
                return self
                    .finish_lifecycle_open_path(
                        cred,
                        owner,
                        ofd_id,
                        path,
                        existing,
                        open_pinned,
                        acquire_read_snapshot,
                    )
                    .await;
            }

            let created = self
                .enqueue_lifecycle_create_group(LifecycleCreateGroupRequest {
                    cred: cred.clone(),
                    path: path.clone(),
                    metadata: metadata.clone(),
                    open_pin: Some(LifecycleCreateOpenPin { owner, ofd_id }),
                })
                .await;
            match created {
                Ok(created) => {
                    return self
                        .finish_lifecycle_open_path(
                            cred,
                            owner,
                            ofd_id,
                            path,
                            created,
                            true,
                            acquire_read_snapshot,
                        )
                        .await;
                }
                Err(Error::Exists) if !exclusive => {
                    // A concurrent creator won between lookup and the grouped
                    // commit. Re-enter lookup-and-pin in this same CXL command;
                    // no client-visible fallback or timeout changes semantics.
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(crate) async fn open_path_identity(
        &self,
        _cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()> {
        if ofd_id == 0 {
            return Err(Error::Invalid);
        }
        let _namespace_layout = self
            .data
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let file_id = match file_id {
            Some(file_id) => {
                let Some(metadata) = self.data.metadata_storage.read_inode(file_id) else {
                    return Err(Error::NotFound);
                };
                if file_id == 0 || metadata.nlink == 0 {
                    return Err(Error::NotFound);
                }
                Some(file_id)
            }
            None => self
                .data
                .read_metadata_checked(&path)?
                .map(|metadata| metadata.ino),
        };
        self.data.opens.open(&path, owner, ofd_id, file_id);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn materialize_direct_ofd_pin(
        &self,
        serving_lane_id: u32,
        serving_session_generation: u64,
        serving_lane_generation: u64,
        owner: u64,
        ofd_id: u64,
        file: FileId,
        claimed_lane_id: u32,
        slot_index: u32,
        slot_generation: u64,
    ) -> RPCResult<()> {
        if owner == 0
            || ofd_id == 0
            || claimed_lane_id != serving_lane_id
            || file.validate().is_err()
        {
            return Err(Error::Invalid);
        }
        let inspector = self
            .data
            .direct_ofd_pins
            .read()
            .map_err(|_| Error::Io)?
            .clone()
            .ok_or(Error::NotSupported)?;
        let _namespace_layout = self
            .data
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !inspector.validate_live_pin(
            serving_lane_id,
            serving_session_generation,
            serving_lane_generation,
            owner,
            ofd_id,
            file,
            slot_index,
            slot_generation,
        )? {
            return Err(Error::Invalid);
        }
        let Some(metadata) = self.data.metadata_storage.read_inode(file.local_ino) else {
            return Err(Error::NotFound);
        };
        if metadata.ino != file.local_ino
            || metadata.is_dir()
            || metadata.is_symlink()
            || metadata.home_authority.is_some_and(|home| {
                home != file.home_authority || metadata.home_generation != file.home_generation
            })
        {
            return Err(Error::Invalid);
        }

        // Pin validation and OpenSet publication share the namespace-layout
        // boundary with final unlink. Once this returns, the client may turn
        // LIVE into RELEASED without opening a reclaim window.
        self.data
            .opens
            .open("", owner, ofd_id, Some(file.local_ino));
        if metadata.nlink == 0 {
            if self.data.opens.unlink_file("", file.local_ino) {
                return Err(Error::Io);
            }
            self.data
                .pending_direct_ofd_reclaims
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&file.local_ino);
        }
        Ok(())
    }

    pub(crate) async fn close_path_identity(
        &self,
        _cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()> {
        if ofd_id == 0 {
            return Err(Error::Invalid);
        }
        self.run_storage_blocking(move |data| {
            let release = {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(file_id) = file_id {
                    data.locks.release_inode_close(file_id, owner, ofd_id);
                }
                data.opens.close(&path, owner, ofd_id, file_id)
            };
            if let Some(release) = release {
                data.release_open_storage(release)?;
            }
            Ok(())
        })
        .await
    }

    async fn release_read_snapshot_identity(
        &self,
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    ) -> RPCResult<LifecycleReadSnapshotRelease> {
        self.require_lifecycle_direct_read(lease.owner)?;
        let completed_ranges = mapped_ranges.clone();
        let release = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.release_read_snapshot(lease, &mapped_ranges, completed)
            })
            .await?;
        let mapped_bytes = completed_ranges
            .iter()
            .map(|range| u64::from(range.length))
            .sum::<u64>();
        if release.mapped_range_count as usize != completed_ranges.len()
            || release.mapped_bytes != mapped_bytes
        {
            return Err(Error::Io);
        }
        if release.first_release && release.completed {
            for range in completed_ranges {
                self.data.fabric_counters.record_data(
                    FabricDataPath::TrustedDirect,
                    FabricIoDirection::Read,
                    range.length as usize,
                );
            }
        }
        Ok(release)
    }

    pub(crate) async fn close_lifecycle_path(
        &self,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
        read_snapshot: Option<LifecycleReadSnapshotClose>,
    ) -> RPCResult<LifecycleCloseResult> {
        // Preserve the old semantic order: remove the OFD pin first, then
        // retire the independent immutable-read lifetime. Both operations are
        // attempted so a close error cannot leak a supplied snapshot lease.
        let close = self
            .close_path_identity(cred, owner, ofd_id, path, file_id)
            .await;
        let snapshot = match read_snapshot {
            Some(snapshot) => Some(
                self.release_read_snapshot_identity(
                    snapshot.lease,
                    snapshot.mapped_ranges,
                    snapshot.completed,
                )
                .await,
            ),
            None => None,
        };
        close?;
        let read_snapshot_release = match snapshot {
            Some(release) => Some(release?),
            None => None,
        };
        Ok(LifecycleCloseResult {
            read_snapshot_release,
        })
    }

    /// Consume a bounded vector of clean read closes in one CXL dispatch. The
    /// wire and identity envelope is validated before the first transition.
    /// Individual close and snapshot-release operations are idempotent, so a
    /// lost batch response can safely replay the complete vector.
    pub(crate) async fn close_lifecycle_paths(
        &self,
        cred: Cred,
        owner: u64,
        items: Vec<LifecycleCloseBatchItem>,
    ) -> RPCResult<Vec<LifecycleCloseResult>> {
        if owner == 0
            || items.is_empty()
            || items.len() > legofs_common::fs_ops::LIFECYCLE_CLOSE_BATCH_MAX_ITEMS
        {
            return Err(Error::Invalid);
        }
        let mut identities = HashSet::with_capacity(items.len());
        for item in &items {
            let mut mapped_ranges = HashSet::with_capacity(item.read_snapshot.mapped_ranges.len());
            if item.ofd_id == 0
                || item.file_id == 0
                || item.read_snapshot.lease.owner != owner
                || item.read_snapshot.lease.file_id != item.file_id
                || !item.read_snapshot.completed
                || item.read_snapshot.mapped_ranges.len() > LIFECYCLE_READ_SNAPSHOT_MAX_RANGES
                || item
                    .read_snapshot
                    .mapped_ranges
                    .iter()
                    .any(|range| !mapped_ranges.insert(*range))
                || !identities.insert((item.file_id, item.ofd_id))
            {
                return Err(Error::Invalid);
            }
        }

        let mut results = Vec::with_capacity(items.len());
        for item in items {
            results.push(
                self.close_lifecycle_path(
                    cred.clone(),
                    owner,
                    item.ofd_id,
                    String::new(),
                    Some(item.file_id),
                    Some(item.read_snapshot),
                )
                .await?,
            );
        }
        Ok(results)
    }

    async fn lifecycle_audit_snapshot(&self) -> RPCResult<LifecycleAudit> {
        self.lifecycle_connection_owner()?;
        self.run_storage_blocking(move |data| {
            let mut audit = data.lifecycle()?.audit()?;
            let wal = data.metadata_storage.wal_timing_snapshot();
            audit.metadata_wal_persist_barriers = wal.persist_barriers;
            audit.metadata_wal_persist_records = wal.persist_records;
            audit.metadata_wal_persist_bytes = wal.persist_bytes;
            audit.metadata_wal_persist_ns = wal.persist_ns;
            audit.metadata_wal_deferred_appends = wal.deferred_appends;
            audit.metadata_wal_deferred_records = wal.deferred_records;
            audit.metadata_wal_deferred_bytes = wal.deferred_bytes;
            audit.metadata_wal_pending_records = wal.pending_records;
            audit.metadata_wal_durable_lsn = wal.durable_lsn;
            audit.visibility_durability = data.visibility_durability.snapshot();
            audit.direct_metadata = data
                .direct_metadata
                .read()
                .map_err(|_| Error::Io)?
                .as_ref()
                .map(|store| store.audit().map_err(|_| Error::Io))
                .transpose()?
                .unwrap_or_default();
            Ok(audit)
        })
        .await
    }

    pub(crate) async fn lifecycle_audit_summary(&self) -> RPCResult<LifecycleAudit> {
        let mut audit = self.lifecycle_audit_snapshot().await?;
        self.connection
            .as_ref()
            .ok_or(Error::Invalid)?
            .install_audit_snapshot(&mut audit)?;
        Ok(audit)
    }

    pub(crate) async fn lifecycle_audit_extent_states_page(
        &self,
        audit_snapshot_id: u64,
        after_extent_id: Option<u64>,
        limit: u32,
    ) -> RPCResult<LifecycleAuditExtentStatesPage> {
        self.lifecycle_connection_owner()?;
        self.connection
            .as_ref()
            .ok_or(Error::Invalid)?
            .audit_extent_states_page(audit_snapshot_id, after_extent_id, limit)
    }
}

#[tarpc::server]
impl LegofsService for LegofsServer {
    async fn create_metadata(
        self,
        _: Context,
        cred: Cred,
        path: String,
        mut metadata: Metadata,
    ) -> RPCResult<Metadata> {
        trace!("create_metadata {}", path);
        if self.data.lifecycle_store.is_some() {
            return self
                .enqueue_lifecycle_create_group(LifecycleCreateGroupRequest {
                    cred,
                    path,
                    metadata,
                    open_pin: None,
                })
                .await;
        }
        self.run_storage_blocking(move |data| {
            // Inherit ownership and credentials from the caller unless caller is root.
            if !cred.is_root() {
                metadata.uid = cred.uid;
                metadata.gid = cred.gid;
            }
            data.parent_writable(&path, &cred)?;
            data.ensure_namespace_mutable(&[&path])?;
            if data.read_metadata_checked(&path)?.is_some() {
                return Err(Error::Exists);
            }
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                let record = data.metadata_storage.create_logged(&path, metadata)?;
                if let Some(record) = record {
                    data.apply_layout_record_locked(&record)?;
                } else {
                    data.apply_unlogged_create_locked(&path)?;
                }
            }
            let created = data.metadata_storage.read(&path).ok_or(Error::Io)?;
            data.bump_and_maybe_snapshot();
            Ok(created)
        })
        .await
    }

    async fn read_metadata(self, _: Context, path: String) -> Option<Metadata> {
        trace!("read_metadata {}", path);
        self.data.read_metadata_checked(&path).unwrap_or(None)
    }

    async fn read_lifecycle_metadata(
        self,
        _: Context,
        path: String,
        acquire_read_snapshot: bool,
    ) -> RPCResult<Option<LifecycleMetadataView>> {
        trace!("read_lifecycle_metadata {}", path);
        let owner = self.lifecycle_connection_owner()?;
        let Some(metadata) = self.data.read_metadata_checked(&path)? else {
            return Ok(None);
        };
        match self
            .lifecycle_metadata_view_from_metadata(owner, metadata, acquire_read_snapshot)
            .await
        {
            Ok(view) => Ok(Some(view)),
            Err(Error::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn read_metadata_by_inode(self, _: Context, file_id: u64) -> Option<Metadata> {
        trace!("read_metadata_by_inode {}", file_id);
        self.data.metadata_storage.read_inode(file_id)
    }

    async fn update_file_metadata_size(
        self,
        _: Context,
        cred: Cred,
        path: String,
        new_file_size: usize,
    ) -> RPCResult<()> {
        trace!("update_file_metadata_size {} {}", path, new_file_size);
        self.run_storage_blocking(move |data| {
            data.check(&path, &cred, libc::W_OK as u32)?;
            let mut changed = false;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                let current_size = data
                    .metadata_storage
                    .read(&path)
                    .ok_or(Error::NotFound)?
                    .size;
                // Write-path size publication is monotonic. A delayed writer must
                // not shrink an EOF already extended by another client; explicit
                // truncate uses its own destructive RPC and lifecycle ordering.
                if new_file_size > current_size {
                    if let Some(record) = data
                        .metadata_storage
                        .update_size_logged(&path, new_file_size)?
                    {
                        data.apply_layout_record_locked(&record)?;
                    }
                    changed = true;
                }
            }
            if changed {
                data.bump_and_maybe_snapshot();
            }
            Ok(())
        })
        .await
    }

    async fn update_file_metadata_size_by_inode(
        self,
        _: Context,
        cred: Cred,
        file_id: u64,
        new_file_size: usize,
    ) -> RPCResult<()> {
        trace!(
            "update_file_metadata_size_by_inode {} {}",
            file_id,
            new_file_size
        );
        self.run_storage_blocking(move |data| {
            let Some(metadata) = data.metadata_storage.read_inode(file_id) else {
                return Err(Error::NotFound);
            };
            if !cred.check_access(metadata.mode, metadata.uid, metadata.gid, libc::W_OK as u32) {
                return Err(Error::PermissionDenied);
            }
            let mut changed = false;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if new_file_size > metadata.size {
                    if let Some(record) = data
                        .metadata_storage
                        .update_size_by_inode_logged(file_id, new_file_size)?
                    {
                        data.apply_layout_record_locked(&record)?;
                    }
                    changed = true;
                }
            }
            if changed {
                data.bump_and_maybe_snapshot();
            }
            Ok(())
        })
        .await
    }

    async fn remove_metadata(self, _: Context, cred: Cred, path: String) -> RPCResult<()> {
        trace!("remove_metadata {}", path);
        if self.data.lifecycle_store.is_some() {
            return self
                .enqueue_lifecycle_remove_group(LifecycleRemoveGroupRequest { cred, path })
                .await;
        }
        self.run_storage_blocking(move |data| {
            let meta = data.read_metadata_checked(&path)?.ok_or(Error::NotFound)?;
            data.parent_writable(&path, &cred)?;
            data.ensure_namespace_mutable(&[&path])?;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if meta.is_dir() {
                    let entries = data.metadata_storage.read_dirents(&path);
                    if !entries.is_empty() {
                        return Err(Error::NotEmpty);
                    }
                    let record = data.metadata_storage.remove_logged(&path)?;
                    if let Some(record) = record {
                        data.apply_layout_record_locked(&record)?;
                    } else {
                        data.data_storage.remove(&path)?;
                    }
                } else {
                    // The author design explicitly leaves open-but-unlinked
                    // refcount survival out of scope for this prototype. Use eager
                    // deletion and do not advertise stronger semantics from the
                    // best-effort OpenSet tracker.
                    let record = data.metadata_storage.remove_logged(&path)?;
                    if let Some(record) = record {
                        data.apply_layout_record_locked(&record)?;
                    } else if data.data_domain != DataDomainOwner::Legacy {
                        if data.opens.unlink_file(&path, meta.ino) {
                            data.lifecycle()?.unlink_file(meta.ino)?;
                        }
                    } else {
                        data.data_storage.remove(&path)?;
                    }
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn rename(
        self,
        _: Context,
        cred: Cred,
        from: String,
        to: String,
        flags: u32,
    ) -> RPCResult<()> {
        trace!("rename {} -> {} flags={}", from, to, flags);
        self.run_storage_blocking(move |data| {
            data.parent_writable(&from, &cred)?;
            data.parent_writable(&to, &cred)?;
            data.ensure_namespace_mutable(&[&from, &to])?;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                let record = data.metadata_storage.rename_logged(&from, &to, flags)?;
                if let Some(record) = record {
                    data.apply_layout_record_locked(&record)?;
                } else {
                    data.data_storage.rename_path(&from, &to, flags)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn link(
        self,
        _: Context,
        cred: Cred,
        existing: String,
        new_path: String,
    ) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            data.parent_writable(&new_path, &cred)?;
            data.ensure_namespace_mutable(&[&existing, &new_path])?;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                let record = data.metadata_storage.link_logged(&existing, &new_path)?;
                if let Some(record) = record {
                    data.apply_layout_record_locked(&record)?;
                } else {
                    data.data_storage.link_path(&existing, &new_path)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn symlink(self, _: Context, cred: Cred, target: String, path: String) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            data.parent_writable(&path, &cred)?;
            data.ensure_namespace_mutable(&[&path])?;
            let now = SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_secs() as i64)
                .unwrap_or(0);
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if let Some(record) = data
                    .metadata_storage
                    .symlink_logged(&target, &path, cred.uid, cred.gid, now)?
                {
                    data.apply_layout_record_locked(&record)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn readlink(self, _: Context, path: String) -> RPCResult<String> {
        self.data
            .read_metadata_checked(&path)?
            .filter(|metadata| metadata.is_symlink())
            .and_then(|metadata| metadata.symlink_target)
            .ok_or(Error::Invalid)
    }

    async fn chmod(self, _: Context, cred: Cred, path: String, mode: u32) -> RPCResult<()> {
        trace!("chmod {} {:o}", path, mode);
        self.run_storage_blocking(move |data| {
            let meta = data.metadata_storage.read(&path).ok_or(Error::NotFound)?;
            if !cred.is_root() && cred.uid != meta.uid {
                return Err(Error::PermissionDenied);
            }
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if let Some(record) = data.metadata_storage.chmod_logged(&path, mode)? {
                    data.apply_layout_record_locked(&record)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn chmod_by_inode(
        self,
        _: Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        mode: u32,
    ) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            let _namespace_layout = data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !data.opens.has_holder(file_id, owner, ofd_id) {
                return Err(Error::Errno(libc::EBADF));
            }
            let metadata = data
                .metadata_storage
                .read_inode(file_id)
                .ok_or(Error::NotFound)?;
            if !cred.is_root() && cred.uid != metadata.uid {
                return Err(Error::PermissionDenied);
            }
            data.repair_all_layout_tails_locked()?;
            if let Some(record) = data.metadata_storage.chmod_by_inode_logged(file_id, mode)? {
                data.apply_lifecycle_record_locked(&record)?;
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn chown(
        self,
        _: Context,
        cred: Cred,
        path: String,
        uid: u32,
        gid: u32,
    ) -> RPCResult<()> {
        trace!("chown {} {}:{}", path, uid as i32, gid as i32);
        self.run_storage_blocking(move |data| {
            let meta = data.metadata_storage.read(&path).ok_or(Error::NotFound)?;
            // Only root may change ownership in general; the file owner may
            // change the group to one of their own groups.
            if !cred.is_root() {
                if uid != u32::MAX && uid != meta.uid {
                    return Err(Error::PermissionDenied);
                }
                if gid != u32::MAX && !cred.in_group(gid) {
                    return Err(Error::PermissionDenied);
                }
            }
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if let Some(record) = data.metadata_storage.chown_logged(&path, uid, gid)? {
                    data.apply_layout_record_locked(&record)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn chown_by_inode(
        self,
        _: Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        uid: u32,
        gid: u32,
    ) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            let _namespace_layout = data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !data.opens.has_holder(file_id, owner, ofd_id) {
                return Err(Error::Errno(libc::EBADF));
            }
            let metadata = data
                .metadata_storage
                .read_inode(file_id)
                .ok_or(Error::NotFound)?;
            if !cred.is_root() {
                if uid != u32::MAX && uid != metadata.uid {
                    return Err(Error::PermissionDenied);
                }
                if gid != u32::MAX && !cred.in_group(gid) {
                    return Err(Error::PermissionDenied);
                }
            }
            data.repair_all_layout_tails_locked()?;
            if let Some(record) = data
                .metadata_storage
                .chown_by_inode_logged(file_id, uid, gid)?
            {
                data.apply_lifecycle_record_locked(&record)?;
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn utimens(
        self,
        _: Context,
        cred: Cred,
        path: String,
        atime: i64,
        mtime: i64,
    ) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            let meta = data.metadata_storage.read(&path).ok_or(Error::NotFound)?;
            if !cred.is_root() && cred.uid != meta.uid {
                // Allow with write access otherwise.
                if !cred.check_access(meta.mode, meta.uid, meta.gid, libc::W_OK as u32) {
                    return Err(Error::PermissionDenied);
                }
            }
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                if let Some(record) = data.metadata_storage.touch_logged(&path, atime, mtime)? {
                    data.apply_layout_record_locked(&record)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn truncate(
        self,
        _: Context,
        cred: Cred,
        path: String,
        new_size: usize,
    ) -> RPCResult<()> {
        trace!("truncate {} {}", path, new_size);
        self.run_storage_blocking(move |data| {
            data.check(&path, &cred, libc::W_OK as u32)?;
            {
                let _namespace_layout = data
                    .namespace_layout
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                data.repair_all_layout_tails_locked()?;
                let record = data.metadata_storage.truncate_logged(&path, new_size)?;
                if let Some(record) = record {
                    data.apply_layout_record_locked(&record)?;
                } else {
                    data.data_storage.truncate(&path, new_size)?;
                }
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn truncate_by_inode(
        self,
        _: Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        new_size: usize,
    ) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            let _namespace_layout = data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if data.lifecycle_store.is_none() {
                return Err(Error::NotSupported);
            }
            if !data.opens.has_holder(file_id, owner, ofd_id) {
                return Err(Error::Errno(libc::EBADF));
            }
            let metadata = data
                .metadata_storage
                .read_inode(file_id)
                .ok_or(Error::NotFound)?;
            if !cred.check_access(metadata.mode, metadata.uid, metadata.gid, libc::W_OK as u32) {
                return Err(Error::PermissionDenied);
            }
            data.repair_all_layout_tails_locked()?;
            if let Some(record) = data
                .metadata_storage
                .truncate_by_inode_logged(file_id, new_size)?
            {
                data.apply_lifecycle_record_locked(&record)?;
            }
            data.bump_and_maybe_snapshot();
            Ok(())
        })
        .await
    }

    async fn fsync(self, _: Context, _cred: Cred, path: String) -> RPCResult<()> {
        self.run_storage_blocking(move |data| {
            data.data_storage.flush(&path);
            Ok(())
        })
        .await
    }

    async fn access_check(self, _: Context, cred: Cred, path: String, want: u32) -> RPCResult<()> {
        let meta = self
            .data
            .metadata_storage
            .read(&path)
            .ok_or(Error::NotFound)?;
        if !cred.check_access(meta.mode, meta.uid, meta.gid, want) {
            return Err(Error::PermissionDenied);
        }
        Ok(())
    }

    async fn statfs(self, _: Context) -> StatFs {
        let reported_capacity = self.data.backend.data_capacity_bytes();
        let capacity = if reported_capacity == 0 {
            1u64 << 40
        } else {
            reported_capacity
        };
        let allocated = self.data.backend.allocated_bytes().min(capacity);
        let blocks = capacity / 4096;
        let free_blocks = (capacity - allocated) / 4096;
        StatFs {
            blocks,
            bfree: free_blocks,
            bavail: free_blocks,
            files: 0,
            ffree: u64::MAX,
            block_size: 4096,
            max_name_len: 255,
        }
    }

    async fn connect_fabric(self, _: Context, endpoint: FabricEndpoint) -> FabricSession {
        self.connect_fabric_for_connection(endpoint)
    }

    async fn reserve_staged_write(
        self,
        _: Context,
        session_id: u64,
        length: u32,
    ) -> RPCResult<CxlBufferRef> {
        trace!(
            "reserve_staged_write session={} length={}",
            session_id,
            length
        );
        let request_bytes = logical_metadata_bytes(&(session_id, length));
        let result = self.data.reserve_staged_write(session_id, length);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn reserve_staged_write_batch(
        self,
        _: Context,
        session_id: u64,
        lengths: Vec<u32>,
    ) -> RPCResult<Vec<CxlBufferRef>> {
        trace!(
            "reserve_staged_write_batch session={} items={}",
            session_id,
            lengths.len()
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &lengths));
        let result = self.data.reserve_staged_write_batch(session_id, &lengths);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn commit_staged_write(
        self,
        _: Context,
        session_id: u64,
        cred: Cred,
        path: String,
        offset: usize,
        reference: CxlBufferRef,
    ) -> RPCResult<usize> {
        trace!(
            "commit_staged_write session={} path={} offset={} length={}",
            session_id,
            path,
            offset,
            reference.length
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &cred, &path, offset, &reference));
        let result = self
            .data
            .commit_staged_write(session_id, &cred, &path, offset, &reference);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn commit_staged_write_batch(
        self,
        _: Context,
        session_id: u64,
        cred: Cred,
        requests: Vec<StagedWriteRequest>,
    ) -> RPCResult<Vec<RPCResult<usize>>> {
        trace!(
            "commit_staged_write_batch session={} items={}",
            session_id,
            requests.len()
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &cred, &requests));
        let result = self
            .data
            .commit_staged_write_batch(session_id, &cred, &requests);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn read_to_staging(
        self,
        _: Context,
        session_id: u64,
        path: String,
        offset: usize,
        length: u32,
    ) -> RPCResult<Option<CxlBufferRef>> {
        trace!(
            "read_to_staging session={} path={} offset={} length={}",
            session_id,
            path,
            offset,
            length
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &path, offset, length));
        let result = self.data.read_to_staging(session_id, &path, offset, length);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn read_to_staging_batch(
        self,
        _: Context,
        session_id: u64,
        requests: Vec<StagedReadRequest>,
    ) -> RPCResult<Vec<RPCResult<Option<CxlBufferRef>>>> {
        trace!(
            "read_to_staging_batch session={} items={}",
            session_id,
            requests.len()
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &requests));
        let result = self.data.read_to_staging_batch(session_id, &requests);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn release_staged_read(
        self,
        _: Context,
        session_id: u64,
        reference: CxlBufferRef,
    ) -> RPCResult<()> {
        trace!(
            "release_staged_read session={} lease={}",
            session_id,
            reference.lease_id
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &reference));
        let result = self.data.release_staged_read(session_id, &reference);
        self.data.fabric_counters.record_control(request_bytes);
        result
    }

    async fn release_staged_read_batch(
        self,
        _: Context,
        session_id: u64,
        references: Vec<CxlBufferRef>,
    ) -> RPCResult<Vec<RPCResult<()>>> {
        trace!(
            "release_staged_read_batch session={} items={}",
            session_id,
            references.len()
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &references));
        let result = self.data.release_staged_read_batch(session_id, &references);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn quarantine_staged(
        self,
        _: Context,
        session_id: u64,
        reference: CxlBufferRef,
    ) -> RPCResult<()> {
        trace!(
            "quarantine_staged session={} lease={}",
            session_id,
            reference.lease_id
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &reference));
        let result = self.data.quarantine_staged(session_id, &reference);
        self.data.fabric_counters.record_control(request_bytes);
        result
    }

    async fn quarantine_staged_batch(
        self,
        _: Context,
        session_id: u64,
        references: Vec<CxlBufferRef>,
    ) -> RPCResult<Vec<RPCResult<()>>> {
        trace!(
            "quarantine_staged_batch session={} items={}",
            session_id,
            references.len()
        );
        let request_bytes = logical_metadata_bytes(&(session_id, &references));
        let result = self.data.quarantine_staged_batch(session_id, &references);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn abort_staged_session(self, _: Context, session_id: u64) -> RPCResult<()> {
        trace!("abort_staged_session session={}", session_id);
        self.data
            .fabric_counters
            .record_control(logical_metadata_bytes(&session_id));
        self.abort_staged_session_for_connection(session_id)
    }

    async fn fabric_stats(self, _: Context) -> FabricPathStats {
        self.data.fabric_stats()
    }

    async fn read_file_block(
        self,
        _: Context,
        path: String,
        offset: usize,
        length: usize,
    ) -> RPCResult<(usize, Vec<legofs_common::fabric::FabricBlockHandle>)> {
        trace!("read_file_block {} {} {}", path, offset, length);
        self.data.fabric_counters.record_legacy_read_file_block();
        let request_bytes = logical_metadata_bytes(&(&path, offset, length));
        self.data.ensure_legacy_data_domain()?;
        let result = self.data.data_storage.read_access(&path, offset, length);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(logical_metadata_bytes(&result)));
        Ok(result)
    }

    async fn write_file_block(
        self,
        _: Context,
        cred: Cred,
        path: String,
        offset: usize,
        length: usize,
    ) -> RPCResult<Vec<legofs_common::fabric::FabricBlockHandle>> {
        trace!("write_file_block {} {} {}", path, offset, length);
        self.data.fabric_counters.record_legacy_write_file_block();
        let request_bytes = logical_metadata_bytes(&(&cred, &path, offset, length));
        self.data.ensure_legacy_data_domain()?;
        // It's legitimate for a fresh-create write to land before metadata is
        // visible to the permission check; tolerate that by skipping the check
        // when the path is unknown.
        if self.data.metadata_storage.read(&path).is_some() {
            if let Err(error) = self.data.check(&path, &cred, libc::W_OK as u32) {
                self.data.fabric_counters.record_control(request_bytes);
                return Err(error);
            }
        }
        let result = self.data.data_storage.write_access(&path, offset, length);
        let response_bytes = result
            .as_ref()
            .ok()
            .map(logical_metadata_bytes)
            .unwrap_or(0);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(response_bytes));
        result
    }

    async fn read_fabric_block(
        self,
        _: Context,
        handle: legofs_common::fabric::FabricBlockHandle,
        offset: usize,
        length: usize,
    ) -> Blob {
        trace!("read_fabric_block");
        self.data.fabric_counters.record_legacy_read_fabric_block();
        let request_bytes = logical_metadata_bytes(&(handle, offset, length));
        let data = self
            .data
            .data_storage
            .read_fabric_block(&handle, offset, length);
        self.data.fabric_counters.record_data(
            FabricDataPath::RpcBlob,
            FabricIoDirection::Read,
            data.len(),
        );
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(logical_metadata_bytes(&data.len())));
        Blob::new(data)
    }

    async fn write_fabric_block(
        self,
        _: Context,
        handle: legofs_common::fabric::FabricBlockHandle,
        offset: usize,
        data: Blob,
    ) -> usize {
        trace!("write_fabric_block");
        self.data.fabric_counters.record_legacy_write_fabric_block();
        let request_bytes = logical_metadata_bytes(&(handle, offset, data.data.len()));
        let written = self
            .data
            .data_storage
            .write_fabric_block(&handle, offset, &data.data);
        self.data.fabric_counters.record_data(
            FabricDataPath::RpcBlob,
            FabricIoDirection::Write,
            written,
        );
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(logical_metadata_bytes(&written)));
        written
    }

    async fn remove_file_block(self, _: Context, _cred: Cred, path: String) -> RPCResult<()> {
        trace!("remove_file_block");
        self.data.ensure_legacy_data_domain()?;
        // Defer to the open-set: an active opener keeps the data live.
        if self.data.opens.open_count(&path) == 0 {
            self.data.data_storage.remove(&path)?;
        } else {
            self.data.opens.unlink(&path);
        }
        Ok(())
    }

    async fn ensure_file_layout(self, _: Context, path: String) -> RPCResult<()> {
        self.data.ensure_legacy_data_domain()?;
        self.data.data_storage.ensure_path(&path)
    }

    async fn link_file_layout(
        self,
        _: Context,
        existing: String,
        new_path: String,
    ) -> RPCResult<()> {
        self.data.ensure_legacy_data_domain()?;
        self.data.data_storage.link_path(&existing, &new_path)
    }

    async fn rename_file_layout(
        self,
        _: Context,
        from: String,
        to: String,
        flags: u32,
    ) -> RPCResult<()> {
        self.data.ensure_legacy_data_domain()?;
        self.data.data_storage.rename_path(&from, &to, flags)
    }

    async fn truncate_file_layout(
        self,
        _: Context,
        path: String,
        new_size: usize,
    ) -> RPCResult<()> {
        self.data.ensure_legacy_data_domain()?;
        self.data.data_storage.truncate(&path, new_size)
    }

    async fn lifecycle_ensure_file(self, _: Context, file_id: u64, name: String) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.ensure_file(file_id, name))
            .await
    }

    async fn lifecycle_unlink_data_shard(self, _: Context, file_id: u64) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        if lifecycle_remote_shard_identity(file_id).is_none() {
            return Err(Error::Invalid);
        }
        self.run_lifecycle_blocking(move |lifecycle| match lifecycle.file_info(file_id) {
            Ok(info) if info.exists => lifecycle.unlink_file(file_id),
            Ok(_) | Err(Error::NotFound) => Ok(()),
            Err(error) => Err(error),
        })
        .await
    }

    async fn lifecycle_file_info(self, _: Context, file_id: u64) -> RPCResult<LifecycleFileInfo> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.file_info(file_id))
            .await
    }

    async fn lifecycle_grant_operation_ids(
        self,
        _: Context,
        count: u32,
    ) -> RPCResult<LifecycleOperationIdGrant> {
        let owner = self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.grant_operation_ids(owner, count))
            .await
    }

    async fn lifecycle_range_generation(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<u64> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.range_generation(file_id, range))
            .await
    }

    async fn lifecycle_reserve(
        self,
        _: Context,
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(request.owner)?;
        let queued = request.precondition == LifecycleWritePrecondition::CurrentRange;
        if queued {
            self.data
                .lifecycle_write_admission
                .acquire(&request)
                .await?;
        }
        let op_id = request.op_id;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.reserve(request))
            .await;
        if queued && result.is_err() {
            self.data.lifecycle_write_admission.release_operation(op_id);
        } else {
            self.release_lifecycle_admission_if_terminal(op_id, &result);
        }
        result
    }

    async fn lifecycle_prepare_direct_write(
        self,
        _: Context,
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleDirectPrepareResult> {
        let registration = self.require_lifecycle_direct(request.owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let queued = request.precondition == LifecycleWritePrecondition::CurrentRange;
        if queued {
            self.data
                .lifecycle_write_admission
                .acquire(&request)
                .await?;
        }
        let op_id = request.op_id;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.prepare_direct_write(request, region_id)
            })
            .await
            .and_then(|prepared| {
                if prepared.operation.status.is_terminal() {
                    if prepared.grant.is_some() {
                        return Err(Error::Io);
                    }
                    return Ok(prepared);
                }
                let grant = prepared.grant.ok_or(Error::Io)?;
                if grant.lease != prepared.operation.lease().ok_or(Error::Io)?
                    || grant.region_id != region_id
                    || grant.mapping_length == 0
                    || grant.mapping_length < u64::from(grant.data_length)
                    || grant
                        .mapping_offset
                        .checked_add(grant.mapping_length)
                        .filter(|end| *end <= registration.region_size)
                        .is_none()
                {
                    return Err(Error::Io);
                }
                Ok(LifecycleDirectPrepareResult {
                    operation: prepared.operation,
                    grant: Some(grant),
                })
            });
        if result
            .as_ref()
            .map(|prepared| prepared.operation.status.is_terminal())
            .unwrap_or(true)
        {
            self.data.lifecycle_write_admission.release_operation(op_id);
        }
        result
    }

    async fn lifecycle_acquire_direct_write_arena(
        self,
        _: Context,
        count: u32,
        slot_length: u32,
    ) -> RPCResult<Vec<LifecycleDirectGrant>> {
        let owner = self.lifecycle_connection_owner()?;
        let registration = self.require_lifecycle_direct(owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let dependency_independent = self.data.lifecycle_durability.is_v_before_d();
        let grants = self
            .run_lifecycle_blocking(move |lifecycle| {
                if dependency_independent {
                    lifecycle.acquire_direct_write_arena_independent(
                        owner,
                        count,
                        slot_length,
                        region_id,
                    )
                } else {
                    lifecycle.acquire_direct_write_arena(owner, count, slot_length, region_id)
                }
            })
            .await?;
        if grants.len() != count as usize
            || grants.iter().any(|grant| {
                grant.lease.owner != owner
                    || grant.region_id != region_id
                    || grant.data_length != slot_length
                    || grant.mapping_length < u64::from(grant.data_length)
                    || grant
                        .mapping_offset
                        .checked_add(grant.mapping_length)
                        .filter(|end| *end <= registration.region_size)
                        .is_none()
            })
        {
            return Err(Error::Io);
        }
        Ok(grants)
    }

    async fn lifecycle_commit_direct_write_arena_slot(
        self,
        _: Context,
        arena_lease: LifecycleLease,
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_direct(request.owner)?;
        if arena_lease.owner != request.owner {
            return Err(Error::Invalid);
        }
        // Use the same per-range FIFO admission as the regular lifecycle
        // write path. This adds no network round trip and makes an arena
        // publish serialize cleanly with COW overwrites of the same range.
        self.data
            .lifecycle_write_admission
            .acquire(&request)
            .await?;
        let op_id = request.op_id;
        let physical_bytes = request.range.length as usize;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.commit_direct_write_arena_slot(arena_lease, request)
            })
            .await;
        if matches!(&result, Ok(operation) if operation.status == LifecycleOperationStatus::Success)
        {
            self.data.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Write,
                physical_bytes,
            );
        }
        self.release_lifecycle_admission_if_terminal(op_id, &result);
        if result.is_err() {
            self.data.lifecycle_write_admission.release_operation(op_id);
        }
        result
    }

    async fn lifecycle_commit_direct_write_arena_batch(
        self,
        _: Context,
        cred: Cred,
        file_id: u64,
        new_file_size: Option<usize>,
        items: Vec<LifecycleDirectWriteBatchItem>,
    ) -> RPCResult<Vec<LifecycleOperationResult>> {
        // Preserve the legacy RPC ABI. CXL uses the versioned evidence-bearing
        // reply, while this compatibility call retains operation-only results.
        self.commit_direct_write_outcomes(cred, file_id, new_file_size, items)
            .await
            .map(|outcomes| {
                outcomes
                    .into_iter()
                    .map(|outcome| outcome.operation)
                    .collect()
            })
    }

    async fn lifecycle_release_direct_write_arena(
        self,
        _: Context,
        leases: Vec<LifecycleLease>,
    ) -> RPCResult<usize> {
        let owner = self.lifecycle_connection_owner()?;
        self.require_lifecycle_direct(owner)?;
        self.run_lifecycle_blocking(move |lifecycle| {
            lifecycle.release_direct_write_arena(owner, &leases)
        })
        .await
    }

    async fn lifecycle_prepare(
        self,
        _: Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.prepare(lease, failpoint))
            .await;
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_store_blob(
        self,
        _: Context,
        lease: LifecycleLease,
        dirty_offset: u32,
        data: Blob,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        let bytes = data.data.len();
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.store_blob(lease, dirty_offset, &data.data, failpoint)
            })
            .await;
        if matches!(&result, Ok(operation) if !operation.status.is_terminal()) {
            self.data.fabric_counters.record_data(
                FabricDataPath::RpcBlob,
                FabricIoDirection::Write,
                bytes,
            );
        }
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_write_blob_atomic(
        self,
        _: Context,
        request: LifecycleReserveRequest,
        dirty_offset: u32,
        data: Blob,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(request.owner)?;
        let queued = request.precondition == LifecycleWritePrecondition::CurrentRange;
        if queued {
            self.data
                .lifecycle_write_admission
                .acquire(&request)
                .await?;
        }
        let op_id = request.op_id;
        let bytes = data.data.len();
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.write_blob_atomic(request, dirty_offset, &data.data)
            })
            .await;
        if matches!(&result, Ok(operation) if operation.status == LifecycleOperationStatus::Success)
        {
            self.data.fabric_counters.record_data(
                FabricDataPath::RpcBlob,
                FabricIoDirection::Write,
                bytes,
            );
        }
        self.release_lifecycle_admission_if_terminal(op_id, &result);
        if queued && result.is_err() {
            self.data.lifecycle_write_admission.release_operation(op_id);
        }
        result
    }

    async fn lifecycle_direct_grant(
        self,
        _: Context,
        lease: LifecycleLease,
    ) -> RPCResult<LifecycleDirectGrant> {
        let registration = self.require_lifecycle_direct(lease.owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let grant = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.direct_grant(lease, region_id))
            .await?;
        if grant.lease != lease
            || grant.region_id != region_id
            || grant.mapping_length == 0
            || grant.mapping_length < u64::from(grant.data_length)
            || grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .filter(|end| *end <= registration.region_size)
                .is_none()
        {
            return Err(Error::Io);
        }
        Ok(grant)
    }

    async fn lifecycle_store_direct(
        self,
        _: Context,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_direct(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.store_direct(lease, dirty_offset, dirty_length, checksum, failpoint)
            })
            .await;
        if matches!(&result, Ok(operation) if !operation.status.is_terminal()) {
            self.data.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Write,
                dirty_length as usize,
            );
        }
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_finish_direct_write(
        self,
        _: Context,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_direct(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.finish_direct_write(lease, dirty_offset, dirty_length, checksum)
            })
            .await;
        if matches!(&result, Ok(operation) if operation.status == LifecycleOperationStatus::Success)
        {
            self.data.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Write,
                dirty_length as usize,
            );
        }
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        if result.is_err() {
            self.data
                .lifecycle_write_admission
                .release_operation(lease.op_id);
        }
        result
    }

    async fn lifecycle_persist(
        self,
        _: Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.persist(lease, failpoint))
            .await;
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_commit(
        self,
        _: Context,
        lease: LifecycleLease,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.commit(lease, checksum, failpoint))
            .await;
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_publish(
        self,
        _: Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.publish(lease, failpoint))
            .await;
        self.release_lifecycle_admission_if_terminal(lease.op_id, &result);
        result
    }

    async fn lifecycle_status(self, _: Context, op_id: u64) -> RPCResult<LifecycleOperationResult> {
        let owner = self.lifecycle_connection_owner()?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.status(op_id))
            .await?;
        if result.owner != owner {
            return Err(Error::Invalid);
        }
        if result.status.is_terminal() {
            self.data.lifecycle_write_admission.release_operation(op_id);
        }
        Ok(result)
    }

    async fn lifecycle_acquire_read(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<LifecycleReadGrant> {
        let owner = self.lifecycle_connection_owner()?;
        let registration = self.require_lifecycle_direct_read(owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let grant =
            match self
                .data
                .lifecycle()?
                .try_acquire_reads(owner, file_id, &[range], region_id)?
            {
                Some(mut grants) => grants.pop().flatten().ok_or(Error::NotFound)?,
                None => {
                    self.run_lifecycle_blocking(move |lifecycle| {
                        lifecycle.acquire_read(owner, file_id, range, region_id)
                    })
                    .await?
                }
            };
        if grant.lease.owner != owner
            || grant.lease.file_id != file_id
            || grant.lease.range != range
            || grant.region_id != region_id
            || grant.mapping_length == 0
            || grant.mapping_length < u64::from(grant.data_length)
            || grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .filter(|end| *end <= registration.region_size)
                .is_none()
        {
            return Err(Error::Io);
        }
        Ok(grant)
    }

    async fn lifecycle_acquire_reads(
        self,
        _: Context,
        file_id: u64,
        ranges: Vec<LogicalRange>,
    ) -> RPCResult<Vec<Option<LifecycleReadGrant>>> {
        let owner = self.lifecycle_connection_owner()?;
        let registration = self.require_lifecycle_direct_read(owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let requested_ranges = ranges.clone();
        let grants = match self
            .data
            .lifecycle()?
            .try_acquire_reads(owner, file_id, &ranges, region_id)?
        {
            Some(grants) => grants,
            None => {
                self.run_lifecycle_blocking(move |lifecycle| {
                    lifecycle.acquire_reads(owner, file_id, &ranges, region_id)
                })
                .await?
            }
        };
        if grants.len() != requested_ranges.len() {
            return Err(Error::Io);
        }
        for (range, grant) in requested_ranges.iter().zip(&grants) {
            let Some(grant) = grant else {
                continue;
            };
            if grant.lease.owner != owner
                || grant.lease.file_id != file_id
                || grant.lease.range != *range
                || grant.region_id != region_id
                || grant.mapping_length == 0
                || grant.mapping_length < u64::from(grant.data_length)
                || grant
                    .mapping_offset
                    .checked_add(grant.mapping_length)
                    .filter(|end| *end <= registration.region_size)
                    .is_none()
            {
                return Err(Error::Io);
            }
        }
        Ok(grants)
    }

    async fn lifecycle_acquire_read_snapshot(
        self,
        _: Context,
        file_id: u64,
    ) -> RPCResult<LifecycleReadSnapshotGrant> {
        let owner = self.lifecycle_connection_owner()?;
        let registration = self.require_lifecycle_direct_read(owner)?;
        let region_id = registration.selected_region.ok_or(Error::Invalid)?;
        let grant = self
            .run_lifecycle_blocking(move |lifecycle| {
                lifecycle.acquire_read_snapshot(owner, file_id, region_id)
            })
            .await?;
        Self::validate_lifecycle_read_snapshot_grant(
            registration,
            owner,
            file_id,
            region_id,
            &grant,
        )?;
        Ok(grant)
    }

    async fn lifecycle_validate_read(
        self,
        _: Context,
        lease: LifecycleReadLease,
    ) -> RPCResult<LifecycleReadValidation> {
        self.require_lifecycle_direct_read(lease.owner)?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.validate_read(lease))
            .await
    }

    async fn lifecycle_release_read(
        self,
        _: Context,
        lease: LifecycleReadLease,
        completed: bool,
    ) -> RPCResult<LifecycleReadRelease> {
        self.require_lifecycle_direct_read(lease.owner)?;
        let release = match self
            .data
            .lifecycle()?
            .try_release_reads(&[lease], completed)?
        {
            Some(mut releases) => releases.pop().ok_or(Error::Io)?,
            None => {
                self.run_lifecycle_blocking(move |lifecycle| {
                    lifecycle.release_read(lease, completed)
                })
                .await?
            }
        };
        if release.first_release && release.completed {
            self.data.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Read,
                release.data_length as usize,
            );
        }
        Ok(release)
    }

    async fn lifecycle_release_reads(
        self,
        _: Context,
        leases: Vec<LifecycleReadLease>,
        completed: bool,
    ) -> RPCResult<Vec<LifecycleReadRelease>> {
        let owner = self.lifecycle_connection_owner()?;
        if leases.is_empty() || leases.iter().any(|lease| lease.owner != owner) {
            return Err(Error::Invalid);
        }
        self.require_lifecycle_direct_read(owner)?;
        let releases = match self
            .data
            .lifecycle()?
            .try_release_reads(&leases, completed)?
        {
            Some(releases) => releases,
            None => {
                self.run_lifecycle_blocking(move |lifecycle| {
                    lifecycle.release_reads(&leases, completed)
                })
                .await?
            }
        };
        for release in &releases {
            if release.first_release && release.completed {
                self.data.fabric_counters.record_data(
                    FabricDataPath::TrustedDirect,
                    FabricIoDirection::Read,
                    release.data_length as usize,
                );
            }
        }
        Ok(releases)
    }

    async fn lifecycle_read(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<LifecycleReadResult> {
        self.lifecycle_connection_owner()?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.read(file_id, range))
            .await;
        if let Ok(read) = &result {
            self.data.fabric_counters.record_data(
                FabricDataPath::RpcBlob,
                FabricIoDirection::Read,
                read.data.len(),
            );
        }
        result
    }

    async fn lifecycle_rename(self, _: Context, file_id: u64, new_name: String) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.rename_file(file_id, new_name))
            .await
    }

    async fn lifecycle_release_read_snapshot(
        self,
        _: Context,
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    ) -> RPCResult<LifecycleReadSnapshotRelease> {
        self.release_read_snapshot_identity(lease, mapped_ranges, completed)
            .await
    }

    async fn lifecycle_truncate(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.truncate_range(file_id, range))
            .await;
        if result.is_ok() {
            self.data
                .lifecycle_write_admission
                .release_range(file_id, range);
        }
        result
    }

    async fn lifecycle_unlink(self, _: Context, file_id: u64) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        let result = self
            .run_lifecycle_blocking(move |lifecycle| lifecycle.unlink_file(file_id))
            .await;
        if result.is_ok() {
            self.data.lifecycle_write_admission.release_file(file_id);
        }
        result
    }

    async fn lifecycle_fence(
        self,
        _: Context,
        extent_id: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.fence(extent_id, failpoint))
            .await
    }

    async fn lifecycle_reclaim(self, _: Context, extent_id: u64) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.run_lifecycle_blocking(move |lifecycle| lifecycle.reclaim(extent_id))
            .await
    }

    async fn lifecycle_wait_durable(self, _: Context, file_id: Option<u64>) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle_durability.wait_durable(file_id).await
    }

    async fn lifecycle_audit(self, _: Context) -> RPCResult<LifecycleAudit> {
        self.lifecycle_audit_snapshot().await
    }

    async fn read_dirents(self, _: Context, father_path: String) -> Blob {
        trace!("read_dirents");
        Blob::new(
            self.data
                .read_dirents_checked(&father_path)
                .unwrap_or_default(),
        )
    }

    /* ----- open-set tracking ----- */
    async fn open_path(
        self,
        _: Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()> {
        self.open_path_identity(cred, owner, ofd_id, path, file_id)
            .await
    }

    async fn close_path(
        self,
        _: Context,
        cred: Cred,
        owner: u64,
        ofd_id: u64,
        path: String,
        file_id: Option<u64>,
    ) -> RPCResult<()> {
        self.close_path_identity(cred, owner, ofd_id, path, file_id)
            .await
    }

    async fn release_owner(
        self,
        _: Context,
        owner: u64,
        never_mapped_arena_leases: Vec<LifecycleLease>,
    ) -> RPCResult<()> {
        self.data.fabric_counters.record_control(
            logical_metadata_bytes(&owner) + logical_metadata_bytes(&never_mapped_arena_leases),
        );
        if self
            .connection
            .as_ref()
            .and_then(|connection| connection.owner())
            .is_some_and(|registered_owner| registered_owner != owner)
        {
            return Err(Error::Invalid);
        }
        let result = self
            .run_storage_blocking(move |data| {
                data.release_owner_state(owner, &never_mapped_arena_leases)
            })
            .await;
        if result.is_ok() {
            if let Some(connection) = &self.connection {
                // A successful explicit release is graceful. Consume the
                // registration so the later socket close is not reported as
                // an owner death and cannot clean the same owner twice.
                connection.finish_owner_release(owner);
            }
        }
        result
    }

    /* ----- advisory locks ----- */
    async fn lock_acquire(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> RPCResult<()> {
        match self.data.locks.acquire(&path, owner, kind, scope, nonblock) {
            Ok(()) => Ok(()),
            Err(LockError::WouldBlock) => Err(Error::Errno(libc::EWOULDBLOCK)),
            Err(LockError::NotFound) => Err(Error::NotFound),
        }
    }

    async fn lock_probe(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        path: String,
        kind: LockKind,
        scope: LockScope,
    ) -> RPCResult<Option<(LockKind, LockScope, u64)>> {
        Ok(self.data.locks.probe(&path, owner, kind, scope))
    }

    async fn lock_acquire_by_inode(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
        nonblock: bool,
    ) -> RPCResult<()> {
        let _namespace_layout = self
            .data
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !self.data.opens.has_holder(file_id, owner, ofd_id) {
            return Err(Error::Errno(libc::EBADF));
        }
        match self
            .data
            .locks
            .acquire_inode(file_id, owner, ofd_id, kind, scope, nonblock)
        {
            Ok(()) => Ok(()),
            Err(LockError::WouldBlock) => Err(Error::Errno(libc::EWOULDBLOCK)),
            Err(LockError::NotFound) => Err(Error::NotFound),
        }
    }

    async fn lock_probe_by_inode(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        ofd_id: u64,
        file_id: u64,
        kind: LockKind,
        scope: LockScope,
    ) -> RPCResult<Option<(LockKind, LockScope, u64)>> {
        let _namespace_layout = self
            .data
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !self.data.opens.has_holder(file_id, owner, ofd_id) {
            return Err(Error::Errno(libc::EBADF));
        }
        Ok(self
            .data
            .locks
            .probe_inode(file_id, owner, ofd_id, kind, scope))
    }
}

/// Background snapshot task. Runs periodically while the server is up.
pub async fn snapshot_loop(server: LegofsServer) {
    let interval = legofs_common::env_compat::var("LEGOFS_SNAPSHOT_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(60);
    if interval == 0 {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(interval));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;
    loop {
        tick.tick().await;
        let started = SystemTime::now();
        if let Err(error) = server
            .run_storage_blocking(move |data| {
                data.do_background_snapshot();
                Ok(())
            })
            .await
        {
            log::error!("snapshot failed: {}", error);
        }
        let elapsed = started.elapsed().unwrap_or_default();
        log::debug!("snapshot took {:?}", elapsed);
    }
}

/// Optional periodic data-path stats task. Disabled unless
/// `LEGOFS_STATS_INTERVAL_SECS` is set to a nonzero value.
pub async fn stats_loop(server: LegofsServer) {
    let interval = legofs_common::env_compat::var("LEGOFS_STATS_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    if interval == 0 {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(interval));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;
    loop {
        tick.tick().await;
        server.log_stats();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use legofs_common::backend::CxlPoolGeometry;
    use legofs_common::fabric::{fabric_checksum, CxlBufferRef};
    use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use legofs_common::lifecycle::LifecycleOperationStatus;
    #[cfg(target_os = "linux")]
    use legofs_common::range_persist::{
        MappedPersistRegion, RangePersistDeviceIdentity, RangePersistError, RangePersistPurpose,
        RangePersistReceipt, RangePersistRequest,
    };
    use std::convert::TryInto;
    use std::fs::OpenOptions;
    use std::path::Path;
    #[cfg(target_os = "linux")]
    use std::sync::Condvar;
    use tarpc::server::Channel;
    use tokio_serde::formats::Bincode;

    fn direct_write_ring_record(
        sequence: u64,
        file_id: u64,
        op_id: u64,
        cred_uid: u32,
        dirty_length: u32,
        new_file_size: u64,
    ) -> DirectWriteRingRecord {
        DirectWriteRingRecord {
            sequence,
            session_generation: 3,
            lane_generation: 5,
            cred_uid,
            cred_gid: 9,
            body: DirectWriteDeltaBody {
                file: FileId {
                    home_authority: 0,
                    home_generation: 1,
                    local_ino: file_id,
                },
                owner: 7,
                ofd_id: 11,
                ofd_token: [1; 32],
                arena_lease: LifecycleLease {
                    op_id,
                    owner: 7,
                    file_id: u64::MAX,
                    range: LogicalRange {
                        start: op_id * 4096,
                        length: 4096,
                    },
                    extent_id: op_id + 100,
                    extent_generation: 1,
                    lease_epoch: 1,
                    prepared_layout_epoch: 1,
                },
                file_range: LogicalRange {
                    start: op_id * 4096,
                    length: 4096,
                },
                dirty_span: legofs_common::lifecycle::LifecycleDirtySpan {
                    offset: 0,
                    length: dirty_length,
                },
                new_file_size,
                zero_initialized: true,
                writer_persisted: false,
                marker: TxnRef {
                    authority: 0,
                    format_generation: 1,
                    segment_generation: 5,
                    marker_offset: sequence * 128,
                    txid: TxId {
                        coordinator_authority: 0,
                        coordinator_generation: 1,
                        sequence: sequence + 1,
                    },
                    digest: [2; 32],
                },
            },
        }
    }

    #[test]
    fn direct_write_ring_groups_contiguous_file_windows_without_losing_identities() {
        let records = [
            direct_write_ring_record(0, 41, 1, 1000, 4, 4100),
            direct_write_ring_record(1, 41, 2, 1000, 8, 8200),
            direct_write_ring_record(2, 42, 3, 1000, 16, 12_304),
            direct_write_ring_record(3, 41, 4, 1000, 32, 16_416),
            direct_write_ring_record(4, 41, 5, 1001, 64, 20_544),
        ];

        let (requests, expected) = prepare_direct_write_ring_groups(6, 5, &records).unwrap();

        assert_eq!(requests.len(), 4);
        assert_eq!(
            expected.iter().map(Vec::len).collect::<Vec<_>>(),
            [2, 1, 1, 1]
        );
        assert_eq!(requests[0].items.len(), 2);
        assert_eq!(requests[0].dirty_bytes, 12);
        assert_eq!(requests[0].new_file_size, Some(8200));
        assert_eq!(
            requests[0].publication_identities,
            [
                (
                    1,
                    PayloadPublicationIdentity::DirectWriteRing {
                        lane_id: 6,
                        lane_generation: 5,
                        record_sequence: 0,
                    },
                ),
                (
                    2,
                    PayloadPublicationIdentity::DirectWriteRing {
                        lane_id: 6,
                        lane_generation: 5,
                        record_sequence: 1,
                    },
                ),
            ]
        );
    }

    #[test]
    fn paged_audit_uses_one_connection_snapshot_and_rejects_stale_tokens() {
        use legofs_common::lifecycle::ExtentLifecycleState;

        let connection = ServerConnectionState {
            server: Weak::new(),
            registration: Mutex::new(None),
            audit_snapshot_sequence: AtomicU64::new(1),
            audit_snapshot: Mutex::new(None),
        };
        let mut audit = LifecycleAudit::default();
        audit.server_epoch = 3;
        audit.layout_epoch = 5;
        audit.namespace_epoch = 7;
        audit.metadata_lsn = 11;
        audit.extent_states = [
            (1, ExtentLifecycleState::Free),
            (2, ExtentLifecycleState::Retired),
            (3, ExtentLifecycleState::Published),
        ]
        .into_iter()
        .collect();
        connection.install_audit_snapshot(&mut audit).unwrap();
        let first_snapshot = audit.audit_snapshot_id;
        assert_ne!(first_snapshot, 0);
        assert!(audit.extent_states.is_empty());

        let first = connection
            .audit_extent_states_page(first_snapshot, None, 2)
            .unwrap();
        assert_eq!(first.audit_snapshot_id, first_snapshot);
        assert_eq!(first.total_extent_states, 3);
        assert_eq!(first.next_after_extent_id, Some(2));
        let final_page = connection
            .audit_extent_states_page(first_snapshot, Some(2), 2)
            .unwrap();
        assert_eq!(
            final_page.extent_states.get(&3),
            Some(&ExtentLifecycleState::Published)
        );
        assert_eq!(final_page.next_after_extent_id, None);
        assert!(matches!(
            connection.audit_extent_states_page(first_snapshot, None, 2),
            Err(Error::Invalid)
        ));

        let mut replacement = LifecycleAudit::default();
        replacement.extent_states = [(9, ExtentLifecycleState::Free)].into_iter().collect();
        connection.install_audit_snapshot(&mut replacement).unwrap();
        assert_ne!(replacement.audit_snapshot_id, first_snapshot);
        assert!(matches!(
            connection.audit_extent_states_page(first_snapshot, None, 2),
            Err(Error::Invalid)
        ));
    }

    struct TestDirectOfdPinInspector {
        active: AtomicBool,
        fail: AtomicBool,
        file_id: AtomicU64,
        scans: AtomicU64,
    }

    impl TestDirectOfdPinInspector {
        fn new(file_id: u64, active: bool) -> Self {
            Self {
                active: AtomicBool::new(active),
                fail: AtomicBool::new(false),
                file_id: AtomicU64::new(file_id),
                scans: AtomicU64::new(0),
            }
        }
    }

    impl DirectOfdPinInspector for TestDirectOfdPinInspector {
        fn active_local_pins(&self) -> Result<HashSet<u64>, Error> {
            self.scans.fetch_add(1, Ordering::AcqRel);
            if self.fail.load(Ordering::Acquire) {
                return Err(Error::Io);
            }
            let mut active = HashSet::new();
            if self.active.load(Ordering::Acquire) {
                active.insert(self.file_id.load(Ordering::Acquire));
            }
            Ok(active)
        }
    }

    #[test]
    fn single_server_starts_without_authority_publication_control() {
        let server = LegofsServer::new(&ServerConfig::memory_for_test());
        assert!(matches!(
            server.authority_control(),
            Err(Error::NotSupported)
        ));
        assert!(server.data.read_metadata_checked("/").unwrap().is_some());
    }

    #[test]
    fn d_before_v_instrumentation_keeps_v_and_d_equal() {
        let counters = VisibilityDurabilityCounters::default();
        counters.record_d_before_v_batch(3, 3901 * 3);
        counters.record_foreground_d_wait(Duration::from_micros(7));
        counters.record_foreground_d_wait(Duration::from_micros(11));
        counters.record_foreground_d_wait(Duration::from_micros(13));

        let audit = counters.snapshot();
        assert_eq!(
            audit.provider_profile,
            legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV
        );
        assert_eq!(audit.logical_mutations, 3);
        assert_eq!(audit.published_v, 3);
        assert_eq!(audit.durable_d, 3);
        assert_eq!(audit.visible_sequence, audit.durable_sequence);
        assert_eq!(audit.v_to_d_lag, 0);
        assert_eq!(audit.max_v_to_d_lag, 0);
        assert_eq!(audit.foreground_d_waits, 3);
        assert_eq!(audit.foreground_d_wait_ns, 31_000);
        assert_eq!(audit.semantic_batches, 1);
        assert_eq!(audit.semantic_batch_operations, 3);
        assert_eq!(audit.semantic_batch_bytes, 3901 * 3);
        assert_eq!(audit.dependency_closure_wait_ns, audit.foreground_d_wait_ns);
    }

    #[test]
    fn direct_mutation_file_targets_do_not_absorb_later_publications() {
        let coordinator =
            LifecycleDurabilityCoordinator::new(LifecycleDurabilityProfile::DBeforeV, None, None);
        let first = coordinator.record_visible_batch(&[7], 1, 64);
        let second = coordinator.record_visible_batch(&[8], 1, 64);

        assert_eq!(first, 1);
        assert_eq!(second, 2);
        assert_eq!(coordinator.visible_target(7).unwrap(), first);
        assert_eq!(coordinator.visible_target(8).unwrap(), second);
        assert!(coordinator.durable_through(first).unwrap());
        assert!(coordinator.durable_through(second).unwrap());
    }

    #[test]
    fn receipt_progress_is_sticky_across_an_in_flight_not_ready_cut() {
        let counters = Arc::new(VisibilityDurabilityCounters::new(
            LifecycleDurabilityProfile::CoherentSealNoWriteback,
        ));
        counters.record_v_before_d_batch(LIFECYCLE_DURABILITY_BATCH_MUTATIONS as usize, 0);
        let state = Arc::new(Mutex::new(LifecycleDurabilityState {
            flush_in_flight: true,
            ..LifecycleDurabilityState::default()
        }));
        let state_changed = Arc::new(std::sync::Condvar::new());
        let (wake, receiver) = std::sync::mpsc::sync_channel(1);
        let (durable_watch, _) = tokio::sync::watch::channel(0);
        let coordinator = LifecycleDurabilityCoordinator {
            profile: LifecycleDurabilityProfile::CoherentSealNoWriteback,
            counters,
            state: state.clone(),
            state_changed,
            wake: Some(wake),
            durable_watch,
            layout_publisher: Arc::new(RwLock::new(None)),
        };

        coordinator.notify_payload_receipt_progress().unwrap();
        assert!(state.lock().unwrap().receipt_progress_pending);
        assert!(matches!(
            receiver.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        {
            let mut state = state.lock().unwrap();
            state.flush_in_flight = false;
            state.receipt_progress_pending = false;
        }
        coordinator.notify_payload_receipt_progress().unwrap();
        assert_eq!(receiver.try_recv(), Ok(()));
    }

    #[tokio::test]
    async fn coherent_profile_wait_closes_one_deferred_authority_prefix() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let lifecycle = Arc::new(
            LifecycleStore::open(
                Arc::new(InMemoryBackend::new()),
                path.join("state.bin"),
                path.join("trace.jsonl"),
                "vd-demand-test".to_owned(),
                false,
            )
            .unwrap(),
        );
        let metadata_wal = Arc::new(WalWriter::open(path.join("metadata.wal")).unwrap());
        metadata_wal
            .append_batch_deferred(&[MetaOp::Create {
                path: "/visible-only".to_owned(),
                metadata: Metadata::new_file(0o644, 1, 2, 3),
            }])
            .unwrap();
        let coordinator = LifecycleDurabilityCoordinator::new(
            LifecycleDurabilityProfile::CoherentSealNoWriteback,
            Some(lifecycle.clone()),
            Some(metadata_wal.clone()),
        );

        let direct_target = coordinator.record_visible_batch(&[7], 3, 3 * 3901);
        assert_eq!(direct_target, 3);
        assert_eq!(coordinator.visible_target(7).unwrap(), direct_target);
        assert!(!coordinator.durable_through(direct_target).unwrap());
        let before = coordinator.counters.snapshot();
        assert_eq!(before.visible_sequence, 3);
        assert_eq!(before.durable_sequence, 0);
        assert_eq!(before.v_to_d_lag, 3);
        assert_eq!(before.max_v_to_d_lag, 3);
        assert_eq!(lifecycle.audit().unwrap().state_log_barriers, 0);
        assert!(read_wal(path.join("metadata.wal")).unwrap().is_empty());

        coordinator.wait_durable(Some(7)).await.unwrap();
        let after = coordinator.counters.snapshot();
        assert_eq!(after.visible_sequence, 3);
        assert_eq!(after.durable_sequence, 3);
        assert_eq!(after.durable_d, 3);
        assert_eq!(after.v_to_d_lag, 0);
        assert_eq!(after.foreground_d_waits, 1);
        assert_eq!(after.persistence_batches, 1);
        assert_eq!(after.persistence_batch_operations, 3);
        assert_eq!(after.persistence_metadata_records, 1);
        assert!(after.persistence_metadata_bytes > 0);
        assert!(after.persistence_worker_ns > 0);
        assert!(after.persistence_worker_metadata_ns > 0);
        assert!(after.persistence_worker_lifecycle_ns > 0);
        assert!(coordinator.durable_through(direct_target).unwrap());
        assert_eq!(lifecycle.audit().unwrap().state_log_barriers, 1);
        assert_eq!(read_wal(path.join("metadata.wal")).unwrap().len(), 1);

        // Namespace-only publications deliberately have no per-file wait
        // target. A later file wait must not claim to close them, while the
        // explicit clean-owner/authority boundary must close the complete
        // captured prefix.
        metadata_wal
            .append_batch_deferred(&[MetaOp::Remove {
                path: "/visible-only".to_owned(),
            }])
            .unwrap();
        coordinator.record_visible_batch(&[], 2, 64);
        coordinator.wait_durable(Some(7)).await.unwrap();
        let namespace_tail = coordinator.counters.snapshot();
        assert_eq!(namespace_tail.visible_sequence, 5);
        assert_eq!(namespace_tail.durable_sequence, 3);
        assert_eq!(namespace_tail.v_to_d_lag, 2);

        coordinator.wait_durable(None).await.unwrap();
        let clean_boundary = coordinator.counters.snapshot();
        assert_eq!(clean_boundary.visible_sequence, 5);
        assert_eq!(clean_boundary.durable_sequence, 5);
        assert_eq!(clean_boundary.v_to_d_lag, 0);
        assert_eq!(clean_boundary.persistence_batches, 2);
        assert_eq!(clean_boundary.persistence_batch_operations, 5);
        assert_eq!(read_wal(path.join("metadata.wal")).unwrap().len(), 2);

        drop(coordinator);
        drop(lifecycle);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn coherent_profile_does_not_advance_d_after_metadata_barrier_failure() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let lifecycle = Arc::new(
            LifecycleStore::open(
                Arc::new(InMemoryBackend::new()),
                path.join("state.bin"),
                path.join("trace.jsonl"),
                "vd-metadata-failure-test".to_owned(),
                false,
            )
            .unwrap(),
        );
        let faults = Arc::new(PersistenceFaults::default());
        let metadata_wal = Arc::new(
            WalWriter::open_with_faults(path.join("metadata.wal"), faults.clone()).unwrap(),
        );
        metadata_wal
            .append_batch_deferred(&[MetaOp::Create {
                path: "/must-not-be-durable".to_owned(),
                metadata: Metadata::new_file(0o644, 1, 2, 3),
            }])
            .unwrap();
        faults.fail_next(legofs_common::persistence::PersistenceFaultPoint::WalFsync);
        let coordinator = LifecycleDurabilityCoordinator::new(
            LifecycleDurabilityProfile::CoherentSealNoWriteback,
            Some(lifecycle),
            Some(metadata_wal.clone()),
        );
        coordinator.record_visible_batch(&[7], 1, 3901);

        assert!(matches!(
            coordinator.wait_durable(Some(7)).await,
            Err(Error::Io)
        ));
        let audit = coordinator.counters.snapshot();
        assert_eq!(audit.visible_sequence, 1);
        assert_eq!(audit.durable_sequence, 0);
        assert_eq!(audit.persistence_batches, 0);
        assert!(read_wal(path.join("metadata.wal")).unwrap().is_empty());
        assert_eq!(metadata_wal.timing_snapshot().pending_records, 1);

        drop(coordinator);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn background_checkpoint_never_joins_a_visible_volatile_prefix() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::AuthorityBiAcquire;
        let server = LegofsServer::new(&config);

        let outcomes = server
            .data
            .commit_lifecycle_create_group(&[LifecycleCreateGroupRequest {
                cred: Cred::root(),
                path: "/background-must-skip".to_owned(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
                open_pin: None,
            }]);
        assert!(outcomes[0].is_ok());
        let before = server.data.visibility_durability.snapshot();
        assert_eq!(before.visible_sequence, 1);
        assert_eq!(before.durable_sequence, 0);

        assert_eq!(server.data.checkpoint_already_durable().unwrap(), None);
        let after = server.data.visibility_durability.snapshot();
        assert_eq!(after.visible_sequence, 1);
        assert_eq!(after.durable_sequence, 0);
        assert!(!path.join("metadata.snap").exists());

        drop(server);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn clean_owner_checkpoint_closes_dependency_cut_before_snapshot_and_trim() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::AuthorityBiAcquire;
        let server = LegofsServer::new(&config);

        let outcomes = server
            .data
            .commit_lifecycle_create_group(&[LifecycleCreateGroupRequest {
                cred: Cred::root(),
                path: "/checkpoint-visible".to_owned(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
                open_pin: None,
            }]);
        assert!(outcomes[0].is_ok());
        let before = server.data.visibility_durability.snapshot();
        assert_eq!(before.visible_sequence, 1);
        assert_eq!(before.durable_sequence, 0);
        assert_eq!(
            server
                .data
                .metadata_storage
                .wal()
                .unwrap()
                .timing_snapshot()
                .pending_records,
            1
        );

        server.checkpoint_clean_owner_boundary().await.unwrap();
        let after = server.data.visibility_durability.snapshot();
        assert_eq!(after.visible_sequence, 1);
        assert_eq!(after.durable_sequence, 1);
        assert_eq!(after.v_to_d_lag, 0);
        assert_eq!(after.persistence_batch_operations, 1);
        assert_eq!(
            server
                .data
                .metadata_storage
                .wal()
                .unwrap()
                .timing_snapshot()
                .pending_records,
            0
        );
        assert!(read_wal(path.join("metadata.wal")).unwrap().is_empty());
        drop(server);

        let recovered = LegofsServer::new(&config);
        assert!(recovered
            .data
            .metadata_storage
            .read("/checkpoint-visible")
            .is_some());
        drop(recovered);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn wal_attribute_tail_path_does_not_join_unrelated_writer_receipt() {
        exercise_wal_attribute_tail_missing_receipt(false).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn wal_attribute_tail_inode_does_not_join_unrelated_writer_receipt() {
        exercise_wal_attribute_tail_missing_receipt(true).await;
    }

    #[cfg(target_os = "linux")]
    async fn exercise_wal_attribute_tail_missing_receipt(by_inode: bool) {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_direct_config(&path);
        config.lifecycle_coherent_read_cache = true;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size = CxlPoolGeometry::new_coherent_publication_aligned(
            1, config.lifecycle_max_extents, 4096,
        ).unwrap().required_bytes as u64;
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::WriterReceipt;
        let server = LegofsServer::new(&config);
        for name in ["/peer", "/attributes"] {
            server.clone().create_metadata(
                Context::current(), Cred::root(), name.to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            ).await.unwrap();
        }
        server.data.checkpoint_now().unwrap();
        let peer = server.data.metadata_storage.read("/peer").unwrap().ino;
        let target = server.data.metadata_storage.read("/attributes").unwrap().ino;
        let store = server.data.lifecycle().unwrap();
        let pool = PathBuf::from(config.lifecycle_device.as_ref().unwrap());
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let range = LogicalRange::new(0, 4096).unwrap();
        let grant = store.acquire_direct_write_arena(77, 1, range.length, region).unwrap()[0];
        let mapping = FabricRegionMapping::open(
            &pool, grant.mapping_offset, grant.mapping_length, FabricMapAccess::ReadWrite,
        ).unwrap();
        mapping.write(grant.mapping_offset + u64::from(grant.data_offset), b"peer").unwrap();
        mapping.unmap().unwrap();
        let outcome = store.commit_direct_write_arena_batch_outcomes(
            &[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: grant.lease.op_id, owner: 77, file_id: peer, range,
                    precondition: LifecycleWritePrecondition::CurrentRange, failpoint: None,
                },
                dirty_spans: vec![legofs_common::lifecycle::LifecycleDirtySpan { offset: 0, length: 4 }],
                writer_persisted: false, zero_initialized: true,
            }],
            &[], LifecyclePublicationMode::DeferredPayloadAndState, &[],
        ).unwrap().remove(0);
        assert!(outcome.writer_receipt_required().unwrap());
        let ticket = store.pending_host_persist_ticket(
            0, 13, 77, peer, PayloadPublicationIdentity::LayoutEpoch(outcome.layout_epoch),
            outcome.op_id,
        ).unwrap();
        let receipt = HostPersistReceipt::new(ticket, 17, 1).unwrap();
        let before = store.audit().unwrap();
        assert_eq!(before.pending_payload_dependencies, 1);
        // The namespace after-image is already WAL-backed. Applying its online
        // lifecycle tail must not wait for this different file's writer.
        let record = if by_inode {
            server.data.metadata_storage.update_size_by_inode_logged(target, 3901)
        } else {
            server.data.metadata_storage.update_size_logged("/attributes", 3901)
        }.unwrap().unwrap();
        assert!(read_wal(path.join("metadata.wal")).unwrap().iter().any(|r| r.lsn == record.lsn));
        let data = Arc::clone(&server.data);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _namespace = data.namespace_layout.lock().unwrap();
            tx.send(data.apply_lifecycle_record_locked(&record)).unwrap();
        });
        let early = rx.recv_timeout(Duration::from_secs(1));
        let online = if matches!(&early, Ok(Ok(()))) { Some(store.audit().unwrap()) } else { None };
        // Release the negative control before asserting, so a failing old
        // implementation leaves no blocked worker or detached test process.
        store.record_host_persist_receipt(0, 13, receipt).unwrap();
        if early.is_err() {
            rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        }
        worker.join().unwrap();
        assert!(matches!(early, Ok(Ok(()))), "WAL-backed attributes joined an unrelated writer receipt");
        let online = online.unwrap();
        assert_eq!(online.state_log_barriers, before.state_log_barriers);
        assert_eq!(online.pending_payload_dependencies, 1);
        assert_eq!(store.file_info(target).unwrap().attributes.unwrap().size, 3901);
        assert!(store.persist_ready_deferred_state(1).unwrap().is_some());
        assert_eq!(store.audit().unwrap().pending_payload_dependencies, 0);
        drop(server);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn wal_attribute_tail_preserves_profile_ordering_and_recovers_after_wal_trim() {
        for profile in [LifecycleDurabilityProfile::DBeforeV,
                        LifecycleDurabilityProfile::CoherentSealNeedsWriteback,
                        LifecycleDurabilityProfile::CoherentSealNoWriteback] {
            for checkpoint in [false, true] {
                for by_inode in [false, true] {
                    let path = test_file();
                    std::fs::create_dir_all(&path).unwrap();
                    let mut config = lifecycle_config(&path);
                    config.lifecycle_durability_profile = profile;
                    config.payload_persistence_owner = if profile == LifecycleDurabilityProfile::DBeforeV {
                        PayloadPersistenceOwner::WriterBeforeVisibility
                    } else {
                        PayloadPersistenceOwner::AuthorityBiAcquire
                    };
                    let server = LegofsServer::new(&config);
                    let target = server.clone().create_metadata(
                        Context::current(), Cred::root(), "/attributes".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 1),
                    ).await.unwrap().ino;
                    server.data.checkpoint_now().unwrap();
                    let before = server.data.lifecycle().unwrap().audit().unwrap();
                    if by_inode {
                        server.clone().update_file_metadata_size_by_inode(
                            Context::current(), Cred::root(), target, 3901,
                        ).await.unwrap();
                    } else {
                        server.clone().update_file_metadata_size(
                            Context::current(), Cred::root(), "/attributes".to_owned(), 3901,
                        ).await.unwrap();
                    }
                    let store = server.data.lifecycle().unwrap();
                    let expected = store.file_info(target).unwrap().attributes.unwrap();
                    assert_eq!(expected.size, 3901);
                    let after = store.audit().unwrap();
                    if profile == LifecycleDurabilityProfile::DBeforeV {
                        assert!(after.state_log_barriers > before.state_log_barriers);
                    } else {
                        assert_eq!(after.state_log_barriers, before.state_log_barriers);
                    }
                    if checkpoint {
                        server.data.checkpoint_now().unwrap();
                        assert!(read_wal(path.join("metadata.wal")).unwrap().is_empty());
                    }
                    drop(server);
                    let recovered = LegofsServer::new(&config);
                    assert_eq!(recovered.data.metadata_storage.read_inode(target).unwrap().size, 3901);
                    let store = recovered.data.lifecycle().unwrap();
                    assert_eq!(store.file_info(target).unwrap().attributes, Some(expected));
                    assert_eq!(store.metadata_lsn(), after.metadata_lsn);
                    drop(recovered);
                    std::fs::remove_dir_all(path).unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn wal_truncate_tail_checkpoint_recovery_keeps_new_attributes_after_wal_trim() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::AuthorityBiAcquire;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/result.csv".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let ino = server
            .data
            .metadata_storage
            .read("/result.csv")
            .unwrap()
            .ino;
        let lifecycle = server.data.lifecycle().unwrap();
        let old = LifecycleFileAttributes {
            size: 0,
            mtime: 13,
            ctime: 14,
        };
        lifecycle
            .update_file_attributes_at_metadata_lsn(
                ino,
                old,
                server.data.metadata_storage.last_applied_lsn(),
            )
            .unwrap();
        // Close the earlier create cut first. A later metadata-only truncate
        // must not accidentally piggyback on that unrelated outstanding cut.
        server.data.checkpoint_now().unwrap();
        let before = lifecycle.audit().unwrap();
        server
            .clone()
            .truncate(
                Context::current(),
                Cred::root(),
                "/result.csv".to_owned(),
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            lifecycle.audit().unwrap().state_log_barriers,
            before.state_log_barriers
        );
        let expected = lifecycle.file_info(ino).unwrap().attributes.unwrap();
        assert_ne!(expected, old);
        let lsn = lifecycle.metadata_lsn();
        server.data.checkpoint_now().unwrap();
        assert!(read_wal(path.join("metadata.wal")).unwrap().is_empty());
        drop(server);
        let recovered = LegofsServer::new(&config);
        assert_eq!(
            recovered
                .data
                .lifecycle()
                .unwrap()
                .file_info(ino)
                .unwrap()
                .attributes,
            Some(expected)
        );
        assert_eq!(recovered.data.lifecycle().unwrap().metadata_lsn(), lsn);
        drop(recovered);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[derive(Default)]
    struct BlockingPersistGate {
        armed: bool,
        entered: bool,
        released: bool,
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone, Default)]
    struct BlockingPayloadPersistProvider {
        gate: Arc<(Mutex<BlockingPersistGate>, Condvar)>,
    }

    #[cfg(target_os = "linux")]
    impl BlockingPayloadPersistProvider {
        fn arm(&self) {
            let (gate, _) = &*self.gate;
            let mut state = gate.lock().unwrap();
            state.armed = true;
            state.entered = false;
            state.released = false;
        }

        fn wait_until_entered(&self, timeout: Duration) -> bool {
            let (gate, changed) = &*self.gate;
            let state = gate.lock().unwrap();
            let (state, _) = changed
                .wait_timeout_while(state, timeout, |state| !state.entered)
                .unwrap();
            state.entered
        }

        fn release(&self) {
            let (gate, changed) = &*self.gate;
            let mut state = gate.lock().unwrap();
            state.released = true;
            changed.notify_all();
        }
    }

    #[cfg(target_os = "linux")]
    impl RangePersistProvider for BlockingPayloadPersistProvider {
        fn kind(&self) -> &'static str {
            "blocking-test-provider"
        }

        fn persist(
            &self,
            request: &RangePersistRequest,
            _mapping: MappedPersistRegion,
        ) -> Result<RangePersistReceipt, RangePersistError> {
            if request.purpose == RangePersistPurpose::Payload {
                let (gate, changed) = &*self.gate;
                let mut state = gate.lock().unwrap();
                if state.armed {
                    state.entered = true;
                    changed.notify_all();
                    while !state.released {
                        state = changed.wait(state).unwrap();
                    }
                }
            }
            Ok(RangePersistReceipt {
                request_id: request.request_id,
                device_identity: RangePersistDeviceIdentity {
                    major: request.device_identity.major,
                    minor: request.device_identity.minor,
                },
                requested_offset: request.offset,
                requested_length: request.length,
                effective_offset: request.offset,
                effective_length: request.length,
                purpose: request.purpose,
                mechanism: "blocking-test-provider".to_owned(),
                raw_errno: 0,
                provider_evidence: serde_json::json!({"test_gate": true}),
            })
        }
    }

    #[tokio::test]
    async fn current_range_admission_waits_fifo_and_owner_release_wakes() {
        fn request(op_id: u64, owner: u64, range: LogicalRange) -> LifecycleReserveRequest {
            LifecycleReserveRequest {
                op_id,
                owner,
                file_id: 7,
                range,
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            }
        }

        let admission = LifecycleWriteAdmission::default();
        let range = LogicalRange::new(0, 4096).unwrap();
        let first = request(1, 11, range);
        let second = request(2, 22, range);
        let third = request(3, 33, range);

        admission.acquire(&first).await.unwrap();
        assert_eq!(admission.active_count(), 1);

        let second_wait = admission.acquire(&second);
        futures::pin_mut!(second_wait);
        assert!(matches!(
            futures::poll!(second_wait.as_mut()),
            std::task::Poll::Pending
        ));
        let third_wait = admission.acquire(&third);
        futures::pin_mut!(third_wait);
        assert!(matches!(
            futures::poll!(third_wait.as_mut()),
            std::task::Poll::Pending
        ));

        assert!(admission.release_operation(first.op_id));
        second_wait.await.unwrap();
        assert_eq!(admission.active_count(), 1);
        // Lost-request replay for the active operation must not wait on itself.
        admission.acquire(&second).await.unwrap();
        assert!(matches!(
            futures::poll!(third_wait.as_mut()),
            std::task::Poll::Pending
        ));

        admission.release_owner(second.owner);
        third_wait.await.unwrap();
        assert_eq!(admission.active_count(), 1);
        assert!(admission.release_operation(third.op_id));
        assert_eq!(admission.active_count(), 0);
        assert!(admission
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .gates
            .is_empty());
    }

    #[test]
    fn retired_trusted_direct_parser_accepts_only_unset_or_explicit_false() {
        for value in [None, Some("0"), Some("false"), Some("no"), Some("off")] {
            assert_eq!(validate_retired_trusted_direct_final(value), Ok(()));
        }
        for value in [Some("FALSE"), Some("No"), Some("OFF"), Some(" false ")] {
            assert_eq!(validate_retired_trusted_direct_final(value), Ok(()));
        }
    }

    #[test]
    fn retired_trusted_direct_parser_rejects_enabled_and_invalid_values() {
        for value in ["1", "true", "yes", "on", "TRUE", "enabled", ""] {
            let error = validate_retired_trusted_direct_final(Some(value)).unwrap_err();
            assert!(error.contains("LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED"));
            assert!(error.contains("LEGOFS_LIFECYCLE_DIRECT_REQUIRED"));
            assert!(error.contains("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED"));
        }
    }

    #[test]
    fn regular_file_model_only_relaxes_the_required_device_file_type() {
        assert!(required_direct_file_type_allowed(true, false, true, false));
        assert!(!required_direct_file_type_allowed(false, true, true, false));
        assert!(required_direct_file_type_allowed(false, true, true, true));
        assert!(!required_direct_file_type_allowed(false, false, true, true));
        assert!(required_direct_file_type_allowed(
            false, false, false, false
        ));
    }

    fn test_file() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("legofs-staged-rpc-{}-{nonce}", std::process::id()))
    }

    fn staged_region_id(path: &Path) -> FabricRegionId {
        FabricRegionId::derive_from_local_path(path).expect("derive staged test region id")
    }

    fn staged_config(path: &Path) -> ServerConfig {
        let region_id = staged_region_id(path);
        ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: None,
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 1,
            cxl_map_alignment: 4096,
            cxl_persist_mode: CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: DEFAULT_EXTERNAL_TIMEOUT_MS,
            cxl_persist_trace_path: None,
            fabric_region_id: Some(region_id),
            fabric_region_size: 16 * 1024,
            fabric_device: Some(path.to_string_lossy().into_owned()),
            fabric_slot_size: 4096,
            staged_io: true,
            batched_io: true,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            lifecycle_device: None,
            lifecycle_region_size: 0,
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_clean_free_pool: false,
            lifecycle_failpoints: false,
            lifecycle_trace_path: None,
            lifecycle_run_id: "test".to_owned(),
            lifecycle_device_required: false,
            lifecycle_direct_required: false,
            lifecycle_direct_read_required: false,
            persistent_cxl_g3_required: false,
            persistent_cxl_g3_contract: None,
            root_uid: 0,
            root_gid: 0,
            root_mode: 0o755,
            snapshot_after: usize::MAX,
            wal_enabled: false,
        }
    }

    fn staged_endpoint(owner: u64, region_id: FabricRegionId) -> FabricEndpoint {
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![region_id],
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::STAGED_IO
                | FabricCapabilities::BATCHED_IO,
        }
    }

    fn lifecycle_endpoint(owner: u64) -> FabricEndpoint {
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: Vec::new(),
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY,
        }
    }

    async fn serve_test_connection(stream: tokio::net::TcpStream, connection: LegofsServer) {
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        tarpc::server::BaseChannel::with_defaults(transport)
            .execute(connection.clone().serve())
            .await;
        connection.finish_connection().await.unwrap();
    }

    async fn connect_test_rpc(address: std::net::SocketAddr) -> LegofsServiceClient {
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn()
    }

    async fn prepare_test_candidate(
        client: &LegofsServiceClient,
        owner: u64,
        file_id: u64,
        name: &str,
        payload: Option<&[u8]>,
    ) -> LifecycleLease {
        client
            .lifecycle_ensure_file(Context::current(), file_id, name.to_owned())
            .await
            .unwrap()
            .unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        let operation_ids = client
            .lifecycle_grant_operation_ids(Context::current(), 1)
            .await
            .unwrap()
            .unwrap();
        let generation = client
            .lifecycle_range_generation(Context::current(), file_id, range)
            .await
            .unwrap()
            .unwrap();
        let reserved = client
            .lifecycle_reserve(
                Context::current(),
                LifecycleReserveRequest {
                    op_id: operation_ids.first,
                    owner,
                    file_id,
                    range,
                    precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                    failpoint: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        let lease = reserved.lease().unwrap();
        client
            .lifecycle_prepare(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        if let Some(payload) = payload {
            client
                .lifecycle_store_blob(
                    Context::current(),
                    lease,
                    0,
                    Blob::new(payload.to_vec()),
                    None,
                )
                .await
                .unwrap()
                .unwrap();
        }
        lease
    }

    #[cfg(target_os = "linux")]
    fn lifecycle_direct_endpoint(owner: u64, region: FabricRegionId) -> FabricEndpoint {
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![region],
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                | FabricCapabilities::LIFECYCLE_DIRECT_READ,
        }
    }

    fn persistent_config(path: &Path) -> ServerConfig {
        ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: Some(path.to_path_buf()),
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 1,
            cxl_map_alignment: 4096,
            cxl_persist_mode: CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: DEFAULT_EXTERNAL_TIMEOUT_MS,
            cxl_persist_trace_path: None,
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            lifecycle_device: None,
            lifecycle_region_size: 0,
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_clean_free_pool: false,
            lifecycle_failpoints: false,
            lifecycle_trace_path: None,
            lifecycle_run_id: "test".to_owned(),
            lifecycle_device_required: false,
            lifecycle_direct_required: false,
            lifecycle_direct_read_required: false,
            persistent_cxl_g3_required: false,
            persistent_cxl_g3_contract: None,
            root_uid: 0,
            root_gid: 0,
            root_mode: 0o755,
            snapshot_after: usize::MAX,
            wal_enabled: true,
        }
    }

    fn lifecycle_config(path: &Path) -> ServerConfig {
        let mut config = persistent_config(path);
        config.lifecycle_blob = true;
        config.lifecycle_run_id = "rpc-contract".to_owned();
        config.lifecycle_trace_path = Some(path.join("rpc-lifecycle-trace.jsonl"));
        config
    }

    #[tokio::test]
    async fn lifecycle_startup_migrates_legacy_domain_and_rejects_legacy_layout_rpc() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut legacy_config = persistent_config(&path);
        legacy_config.backend_kind = BackendKind::Mmap;
        let legacy = LegofsServer::new(&legacy_config);
        let payload = b"legacy-domain-payload";

        LegofsService::create_metadata(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            Metadata::new_file(0o644, 0, 0, 1),
        )
        .await
        .unwrap();
        let handles = LegofsService::write_file_block(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            0,
            payload.len(),
        )
        .await
        .unwrap();
        assert_eq!(handles.len(), 1);
        assert_eq!(
            LegofsService::write_fabric_block(
                legacy.clone(),
                Context::current(),
                handles[0],
                0,
                Blob::new(payload.to_vec()),
            )
            .await,
            payload.len()
        );
        LegofsService::update_file_metadata_size(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            payload.len(),
        )
        .await
        .unwrap();
        drop(legacy);

        let mut lifecycle_config = lifecycle_config(&path);
        lifecycle_config.backend_kind = BackendKind::Mmap;
        let migrated = LegofsServer::new(&lifecycle_config);
        assert_eq!(migrated.data.data_domain, DataDomainOwner::Lifecycle);
        assert_eq!(
            read_data_domain_marker(&path).unwrap().unwrap().owner,
            DataDomainOwner::Lifecycle
        );
        let metadata = migrated.data.metadata_storage.read("/file").unwrap();
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let read = migrated
            .data
            .lifecycle()
            .unwrap()
            .read(metadata.ino, range)
            .unwrap();
        assert_eq!(&read.data[..payload.len()], payload);
        assert!(read.data[payload.len()..].iter().all(|byte| *byte == 0));
        let legacy_read = LegofsService::read_file_block(
            migrated.clone(),
            Context::current(),
            "/file".to_owned(),
            0,
            payload.len(),
        )
        .await;
        assert!(matches!(legacy_read, Err(Error::Invalid)));
        let legacy_write = LegofsService::write_file_block(
            migrated.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            0,
            payload.len(),
        )
        .await;
        assert!(matches!(legacy_write, Err(Error::Invalid)));
        drop(migrated);

        write_data_domain_marker(&path, DataDomainOwner::Migrating, 0).unwrap();
        let resumed = LegofsServer::new(&lifecycle_config);
        assert_eq!(
            read_data_domain_marker(&path).unwrap().unwrap().owner,
            DataDomainOwner::Lifecycle
        );
        let metadata = resumed.data.metadata_storage.read("/file").unwrap();
        let read = resumed
            .data
            .lifecycle()
            .unwrap()
            .read(metadata.ino, range)
            .unwrap();
        assert_eq!(&read.data[..payload.len()], payload);
        drop(resumed);

        let restarted = LegofsServer::new(&lifecycle_config);
        let metadata = restarted.data.metadata_storage.read("/file").unwrap();
        let read = restarted
            .data
            .lifecycle()
            .unwrap()
            .read(metadata.ino, range)
            .unwrap();
        assert_eq!(&read.data[..payload.len()], payload);
        drop(restarted);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn lifecycle_startup_rejects_interrupted_lifecycle_marker_without_published_data() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut legacy_config = persistent_config(&path);
        legacy_config.backend_kind = BackendKind::Mmap;
        let legacy = LegofsServer::new(&legacy_config);
        let payload = b"interrupted-default-cutover";

        LegofsService::create_metadata(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            Metadata::new_file(0o644, 0, 0, 1),
        )
        .await
        .unwrap();
        let handles = LegofsService::write_file_block(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            0,
            payload.len(),
        )
        .await
        .unwrap();
        assert_eq!(handles.len(), 1);
        assert_eq!(
            LegofsService::write_fabric_block(
                legacy.clone(),
                Context::current(),
                handles[0],
                0,
                Blob::new(payload.to_vec()),
            )
            .await,
            payload.len()
        );
        LegofsService::update_file_metadata_size(
            legacy.clone(),
            Context::current(),
            Cred::root(),
            "/file".to_owned(),
            payload.len(),
        )
        .await
        .unwrap();
        drop(legacy);

        write_data_domain_marker(&path, DataDomainOwner::Lifecycle, 0).unwrap();
        let mut lifecycle_config = lifecycle_config(&path);
        lifecycle_config.backend_kind = BackendKind::Mmap;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            LegofsServer::new(&lifecycle_config)
        }));
        assert!(result.is_err());
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn fresh_root_bootstrap_is_wal_backed_and_recovery_wins() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = persistent_config(&path);
        config.root_uid = 1000;
        config.root_gid = 1001;
        config.root_mode = 0o750;

        {
            let server = LegofsServer::new(&config);
            let root = server.data.metadata_storage.read("/").unwrap();
            assert_eq!(root.uid, 1000);
            assert_eq!(root.gid, 1001);
            assert_eq!(root.mode & 0o7777, 0o750);
        }

        config.root_uid = 2000;
        config.root_gid = 2001;
        config.root_mode = 0o777;
        let recovered = LegofsServer::new(&config);
        let root = recovered.data.metadata_storage.read("/").unwrap();
        assert_eq!(root.uid, 1000);
        assert_eq!(root.gid, 1001);
        assert_eq!(root.mode & 0o7777, 0o750);
        drop(recovered);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn namespace_recovery_capability_requires_durable_metadata_wal() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.wal_enabled = false;
        let without_wal = LegofsServer::new(&config)
            .data
            .connect_fabric(lifecycle_endpoint(77));
        assert!(without_wal
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_BLOB));
        assert!(!without_wal
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY));
        drop(without_wal);

        config.wal_enabled = true;
        let with_wal = LegofsServer::new(&config)
            .data
            .connect_fabric(lifecycle_endpoint(78));
        assert!(with_wal
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY));
        let _ = std::fs::remove_dir_all(path);
    }

    #[cfg(target_os = "linux")]
    fn lifecycle_direct_config(path: &Path) -> ServerConfig {
        let mut config = lifecycle_config(path);
        config.fabric_region_id = None;
        config.lifecycle_direct_final = true;
        config.lifecycle_direct_read = true;
        config.lifecycle_device = Some(path.join("lifecycle-direct.pool").display().to_string());
        config.lifecycle_max_extents = 8;
        config.lifecycle_pool_size = CxlPoolGeometry::new(1, config.lifecycle_max_extents)
            .unwrap()
            .required_bytes as u64;
        config
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn blocking_lifecycle_rpc_does_not_starve_tarpc_responses() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("blocking-lifecycle.pool");
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_max_extents = 4;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, 4096)
                .unwrap()
                .required_bytes as u64;

        let provider = BlockingPayloadPersistProvider::default();
        let server = LegofsServer::new_with_range_persist_provider_for_test(
            &config,
            Arc::new(provider.clone()),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let mut connections = Vec::new();
                for _ in 0..2 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let connection = server.for_connection();
                    connections.push(tokio::spawn(serve_test_connection(stream, connection)));
                }
                for connection in connections {
                    connection.await.unwrap();
                }
            });
        });

        let client_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (entered, persist_pending, stats_before_release, persist_completed) = client_runtime
            .block_on(async {
                let stream = tokio::net::TcpStream::connect(address).await.unwrap();
                let transport =
                    tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                let persist_client =
                    LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
                let stream = tokio::net::TcpStream::connect(address).await.unwrap();
                let transport =
                    tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                let stats_client =
                    LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();

                let owner = 501;
                let session = persist_client
                    .connect_fabric(Context::current(), lifecycle_endpoint(owner))
                    .await
                    .unwrap();
                assert_eq!(session.client_owner, owner);
                let range = LogicalRange::new(0, 4).unwrap();
                persist_client
                    .lifecycle_ensure_file(Context::current(), 1, "/blocking-persist".to_owned())
                    .await
                    .unwrap()
                    .unwrap();
                let operation_ids = persist_client
                    .lifecycle_grant_operation_ids(Context::current(), 1)
                    .await
                    .unwrap()
                    .unwrap();
                let generation = persist_client
                    .lifecycle_range_generation(Context::current(), 1, range)
                    .await
                    .unwrap()
                    .unwrap();
                let reserved = persist_client
                    .lifecycle_reserve(
                        Context::current(),
                        LifecycleReserveRequest {
                            op_id: operation_ids.first,
                            owner,
                            file_id: 1,
                            range,
                            precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                            failpoint: None,
                        },
                    )
                    .await
                    .unwrap()
                    .unwrap();
                let lease = reserved.lease().unwrap();
                persist_client
                    .lifecycle_prepare(Context::current(), lease, None)
                    .await
                    .unwrap()
                    .unwrap();
                persist_client
                    .lifecycle_store_blob(
                        Context::current(),
                        lease,
                        0,
                        Blob::new(b"gate".to_vec()),
                        None,
                    )
                    .await
                    .unwrap()
                    .unwrap();

                provider.arm();
                let persist = tokio::spawn(async move {
                    persist_client
                        .lifecycle_persist(Context::current(), lease, None)
                        .await
                });
                let wait_provider = provider.clone();
                let entered = tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::task::spawn_blocking(move || {
                        wait_provider.wait_until_entered(Duration::from_secs(2))
                    }),
                )
                .await
                .ok()
                .and_then(|result| result.ok())
                .unwrap_or(false);
                let persist_pending = !persist.is_finished();
                let stats_before_release = matches!(
                    tokio::time::timeout(
                        Duration::from_secs(1),
                        stats_client.fabric_stats(Context::current()),
                    )
                    .await,
                    Ok(Ok(_))
                );

                // Release before evaluating assertions so a red regression cannot
                // leave either runtime or its mapped pool stuck in teardown.
                provider.release();
                let persist_completed = matches!(
                    tokio::time::timeout(Duration::from_secs(5), persist).await,
                    Ok(Ok(Ok(Ok(_))))
                );
                drop(stats_client);
                (
                    entered,
                    persist_pending,
                    stats_before_release,
                    persist_completed,
                )
            });
        drop(client_runtime);
        server_thread.join().unwrap();
        drop(provider);
        std::fs::remove_dir_all(path).unwrap();

        assert!(
            entered,
            "payload persistence never reached the blocking provider"
        );
        assert!(
            persist_pending,
            "persistence completed before the gate was released"
        );
        assert!(
            stats_before_release,
            "a blocked lifecycle request starved an independent tarpc response"
        );
        assert!(
            persist_completed,
            "persistence did not complete after releasing the gate"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn queued_lifecycle_rpc_does_not_starve_tarpc_responses() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("queued-lifecycle.pool");
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_max_extents = 4;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, 4096)
                .unwrap()
                .required_bytes as u64;

        let provider = BlockingPayloadPersistProvider::default();
        let server = LegofsServer::new_with_range_persist_provider_for_test(
            &config,
            Arc::new(provider.clone()),
        );
        let probe = server.data.storage_executor.as_ref().unwrap().probe.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let mut connections = Vec::new();
                for _ in 0..3 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let connection = server.for_connection();
                    connections.push(tokio::spawn(serve_test_connection(stream, connection)));
                }
                for connection in connections {
                    connection.await.unwrap();
                }
            });
        });

        let client_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (
            provider_entered,
            queue_witness,
            queued_pending,
            stats_before_release,
            persist_completed,
            queued_completed,
        ) = client_runtime.block_on(async {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let persist_client =
                LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let queued_client =
                LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let stats_client =
                LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();

            let owner = 601;
            persist_client
                .connect_fabric(Context::current(), lifecycle_endpoint(owner))
                .await
                .unwrap();
            queued_client
                .connect_fabric(Context::current(), lifecycle_endpoint(602))
                .await
                .unwrap();
            let range = LogicalRange::new(0, 4).unwrap();
            persist_client
                .lifecycle_ensure_file(Context::current(), 1, "/queued-behind-persist".to_owned())
                .await
                .unwrap()
                .unwrap();
            let operation_ids = persist_client
                .lifecycle_grant_operation_ids(Context::current(), 1)
                .await
                .unwrap()
                .unwrap();
            let generation = persist_client
                .lifecycle_range_generation(Context::current(), 1, range)
                .await
                .unwrap()
                .unwrap();
            let reserved = persist_client
                .lifecycle_reserve(
                    Context::current(),
                    LifecycleReserveRequest {
                        op_id: operation_ids.first,
                        owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                        failpoint: None,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            let lease = reserved.lease().unwrap();
            persist_client
                .lifecycle_prepare(Context::current(), lease, None)
                .await
                .unwrap()
                .unwrap();
            persist_client
                .lifecycle_store_blob(
                    Context::current(),
                    lease,
                    0,
                    Blob::new(b"gate".to_vec()),
                    None,
                )
                .await
                .unwrap()
                .unwrap();
            let (baseline_submitted, baseline_started) = probe.counts();
            assert_eq!(baseline_submitted, baseline_started);

            provider.arm();
            let persist = tokio::spawn(async move {
                persist_client
                    .lifecycle_persist(Context::current(), lease, None)
                    .await
            });
            let wait_provider = provider.clone();
            let provider_entered = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    wait_provider.wait_until_entered(Duration::from_secs(2))
                }),
            )
            .await
            .ok()
            .and_then(|result| result.ok())
            .unwrap_or(false);

            let queued = tokio::spawn(async move {
                queued_client
                    .lifecycle_file_info(Context::current(), 1)
                    .await
            });
            let queue_witness = matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    probe.wait_for_counts(baseline_submitted + 2, baseline_started + 1),
                )
                .await,
                Ok(true)
            );
            let queued_pending = !queued.is_finished();
            let stats_before_release = matches!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    stats_client.fabric_stats(Context::current()),
                )
                .await,
                Ok(Ok(_))
            );

            provider.release();
            let persist_completed = matches!(
                tokio::time::timeout(Duration::from_secs(5), persist).await,
                Ok(Ok(Ok(Ok(_))))
            );
            let queued_completed = matches!(
                tokio::time::timeout(Duration::from_secs(5), queued).await,
                Ok(Ok(Ok(Ok(_))))
            );
            drop(stats_client);
            (
                provider_entered,
                queue_witness,
                queued_pending,
                stats_before_release,
                persist_completed,
                queued_completed,
            )
        });
        drop(client_runtime);
        server_thread.join().unwrap();
        drop(provider);
        std::fs::remove_dir_all(path).unwrap();

        assert!(
            provider_entered,
            "payload persistence never reached the gate"
        );
        assert!(
            queue_witness,
            "the second lifecycle request was not proven queued behind persistence"
        );
        assert!(
            queued_pending,
            "the second lifecycle request completed while persistence was blocked"
        );
        assert!(
            stats_before_release,
            "queued lifecycle work starved an independent tarpc response"
        );
        assert!(
            persist_completed,
            "persistence did not complete after gate release"
        );
        assert!(
            queued_completed,
            "the queued lifecycle request did not complete after gate release"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn blocked_persist_queues_posix_rename_without_starving_rpc() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("queued-rename.pool");
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_max_extents = 4;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, 4096)
                .unwrap()
                .required_bytes as u64;

        let provider = BlockingPayloadPersistProvider::default();
        let server = LegofsServer::new_with_range_persist_provider_for_test(
            &config,
            Arc::new(provider.clone()),
        );
        let observer = server.clone();
        let probe = server.data.storage_executor.as_ref().unwrap().probe.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let mut connections = Vec::new();
                for _ in 0..3 {
                    let (stream, _) = listener.accept().await.unwrap();
                    connections.push(tokio::spawn(serve_test_connection(
                        stream,
                        server.for_connection(),
                    )));
                }
                for connection in connections {
                    connection.await.unwrap();
                }
            });
        });

        let client_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (
            file_id,
            provider_entered,
            queue_witness,
            rename_pending,
            stats_before_release,
            source_before_release,
            destination_before_release,
            persist_completed,
            rename_completed,
            source_after_release,
            destination_after_release,
        ) = client_runtime.block_on(async {
            let persist_client = connect_test_rpc(address).await;
            let rename_client = connect_test_rpc(address).await;
            let observer_client = connect_test_rpc(address).await;
            let owner = 701;
            persist_client
                .connect_fabric(Context::current(), lifecycle_endpoint(owner))
                .await
                .unwrap();
            rename_client
                .create_metadata(
                    Context::current(),
                    Cred::root(),
                    "/queue-src".to_owned(),
                    Metadata::new_file(0o644, 0, 0, 0),
                )
                .await
                .unwrap()
                .unwrap();
            let file_id = rename_client
                .read_metadata(Context::current(), "/queue-src".to_owned())
                .await
                .unwrap()
                .unwrap()
                .ino;
            let lease = prepare_test_candidate(
                &persist_client,
                owner,
                1001,
                "/persist-blocker",
                Some(b"gate"),
            )
            .await;
            let (baseline_submitted, baseline_started) = probe.counts();
            assert_eq!(baseline_submitted, baseline_started);

            provider.arm();
            let persist = tokio::spawn(async move {
                persist_client
                    .lifecycle_persist(Context::current(), lease, None)
                    .await
            });
            let wait_provider = provider.clone();
            let provider_entered = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    wait_provider.wait_until_entered(Duration::from_secs(2))
                }),
            )
            .await
            .ok()
            .and_then(|result| result.ok())
            .unwrap_or(false);

            let rename = tokio::spawn(async move {
                rename_client
                    .rename(
                        Context::current(),
                        Cred::root(),
                        "/queue-src".to_owned(),
                        "/queue-dst".to_owned(),
                        0,
                    )
                    .await
            });
            let queue_witness = matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    probe.wait_for_counts(baseline_submitted + 2, baseline_started + 1),
                )
                .await,
                Ok(true)
            );
            let rename_pending = !rename.is_finished();
            let source_before_release = observer_client
                .read_metadata(Context::current(), "/queue-src".to_owned())
                .await
                .unwrap();
            let destination_before_release = observer_client
                .read_metadata(Context::current(), "/queue-dst".to_owned())
                .await
                .unwrap();
            let stats_before_release = matches!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    observer_client.fabric_stats(Context::current()),
                )
                .await,
                Ok(Ok(_))
            );

            provider.release();
            let persist_completed = matches!(
                tokio::time::timeout(Duration::from_secs(5), persist).await,
                Ok(Ok(Ok(Ok(_))))
            );
            let rename_completed = matches!(
                tokio::time::timeout(Duration::from_secs(5), rename).await,
                Ok(Ok(Ok(Ok(()))))
            );
            let source_after_release = observer_client
                .read_metadata(Context::current(), "/queue-src".to_owned())
                .await
                .unwrap();
            let destination_after_release = observer_client
                .read_metadata(Context::current(), "/queue-dst".to_owned())
                .await
                .unwrap();
            drop(observer_client);
            (
                file_id,
                provider_entered,
                queue_witness,
                rename_pending,
                stats_before_release,
                source_before_release,
                destination_before_release,
                persist_completed,
                rename_completed,
                source_after_release,
                destination_after_release,
            )
        });
        drop(client_runtime);
        server_thread.join().unwrap();
        drop(provider);

        assert!(
            provider_entered,
            "payload persistence never reached the gate"
        );
        assert!(queue_witness, "POSIX rename was not proven queued");
        assert!(
            rename_pending,
            "POSIX rename ran before persistence completed"
        );
        assert!(stats_before_release, "queued POSIX work starved tarpc");
        assert_eq!(
            source_before_release.map(|metadata| metadata.ino),
            Some(file_id)
        );
        assert!(destination_before_release.is_none());
        assert!(
            persist_completed,
            "persistence did not finish after release"
        );
        assert!(rename_completed, "queued POSIX rename did not finish");
        assert!(source_after_release.is_none());
        assert_eq!(
            destination_after_release.map(|metadata| metadata.ino),
            Some(file_id)
        );
        let file = observer
            .data
            .lifecycle()
            .unwrap()
            .file_info(file_id)
            .unwrap();
        assert!(file.exists);
        assert_eq!(file.name, "/queue-dst");
        drop(observer);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn blocked_persist_queues_disconnect_cleanup_without_starving_rpc() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("queued-disconnect.pool");
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_max_extents = 4;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, 4096)
                .unwrap()
                .required_bytes as u64;

        let provider = BlockingPayloadPersistProvider::default();
        let server = LegofsServer::new_with_range_persist_provider_for_test(
            &config,
            Arc::new(provider.clone()),
        );
        let probe = server.data.storage_executor.as_ref().unwrap().probe.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server_thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let mut connections = Vec::new();
                for _ in 0..3 {
                    let (stream, _) = listener.accept().await.unwrap();
                    connections.push(tokio::spawn(serve_test_connection(
                        stream,
                        server.for_connection(),
                    )));
                }
                for connection in connections {
                    connection.await.unwrap();
                }
            });
        });

        let client_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (
            disconnected_lease,
            provider_entered,
            cleanup_queue_witness,
            stats_before_release,
            status_queue_witness,
            status_pending,
            persist_completed,
            disconnected_status,
        ) = client_runtime.block_on(async {
            let persist_client = connect_test_rpc(address).await;
            let disconnected_client = connect_test_rpc(address).await;
            let observer_client = connect_test_rpc(address).await;
            let persist_owner = 801;
            let disconnected_owner = 802;
            persist_client
                .connect_fabric(Context::current(), lifecycle_endpoint(persist_owner))
                .await
                .unwrap();
            disconnected_client
                .connect_fabric(Context::current(), lifecycle_endpoint(disconnected_owner))
                .await
                .unwrap();
            let persist_lease = prepare_test_candidate(
                &persist_client,
                persist_owner,
                2001,
                "/disconnect-blocker",
                Some(b"gate"),
            )
            .await;
            let disconnected_lease = prepare_test_candidate(
                &disconnected_client,
                disconnected_owner,
                2002,
                "/disconnect-candidate",
                None,
            )
            .await;
            let initial = disconnected_client
                .lifecycle_status(Context::current(), disconnected_lease.op_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(initial.status, LifecycleOperationStatus::Pending);
            let (baseline_submitted, baseline_started) = probe.counts();
            assert_eq!(baseline_submitted, baseline_started);

            provider.arm();
            let persist = tokio::spawn(async move {
                persist_client
                    .lifecycle_persist(Context::current(), persist_lease, None)
                    .await
            });
            let wait_provider = provider.clone();
            let provider_entered = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    wait_provider.wait_until_entered(Duration::from_secs(2))
                }),
            )
            .await
            .ok()
            .and_then(|result| result.ok())
            .unwrap_or(false);

            drop(disconnected_client);
            let cleanup_queue_witness = matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    probe.wait_for_counts(baseline_submitted + 2, baseline_started + 1),
                )
                .await,
                Ok(true)
            );
            let stats_before_release = matches!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    observer_client.fabric_stats(Context::current()),
                )
                .await,
                Ok(Ok(_))
            );
            observer_client
                .connect_fabric(Context::current(), lifecycle_endpoint(disconnected_owner))
                .await
                .unwrap();
            let status = tokio::spawn(async move {
                observer_client
                    .lifecycle_status(Context::current(), disconnected_lease.op_id)
                    .await
            });
            let status_queue_witness = matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    probe.wait_for_counts(baseline_submitted + 3, baseline_started + 1),
                )
                .await,
                Ok(true)
            );
            let status_pending = !status.is_finished();

            provider.release();
            let persist_completed = matches!(
                tokio::time::timeout(Duration::from_secs(5), persist).await,
                Ok(Ok(Ok(Ok(_))))
            );
            let disconnected_status = tokio::time::timeout(Duration::from_secs(5), status)
                .await
                .ok()
                .and_then(|result| result.ok())
                .and_then(|result| result.ok())
                .and_then(|result| result.ok());
            (
                disconnected_lease,
                provider_entered,
                cleanup_queue_witness,
                stats_before_release,
                status_queue_witness,
                status_pending,
                persist_completed,
                disconnected_status,
            )
        });
        drop(client_runtime);
        server_thread.join().unwrap();
        drop(provider);
        std::fs::remove_dir_all(path).unwrap();

        assert!(
            provider_entered,
            "payload persistence never reached the gate"
        );
        assert!(
            cleanup_queue_witness,
            "disconnect cleanup was not proven queued behind persistence"
        );
        assert!(stats_before_release, "disconnect cleanup starved tarpc");
        assert!(
            status_queue_witness,
            "post-disconnect status was not queued behind cleanup"
        );
        assert!(status_pending, "status bypassed the queued owner cleanup");
        assert!(
            persist_completed,
            "persistence did not finish after release"
        );
        let status = disconnected_status.expect("post-cleanup status did not complete");
        assert_eq!(status.op_id, disconnected_lease.op_id);
        assert_eq!(status.extent_id, disconnected_lease.extent_id);
        assert_eq!(
            status.extent_generation,
            disconnected_lease.extent_generation
        );
        assert_eq!(status.status, LifecycleOperationStatus::Eio);
        assert_eq!(status.error, "owner_died");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn explicit_lifecycle_device_selects_aligned_backend_without_direct_capability() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("lifecycle-device.pool");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 4, alignment).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_pool_size = geometry.required_bytes as u64;
        config.lifecycle_max_extents = 4;
        config.cxl_map_alignment = alignment;

        let server = LegofsServer::new(&config);
        assert!(server.data.lifecycle_store.is_some());
        assert!(!server
            .data
            .fabric_offer
            .endpoint
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        let header = std::fs::read(&pool).unwrap();
        assert_eq!(
            u32::from_le_bytes(header[0..4].try_into().unwrap()),
            0xBADF_5C01
        );
        assert_eq!(u32::from_le_bytes(header[4..8].try_into().unwrap()), 3);
        drop(server);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn required_lifecycle_device_rejects_regular_file_before_serving() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("not-a-device.pool");
        std::fs::write(&pool, []).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_device_required = true;
        config.lifecycle_pool_size = 8 * 1024 * 1024;
        config.lifecycle_max_extents = 2;

        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| LegofsServer::new(&config)));
        assert!(result.is_err());
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn required_lifecycle_direct_read_rejects_regular_file_before_serving() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let pool = path.join("not-a-device.pool");
        std::fs::write(&pool, []).unwrap();
        let mut config = lifecycle_config(&path);
        config.lifecycle_device = Some(pool.display().to_string());
        config.lifecycle_direct_read = true;
        config.lifecycle_direct_read_required = true;
        config.lifecycle_pool_size = 8 * 1024 * 1024;
        config.lifecycle_max_extents = 2;

        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| LegofsServer::new(&config)));
        assert!(result.is_err());
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn persistent_cxl_g3_gate_is_inactive_unless_required() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_direct_config(&path);
        validate_persistent_cxl_g3_contract(&config).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn persistent_cxl_g3_requirement_rejects_missing_contract() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_direct_config(&path);
        config.persistent_cxl_g3_required = true;
        let error = validate_persistent_cxl_g3_contract(&config).unwrap_err();
        assert!(error.contains("LEGOFS_PERSISTENT_CXL_G3_CONTRACT"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn persistent_cxl_g3_requirement_rejects_file_backed_contract() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_direct_config(&path);
        let pool = PathBuf::from(config.lifecycle_device.clone().unwrap());
        std::fs::write(&pool, b"not-a-hardware-device").unwrap();
        let contract_path = path.join("forged-g3-contract.json");
        std::fs::write(
            &contract_path,
            serde_json::json!({
                "schema_version": 1,
                "claim_id": "LEGOFS-PERSISTENT-CXL-G3",
                "guarantee_domain": "G3",
                "device_path": pool.display().to_string(),
                "device_kind": "cxl-dax",
                "persistence_domain": "vendor-adr-domain",
                "flush_fence_path": "vendor-cache-flush-and-fabric-fence",
                "failure_procedure": "owner-approved power-failure test",
                "data_before_metadata_ordering": true,
                "owner_approved_failure_domain_test": true
            })
            .to_string(),
        )
        .unwrap();
        config.persistent_cxl_g3_required = true;
        config.persistent_cxl_g3_contract = Some(contract_path);
        let error = validate_persistent_cxl_g3_contract(&config).unwrap_err();
        assert!(error.contains("not a DAX/PMEM character or block device"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn persistent_cxl_g3_requirement_rejects_simulator_backend() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = persistent_config(&path);
        config.backend_kind = BackendKind::CxlPgas;
        config.cxl_device = Some(path.join("cxlmemsim-shm").display().to_string());
        config.persistent_cxl_g3_required = true;
        let error = validate_persistent_cxl_g3_contract(&config).unwrap_err();
        assert!(error.contains("cxl-pgas"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_rpc_requires_owner_capability_region_and_generation() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_direct_config(&path);
        let pool = PathBuf::from(config.lifecycle_device.clone().unwrap());
        let server = LegofsServer::new(&config);
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let session = client
            .connect_fabric(Context::current(), lifecycle_direct_endpoint(77, region))
            .await
            .unwrap();
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_BLOB));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY));
        assert_eq!(session.selected_region, Some(region));
        assert!(session.trusted_local_path.is_none());

        let range = LogicalRange::new(0, 4).unwrap();
        client
            .lifecycle_ensure_file(Context::current(), 1, "/direct-rpc".to_owned())
            .await
            .unwrap()
            .unwrap();
        let reserved = client
            .lifecycle_reserve(
                Context::current(),
                LifecycleReserveRequest {
                    op_id: 201,
                    owner: 77,
                    file_id: 1,
                    range,
                    precondition: legofs_common::lifecycle::LifecycleWritePrecondition::LayoutEpoch(
                        observer.data.lifecycle().unwrap().layout_epoch(),
                    ),
                    failpoint: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        let lease = reserved.lease().unwrap();
        client
            .lifecycle_prepare(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();

        let mut forged = lease;
        forged.extent_generation = forged.extent_generation.saturating_add(1);
        assert!(matches!(
            client
                .lifecycle_direct_grant(Context::current(), forged)
                .await
                .unwrap(),
            Err(Error::Invalid)
        ));
        let mut forged_owner = lease;
        forged_owner.owner = forged_owner.owner.saturating_add(1);
        assert!(matches!(
            client
                .lifecycle_direct_grant(Context::current(), forged_owner)
                .await
                .unwrap(),
            Err(Error::Invalid)
        ));
        let grant = client
            .lifecycle_direct_grant(Context::current(), lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(grant.region_id, region);
        assert_eq!(grant.lease, lease);
        assert_eq!(grant.data_length, 4);
        assert!(grant.mapping_length >= 4);
        assert!(grant.mapping_offset + grant.mapping_length <= session.region_size);

        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping.write(grant.mapping_offset, b"rpc!").unwrap();
        let full = mapping.read(grant.mapping_offset, 4).unwrap();
        let checksum = fabric_checksum(&full);
        drop(mapping);
        let sealed = client
            .lifecycle_store_direct(Context::current(), lease, 0, 4, checksum, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sealed.checksum, checksum);
        client
            .lifecycle_persist(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        client
            .lifecycle_commit(Context::current(), lease, checksum, None)
            .await
            .unwrap()
            .unwrap();

        // Treat the successful commit response as lost: disconnect, reconnect
        // with the same owner/region capability, query the stable result, and
        // finish publication without allocating a second candidate.
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let recovery_server = observer.clone();
        let recovery_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, recovery_server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let recovered_session = client
            .connect_fabric(Context::current(), lifecycle_direct_endpoint(77, region))
            .await
            .unwrap();
        assert!(recovered_session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        let status = client
            .lifecycle_status(Context::current(), 201)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.extent_generation, lease.extent_generation);
        assert_eq!(status.status, LifecycleOperationStatus::Pending);
        client
            .lifecycle_publish(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            client
                .lifecycle_read(Context::current(), 1, range)
                .await
                .unwrap()
                .unwrap()
                .data,
            b"rpc!"
        );
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), recovery_task)
            .await
            .unwrap()
            .unwrap();

        // A region mismatch negotiates Blob fallback only; the direct RPC is
        // therefore unavailable even if the owner value is otherwise valid.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mismatch_server = observer.clone();
        let mismatch_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, mismatch_server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let mismatch = client
            .connect_fabric(
                Context::current(),
                lifecycle_direct_endpoint(77, FabricRegionId::from_u128(0xbeef)),
            )
            .await
            .unwrap();
        assert!(!mismatch
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        assert!(matches!(
            client
                .lifecycle_direct_grant(Context::current(), lease)
                .await
                .unwrap(),
            Err(Error::Invalid)
        ));
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), mismatch_task)
            .await
            .unwrap()
            .unwrap();
        drop(observer);
        let _ = std::fs::remove_dir_all(path);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_read_rpc_preserves_generation_and_counts_only_completed_release() {
        use legofs_common::lifecycle::{LifecycleReadLeaseStatus, LifecycleWritePrecondition};

        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_direct_config(&path);
        let pool = PathBuf::from(config.lifecycle_device.clone().unwrap());
        let server = LegofsServer::new(&config);
        let observer = server.clone();
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        let store = observer.data.lifecycle().unwrap();
        store.ensure_file(1, "/direct-read-rpc").unwrap();
        let first = store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: 301,
                    owner: 11,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
                    failpoint: None,
                },
                b"old!",
            )
            .unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let session = client
            .connect_fabric(Context::current(), lifecycle_direct_endpoint(77, region))
            .await
            .unwrap();
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ));

        let old = client
            .lifecycle_acquire_read(Context::current(), 1, range)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.lease.owner, 77);
        assert_eq!(old.lease.extent_id, first.extent_id);
        let validation = client
            .lifecycle_validate_read(Context::current(), old.lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(validation.status, LifecycleReadLeaseStatus::Active);
        let mapping = FabricRegionMapping::open(
            &pool,
            old.mapping_offset,
            old.mapping_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        assert_eq!(mapping.read(old.mapping_offset, 4).unwrap(), b"old!");
        assert!(mapping.write(old.mapping_offset, b"bad!").is_err());

        let second = store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: 302,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
                    failpoint: None,
                },
                b"new!",
            )
            .unwrap();
        assert_ne!(second.extent_id, first.extent_id);
        assert_eq!(
            client
                .lifecycle_validate_read(Context::current(), old.lease)
                .await
                .unwrap()
                .unwrap()
                .status,
            LifecycleReadLeaseStatus::Retired
        );
        assert_eq!(mapping.read(old.mapping_offset, 4).unwrap(), b"old!");
        mapping.unmap().unwrap();

        let released = client
            .lifecycle_release_read(Context::current(), old.lease, true)
            .await
            .unwrap()
            .unwrap();
        assert!(released.first_release);
        assert!(released.completed);
        assert!(
            !client
                .lifecycle_release_read(Context::current(), old.lease, true)
                .await
                .unwrap()
                .unwrap()
                .first_release
        );

        let current = client
            .lifecycle_acquire_read(Context::current(), 1, range)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.lease.extent_id, second.extent_id);
        client
            .lifecycle_release_read(Context::current(), current.lease, false)
            .await
            .unwrap()
            .unwrap();

        let mut forged = current.lease;
        forged.owner = 78;
        assert!(matches!(
            client
                .lifecycle_validate_read(Context::current(), forged)
                .await
                .unwrap(),
            Err(Error::NotSupported)
        ));
        let stats = observer.data.fabric_stats();
        assert_eq!(stats.trusted_direct_read_ops, 1);
        assert_eq!(stats.trusted_direct_read_bytes, 4);
        assert_eq!(stats.blob_read_ops, 0);

        let audit = store.audit().unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.reusable_extents, 1);
        assert_eq!(audit.direct_mapped_extents, 1);

        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        drop(observer);
        let _ = std::fs::remove_dir_all(path);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn clean_read_close_batch_is_bounded_idempotent_and_releases_every_pin() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_direct_config(&path);
        config.lifecycle_coherent_read_cache = true;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size = CxlPoolGeometry::new_coherent_publication_aligned(
            1,
            config.lifecycle_max_extents,
            4096,
        )
        .unwrap()
        .required_bytes as u64;
        let root_server = LegofsServer::new(&config);
        let server = root_server.for_connection_for_test();
        let pool = PathBuf::from(config.lifecycle_device.clone().unwrap());
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let owner = 77;
        let session =
            server.connect_fabric_for_connection(lifecycle_direct_endpoint(owner, region));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ));

        let metadata = LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            "/batch-close".to_owned(),
            Metadata::new_file(0o644, 0, 0, 1),
        )
        .await
        .unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        let store = server.data.lifecycle().unwrap();
        store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: 901,
                    owner,
                    file_id: metadata.ino,
                    range,
                    precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
                    failpoint: None,
                },
                b"read",
            )
            .unwrap();
        server
            .open_path_identity(
                Cred::root(),
                owner,
                41,
                "/batch-close".to_owned(),
                Some(metadata.ino),
            )
            .await
            .unwrap();
        let snapshot = store
            .acquire_read_snapshot(owner, metadata.ino, region)
            .unwrap();
        let item = LifecycleCloseBatchItem {
            ofd_id: 41,
            file_id: metadata.ino,
            read_snapshot: LifecycleReadSnapshotClose {
                lease: snapshot.lease,
                mapped_ranges: Vec::new(),
                completed: true,
            },
        };
        let first = server
            .close_lifecycle_paths(Cred::root(), owner, vec![item.clone()])
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert!(
            first[0]
                .read_snapshot_release
                .as_ref()
                .unwrap()
                .first_release
        );
        assert!(!server.data.opens.has_holder(metadata.ino, owner, 41));
        assert_eq!(store.audit().unwrap().active_read_leases, 0);

        let replay = server
            .close_lifecycle_paths(Cred::root(), owner, vec![item])
            .await
            .unwrap();
        assert!(
            !replay[0]
                .read_snapshot_release
                .as_ref()
                .unwrap()
                .first_release
        );
        assert!(matches!(
            server
                .close_lifecycle_paths(Cred::root(), owner, Vec::new())
                .await,
            Err(Error::Invalid)
        ));

        server.finish_connection().await.unwrap();
        drop(server);
        drop(root_server);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn lifecycle_blob_rpc_exposes_durable_operation_status_without_mmap() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let server = LegofsServer::new(&lifecycle_config(&path));
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let session = client
            .connect_fabric(Context::current(), lifecycle_endpoint(77))
            .await
            .unwrap();
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_BLOB));
        let range = LogicalRange::new(0, 4).unwrap();
        client
            .lifecycle_ensure_file(Context::current(), 1, "/rpc-file".to_owned())
            .await
            .unwrap()
            .unwrap();
        let grant = client
            .lifecycle_grant_operation_ids(Context::current(), 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(grant.owner, session.client_owner);
        assert_eq!(grant.first, 1);
        assert_eq!(grant.count, 2);
        assert_eq!(
            client
                .lifecycle_range_generation(Context::current(), 1, range)
                .await
                .unwrap()
                .unwrap(),
            0
        );
        let request = LifecycleReserveRequest {
            op_id: 101,
            owner: session.client_owner,
            file_id: 1,
            range,
            precondition: legofs_common::lifecycle::LifecycleWritePrecondition::LayoutEpoch(1),
            failpoint: None,
        };
        let mut forged = request.clone();
        forged.op_id = 100;
        forged.owner = session.client_owner.saturating_add(1);
        assert!(matches!(
            client
                .lifecycle_reserve(Context::current(), forged)
                .await
                .unwrap(),
            Err(Error::Invalid)
        ));
        let reserved = client
            .lifecycle_reserve(Context::current(), request)
            .await
            .unwrap()
            .unwrap();
        let lease = reserved.lease().unwrap();
        client
            .lifecycle_prepare(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        let stored = client
            .lifecycle_store_blob(
                Context::current(),
                lease,
                0,
                Blob::new(b"rpc!".to_vec()),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        client
            .lifecycle_persist(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        client
            .lifecycle_commit(Context::current(), lease, stored.checksum, None)
            .await
            .unwrap()
            .unwrap();

        // Drop the transport after commit, as if the commit response were
        // lost. Connection cleanup must release the writable lease without
        // destroying the durable operation result.
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            observer
                .data
                .lifecycle()
                .unwrap()
                .status(101)
                .unwrap()
                .status,
            LifecycleOperationStatus::Pending
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let recovery_server = observer.clone();
        let recovery_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, recovery_server.for_connection()).await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let recovery_session = client
            .connect_fabric(Context::current(), lifecycle_endpoint(77))
            .await
            .unwrap();
        assert_eq!(recovery_session.client_owner, session.client_owner);
        let replayed = client
            .lifecycle_status(Context::current(), 101)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replayed.status, LifecycleOperationStatus::Pending);
        assert_eq!(replayed.extent_generation, lease.extent_generation);
        let published = client
            .lifecycle_publish(Context::current(), lease, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published.status, LifecycleOperationStatus::Success);
        assert_eq!(
            client
                .lifecycle_range_generation(Context::current(), 1, range)
                .await
                .unwrap()
                .unwrap(),
            published.extent_generation
        );
        assert_eq!(
            client
                .lifecycle_read(Context::current(), 1, range)
                .await
                .unwrap()
                .unwrap()
                .data,
            b"rpc!"
        );
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), recovery_task)
            .await
            .unwrap()
            .unwrap();
        drop(observer);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn metadata_wal_coordinates_lifecycle_truncate_rename_unlink_and_restart() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_config(&path);
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(Context::current(), Cred::root(), "/file".to_owned(), {
                let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
                metadata.size = BLOCK_SIZE;
                metadata
            })
            .await
            .unwrap();
        let metadata = server.data.metadata_storage.read("/file").unwrap();
        let first_range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let second_range = LogicalRange::new(BLOCK_SIZE as u64, BLOCK_SIZE as u32).unwrap();
        let lifecycle = server.data.lifecycle().unwrap();
        lifecycle.ensure_file(metadata.ino, "/file").unwrap();
        for (operation_id, range, byte) in [(100, first_range, 0x5a), (101, second_range, 0xa5)] {
            let result = lifecycle
                .write_blob(
                    LifecycleReserveRequest {
                        op_id: operation_id,
                        owner: 77,
                        file_id: metadata.ino,
                        range,
                        precondition:
                            legofs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(0),
                        failpoint: None,
                    },
                    &vec![byte; BLOCK_SIZE],
                )
                .unwrap();
            assert_eq!(result.status, LifecycleOperationStatus::Success);
        }

        server
            .clone()
            .truncate(Context::current(), Cred::root(), "/file".to_owned(), 4)
            .await
            .unwrap();
        let truncated = lifecycle.read(metadata.ino, first_range).unwrap().data;
        assert_eq!(&truncated[..4], &[0x5a; 4]);
        assert!(truncated[4..].iter().all(|byte| *byte == 0));
        assert!(matches!(
            lifecycle.read(metadata.ino, second_range),
            Err(Error::NotFound)
        ));
        assert_eq!(
            lifecycle.metadata_lsn(),
            server.data.metadata_storage.last_applied_lsn()
        );

        server
            .clone()
            .rename(
                Context::current(),
                Cred::root(),
                "/file".to_owned(),
                "/moved".to_owned(),
                0,
            )
            .await
            .unwrap();
        assert_eq!(lifecycle.file_info(metadata.ino).unwrap().name, "/moved");
        server
            .clone()
            .remove_metadata(Context::current(), Cred::root(), "/moved".to_owned())
            .await
            .unwrap();
        assert!(!lifecycle.file_info(metadata.ino).unwrap().exists);
        assert_eq!(
            lifecycle.metadata_lsn(),
            server.data.metadata_storage.last_applied_lsn()
        );

        drop(server);
        let recovered = LegofsServer::new(&config);
        assert!(recovered.data.metadata_storage.read("/moved").is_none());
        let recovered_lifecycle = recovered.data.lifecycle().unwrap();
        assert!(!recovered_lifecycle.file_info(metadata.ino).unwrap().exists);
        assert_eq!(
            recovered_lifecycle.metadata_lsn(),
            recovered.data.metadata_storage.last_applied_lsn()
        );
        drop(recovered);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn hard_link_alias_keeps_lifecycle_data_until_final_unlink() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(Context::current(), Cred::root(), "/file".to_owned(), {
                let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
                metadata.size = 4;
                metadata
            })
            .await
            .unwrap();
        let file_id = server.data.metadata_storage.read("/file").unwrap().ino;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let lifecycle = server.data.lifecycle().unwrap();
        lifecycle.ensure_file(file_id, "/file").unwrap();
        let mut data = vec![0; BLOCK_SIZE];
        data[..4].copy_from_slice(b"data");
        assert_eq!(
            lifecycle
                .write_blob(
                    LifecycleReserveRequest {
                        op_id: 100,
                        owner: 77,
                        file_id,
                        range,
                        precondition:
                            legofs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(
                                0,
                            ),
                        failpoint: None,
                    },
                    &data,
                )
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );

        server
            .clone()
            .link(
                Context::current(),
                Cred::root(),
                "/file".to_owned(),
                "/alias".to_owned(),
            )
            .await
            .unwrap();
        assert_eq!(server.data.metadata_storage.read("/file").unwrap().nlink, 2);
        server
            .clone()
            .remove_metadata(Context::current(), Cred::root(), "/file".to_owned())
            .await
            .unwrap();
        let alias = server.data.metadata_storage.read("/alias").unwrap();
        assert_eq!(alias.ino, file_id);
        assert_eq!(alias.nlink, 1);
        assert!(lifecycle.file_info(file_id).unwrap().exists);
        assert_eq!(&lifecycle.read(file_id, range).unwrap().data[..4], b"data");
        drop(server);

        let recovered = LegofsServer::new(&config);
        let lifecycle = recovered.data.lifecycle().unwrap();
        assert_eq!(
            recovered.data.metadata_storage.read("/alias").unwrap().ino,
            file_id
        );
        assert!(lifecycle.file_info(file_id).unwrap().exists);
        assert_eq!(&lifecycle.read(file_id, range).unwrap().data[..4], b"data");
        recovered
            .clone()
            .remove_metadata(Context::current(), Cred::root(), "/alias".to_owned())
            .await
            .unwrap();
        assert!(!lifecycle.file_info(file_id).unwrap().exists);
        drop(recovered);

        let final_recovery = LegofsServer::new(&config);
        assert!(final_recovery
            .data
            .metadata_storage
            .read("/alias")
            .is_none());
        assert!(
            !final_recovery
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        drop(final_recovery);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn open_final_unlink_retains_zero_link_inode_until_close_or_recovery() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/open-unlink".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let file_id = server
            .data
            .metadata_storage
            .read("/open-unlink")
            .unwrap()
            .ino;
        server
            .data
            .lifecycle()
            .unwrap()
            .ensure_file(file_id, "/open-unlink")
            .unwrap();
        server
            .open_path_identity(
                Cred::root(),
                7,
                11,
                "/open-unlink".to_owned(),
                Some(file_id),
            )
            .await
            .unwrap();
        server
            .clone()
            .remove_metadata(Context::current(), Cred::root(), "/open-unlink".to_owned())
            .await
            .unwrap();
        assert!(server.data.metadata_storage.read("/open-unlink").is_none());
        assert_eq!(
            server
                .data
                .metadata_storage
                .read_by_inode(file_id)
                .unwrap()
                .1
                .nlink,
            0
        );
        assert!(
            server
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        drop(server);

        let recovered = LegofsServer::new(&config);
        assert!(recovered
            .data
            .metadata_storage
            .read_by_inode(file_id)
            .is_none());
        assert!(
            !recovered
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        assert_eq!(
            recovered.data.lifecycle().unwrap().metadata_lsn(),
            recovered.data.metadata_storage.last_applied_lsn()
        );
        drop(recovered);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn cxl_ofd_pin_retains_final_unlink_until_release_progress() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::PlacementRouted;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/direct-open-unlink".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let file_id = server
            .data
            .metadata_storage
            .read("/direct-open-unlink")
            .unwrap()
            .ino;
        server
            .data
            .lifecycle()
            .unwrap()
            .ensure_file(file_id, "/direct-open-unlink")
            .unwrap();
        let pins = Arc::new(TestDirectOfdPinInspector::new(file_id, true));
        server
            .install_direct_ofd_pin_inspector(pins.clone())
            .unwrap();
        assert!(!server.has_pending_direct_ofd_reclaims());

        server
            .clone()
            .remove_metadata(
                Context::current(),
                Cred::root(),
                "/direct-open-unlink".to_owned(),
            )
            .await
            .unwrap();
        assert!(server
            .data
            .metadata_storage
            .read("/direct-open-unlink")
            .is_none());
        assert_eq!(
            server
                .data
                .metadata_storage
                .read_by_inode(file_id)
                .unwrap()
                .1
                .nlink,
            0
        );
        assert!(
            server
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        assert!(server.has_pending_direct_ofd_reclaims());
        assert_eq!(server.reap_released_direct_ofd_pins().unwrap(), 0);
        assert!(server.has_pending_direct_ofd_reclaims());

        pins.active.store(false, Ordering::Release);
        server.schedule_released_direct_ofd_pin_reap().unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while server.has_pending_direct_ofd_reclaims() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scheduled direct-OFD reaper blocked the async progress executor");
        assert!(!server.has_pending_direct_ofd_reclaims());
        assert!(server
            .data
            .metadata_storage
            .read_by_inode(file_id)
            .is_none());
        assert!(
            !server
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        assert_eq!(server.reap_released_direct_ofd_pins().unwrap(), 0);

        drop(server);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn grouped_final_unlinks_snapshot_direct_ofd_pins_once() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::PlacementRouted;
        let server = LegofsServer::new(&config);
        let mut requests = Vec::new();
        let mut file_ids = Vec::new();
        for index in 0..3 {
            let file_path = format!("/batched-direct-ofd-{index}");
            server
                .clone()
                .create_metadata(
                    Context::current(),
                    Cred::root(),
                    file_path.clone(),
                    Metadata::new_file(0o644, 0, 0, 1),
                )
                .await
                .unwrap();
            let file_id = server.data.metadata_storage.read(&file_path).unwrap().ino;
            server
                .data
                .lifecycle()
                .unwrap()
                .ensure_file(file_id, &file_path)
                .unwrap();
            file_ids.push(file_id);
            requests.push(LifecycleRemoveGroupRequest {
                cred: Cred::root(),
                path: file_path,
            });
        }
        let pins = Arc::new(TestDirectOfdPinInspector::new(0, false));
        server
            .install_direct_ofd_pin_inspector(pins.clone())
            .unwrap();

        let outcomes = server.data.commit_lifecycle_remove_group(&requests);

        assert!(outcomes.iter().all(Result::is_ok));
        assert_eq!(pins.scans.load(Ordering::Acquire), 1);
        for (request, file_id) in requests.iter().zip(file_ids) {
            assert!(server.data.metadata_storage.read(&request.path).is_none());
            assert!(server
                .data
                .metadata_storage
                .read_by_inode(file_id)
                .is_none());
            assert!(
                !server
                    .data
                    .lifecycle()
                    .unwrap()
                    .file_info(file_id)
                    .unwrap()
                    .exists
            );
        }

        drop(server);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn direct_ofd_snapshot_error_keeps_entire_unlink_batch_pending() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner = PayloadPersistenceOwner::PlacementRouted;
        let server = LegofsServer::new(&config);
        let mut requests = Vec::new();
        let mut file_ids = Vec::new();
        for index in 0..3 {
            let file_path = format!("/direct-ofd-snapshot-error-{index}");
            server
                .clone()
                .create_metadata(
                    Context::current(),
                    Cred::root(),
                    file_path.clone(),
                    Metadata::new_file(0o644, 0, 0, 1),
                )
                .await
                .unwrap();
            let file_id = server.data.metadata_storage.read(&file_path).unwrap().ino;
            server
                .data
                .lifecycle()
                .unwrap()
                .ensure_file(file_id, &file_path)
                .unwrap();
            file_ids.push(file_id);
            requests.push(LifecycleRemoveGroupRequest {
                cred: Cred::root(),
                path: file_path,
            });
        }
        let pins = Arc::new(TestDirectOfdPinInspector::new(0, false));
        pins.fail.store(true, Ordering::Release);
        server
            .install_direct_ofd_pin_inspector(pins.clone())
            .unwrap();

        let outcomes = server.data.commit_lifecycle_remove_group(&requests);

        assert!(outcomes.iter().all(Result::is_ok));
        assert_eq!(pins.scans.load(Ordering::Acquire), 1);
        assert!(server.has_pending_direct_ofd_reclaims());
        for (request, file_id) in requests.iter().zip(&file_ids) {
            assert!(server.data.metadata_storage.read(&request.path).is_none());
            assert_eq!(
                server
                    .data
                    .metadata_storage
                    .read_by_inode(*file_id)
                    .unwrap()
                    .1
                    .nlink,
                0
            );
            assert!(
                server
                    .data
                    .lifecycle()
                    .unwrap()
                    .file_info(*file_id)
                    .unwrap()
                    .exists
            );
        }

        pins.fail.store(false, Ordering::Release);
        assert_eq!(server.reap_released_direct_ofd_pins().unwrap(), 3);
        assert_eq!(pins.scans.load(Ordering::Acquire), 2);
        assert!(!server.has_pending_direct_ofd_reclaims());
        for file_id in file_ids {
            assert!(server
                .data
                .metadata_storage
                .read_by_inode(file_id)
                .is_none());
            assert!(
                !server
                    .data
                    .lifecycle()
                    .unwrap()
                    .file_info(file_id)
                    .unwrap()
                    .exists
            );
        }

        drop(server);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn grouped_final_hard_links_retire_lifecycle_once() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/file".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let file_id = server.data.metadata_storage.read("/file").unwrap().ino;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let lifecycle = server.data.lifecycle().unwrap();
        let mut data = vec![0; BLOCK_SIZE];
        data[..4].copy_from_slice(b"data");
        assert_eq!(
            lifecycle
                .write_blob(
                    LifecycleReserveRequest {
                        op_id: 100,
                        owner: 77,
                        file_id,
                        range,
                        precondition:
                            legofs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(
                                0,
                            ),
                        failpoint: None,
                    },
                    &data,
                )
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        server
            .clone()
            .link(
                Context::current(),
                Cred::root(),
                "/file".to_owned(),
                "/alias".to_owned(),
            )
            .await
            .unwrap();

        let outcomes = server.data.commit_lifecycle_remove_group(&[
            LifecycleRemoveGroupRequest {
                cred: Cred::root(),
                path: "/file".to_owned(),
            },
            LifecycleRemoveGroupRequest {
                cred: Cred::root(),
                path: "/alias".to_owned(),
            },
        ]);
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(Result::is_ok));
        assert!(server.data.metadata_storage.read("/file").is_none());
        assert!(server.data.metadata_storage.read("/alias").is_none());
        assert!(!lifecycle.file_info(file_id).unwrap().exists);
        assert!(matches!(
            lifecycle.read(file_id, range),
            Err(Error::NotFound)
        ));

        drop(server);
        let recovered = LegofsServer::new(&config);
        assert!(recovered.data.metadata_storage.read("/file").is_none());
        assert!(recovered.data.metadata_storage.read("/alias").is_none());
        assert!(
            !recovered
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .exists
        );
        drop(recovered);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn restart_projects_lifecycle_committed_attributes_without_second_metadata_wal() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_config(&path);
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/file".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let file_id = server.data.metadata_storage.read("/file").unwrap().ino;
        let metadata_lsn = server.data.metadata_storage.last_applied_lsn();
        let wal_records = read_wal(path.join("metadata.wal")).unwrap().len();
        server
            .data
            .lifecycle()
            .unwrap()
            .update_file_attributes_at_metadata_lsn(
                file_id,
                LifecycleFileAttributes {
                    size: 3_901,
                    mtime: 11,
                    ctime: 12,
                },
                metadata_lsn,
            )
            .unwrap();
        assert_eq!(server.data.metadata_storage.read("/file").unwrap().size, 0);
        assert_eq!(
            read_wal(path.join("metadata.wal")).unwrap().len(),
            wal_records
        );
        drop(server);

        let recovered = LegofsServer::new(&config);
        let metadata = recovered.data.metadata_storage.read("/file").unwrap();
        assert_eq!(metadata.size, 3_901);
        assert_eq!(metadata.mtime, 11);
        assert_eq!(metadata.ctime, 12);

        recovered
            .clone()
            .utimens(Context::current(), Cred::root(), "/file".to_owned(), 21, 22)
            .await
            .unwrap();
        let expected = recovered.data.metadata_storage.read("/file").unwrap();
        assert_eq!(
            recovered
                .data
                .lifecycle()
                .unwrap()
                .file_info(file_id)
                .unwrap()
                .attributes
                .unwrap()
                .mtime,
            22
        );
        drop(recovered);

        let recovered = LegofsServer::new(&config);
        let metadata = recovered.data.metadata_storage.read("/file").unwrap();
        assert_eq!(metadata.size, 3_901);
        assert_eq!(metadata.atime, expected.atime);
        assert_eq!(metadata.mtime, expected.mtime);
        assert_eq!(metadata.ctime, expected.ctime);
        drop(recovered);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn online_lifecycle_tail_uses_runtime_deferred_wal_records() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let config = lifecycle_config(&path);
        let server = LegofsServer::new(&config);
        let lifecycle = server.data.lifecycle().unwrap();
        let durable_records_before = read_wal(path.join("metadata.wal")).unwrap().len();
        let created = server
            .data
            .metadata_storage
            .create_logged_batch_with_durability(
                &[(
                    "/runtime-tail".to_owned(),
                    Metadata::new_file(0o644, 0, 0, 1),
                )],
                false,
            )
            .unwrap();
        let file_id = created[0].0.ino;
        let lsn = created[0].1.as_ref().unwrap().lsn;
        assert!(lifecycle.metadata_lsn() < lsn);
        assert_eq!(
            read_wal(path.join("metadata.wal")).unwrap().len(),
            durable_records_before
        );

        server.data.repair_lifecycle_tail_locked().unwrap();

        assert_eq!(lifecycle.metadata_lsn(), lsn);
        assert!(lifecycle.file_info(file_id).unwrap().exists);
        drop(server);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn restart_reconciles_metadata_wal_ahead_of_lifecycle_layout() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);
        server
            .clone()
            .create_metadata(Context::current(), Cred::root(), "/file".to_owned(), {
                let mut metadata = Metadata::new_file(0o644, 0, 0, 1);
                metadata.size = BLOCK_SIZE;
                metadata
            })
            .await
            .unwrap();
        let file_id = server.data.metadata_storage.read("/file").unwrap().ino;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let lifecycle = server.data.lifecycle().unwrap();
        lifecycle.ensure_file(file_id, "/file").unwrap();
        assert_eq!(
            lifecycle
                .write_blob(
                    LifecycleReserveRequest {
                        op_id: 100,
                        owner: 77,
                        file_id,
                        range,
                        precondition:
                            legofs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(0),
                        failpoint: None,
                    },
                    &vec![0x5a; BLOCK_SIZE],
                )
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );

        let rename_record = server
            .data
            .metadata_storage
            .rename_logged("/file", "/moved", 0)
            .unwrap()
            .unwrap();
        server
            .data
            .data_storage
            .apply_wal_record(&rename_record)
            .unwrap();
        assert!(lifecycle.metadata_lsn() < rename_record.lsn);
        assert_eq!(lifecycle.file_info(file_id).unwrap().name, "/file");
        drop(server);

        let server = LegofsServer::new(&config);
        let lifecycle = server.data.lifecycle().unwrap();
        assert_eq!(lifecycle.file_info(file_id).unwrap().name, "/moved");
        assert_eq!(lifecycle.metadata_lsn(), rename_record.lsn);
        let truncate_record = server
            .data
            .metadata_storage
            .truncate_logged("/moved", 2)
            .unwrap()
            .unwrap();
        server
            .data
            .data_storage
            .apply_wal_record(&truncate_record)
            .unwrap();
        assert!(lifecycle.metadata_lsn() < truncate_record.lsn);
        drop(server);

        let server = LegofsServer::new(&config);
        let lifecycle = server.data.lifecycle().unwrap();
        let truncated = lifecycle.read(file_id, range).unwrap().data;
        assert_eq!(&truncated[..2], &[0x5a; 2]);
        assert!(truncated[2..].iter().all(|byte| *byte == 0));
        assert_eq!(lifecycle.metadata_lsn(), truncate_record.lsn);
        let remove_record = server
            .data
            .metadata_storage
            .remove_logged("/moved")
            .unwrap()
            .unwrap();
        server
            .data
            .data_storage
            .apply_wal_record(&remove_record)
            .unwrap();
        assert!(lifecycle.metadata_lsn() < remove_record.lsn);
        drop(server);

        let recovered = LegofsServer::new(&config);
        let lifecycle = recovered.data.lifecycle().unwrap();
        assert!(!lifecycle.file_info(file_id).unwrap().exists);
        assert!(matches!(
            lifecycle.read(file_id, range),
            Err(Error::NotFound)
        ));
        assert_eq!(lifecycle.metadata_lsn(), remove_record.lsn);
        drop(recovered);
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn wal_append_eio_is_returned_by_mutating_rpc() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let faults = Arc::new(PersistenceFaults::default());
        let server = LegofsServer::new_with_persistence_faults_for_test(
            &persistent_config(&path),
            faults.clone(),
        );
        faults.fail_next(legofs_common::persistence::PersistenceFaultPoint::WalAppend);

        let result = server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/rpc-must-not-exist".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await;
        assert!(matches!(result, Err(Error::Io)));
        assert!(server
            .data
            .metadata_storage
            .read("/rpc-must-not-exist")
            .is_none());
    }

    #[tokio::test]
    async fn snapshot_repairs_layout_tail_before_trimming_wal() {
        let data_dir = test_file();
        let moved_dir = data_dir.with_extension("moved");
        std::fs::create_dir_all(&data_dir).unwrap();
        let config = persistent_config(&data_dir);
        let server = LegofsServer::new(&config);

        // Keep the already-open WAL inode usable while making the configured
        // layout parent fail every new atomic replacement.
        std::fs::rename(&data_dir, &moved_dir).unwrap();
        std::fs::write(&data_dir, b"not a directory").unwrap();
        let result = server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/repair-me".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await;
        assert!(matches!(result, Err(Error::Io)));
        assert!(server.data.metadata_storage.read("/repair-me").is_some());
        assert!(
            server.data.data_storage.last_applied_lsn()
                < server.data.metadata_storage.last_applied_lsn()
        );

        std::fs::remove_file(&data_dir).unwrap();
        std::fs::rename(&moved_dir, &data_dir).unwrap();
        server.data.do_snapshot();
        assert_eq!(
            server.data.data_storage.last_applied_lsn(),
            server.data.metadata_storage.last_applied_lsn()
        );
        assert!(read_wal(data_dir.join("metadata.wal")).unwrap().is_empty());
        drop(server);

        let recovered = LegofsServer::new(&config);
        assert!(recovered.data.metadata_storage.read("/repair-me").is_some());
        assert_eq!(
            recovered.data.data_storage.last_applied_lsn(),
            recovered.data.metadata_storage.last_applied_lsn()
        );
        drop(recovered);
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[tokio::test]
    async fn snapshot_refuses_to_cover_a_layout_gap_missing_from_wal() {
        let data_dir = test_file();
        let moved_dir = data_dir.with_extension("moved");
        std::fs::create_dir_all(&data_dir).unwrap();
        let config = persistent_config(&data_dir);
        let server = LegofsServer::new(&config);

        std::fs::rename(&data_dir, &moved_dir).unwrap();
        std::fs::write(&data_dir, b"not a directory").unwrap();
        let result = server
            .clone()
            .create_metadata(
                Context::current(),
                Cred::root(),
                "/missing-tail".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await;
        assert!(matches!(result, Err(Error::Io)));

        std::fs::remove_file(&data_dir).unwrap();
        std::fs::rename(&moved_dir, &data_dir).unwrap();
        OpenOptions::new()
            .write(true)
            .open(data_dir.join("metadata.wal"))
            .unwrap()
            .set_len(0)
            .unwrap();
        {
            let _namespace_layout = server
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            assert!(matches!(
                server.data.repair_layout_tail_locked(),
                Err(Error::Io)
            ));
        }
        server.data.do_snapshot();
        assert!(!data_dir.join("metadata.snap").exists());

        drop(server);
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[tokio::test]
    async fn posix_namespace_and_layout_survive_server_restart() {
        let data_dir = test_file();
        std::fs::create_dir_all(&data_dir).unwrap();
        let mut config = persistent_config(&data_dir);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);
        let root = Cred::root();

        server
            .clone()
            .create_metadata(
                Context::current(),
                root.clone(),
                "/original".to_owned(),
                Metadata::new_file(0o644, 0, 0, 1),
            )
            .await
            .unwrap();
        let handles = server
            .clone()
            .write_file_block(
                Context::current(),
                root.clone(),
                "/original".to_owned(),
                0,
                7,
            )
            .await
            .unwrap();
        assert_eq!(
            server
                .clone()
                .write_fabric_block(
                    Context::current(),
                    handles[0],
                    0,
                    Blob::new(b"durable".to_vec()),
                )
                .await,
            7
        );
        server
            .clone()
            .fsync(Context::current(), root.clone(), "/original".to_owned())
            .await
            .unwrap();
        server
            .clone()
            .link(
                Context::current(),
                root.clone(),
                "/original".to_owned(),
                "/alias".to_owned(),
            )
            .await
            .unwrap();
        server
            .clone()
            .symlink(
                Context::current(),
                root.clone(),
                "../original".to_owned(),
                "/symbolic".to_owned(),
            )
            .await
            .unwrap();
        server
            .clone()
            .rename(
                Context::current(),
                root,
                "/original".to_owned(),
                "/moved".to_owned(),
                0,
            )
            .await
            .unwrap();
        server.data.do_snapshot();
        drop(server);

        let recovered = LegofsServer::new(&config);
        let moved = recovered.data.metadata_storage.read("/moved").unwrap();
        let alias = recovered.data.metadata_storage.read("/alias").unwrap();
        assert_eq!(moved.ino, alias.ino);
        assert_eq!(moved.nlink, 2);
        assert_eq!(alias.nlink, 2);
        assert_eq!(
            recovered
                .data
                .metadata_storage
                .readlink("/symbolic")
                .unwrap(),
            "../original"
        );
        let (readable, handles) = recovered
            .clone()
            .read_file_block(Context::current(), "/moved".to_owned(), 0, 7)
            .await
            .unwrap();
        assert_eq!(readable, 7);
        assert_eq!(
            recovered
                .clone()
                .read_fabric_block(Context::current(), handles[0], 0, 7)
                .await
                .data,
            b"durable"
        );
        drop(recovered);
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[tokio::test]
    async fn persistence_crash_child() {
        let data_dir = match legofs_common::env_compat::var_os("LEGOFS_PERSISTENCE_CRASH_CHILD_DIR") {
            Some(path) => PathBuf::from(path),
            None => return,
        };
        let mode = legofs_common::env_compat::var("LEGOFS_PERSISTENCE_CRASH_CHILD_MODE").unwrap();
        let mut config = persistent_config(&data_dir);
        config.backend_kind = BackendKind::Mmap;
        let server = LegofsServer::new(&config);

        match mode.as_str() {
            "wal-durable-before-apply" => {
                server
                    .data
                    .metadata_storage
                    .wal()
                    .unwrap()
                    .append(&legofs_common::persistence::MetaOp::Create {
                        path: "/after".to_owned(),
                        metadata: Metadata::new_file(0o644, 0, 0, 2),
                    })
                    .unwrap();
                assert!(server.data.metadata_storage.read("/after").is_none());
            }
            "snapshot-after-capture" => {
                let captured = server.data.metadata_storage.snapshot();
                server
                    .clone()
                    .create_metadata(
                        Context::current(),
                        Cred::root(),
                        "/after".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 2),
                    )
                    .await
                    .unwrap();
                legofs_common::persistence::write_snapshot(
                    data_dir.join("metadata.snap"),
                    &captured,
                )
                .unwrap();
            }
            "snapshot-before-temp-fsync" => {
                server
                    .clone()
                    .create_metadata(
                        Context::current(),
                        Cred::root(),
                        "/after".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 2),
                    )
                    .await
                    .unwrap();
                assert!(server
                    .data
                    .metadata_storage
                    .checkpoint_with_failpoint(
                        data_dir.join("metadata.snap"),
                        Some(legofs_common::backend::AtomicWriteFailPoint::BeforeTempFsync),
                    )
                    .is_err());
            }
            "snapshot-before-rename" => {
                server
                    .clone()
                    .create_metadata(
                        Context::current(),
                        Cred::root(),
                        "/after".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 2),
                    )
                    .await
                    .unwrap();
                assert!(server
                    .data
                    .metadata_storage
                    .checkpoint_with_failpoint(
                        data_dir.join("metadata.snap"),
                        Some(legofs_common::backend::AtomicWriteFailPoint::BeforeRename),
                    )
                    .is_err());
            }
            "snapshot-before-parent-fsync" => {
                server
                    .clone()
                    .create_metadata(
                        Context::current(),
                        Cred::root(),
                        "/after".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 2),
                    )
                    .await
                    .unwrap();
                assert!(server
                    .data
                    .metadata_storage
                    .checkpoint_with_failpoint(
                        data_dir.join("metadata.snap"),
                        Some(legofs_common::backend::AtomicWriteFailPoint::BeforeParentFsync),
                    )
                    .is_err());
            }
            "snapshot-before-trim" => {
                server
                    .clone()
                    .create_metadata(
                        Context::current(),
                        Cred::root(),
                        "/after".to_owned(),
                        Metadata::new_file(0o644, 0, 0, 2),
                    )
                    .await
                    .unwrap();
                let snapshot = server.data.metadata_storage.snapshot();
                legofs_common::persistence::write_snapshot(
                    data_dir.join("metadata.snap"),
                    &snapshot,
                )
                .unwrap();
            }
            "layout-after-alloc" => {
                server.data.backend.reserve_block(777, 0, 0, 4).unwrap();
                server.data.backend.flush(777);
                assert!(server.data.backend.live_window_ids().contains(&777));
            }
            other => panic!("unknown child crash mode {other}"),
        }

        // Deliberately bypass all destructors to model a process crash at the
        // named barrier. The parent restarts from exactly the same data dir.
        std::process::exit(73);
    }

    #[tokio::test]
    async fn subprocess_snapshot_and_layout_crash_points_recover() {
        use std::process::Command;

        let modes = [
            "wal-durable-before-apply",
            "snapshot-after-capture",
            "snapshot-before-temp-fsync",
            "snapshot-before-rename",
            "snapshot-before-parent-fsync",
            "snapshot-before-trim",
            "layout-after-alloc",
        ];
        for mode in modes {
            let data_dir = test_file();
            std::fs::create_dir_all(&data_dir).unwrap();
            let mut config = persistent_config(&data_dir);
            config.backend_kind = BackendKind::Mmap;
            let baseline = LegofsServer::new(&config);
            baseline
                .clone()
                .create_metadata(
                    Context::current(),
                    Cred::root(),
                    "/before".to_owned(),
                    Metadata::new_file(0o644, 0, 0, 1),
                )
                .await
                .unwrap();
            baseline.data.do_snapshot();
            drop(baseline);

            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("rpc::tests::persistence_crash_child")
                .arg("--nocapture")
                .env("LEGOFS_PERSISTENCE_CRASH_CHILD_DIR", &data_dir)
                .env("LEGOFS_PERSISTENCE_CRASH_CHILD_MODE", mode)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(73),
                "child mode {mode} did not reach its crash barrier:\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );

            let recovered = LegofsServer::new(&config);
            assert!(recovered.data.metadata_storage.read("/before").is_some());
            if mode.starts_with("snapshot-") || mode.starts_with("wal-") {
                assert!(
                    recovered.data.metadata_storage.read("/after").is_some(),
                    "acknowledged mutation was lost at {mode}"
                );
            } else {
                assert!(!recovered.data.backend.live_window_ids().contains(&777));
            }
            drop(recovered);
            std::fs::remove_dir_all(data_dir).unwrap();
        }
    }

    #[test]
    fn staged_rpc_copies_through_separate_partitions_and_limits_session_count() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let region_id = staged_region_id(&path);
        let server = LegofsServer::new(&staged_config(&path));

        let mut endpoint = staged_endpoint(101, region_id);
        endpoint.capabilities = endpoint.capabilities | FabricCapabilities::TRUSTED_DIRECT_FINAL;
        let session = server.data.connect_fabric(endpoint);
        assert!(!session
            .capabilities
            .contains(FabricCapabilities::TRUSTED_DIRECT_FINAL));
        assert!(session.trusted_local_path.is_none());
        assert!(session.capabilities.contains(FabricCapabilities::STAGED_IO));
        let evidence = fabric_session_evidence(&session);
        assert_eq!(evidence["schema_version"], "legofs.fabric-session.v1");
        assert_eq!(
            evidence["capabilities"]["retired_trusted_direct_final"],
            false
        );
        assert_eq!(evidence["trusted_local_path_present"], false);
        assert_eq!(evidence["capabilities"]["staged_io"], true);
        let client_partition = session.client_partition.unwrap();
        let server_partition = session.server_partition.unwrap();
        let client_write = FabricRegionMapping::open(
            &path,
            client_partition.offset,
            client_partition.length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        let client_read = FabricRegionMapping::open(
            &path,
            server_partition.offset,
            server_partition.length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();

        let payload = b"staged rpc payload";
        let mut reference: CxlBufferRef = server
            .data
            .reserve_staged_write(session.session_id, payload.len() as u32)
            .unwrap();
        client_write.write(reference.offset, payload).unwrap();
        reference.checksum = fabric_checksum(payload);
        assert_eq!(
            server
                .data
                .commit_staged_write(
                    session.session_id,
                    &Cred::from_current_process(),
                    "/file",
                    0,
                    &reference,
                )
                .unwrap(),
            payload.len()
        );

        let read_reference = server
            .data
            .read_to_staging(session.session_id, "/file", 0, payload.len() as u32)
            .unwrap()
            .unwrap();
        let private_copy = client_read
            .read(read_reference.offset, read_reference.length as usize)
            .unwrap();
        assert_eq!(private_copy, payload);
        assert_eq!(fabric_checksum(&private_copy), read_reference.checksum);
        server
            .data
            .release_staged_read(session.session_id, &read_reference)
            .unwrap();
        assert_eq!(
            server.data.staging_active_leases(session.session_id),
            Some(0)
        );

        let stats = server.data.fabric_stats();
        assert_eq!(
            (stats.staged_write_ops, stats.staged_write_bytes),
            (1, payload.len() as u64)
        );
        assert_eq!(
            (stats.staged_read_ops, stats.staged_read_bytes),
            (1, payload.len() as u64)
        );
        assert_eq!(stats.blob_write_ops, 0);
        assert_eq!(stats.blob_read_ops, 0);
        assert_eq!(stats.active_leases, 0);

        let fallback = server.data.connect_fabric(staged_endpoint(102, region_id));
        assert!(!fallback
            .capabilities
            .contains(FabricCapabilities::STAGED_IO));
        assert!(fallback.capabilities.contains(FabricCapabilities::RPC_BLOB));

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn dropping_a_connection_quarantines_and_does_not_reassign_its_partition() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let region_id = staged_region_id(&path);
        let server = LegofsServer::new(&staged_config(&path));
        let connection = server.for_connection();
        let session = connection.connect_fabric_for_connection(staged_endpoint(103, region_id));
        let _pending = connection
            .data
            .reserve_staged_write(session.session_id, 8)
            .unwrap();

        drop(connection);

        assert!(server.data.staging_session(session.session_id).is_err());
        let stats = server.data.fabric_stats();
        assert_eq!(stats.owner_teardowns, 1);
        assert_eq!(stats.quarantine_events, 1);
        assert_eq!(stats.active_leases, 1);
        assert_eq!(stats.quarantined_slots, 1);

        let fallback = server.data.connect_fabric(staged_endpoint(104, region_id));
        assert!(!fallback
            .capabilities
            .contains(FabricCapabilities::STAGED_IO));
        assert!(fallback.capabilities.contains(FabricCapabilities::RPC_BLOB));

        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn lifecycle_teardown_distinguishes_release_from_owner_death() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let server = LegofsServer::new(&lifecycle_config(&path));

        let graceful = server.for_connection();
        let graceful_session = graceful.connect_fabric_for_connection(lifecycle_endpoint(201));
        LegofsService::release_owner(
            graceful.clone(),
            Context::current(),
            graceful_session.client_owner,
            Vec::new(),
        )
        .await
        .unwrap();
        graceful.finish_connection().await.unwrap();
        drop(graceful);
        assert_eq!(server.data.fabric_stats().owner_teardowns, 0);

        let crashed = server.for_connection();
        crashed.connect_fabric_for_connection(lifecycle_endpoint(202));
        crashed.finish_connection().await.unwrap();
        drop(crashed);
        assert_eq!(server.data.fabric_stats().owner_teardowns, 1);

        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn fallback_rpc_counters_measure_payload_without_calling_it_control_data() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let server = LegofsServer::new(&staged_config(&path));
        let context = Context::current();
        let _session =
            LegofsService::connect_fabric(server.clone(), context, FabricEndpoint::cxl()).await;

        let payload = b"blob payload";
        let handles = LegofsService::write_file_block(
            server.clone(),
            Context::current(),
            Cred::from_current_process(),
            "/blob".to_owned(),
            0,
            payload.len(),
        )
        .await
        .unwrap();
        let handle = handles[0];
        assert_eq!(
            LegofsService::write_fabric_block(
                server.clone(),
                Context::current(),
                handle,
                0,
                Blob::new(payload.to_vec()),
            )
            .await,
            payload.len()
        );
        let (available, handles) = LegofsService::read_file_block(
            server.clone(),
            Context::current(),
            "/blob".to_owned(),
            0,
            payload.len(),
        )
        .await
        .unwrap();
        assert_eq!(available, payload.len());
        let blob = LegofsService::read_fabric_block(
            server.clone(),
            Context::current(),
            handles[0],
            0,
            payload.len(),
        )
        .await;
        assert_eq!(blob.data, payload);

        let stats = LegofsService::fabric_stats(server, Context::current()).await;
        assert_eq!(stats.control_ops, 5);
        assert!(stats.control_metadata_bytes > 0);
        assert_eq!(
            (stats.blob_write_ops, stats.blob_write_bytes),
            (1, payload.len() as u64)
        );
        assert_eq!(
            (stats.blob_read_ops, stats.blob_read_bytes),
            (1, payload.len() as u64)
        );
        assert_eq!(stats.staged_write_ops, 0);
        assert_eq!(stats.staged_read_ops, 0);
        assert_eq!(stats.trusted_direct_write_ops, 0);
        assert_eq!(stats.trusted_direct_write_bytes, 0);
        assert_eq!(stats.trusted_direct_read_ops, 0);
        assert_eq!(stats.trusted_direct_read_bytes, 0);

        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn tcp_disconnect_runs_the_connection_quarantine_guard() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let region_id = staged_region_id(&path);
        let server = LegofsServer::new(&staged_config(&path));
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_test_connection(stream, server.for_connection()).await;
        });

        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let session = client
            .connect_fabric(Context::current(), staged_endpoint(105, region_id))
            .await
            .unwrap();
        client
            .reserve_staged_write(Context::current(), session.session_id, 8)
            .await
            .unwrap()
            .unwrap();

        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();

        assert!(observer.data.staging_session(session.session_id).is_err());
        let stats = observer.data.fabric_stats();
        assert_eq!(stats.owner_teardowns, 1);
        assert_eq!(stats.quarantine_events, 1);
        assert_eq!(stats.active_leases, 1);
        assert_eq!(stats.quarantined_slots, 1);

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn abort_staged_session_quarantines_unknown_response_without_releasing_open_state() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let region_id = staged_region_id(&path);
        let server = LegofsServer::new(&staged_config(&path));
        let connection = server.for_connection();
        let session = connection.connect_fabric_for_connection(staged_endpoint(106, region_id));

        connection
            .data
            .opens
            .open("/still-open", session.client_owner, 17, None);
        let _lost_reserve_response = connection
            .data
            .reserve_staged_write(session.session_id, 8)
            .unwrap();

        connection
            .abort_staged_session_for_connection(session.session_id)
            .unwrap();
        connection
            .abort_staged_session_for_connection(session.session_id)
            .unwrap();

        assert!(connection.data.staging_session(session.session_id).is_err());
        assert_eq!(connection.data.opens.open_count("/still-open"), 1);
        let stats = connection.data.fabric_stats();
        assert_eq!(stats.owner_teardowns, 1);
        assert_eq!(stats.quarantine_events, 1);
        assert_eq!(stats.active_leases, 1);
        assert_eq!(stats.quarantined_slots, 1);

        let fallback = connection
            .data
            .connect_fabric(staged_endpoint(107, region_id));
        assert!(!fallback
            .capabilities
            .contains(FabricCapabilities::STAGED_IO));
        assert!(fallback.capabilities.contains(FabricCapabilities::RPC_BLOB));

        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn batched_staging_uses_one_control_rpc_per_descriptor_group() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let region_id = staged_region_id(&path);
        let server = LegofsServer::new(&staged_config(&path)).for_connection();
        let session = LegofsService::connect_fabric(
            server.clone(),
            Context::current(),
            staged_endpoint(108, region_id),
        )
        .await;
        assert!(session
            .capabilities
            .contains(FabricCapabilities::BATCHED_IO));

        let client_partition = session.client_partition.unwrap();
        let server_partition = session.server_partition.unwrap();
        let client_write = FabricRegionMapping::open(
            &path,
            client_partition.offset,
            client_partition.length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        let client_read = FabricRegionMapping::open(
            &path,
            server_partition.offset,
            server_partition.length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        let payloads: [&[u8]; 2] = [b"first", b"second"];

        let mut references = LegofsService::reserve_staged_write_batch(
            server.clone(),
            Context::current(),
            session.session_id,
            payloads
                .iter()
                .map(|payload| payload.len() as u32)
                .collect(),
        )
        .await
        .unwrap();
        for (reference, payload) in references.iter_mut().zip(payloads) {
            client_write.write(reference.offset, payload).unwrap();
            reference.checksum = fabric_checksum(payload);
        }
        let commits = references
            .iter()
            .copied()
            .enumerate()
            .map(|(index, reference)| StagedWriteRequest {
                path: "/batch".to_owned(),
                offset: index * 8,
                reference,
            })
            .collect();
        let committed = LegofsService::commit_staged_write_batch(
            server.clone(),
            Context::current(),
            session.session_id,
            Cred::from_current_process(),
            commits,
        )
        .await
        .unwrap();
        assert_eq!(
            committed
                .into_iter()
                .collect::<RPCResult<Vec<_>>>()
                .unwrap(),
            vec![5, 6]
        );

        let reads = vec![
            StagedReadRequest {
                path: "/batch".to_owned(),
                offset: 0,
                length: 5,
            },
            StagedReadRequest {
                path: "/batch".to_owned(),
                offset: 8,
                length: 6,
            },
        ];
        let read_references = LegofsService::read_to_staging_batch(
            server.clone(),
            Context::current(),
            session.session_id,
            reads,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|result| result.unwrap().unwrap())
        .collect::<Vec<_>>();
        for (reference, payload) in read_references.iter().zip(payloads) {
            let data = client_read
                .read(reference.offset, reference.length as usize)
                .unwrap();
            assert_eq!(data, payload);
            assert_eq!(fabric_checksum(&data), reference.checksum);
        }
        let released = LegofsService::release_staged_read_batch(
            server.clone(),
            Context::current(),
            session.session_id,
            read_references,
        )
        .await
        .unwrap();
        assert!(released.into_iter().all(|result| result.is_ok()));

        let stats = server.data.fabric_stats();
        assert_eq!(stats.control_ops, 5);
        assert_eq!((stats.staged_write_ops, stats.staged_write_bytes), (2, 11));
        assert_eq!((stats.staged_read_ops, stats.staged_read_bytes), (2, 11));
        assert_eq!(stats.active_leases, 0);
        assert_eq!(stats.quarantined_slots, 0);

        std::fs::remove_file(path).unwrap();
    }
}
