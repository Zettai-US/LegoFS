use badfs_common::backend::{
    BlockBackend, CxlDaxBackend, CxlPgasBackend, InMemoryBackend, MmapFileBackend,
};
use badfs_common::cred::Cred;
use badfs_common::error::Error;
use badfs_common::fabric::{
    fabric_batch_limit, negotiate_fabric, CxlBufferRef, FabricCapabilities, FabricDataPath,
    FabricEndpoint, FabricIoDirection, FabricKind, FabricLeaseError, FabricPartitionRange,
    FabricPathCounters, FabricPathStats, FabricRegionId, FabricServerOffer, FabricSession,
    FABRIC_PROTOCOL_VERSION, FABRIC_STAGING_ALIGNMENT,
};
use badfs_common::fabric_mapping::{FabricStagingServer, FabricTransferError};
use badfs_common::lifecycle::{
    LifecycleAudit, LifecycleDirectGrant, LifecycleFailpointSpec, LifecycleFileInfo,
    LifecycleLease, LifecycleNamespaceEntry, LifecycleOperationIdGrant, LifecycleOperationResult,
    LifecycleReadResult, LifecycleReserveRequest, LifecycleStore, LogicalRange,
};
use badfs_common::locks::{LockError, LockKind, LockManager, LockScope};
use badfs_common::metadata::metadata_storage::{DashMapMetadataStorage, MetadataStorage};
use badfs_common::metadata::metadata_wrapper::RWLockMetadataWrapper;
use badfs_common::openset::OpenSet;
use badfs_common::persistence::{
    read_snapshot, read_wal, MetaOp, PersistenceFaults, WalRecord, WalWriter,
};

use badfs_common::data::data::BLOCK_SIZE;
use badfs_common::data::data_storage::{DashMapDataStorage, DataStorage};
use badfs_common::metadata::metadata::Metadata;
use badfs_common::rpc::*;

use std::convert::TryFrom;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::SystemTime;
use tarpc::context::Context;

use log::{info, trace, warn};

static SESSION_ID: AtomicU64 = AtomicU64::new(1);
static SERVER_EPOCH_NONCE: AtomicU64 = AtomicU64::new(1);

/// Configuration sourced from environment variables at server start time.
pub struct ServerConfig {
    pub backend_kind: BackendKind,
    pub data_dir: Option<PathBuf>,
    pub cxl_device: Option<String>,
    pub cxl_pool_size: u64,
    pub cxl_window_size_blocks: usize,
    pub cxl_max_windows: usize,
    pub fabric_region_id: Option<FabricRegionId>,
    pub fabric_region_size: u64,
    pub fabric_device: Option<String>,
    pub fabric_slot_size: u64,
    pub staged_io: bool,
    pub batched_io: bool,
    pub trusted_direct_final: bool,
    pub lifecycle_blob: bool,
    pub lifecycle_direct_final: bool,
    pub lifecycle_device: Option<String>,
    pub lifecycle_pool_size: u64,
    pub lifecycle_max_extents: usize,
    pub lifecycle_failpoints: bool,
    pub lifecycle_trace_path: Option<PathBuf>,
    pub lifecycle_run_id: String,
    pub root_uid: u32,
    pub root_gid: u32,
    pub root_mode: u32,
    pub snapshot_after: usize,
    pub wal_enabled: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum BackendKind {
    Memory,
    Mmap,
    Cxl,
    CxlPgas,
}

impl ServerConfig {
    pub fn from_env() -> Self {
        let backend_kind = match std::env::var("BADFS_BACKEND")
            .unwrap_or_else(|_| "memory".into())
            .to_lowercase()
            .as_str()
        {
            "mmap" => BackendKind::Mmap,
            "cxl" => BackendKind::Cxl,
            "cxl-pgas" | "cxl_pgas" | "pgas" => BackendKind::CxlPgas,
            _ => BackendKind::Memory,
        };
        let data_dir = std::env::var("BADFS_DATA_DIR").ok().map(PathBuf::from);
        let cxl_device = std::env::var("BADFS_CXL_DEVICE").ok();
        let cxl_pool_size =
            parse_size(&std::env::var("BADFS_CXL_POOL_SIZE").unwrap_or_else(|_| "1G".into()));
        let cxl_window_size_blocks = std::env::var("BADFS_CXL_WINDOW_BLOCKS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(64);
        let cxl_max_windows = std::env::var("BADFS_CXL_MAX_WINDOWS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1024);
        let fabric_region_id = env_region_id("BADFS_FABRIC_REGION_ID");
        let fabric_region_size = std::env::var("BADFS_FABRIC_REGION_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(0);
        let fabric_device = std::env::var("BADFS_FABRIC_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let fabric_slot_size = std::env::var("BADFS_FABRIC_SLOT_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(BLOCK_SIZE as u64);
        let staged_io = env_bool("BADFS_FABRIC_STAGED_IO", false);
        let batched_io = staged_io && env_bool("BADFS_FABRIC_BATCHED_IO", false);
        let trusted_direct_final = env_bool("BADFS_TRUSTED_DIRECT_FINAL", false);
        let lifecycle_direct_final = env_bool("BADFS_LIFECYCLE_DIRECT_FINAL", false);
        let lifecycle_blob = env_bool("BADFS_LIFECYCLE_BLOB", false) || lifecycle_direct_final;
        let lifecycle_device = std::env::var("BADFS_LIFECYCLE_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let lifecycle_pool_size = std::env::var("BADFS_LIFECYCLE_POOL_SIZE")
            .ok()
            .map(|value| parse_size(&value))
            .unwrap_or(256 * 1024 * 1024);
        let lifecycle_max_extents = std::env::var("BADFS_LIFECYCLE_MAX_EXTENTS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(128);
        let lifecycle_failpoints = env_bool("BADFS_LIFECYCLE_FAILPOINTS", false);
        let lifecycle_trace_path = std::env::var("BADFS_LIFECYCLE_TRACE")
            .ok()
            .map(PathBuf::from);
        let lifecycle_run_id = std::env::var("BADFS_LIFECYCLE_RUN_ID")
            .unwrap_or_else(|_| "badfs-lifecycle".to_owned());
        let root_uid = env_u32("BADFS_ROOT_UID", 0);
        let root_gid = env_u32("BADFS_ROOT_GID", 0);
        let root_mode = env_mode("BADFS_ROOT_MODE", 0o755);
        let snapshot_after = std::env::var("BADFS_SNAPSHOT_EVERY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000);
        let wal_enabled = env_bool("BADFS_WAL", true) && !env_bool("BADFS_DISABLE_WAL", false);
        Self {
            backend_kind,
            data_dir,
            cxl_device,
            cxl_pool_size,
            cxl_window_size_blocks,
            cxl_max_windows,
            fabric_region_id,
            fabric_region_size,
            fabric_device,
            fabric_slot_size,
            staged_io,
            batched_io,
            trusted_direct_final,
            lifecycle_blob,
            lifecycle_direct_final,
            lifecycle_device,
            lifecycle_pool_size,
            lifecycle_max_extents,
            lifecycle_failpoints,
            lifecycle_trace_path,
            lifecycle_run_id,
            root_uid,
            root_gid,
            root_mode,
            snapshot_after,
            wal_enabled,
        }
    }
}

fn env_bool(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

fn env_u32(name: &str, default: u32) -> u32 {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned 32-bit integer")),
        Err(_) => default,
    }
}

fn env_mode(name: &str, default: u32) -> u32 {
    match std::env::var(name) {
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
    let value = std::env::var(name).ok()?;
    match value.parse() {
        Ok(region) => Some(region),
        Err(error) => {
            warn!("badfs: ignoring invalid {}: {}", name, error);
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
            | FabricCapabilities::TRUSTED_DIRECT_FINAL
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL);
    session.client_partition = None;
    session.server_partition = None;
    session.staging_slot_size = 0;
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

struct BadfsServerInner {
    metadata_storage: DashMapMetadataStorage<RWLockMetadataWrapper>,
    data_storage: DashMapDataStorage,
    lifecycle_store: Option<Arc<LifecycleStore>>,
    backend: Arc<dyn BlockBackend>,
    op_counter: AtomicUsize,
    snapshot_after: usize,
    data_dir: Option<PathBuf>,
    namespace_layout: Mutex<()>,
    fabric_offer: FabricServerOffer,
    fabric_staging_device: Option<PathBuf>,
    fabric_staging_session: Mutex<Option<Arc<ServerStagingSession>>>,
    fabric_counters: FabricPathCounters,
    locks: LockManager,
    opens: OpenSet,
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
    selected_region: Option<FabricRegionId>,
    region_size: u64,
}

#[derive(Debug)]
struct ServerConnectionState {
    server: Weak<BadfsServerInner>,
    registration: Mutex<Option<ConnectionRegistration>>,
}

impl ServerConnectionState {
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
}

impl Drop for ServerConnectionState {
    fn drop(&mut self) {
        let registration = *self
            .registration
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let (Some(server), Some(registration)) = (self.server.upgrade(), registration) {
            server.release_connection(registration);
        }
    }
}

impl BadfsServerInner {
    pub fn new(cfg: &ServerConfig) -> Self {
        Self::new_with_faults(cfg, None)
    }

    fn new_with_faults(
        cfg: &ServerConfig,
        persistence_faults: Option<Arc<PersistenceFaults>>,
    ) -> Self {
        let (backend, data_dir): (Arc<dyn BlockBackend>, Option<PathBuf>) = match cfg.backend_kind {
            BackendKind::Memory => (Arc::new(InMemoryBackend::new()), cfg.data_dir.clone()),
            BackendKind::Mmap => {
                let dir = cfg
                    .data_dir
                    .clone()
                    .unwrap_or_else(|| PathBuf::from("/tmp/badfs"));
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
                    .expect("BADFS_CXL_DEVICE must be set for cxl backend");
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
                    .expect("BADFS_CXL_DEVICE must be set for cxl-pgas backend");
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
        let lifecycle_store = if cfg.lifecycle_blob {
            data_dir.as_ref().map(|dir| {
                let lifecycle_backend: Arc<dyn BlockBackend> = if cfg.lifecycle_direct_final
                    && !cfg.staged_io
                    && cfg.fabric_region_id.is_some()
                    && cfg.lifecycle_pool_size > 0
                    && cfg.lifecycle_max_extents > 0
                {
                    let path = cfg
                        .lifecycle_device
                        .clone()
                        .unwrap_or_else(|| dir.join("lifecycle-v2.pool").display().to_string());
                    match CxlDaxBackend::open(
                        &path,
                        cfg.lifecycle_pool_size,
                        1,
                        cfg.lifecycle_max_extents,
                    ) {
                        Ok(backend) => {
                            lifecycle_direct_region_size = backend.device_size();
                            Arc::new(backend)
                        }
                        Err(error) => {
                            warn!(
                                "badfs: lifecycle direct-final disabled because its v2 pool could not be opened: {}",
                                error
                            );
                            Arc::new(
                                MmapFileBackend::new(dir.join("lifecycle-blocks"))
                                    .expect("lifecycle mmap backend init"),
                            )
                        }
                    }
                } else {
                    if cfg.lifecycle_direct_final {
                        warn!(
                            "badfs: lifecycle direct-final disabled; require a stable region ID, non-zero bounded pool geometry, and no simultaneous staging region"
                        );
                    }
                    Arc::new(
                        MmapFileBackend::new(dir.join("lifecycle-blocks"))
                            .expect("lifecycle mmap backend init"),
                    )
                };
                let trace_path = cfg
                    .lifecycle_trace_path
                    .clone()
                    .unwrap_or_else(|| dir.join("lifecycle-trace.jsonl"));
                let store = if lifecycle_direct_region_size > 0 {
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
                Arc::new(store.expect("recover lifecycle state"))
            })
        } else {
            None
        };
        if cfg.lifecycle_blob && lifecycle_store.is_none() {
            warn!("badfs: lifecycle Blob disabled because BADFS_DATA_DIR is unset");
        }

        // Recover persisted state. Root bootstrap applies only when neither
        // the snapshot nor WAL contains an existing namespace.
        let mut recovered_namespace = false;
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

        if let Some(lifecycle) = &lifecycle_store {
            let entries: Vec<LifecycleNamespaceEntry> = metadata_storage
                .snapshot()
                .entries
                .into_iter()
                .filter(|entry| !entry.metadata.is_dir() && !entry.metadata.is_symlink())
                .map(|entry| LifecycleNamespaceEntry {
                    file_id: entry.metadata.ino,
                    name: entry.path,
                    size: entry.metadata.size as u64,
                })
                .collect();
            lifecycle
                .reconcile_namespace(&entries, metadata_storage.last_applied_lsn())
                .expect("reconcile lifecycle namespace with recovered metadata");
        }

        let server_epoch = next_server_epoch();
        let mut region_size = cfg.fabric_region_size;
        let mut trusted_local_path = None;
        let backend_size = backend.device_size();
        let staging_device = if cfg.staged_io
            && cfg.fabric_region_id.is_some()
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
                    "badfs: staged fabric disabled; require a region ID, explicit size, separate local device, and valid slot geometry"
                );
            }
            None
        };
        let staging_ranges = staging_device
            .as_ref()
            .and_then(|_| staging_partition_ranges(region_size, cfg.fabric_slot_size));
        let staging_device = if staging_ranges.is_some() {
            staging_device
        } else {
            if cfg.staged_io && staging_device.is_some() {
                warn!("badfs: staged fabric disabled by invalid partition geometry");
            }
            None
        };

        if lifecycle_direct_region_size > 0
            && staging_device.is_none()
            && cfg.fabric_region_id.is_some()
        {
            if region_size == 0 || region_size == lifecycle_direct_region_size {
                region_size = lifecycle_direct_region_size;
            } else {
                warn!(
                    "badfs: lifecycle direct-final disabled because configured fabric size {} differs from lifecycle pool size {}",
                    region_size, lifecycle_direct_region_size
                );
                lifecycle_direct_region_size = 0;
            }
        }

        if cfg.trusted_direct_final
            && lifecycle_direct_region_size == 0
            && staging_device.is_none()
            && cfg.fabric_region_id.is_some()
            && backend_size > 0
        {
            if region_size == 0 || region_size == backend_size {
                region_size = backend_size;
                trusted_local_path = backend.device_path().map(str::to_owned);
            } else {
                warn!(
                    "badfs: trusted direct-final disabled because configured fabric size {} differs from backend size {}",
                    region_size, backend_size
                );
            }
        } else if cfg.trusted_direct_final && staging_device.is_some() {
            warn!(
                "badfs: trusted direct-final disabled because the selected region is used for staging"
            );
        } else if cfg.trusted_direct_final && lifecycle_direct_region_size > 0 {
            warn!(
                "badfs: legacy trusted direct-final disabled because the selected region belongs to the lifecycle v2 pool"
            );
        }
        let has_shared_region = cfg.fabric_region_id.is_some() && region_size > 0;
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
        if has_shared_region && trusted_local_path.is_some() {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::TRUSTED_DIRECT_FINAL;
        }
        if has_shared_region && lifecycle_direct_region_size > 0 {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
        }
        if staging_device.is_some() {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::STAGED_IO;
            if cfg.batched_io {
                fabric_capabilities = fabric_capabilities | FabricCapabilities::BATCHED_IO;
            }
        }
        let (server_partition, client_partition) = staging_ranges
            .map(|(server, client)| (Some(server), Some(client)))
            .unwrap_or((None, None));
        let fabric_offer = FabricServerOffer {
            endpoint: FabricEndpoint {
                protocol_version: FABRIC_PROTOCOL_VERSION,
                owner: server_epoch,
                kind: FabricKind::Cxl,
                supported_region_ids: if has_shared_region {
                    vec![cfg.fabric_region_id.unwrap()]
                } else {
                    Vec::new()
                },
                capabilities: fabric_capabilities,
            },
            server_epoch,
            region_size: if has_shared_region { region_size } else { 0 },
            trusted_local_path,
            client_partition,
            server_partition,
            staging_slot_size: if staging_device.is_some() {
                cfg.fabric_slot_size
            } else {
                0
            },
        };

        Self {
            metadata_storage,
            data_storage,
            lifecycle_store,
            backend,
            op_counter: AtomicUsize::new(0),
            snapshot_after: cfg.snapshot_after,
            data_dir,
            namespace_layout: Mutex::new(()),
            fabric_offer,
            fabric_staging_device: staging_device,
            fabric_staging_session: Mutex::new(None),
            fabric_counters: FabricPathCounters::default(),
            locks: LockManager::new(),
            opens: OpenSet::new(),
        }
    }

    pub fn connect_fabric(&self, endpoint: FabricEndpoint) -> FabricSession {
        let session_id = SESSION_ID.fetch_add(1, Ordering::Relaxed);
        let mut session = negotiate_fabric(&endpoint, &self.fabric_offer, session_id);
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
                        warn!("badfs: staged fabric mapping disabled: {}", error);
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
        }
        self.release_owner_resources(registration.owner);
    }

    fn release_owner_state(&self, owner: u64) {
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
        self.release_owner_resources(owner);
    }

    fn release_owner_resources(&self, owner: u64) {
        self.locks.release_owner(owner);
        if let Some(lifecycle) = &self.lifecycle_store {
            if let Err(error) = lifecycle.owner_died(owner) {
                log::error!("lifecycle owner cleanup failed for {}: {}", owner, error);
            }
        }
        for path in self.opens.release_owner(owner) {
            if let Err(error) = self.data_storage.remove(&path) {
                log::error!("deferred data removal failed for {}: {}", path, error);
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
                "badfs: failed to quarantine staged session {} for owner {}: {}",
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
        base.merged(staged)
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

    fn commit_staged_write(
        &self,
        session_id: u64,
        cred: &Cred,
        path: &str,
        offset: usize,
        reference: &CxlBufferRef,
    ) -> Result<usize, Error> {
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

    fn check(&self, path: &str, cred: &Cred, want: u32) -> Result<Metadata, Error> {
        let meta = self.metadata_storage.read(path).ok_or(Error::NotFound)?;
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
            let meta = self.metadata_storage.read(parent).ok_or(Error::NotFound)?;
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
                self.do_snapshot();
            }
        }
    }

    fn do_snapshot(&self) {
        let _namespace_layout = self
            .namespace_layout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(error) = self.repair_layout_tail_locked() {
            log::error!(
                "checkpoint deferred because durable layout is behind WAL: {}",
                error
            );
            return;
        }
        if let Err(error) = self.repair_lifecycle_tail_locked() {
            log::error!(
                "checkpoint deferred because lifecycle layout is behind metadata: {}",
                error
            );
            return;
        }
        let dir = match &self.data_dir {
            None => return,
            Some(d) => d,
        };
        let snap_path = dir.join("metadata.snap");
        if let Err(e) = self.metadata_storage.checkpoint(&snap_path) {
            log::error!("checkpoint failed: {}", e);
        }
    }

    /// Replay every retained WAL record into the durable layout before a new
    /// namespace mutation or metadata checkpoint. This closes the interval in
    /// which WAL+metadata succeeded but an atomic layout replacement returned
    /// EIO: the repair record must not be skipped by a later LSN or trimmed by
    /// a snapshot.
    fn repair_layout_tail_locked(&self) -> Result<(), Error> {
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

    fn lifecycle_namespace_entries(&self) -> Result<Vec<LifecycleNamespaceEntry>, Error> {
        self.metadata_storage
            .snapshot()
            .entries
            .into_iter()
            .filter(|entry| !entry.metadata.is_dir() && !entry.metadata.is_symlink())
            .map(|entry| {
                Ok(LifecycleNamespaceEntry {
                    file_id: entry.metadata.ino,
                    name: entry.path,
                    size: u64::try_from(entry.metadata.size).map_err(|_| Error::Invalid)?,
                })
            })
            .collect()
    }

    fn repair_lifecycle_tail_locked(&self) -> Result<(), Error> {
        let Some(lifecycle) = &self.lifecycle_store else {
            return Ok(());
        };
        let metadata_lsn = self.metadata_storage.last_applied_lsn();
        if lifecycle.metadata_lsn() >= metadata_lsn {
            return Ok(());
        }
        let entries = self.lifecycle_namespace_entries()?;
        lifecycle.reconcile_namespace(&entries, metadata_lsn)?;
        if lifecycle.metadata_lsn() < metadata_lsn {
            return Err(Error::Io);
        }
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

    fn apply_lifecycle_record_locked(&self, record: &WalRecord) -> Result<(), Error> {
        let Some(lifecycle) = &self.lifecycle_store else {
            return Ok(());
        };
        if record.lsn <= lifecycle.metadata_lsn() {
            return Ok(());
        }
        match &record.op {
            MetaOp::TruncateWithMetadata { metadata, .. }
                if !metadata.is_dir()
                    && !metadata.is_symlink()
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                lifecycle.truncate_file(
                    metadata.ino,
                    u64::try_from(metadata.size).map_err(|_| Error::Invalid)?,
                )?;
            }
            MetaOp::RemoveWithMetadata { metadata, .. }
                if !metadata.is_dir()
                    && !metadata.is_symlink()
                    && metadata.nlink <= 1
                    && Self::lifecycle_file_exists(lifecycle, metadata.ino)? =>
            {
                lifecycle.unlink_file(metadata.ino)?;
            }
            MetaOp::RenameWithMetadata {
                from,
                to,
                flags,
                source,
                replaced,
            } => {
                const RENAME_EXCHANGE: u32 = 2;
                if !source.is_dir()
                    && !source.is_symlink()
                    && Self::lifecycle_file_exists(lifecycle, source.ino)?
                {
                    lifecycle.rename_file(source.ino, to.clone())?;
                }
                if flags & RENAME_EXCHANGE != 0 {
                    if let Some(peer) = replaced {
                        if !peer.is_dir()
                            && !peer.is_symlink()
                            && Self::lifecycle_file_exists(lifecycle, peer.ino)?
                        {
                            lifecycle.rename_file(peer.ino, from.clone())?;
                        }
                    }
                } else if let Some(old_destination) = replaced {
                    if old_destination.ino != source.ino
                        && !old_destination.is_dir()
                        && !old_destination.is_symlink()
                        && old_destination.nlink <= 1
                        && Self::lifecycle_file_exists(lifecycle, old_destination.ino)?
                    {
                        lifecycle.unlink_file(old_destination.ino)?;
                    }
                }
            }
            _ => {}
        }
        lifecycle.advance_metadata_lsn(record.lsn)
    }

    fn apply_layout_record_locked(&self, record: &WalRecord) -> Result<(), Error> {
        self.data_storage.apply_wal_record(record)?;
        self.apply_lifecycle_record_locked(record)
    }
}

#[derive(Clone)]
pub struct BadfsServer {
    data: Arc<BadfsServerInner>,
    connection: Option<Arc<ServerConnectionState>>,
}

impl BadfsServer {
    pub fn new(cfg: &ServerConfig) -> Self {
        BadfsServer {
            data: Arc::new(BadfsServerInner::new(cfg)),
            connection: None,
        }
    }

    /// Deterministic persistence-failure constructor used by cross-crate
    /// contract tests. Production launch paths always use [`Self::new`].
    #[doc(hidden)]
    pub fn new_with_persistence_faults_for_test(
        cfg: &ServerConfig,
        faults: Arc<PersistenceFaults>,
    ) -> Self {
        BadfsServer {
            data: Arc::new(BadfsServerInner::new_with_faults(cfg, Some(faults))),
            connection: None,
        }
    }

    pub(crate) fn for_connection(&self) -> Self {
        BadfsServer {
            data: self.data.clone(),
            connection: Some(Arc::new(ServerConnectionState {
                server: Arc::downgrade(&self.data),
                registration: Mutex::new(None),
            })),
        }
    }

    /// Cross-crate contract-test constructor. Production listeners use the
    /// private [`Self::for_connection`] path for every accepted TCP stream.
    #[doc(hidden)]
    pub fn for_connection_for_test(&self) -> Self {
        self.for_connection()
    }

    fn connect_fabric_for_connection(&self, endpoint: FabricEndpoint) -> FabricSession {
        let request_bytes = logical_metadata_bytes(&endpoint);
        let session = self.data.connect_fabric(endpoint);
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

    pub fn log_stats(&self) {
        let stats = self.data.data_storage.stats();
        let fabric = self.data.fabric_stats();
        info!(
            "badfs server stats: read_access_ops={} read_access_bytes={} write_access_ops={} write_access_bytes={} read_fabric_ops={} read_fabric_bytes={} write_fabric_ops={} write_fabric_bytes={}",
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
            "badfs fabric stats: control_ops={} control_metadata_bytes={} staged_read_ops={} staged_read_bytes={} staged_write_ops={} staged_write_bytes={} trusted_direct_read_ops={} trusted_direct_read_bytes={} trusted_direct_write_ops={} trusted_direct_write_bytes={} blob_read_ops={} blob_read_bytes={} blob_write_ops={} blob_write_bytes={} stale_ref_rejections={} epoch_rejections={} checksum_failures={} lease_rejections={} quarantine_events={} owner_teardowns={} active_leases={} quarantined_slots={}",
            fabric.control_ops,
            fabric.control_metadata_bytes,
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

#[tarpc::server]
impl BadfsService for BadfsServer {
    async fn create_metadata(
        self,
        _: Context,
        cred: Cred,
        path: String,
        mut metadata: Metadata,
    ) -> RPCResult<()> {
        trace!("create_metadata {}", path);
        // Inherit ownership and credentials from the caller unless caller is root.
        if !cred.is_root() {
            metadata.uid = cred.uid;
            metadata.gid = cred.gid;
        }
        self.data.parent_writable(&path, &cred)?;
        if self.data.metadata_storage.read(&path).is_some() {
            return Err(Error::Exists);
        }
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            let record = self.data.metadata_storage.create_logged(&path, metadata)?;
            if let Some(record) = record {
                self.data.apply_layout_record_locked(&record)?;
            } else {
                self.data.data_storage.ensure_path(&path)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn read_metadata(self, _: Context, path: String) -> Option<Metadata> {
        trace!("read_metadata {}", path);
        self.data.metadata_storage.read(&path)
    }

    async fn update_file_metadata_size(
        self,
        _: Context,
        cred: Cred,
        path: String,
        new_file_size: usize,
    ) -> RPCResult<()> {
        trace!("update_file_metadata_size {} {}", path, new_file_size);
        self.data.check(&path, &cred, libc::W_OK as u32)?;
        let mut changed = false;
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            let current_size = self
                .data
                .metadata_storage
                .read(&path)
                .ok_or(Error::NotFound)?
                .size;
            // Write-path size publication is monotonic. A delayed writer must
            // not shrink an EOF already extended by another client; explicit
            // truncate uses its own destructive RPC and lifecycle ordering.
            if new_file_size > current_size {
                if let Some(record) = self
                    .data
                    .metadata_storage
                    .update_size_logged(&path, new_file_size)?
                {
                    self.data.apply_layout_record_locked(&record)?;
                }
                changed = true;
            }
        }
        if changed {
            self.data.bump_and_maybe_snapshot();
        }
        Ok(())
    }

    async fn remove_metadata(self, _: Context, cred: Cred, path: String) -> RPCResult<()> {
        trace!("remove_metadata {}", path);
        let meta = self
            .data
            .metadata_storage
            .read(&path)
            .ok_or(Error::NotFound)?;
        self.data.parent_writable(&path, &cred)?;
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            if meta.is_dir() {
                let entries = self.data.metadata_storage.read_dirents(&path);
                if !entries.is_empty() {
                    return Err(Error::NotEmpty);
                }
                let record = self.data.metadata_storage.remove_logged(&path)?;
                if let Some(record) = record {
                    self.data.apply_layout_record_locked(&record)?;
                } else {
                    self.data.data_storage.remove(&path)?;
                }
            } else {
                // The author design explicitly leaves open-but-unlinked
                // refcount survival out of scope for this prototype. Use eager
                // deletion and do not advertise stronger semantics from the
                // best-effort OpenSet tracker.
                let record = self.data.metadata_storage.remove_logged(&path)?;
                self.data.opens.unlink(&path);
                if let Some(record) = record {
                    self.data.apply_layout_record_locked(&record)?;
                } else {
                    self.data.data_storage.remove(&path)?;
                }
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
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
        self.data.parent_writable(&from, &cred)?;
        self.data.parent_writable(&to, &cred)?;
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            let record = self
                .data
                .metadata_storage
                .rename_logged(&from, &to, flags)?;
            if let Some(record) = record {
                self.data.apply_layout_record_locked(&record)?;
            } else {
                self.data.data_storage.rename_path(&from, &to, flags)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn link(
        self,
        _: Context,
        cred: Cred,
        existing: String,
        new_path: String,
    ) -> RPCResult<()> {
        self.data.parent_writable(&new_path, &cred)?;
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            let record = self
                .data
                .metadata_storage
                .link_logged(&existing, &new_path)?;
            if let Some(record) = record {
                self.data.apply_layout_record_locked(&record)?;
            } else {
                self.data.data_storage.link_path(&existing, &new_path)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn symlink(self, _: Context, cred: Cred, target: String, path: String) -> RPCResult<()> {
        self.data.parent_writable(&path, &cred)?;
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0);
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            if let Some(record) = self
                .data
                .metadata_storage
                .symlink_logged(&target, &path, cred.uid, cred.gid, now)?
            {
                self.data.apply_layout_record_locked(&record)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn readlink(self, _: Context, path: String) -> RPCResult<String> {
        self.data.metadata_storage.readlink(&path)
    }

    async fn chmod(self, _: Context, cred: Cred, path: String, mode: u32) -> RPCResult<()> {
        trace!("chmod {} {:o}", path, mode);
        let meta = self
            .data
            .metadata_storage
            .read(&path)
            .ok_or(Error::NotFound)?;
        if !cred.is_root() && cred.uid != meta.uid {
            return Err(Error::PermissionDenied);
        }
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            if let Some(record) = self.data.metadata_storage.chmod_logged(&path, mode)? {
                self.data.apply_layout_record_locked(&record)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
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
        let meta = self
            .data
            .metadata_storage
            .read(&path)
            .ok_or(Error::NotFound)?;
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
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            if let Some(record) = self.data.metadata_storage.chown_logged(&path, uid, gid)? {
                self.data.apply_layout_record_locked(&record)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn utimens(
        self,
        _: Context,
        cred: Cred,
        path: String,
        atime: i64,
        mtime: i64,
    ) -> RPCResult<()> {
        let meta = self
            .data
            .metadata_storage
            .read(&path)
            .ok_or(Error::NotFound)?;
        if !cred.is_root() && cred.uid != meta.uid {
            // Allow with write access otherwise.
            if !cred.check_access(meta.mode, meta.uid, meta.gid, libc::W_OK as u32) {
                return Err(Error::PermissionDenied);
            }
        }
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            if let Some(record) = self
                .data
                .metadata_storage
                .touch_logged(&path, atime, mtime)?
            {
                self.data.apply_layout_record_locked(&record)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn truncate(
        self,
        _: Context,
        cred: Cred,
        path: String,
        new_size: usize,
    ) -> RPCResult<()> {
        trace!("truncate {} {}", path, new_size);
        self.data.check(&path, &cred, libc::W_OK as u32)?;
        {
            let _namespace_layout = self
                .data
                .namespace_layout
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.data.repair_all_layout_tails_locked()?;
            let record = self
                .data
                .metadata_storage
                .truncate_logged(&path, new_size)?;
            if let Some(record) = record {
                self.data.apply_layout_record_locked(&record)?;
            } else {
                self.data.data_storage.truncate(&path, new_size)?;
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn fsync(self, _: Context, _cred: Cred, path: String) -> RPCResult<()> {
        self.data.data_storage.flush(&path);
        Ok(())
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
    ) -> (usize, Vec<badfs_common::fabric::FabricBlockHandle>) {
        trace!("read_file_block {} {} {}", path, offset, length);
        self.data.fabric_counters.record_legacy_read_file_block();
        let request_bytes = logical_metadata_bytes(&(&path, offset, length));
        let result = self.data.data_storage.read_access(&path, offset, length);
        self.data
            .fabric_counters
            .record_control(request_bytes.saturating_add(logical_metadata_bytes(&result)));
        result
    }

    async fn write_file_block(
        self,
        _: Context,
        cred: Cred,
        path: String,
        offset: usize,
        length: usize,
    ) -> RPCResult<Vec<badfs_common::fabric::FabricBlockHandle>> {
        trace!("write_file_block {} {} {}", path, offset, length);
        self.data.fabric_counters.record_legacy_write_file_block();
        let request_bytes = logical_metadata_bytes(&(&cred, &path, offset, length));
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
        handle: badfs_common::fabric::FabricBlockHandle,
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
        handle: badfs_common::fabric::FabricBlockHandle,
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
        // Defer to the open-set: an active opener keeps the data live.
        if self.data.opens.open_count(&path) == 0 {
            self.data.data_storage.remove(&path)?;
        } else {
            self.data.opens.unlink(&path);
        }
        Ok(())
    }

    async fn ensure_file_layout(self, _: Context, path: String) -> RPCResult<()> {
        self.data.data_storage.ensure_path(&path)
    }

    async fn link_file_layout(
        self,
        _: Context,
        existing: String,
        new_path: String,
    ) -> RPCResult<()> {
        self.data.data_storage.link_path(&existing, &new_path)
    }

    async fn rename_file_layout(
        self,
        _: Context,
        from: String,
        to: String,
        flags: u32,
    ) -> RPCResult<()> {
        self.data.data_storage.rename_path(&from, &to, flags)
    }

    async fn truncate_file_layout(
        self,
        _: Context,
        path: String,
        new_size: usize,
    ) -> RPCResult<()> {
        self.data.data_storage.truncate(&path, new_size)
    }

    async fn lifecycle_ensure_file(self, _: Context, file_id: u64, name: String) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.ensure_file(file_id, name)
    }

    async fn lifecycle_file_info(self, _: Context, file_id: u64) -> RPCResult<LifecycleFileInfo> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.file_info(file_id)
    }

    async fn lifecycle_grant_operation_ids(
        self,
        _: Context,
        count: u32,
    ) -> RPCResult<LifecycleOperationIdGrant> {
        let owner = self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.grant_operation_ids(owner, count)
    }

    async fn lifecycle_range_generation(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<u64> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.range_generation(file_id, range)
    }

    async fn lifecycle_reserve(
        self,
        _: Context,
        request: LifecycleReserveRequest,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(request.owner)?;
        self.data.lifecycle()?.reserve(request)
    }

    async fn lifecycle_prepare(
        self,
        _: Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        self.data.lifecycle()?.prepare(lease, failpoint)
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
            .data
            .lifecycle()?
            .store_blob(lease, dirty_offset, &data.data, failpoint);
        if matches!(&result, Ok(operation) if !operation.status.is_terminal()) {
            self.data.fabric_counters.record_data(
                FabricDataPath::RpcBlob,
                FabricIoDirection::Write,
                bytes,
            );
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
        let grant = self.data.lifecycle()?.direct_grant(lease, region_id)?;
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
        let result = self.data.lifecycle()?.store_direct(
            lease,
            dirty_offset,
            dirty_length,
            checksum,
            failpoint,
        );
        if matches!(&result, Ok(operation) if !operation.status.is_terminal()) {
            self.data.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Write,
                dirty_length as usize,
            );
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
        self.data.lifecycle()?.persist(lease, failpoint)
    }

    async fn lifecycle_commit(
        self,
        _: Context,
        lease: LifecycleLease,
        checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        self.data.lifecycle()?.commit(lease, checksum, failpoint)
    }

    async fn lifecycle_publish(
        self,
        _: Context,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<LifecycleOperationResult> {
        self.require_lifecycle_owner(lease.owner)?;
        self.data.lifecycle()?.publish(lease, failpoint)
    }

    async fn lifecycle_status(self, _: Context, op_id: u64) -> RPCResult<LifecycleOperationResult> {
        let owner = self.lifecycle_connection_owner()?;
        let result = self.data.lifecycle()?.status(op_id)?;
        if result.owner != owner {
            return Err(Error::Invalid);
        }
        Ok(result)
    }

    async fn lifecycle_read(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<LifecycleReadResult> {
        self.lifecycle_connection_owner()?;
        let result = self.data.lifecycle()?.read(file_id, range);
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
        self.data.lifecycle()?.rename_file(file_id, new_name)
    }

    async fn lifecycle_truncate(
        self,
        _: Context,
        file_id: u64,
        range: LogicalRange,
    ) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.truncate_range(file_id, range)
    }

    async fn lifecycle_unlink(self, _: Context, file_id: u64) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.unlink_file(file_id)
    }

    async fn lifecycle_fence(
        self,
        _: Context,
        extent_id: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.fence(extent_id, failpoint)
    }

    async fn lifecycle_reclaim(self, _: Context, extent_id: u64) -> RPCResult<()> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.reclaim(extent_id)
    }

    async fn lifecycle_audit(self, _: Context) -> RPCResult<LifecycleAudit> {
        self.lifecycle_connection_owner()?;
        self.data.lifecycle()?.audit()
    }

    async fn read_dirents(self, _: Context, father_path: String) -> Blob {
        trace!("read_dirents");
        Blob::new(self.data.metadata_storage.read_dirents(&father_path))
    }

    /* ----- open-set tracking ----- */
    async fn open_path(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        fd: i64,
        path: String,
    ) -> RPCResult<()> {
        self.data.opens.open(&path, owner, fd);
        Ok(())
    }

    async fn close_path(
        self,
        _: Context,
        _cred: Cred,
        owner: u64,
        fd: i64,
        path: String,
    ) -> RPCResult<()> {
        if self.data.opens.close(&path, owner, fd) {
            // Last opener of an unlinked file: actually free the data.
            self.data.data_storage.remove(&path)?;
        }
        Ok(())
    }

    async fn release_owner(self, _: Context, owner: u64) -> RPCResult<()> {
        self.data
            .fabric_counters
            .record_control(logical_metadata_bytes(&owner));
        if self
            .connection
            .as_ref()
            .and_then(|connection| connection.owner())
            .is_some_and(|registered_owner| registered_owner != owner)
        {
            return Err(Error::Invalid);
        }
        self.data.release_owner_state(owner);
        Ok(())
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
}

/// Background snapshot task. Runs periodically while the server is up.
pub async fn snapshot_loop(server: BadfsServer) {
    let interval = std::env::var("BADFS_SNAPSHOT_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(60);
    if interval == 0 {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(interval));
    tick.tick().await;
    loop {
        tick.tick().await;
        let started = SystemTime::now();
        server.data.do_snapshot();
        let elapsed = started.elapsed().unwrap_or_default();
        log::debug!("snapshot took {:?}", elapsed);
    }
}

/// Optional periodic data-path stats task. Disabled unless
/// `BADFS_STATS_INTERVAL_SECS` is set to a nonzero value.
pub async fn stats_loop(server: BadfsServer) {
    let interval = std::env::var("BADFS_STATS_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    if interval == 0 {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(interval));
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
    use badfs_common::backend::CxlPoolGeometry;
    use badfs_common::fabric::{fabric_checksum, CxlBufferRef};
    use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use badfs_common::lifecycle::LifecycleOperationStatus;
    use std::fs::OpenOptions;
    use std::path::Path;
    use tarpc::server::Channel;
    use tokio_serde::formats::Bincode;

    fn test_file() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("badfs-staged-rpc-{}-{nonce}", std::process::id()))
    }

    fn staged_config(path: &Path) -> ServerConfig {
        ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: None,
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 1,
            fabric_region_id: Some(FabricRegionId::from_u128(91)),
            fabric_region_size: 16 * 1024,
            fabric_device: Some(path.to_string_lossy().into_owned()),
            fabric_slot_size: 4096,
            staged_io: true,
            batched_io: true,
            trusted_direct_final: false,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_device: None,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_failpoints: false,
            lifecycle_trace_path: None,
            lifecycle_run_id: "test".to_owned(),
            root_uid: 0,
            root_gid: 0,
            root_mode: 0o755,
            snapshot_after: usize::MAX,
            wal_enabled: false,
        }
    }

    fn staged_endpoint(owner: u64) -> FabricEndpoint {
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![FabricRegionId::from_u128(91)],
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
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL,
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
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            trusted_direct_final: false,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_device: None,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_failpoints: false,
            lifecycle_trace_path: None,
            lifecycle_run_id: "test".to_owned(),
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

    #[test]
    fn fresh_root_bootstrap_is_wal_backed_and_recovery_wins() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = persistent_config(&path);
        config.root_uid = 1000;
        config.root_gid = 1001;
        config.root_mode = 0o750;

        {
            let server = BadfsServer::new(&config);
            let root = server.data.metadata_storage.read("/").unwrap();
            assert_eq!(root.uid, 1000);
            assert_eq!(root.gid, 1001);
            assert_eq!(root.mode & 0o7777, 0o750);
        }

        config.root_uid = 2000;
        config.root_gid = 2001;
        config.root_mode = 0o777;
        let recovered = BadfsServer::new(&config);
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
        let without_wal = BadfsServer::new(&config)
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
        let with_wal = BadfsServer::new(&config)
            .data
            .connect_fabric(lifecycle_endpoint(78));
        assert!(with_wal
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY));
        let _ = std::fs::remove_dir_all(path);
    }

    #[cfg(target_os = "linux")]
    fn lifecycle_direct_config(path: &Path, region: FabricRegionId) -> ServerConfig {
        let mut config = lifecycle_config(path);
        config.fabric_region_id = Some(region);
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(path.join("lifecycle-direct.pool").display().to_string());
        config.lifecycle_max_extents = 8;
        config.lifecycle_pool_size = CxlPoolGeometry::new(1, config.lifecycle_max_extents)
            .unwrap()
            .required_bytes as u64;
        config
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_rpc_requires_owner_capability_region_and_generation() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let region = FabricRegionId::from_u128(0xfeed);
        let config = lifecycle_direct_config(&path, region);
        let pool = PathBuf::from(config.lifecycle_device.clone().unwrap());
        let server = BadfsServer::new(&config);
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(server.for_connection().serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
                    precondition: badfs_common::lifecycle::LifecycleWritePrecondition::LayoutEpoch(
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
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(recovery_server.for_connection().serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(mismatch_server.for_connection().serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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

    #[tokio::test]
    async fn lifecycle_blob_rpc_exposes_durable_operation_status_without_mmap() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let server = BadfsServer::new(&lifecycle_config(&path));
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(server.for_connection().serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
            precondition: badfs_common::lifecycle::LifecycleWritePrecondition::LayoutEpoch(1),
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
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(recovery_server.for_connection().serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
        let server = BadfsServer::new(&config);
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
                            badfs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(0),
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
        let recovered = BadfsServer::new(&config);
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
        let server = BadfsServer::new(&config);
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
                            badfs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(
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

        let recovered = BadfsServer::new(&config);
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

        let final_recovery = BadfsServer::new(&config);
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
    async fn restart_reconciles_metadata_wal_ahead_of_lifecycle_layout() {
        let path = test_file();
        std::fs::create_dir_all(&path).unwrap();
        let mut config = lifecycle_config(&path);
        config.backend_kind = BackendKind::Mmap;
        let server = BadfsServer::new(&config);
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
                            badfs_common::lifecycle::LifecycleWritePrecondition::RangeGeneration(0),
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

        let server = BadfsServer::new(&config);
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

        let server = BadfsServer::new(&config);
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

        let recovered = BadfsServer::new(&config);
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
        let server = BadfsServer::new_with_persistence_faults_for_test(
            &persistent_config(&path),
            faults.clone(),
        );
        faults.fail_next(badfs_common::persistence::PersistenceFaultPoint::WalAppend);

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
        let server = BadfsServer::new(&config);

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

        let recovered = BadfsServer::new(&config);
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
        let server = BadfsServer::new(&config);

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
        let server = BadfsServer::new(&config);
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

        let recovered = BadfsServer::new(&config);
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
            .await;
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
        let data_dir = match std::env::var_os("BADFS_PERSISTENCE_CRASH_CHILD_DIR") {
            Some(path) => PathBuf::from(path),
            None => return,
        };
        let mode = std::env::var("BADFS_PERSISTENCE_CRASH_CHILD_MODE").unwrap();
        let mut config = persistent_config(&data_dir);
        config.backend_kind = BackendKind::Mmap;
        let server = BadfsServer::new(&config);

        match mode.as_str() {
            "wal-durable-before-apply" => {
                server
                    .data
                    .metadata_storage
                    .wal()
                    .unwrap()
                    .append(&badfs_common::persistence::MetaOp::Create {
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
                badfs_common::persistence::write_snapshot(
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
                        Some(badfs_common::backend::AtomicWriteFailPoint::BeforeTempFsync),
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
                        Some(badfs_common::backend::AtomicWriteFailPoint::BeforeRename),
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
                        Some(badfs_common::backend::AtomicWriteFailPoint::BeforeParentFsync),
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
                badfs_common::persistence::write_snapshot(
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
            let baseline = BadfsServer::new(&config);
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
                .env("BADFS_PERSISTENCE_CRASH_CHILD_DIR", &data_dir)
                .env("BADFS_PERSISTENCE_CRASH_CHILD_MODE", mode)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(73),
                "child mode {mode} did not reach its crash barrier:\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );

            let recovered = BadfsServer::new(&config);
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
        let server = BadfsServer::new(&staged_config(&path));

        let session = server.data.connect_fabric(staged_endpoint(101));
        assert!(session.capabilities.contains(FabricCapabilities::STAGED_IO));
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

        let fallback = server.data.connect_fabric(staged_endpoint(102));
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
        let server = BadfsServer::new(&staged_config(&path));
        let connection = server.for_connection();
        let session = connection.connect_fabric_for_connection(staged_endpoint(103));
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

        let fallback = server.data.connect_fabric(staged_endpoint(104));
        assert!(!fallback
            .capabilities
            .contains(FabricCapabilities::STAGED_IO));
        assert!(fallback.capabilities.contains(FabricCapabilities::RPC_BLOB));

        std::fs::remove_file(path).unwrap();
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
        let server = BadfsServer::new(&staged_config(&path));
        let context = Context::current();
        let _session =
            BadfsService::connect_fabric(server.clone(), context, FabricEndpoint::cxl()).await;

        let payload = b"blob payload";
        let handles = BadfsService::write_file_block(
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
            BadfsService::write_fabric_block(
                server.clone(),
                Context::current(),
                handle,
                0,
                Blob::new(payload.to_vec()),
            )
            .await,
            payload.len()
        );
        let (available, handles) = BadfsService::read_file_block(
            server.clone(),
            Context::current(),
            "/blob".to_owned(),
            0,
            payload.len(),
        )
        .await;
        assert_eq!(available, payload.len());
        let blob = BadfsService::read_fabric_block(
            server.clone(),
            Context::current(),
            handles[0],
            0,
            payload.len(),
        )
        .await;
        assert_eq!(blob.data, payload);

        let stats = BadfsService::fabric_stats(server, Context::current()).await;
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
        let server = BadfsServer::new(&staged_config(&path));
        let observer = server.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(server.for_connection().serve())
                .await;
        });

        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let client = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let session = client
            .connect_fabric(Context::current(), staged_endpoint(105))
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
        let server = BadfsServer::new(&staged_config(&path));
        let connection = server.for_connection();
        let session = connection.connect_fabric_for_connection(staged_endpoint(106));

        connection
            .data
            .opens
            .open("/still-open", session.client_owner, 17);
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

        let fallback = connection.data.connect_fabric(staged_endpoint(107));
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
        let server = BadfsServer::new(&staged_config(&path)).for_connection();
        let session =
            BadfsService::connect_fabric(server.clone(), Context::current(), staged_endpoint(108))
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

        let mut references = BadfsService::reserve_staged_write_batch(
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
        let committed = BadfsService::commit_staged_write_batch(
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
        let read_references = BadfsService::read_to_staging_batch(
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
        let released = BadfsService::release_staged_read_batch(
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
