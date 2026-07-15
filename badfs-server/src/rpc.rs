use badfs_common::backend::{
    BlockBackend, CxlDaxBackend, CxlPgasBackend, InMemoryBackend, MmapFileBackend,
};
use badfs_common::cred::Cred;
use badfs_common::error::Error;
use badfs_common::fabric::{
    negotiate_fabric, FabricCapabilities, FabricEndpoint, FabricKind, FabricRegionId,
    FabricServerOffer, FabricSession, FABRIC_PROTOCOL_VERSION,
};
use badfs_common::locks::{LockError, LockKind, LockManager, LockScope};
use badfs_common::metadata::metadata_storage::{DashMapMetadataStorage, MetadataStorage};
use badfs_common::metadata::metadata_wrapper::RWLockMetadataWrapper;
use badfs_common::openset::OpenSet;
use badfs_common::persistence::{read_snapshot, read_wal, write_snapshot, WalWriter};

use badfs_common::data::data_storage::{DashMapDataStorage, DataStorage};
use badfs_common::metadata::metadata::Metadata;
use badfs_common::rpc::*;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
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
    pub trusted_direct_final: bool,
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
        let trusted_direct_final = env_bool("BADFS_TRUSTED_DIRECT_FINAL", false);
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
            trusted_direct_final,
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
    backend: Arc<dyn BlockBackend>,
    op_counter: AtomicUsize,
    snapshot_after: usize,
    data_dir: Option<PathBuf>,
    fabric_offer: FabricServerOffer,
    locks: LockManager,
    opens: OpenSet,
}

impl BadfsServerInner {
    pub fn new(cfg: &ServerConfig) -> Self {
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
        let data_storage = DashMapDataStorage::with_backend(backend.clone());

        // Recover persisted state.
        if let Some(dir) = &data_dir {
            std::fs::create_dir_all(dir).ok();
            let snap_path = dir.join("metadata.snap");
            let wal_path = dir.join("metadata.wal");
            let windows_path = dir.join("windows.bin");

            if let Some(snap) = read_snapshot(&snap_path).unwrap_or(None) {
                info!(
                    "recovering metadata snapshot ({} entries)",
                    snap.entries.len()
                );
                metadata_storage.restore_snapshot(&snap);
            }
            if cfg.wal_enabled {
                let tail = read_wal(&wal_path).unwrap_or_default();
                if !tail.is_empty() {
                    info!("replaying {} WAL records", tail.len());
                    for op in &tail {
                        metadata_storage.replay_op(op);
                    }
                }
            }
            if let Some(pairs) = load_window_table(&windows_path) {
                for (window_id, path) in pairs {
                    data_storage.restore_window(&path, window_id);
                }
            }

            if cfg.wal_enabled {
                let wal = Arc::new(WalWriter::open(&wal_path).expect("wal open"));
                metadata_storage.attach_wal(wal);
            }
        }

        let server_epoch = next_server_epoch();
        let mut region_size = cfg.fabric_region_size;
        let mut trusted_local_path = None;
        let backend_size = backend.device_size();
        if cfg.trusted_direct_final && cfg.fabric_region_id.is_some() && backend_size > 0 {
            if region_size == 0 || region_size == backend_size {
                region_size = backend_size;
                trusted_local_path = backend.device_path().map(str::to_owned);
            } else {
                warn!(
                    "badfs: trusted direct-final disabled because configured fabric size {} differs from backend size {}",
                    region_size, backend_size
                );
            }
        }
        let has_shared_region = cfg.fabric_region_id.is_some() && region_size > 0;
        let mut fabric_capabilities = FabricCapabilities::RPC_BLOB;
        if has_shared_region {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::SHARED_REGION;
        }
        if has_shared_region && trusted_local_path.is_some() {
            fabric_capabilities = fabric_capabilities | FabricCapabilities::TRUSTED_DIRECT_FINAL;
        }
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
        };

        Self {
            metadata_storage,
            data_storage,
            backend,
            op_counter: AtomicUsize::new(0),
            snapshot_after: cfg.snapshot_after,
            data_dir,
            fabric_offer,
            locks: LockManager::new(),
            opens: OpenSet::new(),
        }
    }

    pub fn connect_fabric(&self, endpoint: FabricEndpoint) -> FabricSession {
        let session_id = SESSION_ID.fetch_add(1, Ordering::Relaxed);
        negotiate_fabric(&endpoint, &self.fabric_offer, session_id)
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
        let dir = match &self.data_dir {
            None => return,
            Some(d) => d,
        };
        let snap = self.metadata_storage.snapshot();
        let snap_path = dir.join("metadata.snap");
        if let Err(e) = write_snapshot(&snap_path, &snap) {
            log::error!("snapshot write failed: {}", e);
            return;
        }
        if let Some(wal) = self.metadata_storage.wal() {
            if let Err(e) = wal.truncate() {
                log::error!("wal truncate failed: {}", e);
            }
        }
        let windows_path = dir.join("windows.bin");
        save_window_table(&windows_path, &self.data_storage.window_paths()).ok();
    }
}

fn save_window_table(path: &Path, pairs: &[(u64, String)]) -> std::io::Result<()> {
    let bytes = bincode::serialize(pairs)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "bincode"))?;
    badfs_common::backend::atomic_write(path, &bytes)
}

fn load_window_table(path: &Path) -> Option<Vec<(u64, String)>> {
    if !path.exists() {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    bincode::deserialize(&bytes).ok()
}

#[derive(Clone)]
pub struct BadfsServer {
    data: Arc<BadfsServerInner>,
}

impl BadfsServer {
    pub fn new(cfg: &ServerConfig) -> Self {
        BadfsServer {
            data: Arc::new(BadfsServerInner::new(cfg)),
        }
    }

    pub fn log_stats(&self) {
        let stats = self.data.data_storage.stats();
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
    }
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
        self.data.metadata_storage.create_logged(&path, metadata);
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
        self.data
            .metadata_storage
            .update_size_logged(&path, new_file_size);
        self.data.bump_and_maybe_snapshot();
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
        if meta.is_dir() {
            let entries = self.data.metadata_storage.read_dirents(&path);
            if !entries.is_empty() {
                return Err(Error::NotEmpty);
            }
            self.data.metadata_storage.remove_logged(&path);
        } else {
            // Detach from the namespace immediately, but only evict data
            // when the last opener closes (unlink-while-open semantics).
            self.data.metadata_storage.remove_logged(&path);
            let no_holders = self.data.opens.unlink(&path);
            if no_holders {
                self.data.data_storage.remove(&path);
            }
        }
        self.data.bump_and_maybe_snapshot();
        Ok(())
    }

    async fn rename(self, _: Context, cred: Cred, from: String, to: String) -> RPCResult<()> {
        trace!("rename {} -> {}", from, to);
        self.data.parent_writable(&from, &cred)?;
        self.data.parent_writable(&to, &cred)?;
        if self.data.metadata_storage.read(&from).is_none() {
            return Err(Error::NotFound);
        }
        self.data.metadata_storage.rename_logged(&from, &to);
        self.data.bump_and_maybe_snapshot();
        Ok(())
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
        self.data.metadata_storage.chmod_logged(&path, mode);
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
        self.data.metadata_storage.chown_logged(&path, uid, gid);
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
        self.data.metadata_storage.touch_logged(&path, atime, mtime);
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
        self.data.data_storage.truncate(&path, new_size)?;
        self.data.metadata_storage.truncate_logged(&path, new_size);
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
        self.data.connect_fabric(endpoint)
    }

    async fn read_file_block(
        self,
        _: Context,
        path: String,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<badfs_common::fabric::FabricBlockHandle>) {
        trace!("read_file_block {} {} {}", path, offset, length);
        self.data.data_storage.read_access(&path, offset, length)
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
        // It's legitimate for a fresh-create write to land before metadata is
        // visible to the permission check; tolerate that by skipping the check
        // when the path is unknown.
        if self.data.metadata_storage.read(&path).is_some() {
            self.data.check(&path, &cred, libc::W_OK as u32)?;
        }
        self.data.data_storage.write_access(&path, offset, length)
    }

    async fn read_fabric_block(
        self,
        _: Context,
        handle: badfs_common::fabric::FabricBlockHandle,
        offset: usize,
        length: usize,
    ) -> Blob {
        trace!("read_fabric_block");
        Blob::new(
            self.data
                .data_storage
                .read_fabric_block(&handle, offset, length),
        )
    }

    async fn write_fabric_block(
        self,
        _: Context,
        handle: badfs_common::fabric::FabricBlockHandle,
        offset: usize,
        data: Blob,
    ) -> usize {
        trace!("write_fabric_block");
        self.data
            .data_storage
            .write_fabric_block(&handle, offset, &data.data)
    }

    async fn remove_file_block(self, _: Context, _cred: Cred, path: String) -> RPCResult<()> {
        trace!("remove_file_block");
        // Defer to the open-set: an active opener keeps the data live.
        if self.data.opens.open_count(&path) == 0 {
            self.data.data_storage.remove(&path);
        } else {
            self.data.opens.unlink(&path);
        }
        Ok(())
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
            self.data.data_storage.remove(&path);
        }
        Ok(())
    }

    async fn release_owner(self, _: Context, owner: u64) -> RPCResult<()> {
        self.data.locks.release_owner(owner);
        for path in self.data.opens.release_owner(owner) {
            self.data.data_storage.remove(&path);
        }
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
