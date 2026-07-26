mod rpc;

use badfs_common::cred::Cred;
use badfs_common::fabric::{
    fabric_batch_limit, fabric_checksum, CxlBufferRef, FabricBlockHandle, FabricCapabilities,
    FabricDataPath, FabricEndpoint, FabricIoDirection, FabricKind, FabricPartition,
    FabricPathCounters, FabricPathStats, FabricRegionId, FabricSession, FABRIC_PROTOCOL_VERSION,
};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::lifecycle::{
    LifecycleAudit, LifecycleDirectGrant, LifecycleFailpointSpec, LifecycleOperationIdGrant,
    LifecycleOperationResult, LifecycleOperationStatus, LifecycleReadGrant,
    LifecycleReadLeaseStatus, LifecycleReserveRequest, LifecycleWritePrecondition, LogicalRange,
};
use badfs_common::locks::{LockKind, LockScope};
use badfs_common::rpc::*;
use badfs_common::txnlog::{TxnLog, TxnOp};
use libc::c_long;
use serde::Serialize;
use tarpc::tokio_serde::formats::Bincode;

use badfs_common::distributor::{ConsistentHashDistributor, Distributor, SimpleHashDistributor};

use badfs_common::data::data::BLOCK_SIZE;
use badfs_common::error::Error;
use badfs_common::error::Error::ForwardToKernel;
use badfs_common::fd_table::fd_table::HashmapFDTable;
use badfs_common::fd_table::fd_wrapper::{FileDescriptorManager, FileDescriptorWrapper};
use badfs_common::file::{
    DirEntries, FileType, OpenDir, OpenFile, OpenFileIdentity, SomethingOpen,
};
use badfs_common::metadata::metadata::Metadata;
use libc::{c_char, c_int, mode_t};
use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::ffi::CStr;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

type Result<U> = std::result::Result<U, badfs_common::error::Error>;
const BADFS_IOV_MAX: usize = 1024;
const LIFECYCLE_OPERATION_ID_BATCH: u32 = 4096;
const LIFECYCLE_WRITE_RETRY_LIMIT: usize = 64;
const DIRECT_TRACE_SCHEMA: &str = "badfs.direct-map-trace.v1";

struct DirectMapTrace {
    path: PathBuf,
    strict: bool,
    sequence: AtomicU64,
    start: Instant,
    writer: Mutex<()>,
}

#[derive(Clone, Copy)]
struct DirectDeviceFacts {
    major: u32,
    minor: u32,
    file_type: &'static str,
}

impl DirectMapTrace {
    fn new(path: PathBuf, strict: bool) -> Result<Self> {
        if !path.is_absolute() {
            return Err(Error::Invalid);
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|_| Error::Io)?;
        Ok(Self {
            path,
            strict,
            sequence: AtomicU64::new(1),
            start: Instant::now(),
            writer: Mutex::new(()),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn append(
        &self,
        event: &str,
        owner: u64,
        op_id: u64,
        read_lease_id: Option<u64>,
        extent_id: u64,
        extent_generation: u64,
        mapping_offset: u64,
        mapping_length: u64,
        access: &str,
        alignment: u64,
        device_major: Option<u32>,
        device_minor: Option<u32>,
        file_type: Option<&str>,
        rc: i32,
        raw_errno: Option<i32>,
    ) -> Result<()> {
        let _guard = self.writer.lock().map_err(|_| Error::Io)?;
        let mut encoded = serde_json::to_vec(&serde_json::json!({
            "schema_version": DIRECT_TRACE_SCHEMA,
            "seq": self.sequence.fetch_add(1, Ordering::Relaxed),
            "monotonic_ns": self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            "pid": std::process::id(),
            "event": event,
            "owner": owner,
            "op_id": op_id,
            "read_lease_id": read_lease_id,
            "extent_id": extent_id,
            "extent_generation": extent_generation,
            "access": access,
            "device_major": device_major,
            "device_minor": device_minor,
            "file_type": file_type,
            "offset": mapping_offset,
            "length": mapping_length,
            "alignment": alignment,
            "rc": rc,
            "raw_errno": raw_errno,
        }))
        .map_err(|_| Error::Io)?;
        encoded.push(b'\n');
        let result = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .and_then(|mut file| file.write_all(&encoded));
        match result {
            Ok(()) => Ok(()),
            Err(_) if !self.strict => {
                log::warn!("badfs: direct mapping trace write failed");
                Ok(())
            }
            Err(_) => Err(Error::Io),
        }
    }
}

/// Optional client-side mapping of a fabric device. When the server is backed
/// by a real CXL/DAX device, the client maps the same device once and serves
/// fabric block I/O locally instead of round-tripping through RPC.
struct FabricMapping {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for FabricMapping {}
unsafe impl Sync for FabricMapping {}

impl FabricMapping {
    fn try_open(path: &str, len: u64) -> Option<Self> {
        let len = usize::try_from(len).ok()?;
        if len == 0 {
            return None;
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .ok()?;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return None;
        }
        // Mapping outlives the File handle.
        drop(file);
        Some(Self {
            ptr: ptr as *mut u8,
            len,
        })
    }

    unsafe fn read(&self, offset: u64, length: usize) -> Option<Vec<u8>> {
        let off = usize::try_from(offset).ok()?;
        if off.checked_add(length)? > self.len {
            return None;
        }
        let mut out = vec![0u8; length];
        std::ptr::copy_nonoverlapping(self.ptr.add(off), out.as_mut_ptr(), length);
        Some(out)
    }

    unsafe fn write(&self, offset: u64, data: &[u8]) -> Option<()> {
        let off = usize::try_from(offset).ok()?;
        if off.checked_add(data.len())? > self.len {
            return None;
        }
        std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(off), data.len());
        Some(())
    }
}

fn trusted_mapping_spec<'a>(
    session: &FabricSession,
    local_region: Option<FabricRegionId>,
    local_device: Option<&'a str>,
    enabled: bool,
) -> Option<(&'a str, u64)> {
    if !enabled
        || session.protocol_version != FABRIC_PROTOCOL_VERSION
        || !session
            .capabilities
            .contains(FabricCapabilities::TRUSTED_DIRECT_FINAL)
        || session.selected_region != local_region
        || session.trusted_local_path.is_none()
        || session.region_size == 0
    {
        return None;
    }
    Some((local_device?, session.region_size))
}

fn staged_mapping_spec<'a>(
    session: &FabricSession,
    local_region: Option<FabricRegionId>,
    local_device: Option<&'a str>,
    enabled: bool,
) -> Option<(&'a str, FabricPartition, FabricPartition)> {
    if !enabled
        || session.protocol_version != FABRIC_PROTOCOL_VERSION
        || !session.capabilities.contains(FabricCapabilities::STAGED_IO)
        || session.selected_region != local_region
        || session.staging_slot_size == 0
    {
        return None;
    }
    let client_partition = session.client_partition?;
    let server_partition = session.server_partition?;
    let region_id = local_region?;
    if client_partition.region_id != region_id
        || server_partition.region_id != region_id
        || client_partition.owner != session.client_owner
        || server_partition.owner != session.server_owner
    {
        return None;
    }
    Some((local_device?, client_partition, server_partition))
}

fn lifecycle_direct_mapping_spec<'a>(
    session: &FabricSession,
    local_region: Option<FabricRegionId>,
    local_device: Option<&'a str>,
    enabled: bool,
) -> Option<&'a str> {
    if !enabled
        || session.protocol_version != FABRIC_PROTOCOL_VERSION
        || !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
        || session.selected_region != local_region
        || session.region_size == 0
    {
        return None;
    }
    local_device
}

fn lifecycle_direct_read_mapping_spec<'a>(
    session: &FabricSession,
    local_region: Option<FabricRegionId>,
    local_device: Option<&'a str>,
    enabled: bool,
) -> Option<&'a str> {
    if !enabled
        || session.protocol_version != FABRIC_PROTOCOL_VERSION
        || !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)
        || session.selected_region != local_region
        || session.region_size == 0
    {
        return None;
    }
    local_device
}

struct FabricStagingMappings {
    client_write: FabricRegionMapping,
    server_read: FabricRegionMapping,
    enabled: AtomicBool,
}

impl FabricStagingMappings {
    fn try_open(
        path: &str,
        client_partition: FabricPartition,
        server_partition: FabricPartition,
    ) -> Option<Self> {
        let client_write = FabricRegionMapping::open(
            path,
            client_partition.offset,
            client_partition.length,
            FabricMapAccess::ReadWrite,
        )
        .ok()?;
        let server_read = FabricRegionMapping::open(
            path,
            server_partition.offset,
            server_partition.length,
            FabricMapAccess::ReadOnly,
        )
        .ok()?;
        Some(Self {
            client_write,
            server_read,
            enabled: AtomicBool::new(true),
        })
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    fn disable(&self) -> bool {
        self.enabled.swap(false, Ordering::AcqRel)
    }

    fn publish_client_write(
        &self,
        reference: &mut CxlBufferRef,
        data: &[u8],
    ) -> std::io::Result<()> {
        if reference.length as usize != data.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "staged write length does not match its lease",
            ));
        }
        self.client_write.write(reference.offset, data)?;
        reference.checksum = fabric_checksum(data);
        Ok(())
    }

    fn copy_server_read(&self, reference: &CxlBufferRef) -> std::io::Result<Vec<u8>> {
        let private_copy = self
            .server_read
            .read(reference.offset, reference.length as usize)?;
        if fabric_checksum(&private_copy) != reference.checksum {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "staged read checksum mismatch",
            ));
        }
        Ok(private_copy)
    }
}

impl Drop for FabricMapping {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
        }
    }
}

pub struct BadfsConfig {
    pub server_address: Vec<String>,
    pub base_path: String,
    pub fsync_on_close: bool,
    pub track_open_set: bool,
    pub fabric_region_id: Option<FabricRegionId>,
    pub fabric_device: Option<String>,
    pub staged_io: bool,
    pub batched_io: bool,
    pub trusted_direct_final: bool,
    pub lifecycle_direct_final: bool,
    pub lifecycle_direct_required: bool,
    pub lifecycle_direct_read: bool,
    pub lifecycle_direct_read_required: bool,
    pub lifecycle_device: Option<String>,
    pub cxl_map_alignment: u64,
    pub cxl_direct_trace_path: Option<PathBuf>,
    pub posix_data_path: PosixDataPath,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PosixDataPath {
    Legacy,
    Lifecycle,
}

impl PosixDataPath {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "legacy" => Ok(Self::Legacy),
            "lifecycle" => Ok(Self::Lifecycle),
            _ => Err(Error::Invalid),
        }
    }

    fn from_env() -> Result<Self> {
        match std::env::var("BADFS_POSIX_DATA_PATH") {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => {
                if env_bool("BADFS_LIFECYCLE_DEFAULT_CUTOVER", false) {
                    Ok(Self::Lifecycle)
                } else {
                    Ok(Self::Legacy)
                }
            }
            Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
        }
    }
}

fn validate_posix_data_path_sessions(
    posix_data_path: PosixDataPath,
    sessions: &[FabricSession],
) -> Result<()> {
    if posix_data_path != PosixDataPath::Lifecycle {
        return Ok(());
    }
    let required =
        FabricCapabilities::LIFECYCLE_BLOB | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
    if sessions.len() == 1 && sessions[0].capabilities.contains(required) {
        Ok(())
    } else {
        Err(Error::NotSupported)
    }
}

impl BadfsConfig {
    fn new() -> Result<Self> {
        let server_address = std::env::var("BADFS_SERVERS")
            .ok()
            .map(|servers| {
                servers
                    .split(',')
                    .filter_map(|server| {
                        let server = server.trim();
                        if server.is_empty() {
                            None
                        } else {
                            Some(server.to_owned())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|servers| !servers.is_empty())
            .unwrap_or_else(|| vec!["127.0.0.1:3345".into()]);
        let base_path =
            std::env::var("BADFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_string());
        let fsync_on_close = env_bool("BADFS_FSYNC_ON_CLOSE", false);
        let track_open_set = env_bool("BADFS_TRACK_OPEN_SET", true);
        let fabric_region_id = env_region_id("BADFS_FABRIC_REGION_ID");
        let fabric_device = std::env::var("BADFS_FABRIC_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let fabric_mmap_enabled = !env_bool("BADFS_DISABLE_FABRIC_MMAP", false);
        let staged_io = env_bool("BADFS_FABRIC_STAGED_IO", false) && fabric_mmap_enabled;
        let batched_io = staged_io && env_bool("BADFS_FABRIC_BATCHED_IO", false);
        let trusted_direct_final =
            env_bool("BADFS_TRUSTED_DIRECT_FINAL", false) && fabric_mmap_enabled;
        let lifecycle_direct_required = env_bool_checked("BADFS_LIFECYCLE_DIRECT_REQUIRED", false)?;
        if lifecycle_direct_required && !fabric_mmap_enabled {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_final = (env_bool("BADFS_LIFECYCLE_DIRECT_FINAL", false)
            || lifecycle_direct_required)
            && fabric_mmap_enabled;
        let lifecycle_direct_read_required =
            env_bool_checked("BADFS_LIFECYCLE_DIRECT_READ_REQUIRED", false)?;
        if lifecycle_direct_read_required && !fabric_mmap_enabled {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_read = (env_bool("BADFS_LIFECYCLE_DIRECT_READ", false)
            || lifecycle_direct_read_required)
            && fabric_mmap_enabled;
        let lifecycle_device = std::env::var("BADFS_LIFECYCLE_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        if (lifecycle_direct_required || lifecycle_direct_read_required)
            && lifecycle_device.is_none()
        {
            return Err(Error::NotSupported);
        }
        let cxl_map_alignment = std::env::var("BADFS_CXL_MAP_ALIGNMENT")
            .ok()
            .map(|value| value.parse::<u64>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(4096);
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0
            || cxl_map_alignment < page_size as u64
            || !cxl_map_alignment.is_power_of_two()
            || !cxl_map_alignment.is_multiple_of(page_size as u64)
        {
            return Err(Error::Invalid);
        }
        let cxl_direct_trace_path = std::env::var("BADFS_CXL_DIRECT_TRACE")
            .ok()
            .map(PathBuf::from);
        let posix_data_path = PosixDataPath::from_env()?;
        if posix_data_path == PosixDataPath::Lifecycle && server_address.len() != 1 {
            log::warn!("badfs: lifecycle POSIX data path currently requires exactly one server");
            return Err(Error::NotSupported);
        }
        Ok(BadfsConfig {
            server_address,
            base_path,
            fsync_on_close,
            track_open_set,
            fabric_region_id,
            fabric_device,
            staged_io,
            batched_io,
            trusted_direct_final,
            lifecycle_direct_final,
            lifecycle_direct_required,
            lifecycle_direct_read,
            lifecycle_direct_read_required,
            lifecycle_device,
            cxl_map_alignment,
            cxl_direct_trace_path,
            posix_data_path,
        })
    }

    fn local_region_id(&self) -> Option<FabricRegionId> {
        if self.lifecycle_direct_final || self.lifecycle_direct_read {
            self.lifecycle_device.as_ref().and_then(|path| {
                derived_region_id_for_path(path, self.fabric_region_id, "lifecycle direct-final")
            })
        } else if self.trusted_direct_final || self.staged_io {
            self.fabric_device.as_ref().and_then(|path| {
                derived_region_id_for_path(path, self.fabric_region_id, "fabric mapping")
            })
        } else {
            None
        }
    }

    fn fabric_endpoint(&self, owner: u64) -> FabricEndpoint {
        let local_region = self.local_region_id();
        let has_local_region = local_region.is_some();
        let mut capabilities = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
        if has_local_region {
            capabilities = capabilities | FabricCapabilities::SHARED_REGION;
            if self.trusted_direct_final && self.fabric_device.is_some() {
                capabilities = capabilities | FabricCapabilities::TRUSTED_DIRECT_FINAL;
            }
            if self.lifecycle_direct_final && self.lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
            }
            if self.lifecycle_direct_read && self.lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::LIFECYCLE_DIRECT_READ;
            }
            if self.staged_io && self.fabric_device.is_some() {
                capabilities = capabilities | FabricCapabilities::STAGED_IO;
                if self.batched_io {
                    capabilities = capabilities | FabricCapabilities::BATCHED_IO;
                }
            }
        }
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: if has_local_region {
                vec![local_region.unwrap()]
            } else {
                Vec::new()
            },
            capabilities,
        }
    }
}

#[derive(Debug, Default)]
struct LifecycleOperationIdCursor {
    next: u64,
    end_exclusive: u64,
}

impl LifecycleOperationIdCursor {
    fn take(&mut self) -> Option<u64> {
        if self.next == 0 || self.next >= self.end_exclusive {
            return None;
        }
        let operation_id = self.next;
        self.next += 1;
        Some(operation_id)
    }

    fn install(&mut self, grant: LifecycleOperationIdGrant, owner: u64) -> Result<()> {
        if grant.owner != owner || grant.first == 0 || grant.count == 0 {
            return Err(Error::Io);
        }
        let end_exclusive = grant
            .first
            .checked_add(u64::from(grant.count))
            .ok_or(Error::Io)?;
        self.next = grant.first;
        self.end_exclusive = end_exclusive;
        Ok(())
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

fn env_bool_checked(name: &str, default: bool) -> Result<bool> {
    match std::env::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(Error::Invalid),
        },
        Err(_) => Ok(default),
    }
}

fn env_region_id(name: &str) -> Option<FabricRegionId> {
    let value = std::env::var(name).ok()?;
    match value.parse() {
        Ok(region) => Some(region),
        Err(error) => {
            log::warn!("badfs: ignoring invalid {}: {}", name, error);
            None
        }
    }
}

fn derived_region_id_for_path(
    path: &str,
    expected: Option<FabricRegionId>,
    label: &str,
) -> Option<FabricRegionId> {
    match FabricRegionId::derive_from_local_path(path) {
        Ok(derived) => {
            if let Some(expected) = expected {
                if expected != derived {
                    log::warn!(
                        "badfs: {} disabled because BADFS_FABRIC_REGION_ID {} does not match locally derived region {} for {}",
                        label,
                        expected,
                        derived,
                        path
                    );
                    return None;
                }
            }
            Some(derived)
        }
        Err(error) => {
            log::warn!(
                "badfs: {} disabled because region identity could not be derived from {}: {}",
                label,
                path,
                error
            );
            None
        }
    }
}

/// Process-facing POSIX operations handled by one BadFS client. Operation
/// counts include failed BadFS attempts; byte counts include successful I/O.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize)]
pub struct PosixPathStats {
    pub open_ops: u64,
    pub read_ops: u64,
    pub read_bytes: u64,
    pub write_ops: u64,
    pub write_bytes: u64,
    pub sync_ops: u64,
    pub close_ops: u64,
    pub rename_ops: u64,
    pub truncate_ops: u64,
    pub unlink_ops: u64,
}

#[derive(Debug, Default)]
struct PosixPathCounters {
    open_ops: AtomicU64,
    read_ops: AtomicU64,
    read_bytes: AtomicU64,
    write_ops: AtomicU64,
    write_bytes: AtomicU64,
    sync_ops: AtomicU64,
    close_ops: AtomicU64,
    rename_ops: AtomicU64,
    truncate_ops: AtomicU64,
    unlink_ops: AtomicU64,
}

impl PosixPathCounters {
    fn add(counter: &AtomicU64, value: u64) {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_add(value))
        });
    }

    fn record_open(&self) {
        Self::add(&self.open_ops, 1);
    }

    fn record_read(&self, result: &Result<c_long>) {
        Self::add(&self.read_ops, 1);
        if let Ok(bytes) = result {
            Self::add(
                &self.read_bytes,
                u64::try_from((*bytes).max(0)).unwrap_or(0),
            );
        }
    }

    fn record_write(&self, result: &Result<c_long>) {
        Self::add(&self.write_ops, 1);
        if let Ok(bytes) = result {
            Self::add(
                &self.write_bytes,
                u64::try_from((*bytes).max(0)).unwrap_or(0),
            );
        }
    }

    fn record_sync(&self) {
        Self::add(&self.sync_ops, 1);
    }

    fn record_close(&self) {
        Self::add(&self.close_ops, 1);
    }

    fn record_rename(&self) {
        Self::add(&self.rename_ops, 1);
    }

    fn record_truncate(&self) {
        Self::add(&self.truncate_ops, 1);
    }

    fn record_unlink(&self) {
        Self::add(&self.unlink_ops, 1);
    }

    fn snapshot(&self) -> PosixPathStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PosixPathStats {
            open_ops: load(&self.open_ops),
            read_ops: load(&self.read_ops),
            read_bytes: load(&self.read_bytes),
            write_ops: load(&self.write_ops),
            write_bytes: load(&self.write_bytes),
            sync_ops: load(&self.sync_ops),
            close_ops: load(&self.close_ops),
            rename_ops: load(&self.rename_ops),
            truncate_ops: load(&self.truncate_ops),
            unlink_ops: load(&self.unlink_ops),
        }
    }
}

pub struct BadfsClient {
    clients: Vec<BadfsServiceClient>,
    #[allow(dead_code)]
    fabric_sessions: Vec<FabricSession>,
    fabric_mappings: Vec<Option<Arc<FabricMapping>>>,
    fabric_staging_mappings: Vec<Option<Arc<FabricStagingMappings>>>,
    lifecycle_direct_devices: Vec<Option<String>>,
    lifecycle_direct_required: bool,
    lifecycle_direct_read_devices: Vec<Option<String>>,
    lifecycle_direct_read_required: bool,
    cxl_map_alignment: u64,
    cxl_direct_trace: Option<Arc<DirectMapTrace>>,
    fabric_counters: FabricPathCounters,
    posix_counters: PosixPathCounters,
    base_path: String,
    fd_table: HashmapFDTable,
    distributor: Box<dyn Distributor>,
    cred: Cred,
    owner: u64,
    txnlog: Option<Arc<TxnLog>>,
    fsync_on_close: bool,
    track_open_set: bool,
    posix_data_path: PosixDataPath,
    lifecycle_operation_ids: tokio::sync::Mutex<LifecycleOperationIdCursor>,
    lifecycle_files: tokio::sync::Mutex<HashSet<u64>>,
}

/// Client identity used by the server's lock manager and open-set. Combines
/// the host pid with a random per-process nonce so two badfs clients on the
/// same machine don't share lock state.
fn make_owner_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering as O};
    static NONCE: AtomicU64 = AtomicU64::new(0);
    let nonce = NONCE.fetch_add(1, O::Relaxed);
    let pid = std::process::id() as u64;
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    (pid << 32) ^ (t.rotate_left(7)) ^ nonce
}

impl BadfsClient {
    fn lifecycle_fd_identity_enabled(&self) -> bool {
        true
    }

    pub async fn new() -> Result<Self> {
        let config = BadfsConfig::new()?;
        let cxl_direct_trace = match config.cxl_direct_trace_path.clone() {
            Some(path) => match DirectMapTrace::new(
                path,
                config.lifecycle_direct_required || config.lifecycle_direct_read_required,
            ) {
                Ok(trace) => Some(Arc::new(trace)),
                Err(error)
                    if config.lifecycle_direct_required
                        || config.lifecycle_direct_read_required =>
                {
                    return Err(error)
                }
                Err(_) => {
                    log::warn!("badfs: direct mapping trace initialization failed");
                    None
                }
            },
            None => None,
        };
        let owner = make_owner_id();
        // Connect to every configured server, surfacing the first failure as a
        // typed error rather than panicking. The intercept crate's library
        // ctor relies on this: a misconfigured BADFS_SERVERS environment must
        // not crash the host process.
        let mut result = Vec::new();
        for server_address in &config.server_address {
            let stream = match tokio::net::TcpStream::connect(server_address).await {
                Ok(s) => s,
                Err(e) => {
                    log::warn!(
                        "badfs: cannot reach server {}: {}; declining intercept",
                        server_address,
                        e
                    );
                    return Err(Error::Errno(libc::ENETUNREACH));
                }
            };
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            result
                .push(BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn());
        }

        let local_region = config.local_region_id();
        let fabric_endpoint = config.fabric_endpoint(owner);
        let fabric_replies = futures::future::join_all(
            result
                .iter()
                .map(|client| client.connect_fabric(Self::new_context(), fabric_endpoint.clone())),
        )
        .await;
        let mut fabric_sessions = Vec::with_capacity(fabric_replies.len());
        for (server_address, session) in config.server_address.iter().zip(fabric_replies) {
            match session {
                Ok(session) => fabric_sessions.push(session),
                Err(err) => {
                    log::warn!(
                        "badfs: connect_fabric failed for {}: {:?}; declining intercept",
                        server_address,
                        err
                    );
                    return Err(Error::Errno(libc::EIO));
                }
            }
        }
        if validate_posix_data_path_sessions(config.posix_data_path, &fabric_sessions).is_err() {
            log::warn!(
                "badfs: lifecycle POSIX data path selected but the server lacks lifecycle Blob or namespace-recovery support"
            );
            return Err(Error::NotSupported);
        }

        let fabric_mappings: Vec<Option<Arc<FabricMapping>>> = fabric_sessions
            .iter()
            .map(|session| {
                trusted_mapping_spec(
                    session,
                    local_region,
                    config.fabric_device.as_deref(),
                    config.trusted_direct_final,
                )
                .and_then(|(path, size)| FabricMapping::try_open(path, size))
                .map(Arc::new)
            })
            .collect();
        let fabric_staging_mappings: Vec<Option<Arc<FabricStagingMappings>>> = fabric_sessions
            .iter()
            .map(|session| {
                staged_mapping_spec(
                    session,
                    local_region,
                    config.fabric_device.as_deref(),
                    config.staged_io,
                )
                .and_then(|(path, client_partition, server_partition)| {
                    FabricStagingMappings::try_open(path, client_partition, server_partition)
                })
                .map(Arc::new)
            })
            .collect();
        let lifecycle_direct_devices: Vec<Option<String>> = fabric_sessions
            .iter()
            .map(|session| {
                lifecycle_direct_mapping_spec(
                    session,
                    local_region,
                    config.lifecycle_device.as_deref(),
                    config.lifecycle_direct_final,
                )
                .map(str::to_owned)
            })
            .collect();
        let lifecycle_direct_read_devices: Vec<Option<String>> = fabric_sessions
            .iter()
            .map(|session| {
                lifecycle_direct_read_mapping_spec(
                    session,
                    local_region,
                    config.lifecycle_device.as_deref(),
                    config.lifecycle_direct_read,
                )
                .map(str::to_owned)
            })
            .collect();
        if config.lifecycle_direct_required
            && (lifecycle_direct_devices.len() != 1
                || lifecycle_direct_devices.iter().any(Option::is_none))
        {
            log::warn!(
                "badfs: required lifecycle direct capability was not negotiated; declining intercept"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_direct_read_required
            && (lifecycle_direct_read_devices.len() != 1
                || lifecycle_direct_read_devices.iter().any(Option::is_none))
        {
            log::warn!(
                "badfs: required lifecycle direct-read capability was not negotiated; declining intercept"
            );
            return Err(Error::NotSupported);
        }

        let distributor: Box<dyn Distributor> = match std::env::var("BADFS_DISTRIBUTOR")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "consistent" | "ring" => Box::new(ConsistentHashDistributor::with_default_replication(
                config.server_address.len(),
            )),
            _ => Box::new(SimpleHashDistributor::new(config.server_address.len())),
        };

        let txnlog =
            std::env::var("BADFS_TXN_LOG")
                .ok()
                .and_then(|path| match TxnLog::open(path.into()) {
                    Ok((log, pending)) => {
                        let log = Arc::new(log);
                        if !pending.is_empty() {
                            Self::replay_pending(
                                &result,
                                &distributor,
                                &Cred::from_current_process(),
                                &log,
                                pending,
                            );
                        }
                        Some(log)
                    }
                    Err(e) => {
                        log::warn!("could not open transaction log: {}", e);
                        None
                    }
                });

        Ok(BadfsClient {
            clients: result,
            fabric_sessions,
            fabric_mappings,
            fabric_staging_mappings,
            lifecycle_direct_devices,
            lifecycle_direct_required: config.lifecycle_direct_required,
            lifecycle_direct_read_devices,
            lifecycle_direct_read_required: config.lifecycle_direct_read_required,
            cxl_map_alignment: config.cxl_map_alignment,
            cxl_direct_trace,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            base_path: config.base_path.to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor,
            cred: Cred::from_current_process(),
            owner,
            txnlog,
            fsync_on_close: config.fsync_on_close,
            track_open_set: config.track_open_set,
            posix_data_path: config.posix_data_path,
            lifecycle_operation_ids: tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()),
            lifecycle_files: tokio::sync::Mutex::new(HashSet::new()),
        })
    }

    /// Best-effort: drive every uncommitted transaction to completion. We
    /// reuse the live client connections; if the call fails the next replay
    /// will retry. Idempotency: `remove_metadata` and `rename` both succeed
    /// silently if the source already moved.
    fn replay_pending(
        clients: &Vec<BadfsServiceClient>,
        distributor: &Box<dyn Distributor>,
        cred: &Cred,
        log: &Arc<TxnLog>,
        pending: Vec<(u64, TxnOp)>,
    ) {
        let rt = match tokio::runtime::Handle::try_current() {
            Ok(h) => h,
            Err(_) => return,
        };
        for (txn_id, op) in pending {
            let log = log.clone();
            let clients = clients.clone();
            let host = match &op {
                TxnOp::UnlinkAll { path } => distributor.locate_data(path),
                TxnOp::Rename { from, .. } => distributor.locate_data(from),
                TxnOp::RenameWithFlags { from, .. } => distributor.locate_data(from),
            };
            let cred = cred.clone();
            rt.spawn(async move {
                let mut cx = tarpc::context::current();
                cx.deadline = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
                let ok = match op {
                    TxnOp::UnlinkAll { path } => {
                        let _ = futures::future::join_all(clients.iter().map(|client| {
                            client.remove_file_block(cx, cred.clone(), path.clone())
                        }))
                        .await;
                        clients[host]
                            .remove_metadata(cx, cred.clone(), path.clone())
                            .await
                            .is_ok()
                    }
                    TxnOp::Rename { from, to } => clients[host]
                        .rename(cx, cred.clone(), from.clone(), to.clone(), 0)
                        .await
                        .is_ok(),
                    TxnOp::RenameWithFlags { from, to, flags } => clients[host]
                        .rename(cx, cred.clone(), from.clone(), to.clone(), flags)
                        .await
                        .is_ok(),
                };
                if ok {
                    let _ = log.commit(txn_id);
                }
            });
        }
    }

    fn cred(&self) -> Cred {
        self.cred.clone()
    }

    pub fn fabric_path_stats(&self) -> FabricPathStats {
        self.fabric_counters.snapshot(0, 0)
    }

    pub fn posix_path_stats(&self) -> PosixPathStats {
        self.posix_counters.snapshot()
    }

    pub async fn fabric_server_stats(&self) -> Result<Vec<FabricPathStats>> {
        let mut stats = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            stats.push(
                client
                    .fabric_stats(self.context())
                    .await
                    .map_err(|_| Error::Io)?,
            );
        }
        Ok(stats)
    }

    /// Read the authoritative lifecycle state from every configured server.
    /// This is an observation-only operation and does not perform file I/O.
    pub async fn lifecycle_audits(&self) -> Result<Vec<LifecycleAudit>> {
        let mut audits = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            audits.push(
                client
                    .lifecycle_audit(self.context())
                    .await
                    .map_err(|_| Error::Io)??,
            );
        }
        Ok(audits)
    }

    pub fn lifecycle_owner(&self) -> u64 {
        self.owner
    }

    pub async fn lifecycle_ensure_file(
        &self,
        server_id: usize,
        file_id: u64,
        name: impl Into<String>,
    ) -> Result<()> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        client
            .lifecycle_ensure_file(self.context(), file_id, name.into())
            .await
            .map_err(|_| Error::Io)??;
        Ok(())
    }

    pub async fn lifecycle_grant_operation_ids(
        &self,
        server_id: usize,
        count: u32,
    ) -> Result<LifecycleOperationIdGrant> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        client
            .lifecycle_grant_operation_ids(self.context(), count)
            .await
            .map_err(|_| Error::Io)?
    }

    async fn next_lifecycle_operation_id(&self) -> Result<u64> {
        let mut cursor = self.lifecycle_operation_ids.lock().await;
        if let Some(operation_id) = cursor.take() {
            return Ok(operation_id);
        }
        let grant = self
            .lifecycle_grant_operation_ids(0, LIFECYCLE_OPERATION_ID_BATCH)
            .await?;
        cursor.install(grant, self.owner)?;
        cursor.take().ok_or(Error::Io)
    }

    async fn ensure_lifecycle_file(&self, file_id: u64, path: &str) -> Result<()> {
        if file_id == 0 {
            return Err(Error::Io);
        }
        let mut files = self.lifecycle_files.lock().await;
        if files.contains(&file_id) {
            return Ok(());
        }
        self.lifecycle_ensure_file(0, file_id, path).await?;
        files.insert(file_id);
        Ok(())
    }

    fn trace_direct_map_event(
        &self,
        event: &str,
        op_id: u64,
        grant: LifecycleDirectGrant,
        facts: Option<DirectDeviceFacts>,
        result: &std::io::Result<()>,
    ) -> Result<()> {
        let Some(trace) = &self.cxl_direct_trace else {
            return Ok(());
        };
        let (rc, raw_errno) = match result {
            Ok(()) => (0, None),
            Err(error) => (-1, error.raw_os_error()),
        };
        trace.append(
            event,
            self.owner,
            op_id,
            None,
            grant.lease.extent_id,
            grant.lease.extent_generation,
            grant.mapping_offset,
            grant.mapping_length,
            "read_write",
            self.cxl_map_alignment,
            facts.map(|facts| facts.major),
            facts.map(|facts| facts.minor),
            facts.map(|facts| facts.file_type),
            rc,
            raw_errno,
        )
    }

    fn trace_direct_read_map_event(
        &self,
        event: &str,
        grant: LifecycleReadGrant,
        facts: Option<DirectDeviceFacts>,
        result: &std::io::Result<()>,
    ) -> Result<()> {
        let Some(trace) = &self.cxl_direct_trace else {
            return Ok(());
        };
        let (rc, raw_errno) = match result {
            Ok(()) => (0, None),
            Err(error) => (-1, error.raw_os_error()),
        };
        trace.append(
            event,
            self.owner,
            0,
            Some(grant.lease.read_lease_id),
            grant.lease.extent_id,
            grant.lease.extent_generation,
            grant.mapping_offset,
            grant.mapping_length,
            "read_only",
            self.cxl_map_alignment,
            facts.map(|facts| facts.major),
            facts.map(|facts| facts.minor),
            facts.map(|facts| facts.file_type),
            rc,
            raw_errno,
        )
    }

    fn open_lifecycle_direct_mapping(
        &self,
        path: &str,
        op_id: u64,
        grant: LifecycleDirectGrant,
    ) -> Result<(FabricRegionMapping, DirectDeviceFacts)> {
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let file = match options.open(path) {
            Ok(file) => {
                self.trace_direct_map_event("open", op_id, grant, None, &Ok(()))?;
                file
            }
            Err(error) => {
                self.trace_direct_map_event(
                    "open",
                    op_id,
                    grant,
                    None,
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                self.trace_direct_map_event(
                    "fstat",
                    op_id,
                    grant,
                    None,
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        let file_type = if metadata.file_type().is_char_device() {
            "character-device"
        } else if metadata.file_type().is_file() {
            "regular-file"
        } else {
            "other"
        };
        let facts = DirectDeviceFacts {
            major: libc::major(metadata.rdev()) as u32,
            minor: libc::minor(metadata.rdev()) as u32,
            file_type,
        };
        self.trace_direct_map_event("fstat", op_id, grant, Some(facts), &Ok(()))?;
        if self.lifecycle_direct_required && !metadata.file_type().is_char_device() {
            self.trace_direct_map_event(
                "mmap",
                op_id,
                grant,
                Some(facts),
                &Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
            )?;
            return Err(Error::Io);
        }
        let mapping = match FabricRegionMapping::open_file_aligned(
            &file,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
            self.cxl_map_alignment,
        ) {
            Ok(mapping) => mapping,
            Err(error) => {
                self.trace_direct_map_event(
                    "mmap",
                    op_id,
                    grant,
                    Some(facts),
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        self.trace_direct_map_event("mmap", op_id, grant, Some(facts), &Ok(()))?;
        Ok((mapping, facts))
    }

    fn drop_lifecycle_direct_mapping(
        &self,
        mapping: FabricRegionMapping,
        op_id: u64,
        grant: LifecycleDirectGrant,
        facts: DirectDeviceFacts,
    ) -> Result<()> {
        let result = mapping.unmap();
        self.trace_direct_map_event("drop", op_id, grant, Some(facts), &result)?;
        result.map_err(|_| Error::Io)
    }

    fn open_lifecycle_direct_read_mapping(
        &self,
        path: &str,
        grant: LifecycleReadGrant,
    ) -> Result<(FabricRegionMapping, DirectDeviceFacts)> {
        let file = match OpenOptions::new().read(true).open(path) {
            Ok(file) => {
                self.trace_direct_read_map_event("open", grant, None, &Ok(()))?;
                file
            }
            Err(error) => {
                self.trace_direct_read_map_event(
                    "open",
                    grant,
                    None,
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                self.trace_direct_read_map_event(
                    "fstat",
                    grant,
                    None,
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        let file_type = if metadata.file_type().is_char_device() {
            "character-device"
        } else if metadata.file_type().is_file() {
            "regular-file"
        } else {
            "other"
        };
        let facts = DirectDeviceFacts {
            major: libc::major(metadata.rdev()) as u32,
            minor: libc::minor(metadata.rdev()) as u32,
            file_type,
        };
        self.trace_direct_read_map_event("fstat", grant, Some(facts), &Ok(()))?;
        if self.lifecycle_direct_read_required && !metadata.file_type().is_char_device() {
            self.trace_direct_read_map_event(
                "mmap",
                grant,
                Some(facts),
                &Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
            )?;
            return Err(Error::Io);
        }
        let mapping = match FabricRegionMapping::open_file_aligned(
            &file,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadOnly,
            self.cxl_map_alignment,
        ) {
            Ok(mapping) => mapping,
            Err(error) => {
                self.trace_direct_read_map_event(
                    "mmap",
                    grant,
                    Some(facts),
                    &Err(std::io::Error::from_raw_os_error(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    )),
                )?;
                return Err(Error::Io);
            }
        };
        self.trace_direct_read_map_event("mmap", grant, Some(facts), &Ok(()))?;
        Ok((mapping, facts))
    }

    fn drop_lifecycle_direct_read_mapping(
        &self,
        mapping: FabricRegionMapping,
        grant: LifecycleReadGrant,
        facts: DirectDeviceFacts,
    ) -> Result<()> {
        let result = mapping.unmap();
        self.trace_direct_read_map_event("drop", grant, Some(facts), &result)?;
        result.map_err(|_| Error::Io)
    }

    pub async fn lifecycle_range_generation(
        &self,
        server_id: usize,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<u64> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        client
            .lifecycle_range_generation(self.context(), file_id, range)
            .await
            .map_err(|_| Error::Io)?
    }

    /// Execute the opt-in direct-final lifecycle write. Only the unpublished
    /// candidate grant is mapped. Mapping/capability absence either fails
    /// closed or, when policy allows it, falls back to lifecycle Blob on the
    /// same lease; it never reaches the legacy in-place handle.
    #[allow(clippy::too_many_arguments)]
    pub async fn lifecycle_write_direct(
        &self,
        server_id: usize,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        precondition: LifecycleWritePrecondition,
        dirty_offset: u32,
        data: &[u8],
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult> {
        let dirty_length = u32::try_from(data.len()).map_err(|_| Error::Invalid)?;
        if data.is_empty()
            || dirty_offset
                .checked_add(dirty_length)
                .filter(|end| *end <= range.length)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let session = self
            .fabric_sessions
            .get(server_id)
            .cloned()
            .ok_or(Error::Invalid)?;
        let local_device = self
            .lifecycle_direct_devices
            .get(server_id)
            .and_then(Clone::clone);
        if self.lifecycle_direct_required
            && (!session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
                || local_device.is_none())
        {
            return Err(Error::Io);
        }
        let request = LifecycleReserveRequest {
            op_id,
            owner: self.owner,
            file_id,
            range,
            precondition,
            failpoint: failpoint.clone(),
        };

        let mut result = client
            .lifecycle_reserve(self.context(), request)
            .await
            .map_err(|_| Error::Io)??;
        if result.status.is_terminal() {
            return Ok(result);
        }
        let lease = result.lease().ok_or(Error::Io)?;
        result = client
            .lifecycle_prepare(self.context(), lease, failpoint.clone())
            .await
            .map_err(|_| Error::Io)??;
        if result.status.is_terminal() {
            return Ok(result);
        }

        let mut stored_direct = None;
        if session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
        {
            if let Some(path) = local_device.as_deref() {
                match client
                    .lifecycle_direct_grant(self.context(), lease)
                    .await
                    .map_err(|_| Error::Io)?
                {
                    Ok(grant) => {
                        if grant.lease != lease
                            || Some(grant.region_id) != session.selected_region
                            || grant.data_length != range.length
                            || grant.mapping_length < u64::from(grant.data_length)
                            || !grant.mapping_offset.is_multiple_of(self.cxl_map_alignment)
                            || !grant.mapping_length.is_multiple_of(self.cxl_map_alignment)
                            || grant
                                .mapping_offset
                                .checked_add(grant.mapping_length)
                                .filter(|end| *end <= session.region_size)
                                .is_none()
                        {
                            return Err(Error::Io);
                        }
                        match self.open_lifecycle_direct_mapping(path, op_id, grant) {
                            Ok((mapping, facts)) => {
                                let write_offset = grant
                                    .mapping_offset
                                    .checked_add(u64::from(dirty_offset))
                                    .ok_or(Error::Invalid)?;
                                mapping.write(write_offset, data).map_err(|_| Error::Io)?;
                                let full = mapping
                                    .read(grant.mapping_offset, grant.data_length as usize)
                                    .map_err(|_| Error::Io)?;
                                let checksum = fabric_checksum(&full);
                                // Drop is the trusted software fence required by
                                // the direct-final contract. No writable mapping
                                // is held across the seal RPC.
                                self.drop_lifecycle_direct_mapping(mapping, op_id, grant, facts)?;
                                let direct = client
                                    .lifecycle_store_direct(
                                        self.context(),
                                        lease,
                                        dirty_offset,
                                        dirty_length,
                                        checksum,
                                        failpoint.clone(),
                                    )
                                    .await
                                    .map_err(|_| Error::Io)??;
                                self.fabric_counters.record_data(
                                    FabricDataPath::TrustedDirect,
                                    FabricIoDirection::Write,
                                    data.len(),
                                );
                                stored_direct = Some(direct);
                            }
                            Err(error) if self.lifecycle_direct_required => return Err(error),
                            Err(_) => {}
                        }
                    }
                    Err(Error::NotSupported) if !self.lifecycle_direct_required => {}
                    Err(error) => return Err(error),
                }
            }
        }

        if stored_direct.is_none() && self.lifecycle_direct_required {
            return Err(Error::Io);
        }

        result = match stored_direct {
            Some(result) => result,
            None => {
                let result = client
                    .lifecycle_store_blob(
                        self.context(),
                        lease,
                        dirty_offset,
                        Blob::new(data.to_vec()),
                        failpoint.clone(),
                    )
                    .await
                    .map_err(|_| Error::Io)??;
                self.fabric_counters.record_data(
                    FabricDataPath::RpcBlob,
                    FabricIoDirection::Write,
                    data.len(),
                );
                result
            }
        };
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = client
            .lifecycle_persist(self.context(), lease, failpoint.clone())
            .await
            .map_err(|_| Error::Io)??;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = client
            .lifecycle_commit(self.context(), lease, result.checksum, failpoint.clone())
            .await
            .map_err(|_| Error::Io)??;
        if result.status.is_terminal() {
            return Ok(result);
        }
        let publish = client
            .lifecycle_publish(self.context(), lease, failpoint)
            .await;
        match publish {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => match client.lifecycle_status(self.context(), op_id).await {
                Ok(Ok(status))
                    if status.status
                        == badfs_common::lifecycle::LifecycleOperationStatus::Success =>
                {
                    Ok(status)
                }
                _ => Err(error),
            },
            Err(_) => match client.lifecycle_status(self.context(), op_id).await {
                Ok(Ok(status))
                    if status.status
                        == badfs_common::lifecycle::LifecycleOperationStatus::Success =>
                {
                    Ok(status)
                }
                _ => Err(Error::Io),
            },
        }
    }

    /// Best-effort graceful release. A server-side connection guard also
    /// quarantines uncertain staging leases if the process disappears.
    pub async fn shutdown(&self) {
        let owner = self.owner;
        let _ = futures::future::join_all(
            self.clients
                .iter()
                .map(|client| client.release_owner(self.context(), owner)),
        )
        .await;
    }

    fn fabric_mapping_for(
        &self,
        client_id: usize,
        handle: &FabricBlockHandle,
    ) -> Option<Arc<FabricMapping>> {
        if handle.kind != FabricKind::Cxl {
            return None;
        }
        self.fabric_mappings.get(client_id).and_then(|m| m.clone())
    }

    fn new_context() -> tarpc::context::Context {
        let mut cx = tarpc::context::current();
        cx.deadline = SystemTime::now() + Duration::from_secs(3600);
        cx
    }

    fn context(&self) -> tarpc::context::Context {
        Self::new_context()
    }

    fn get_inner_path<'a>(&self, path: &'a str) -> Option<&'a str> {
        let mut inner = path.strip_prefix(&self.base_path)?;
        if !inner.is_empty() && !inner.starts_with('/') {
            return None;
        }
        // Strip a trailing slash so the path used as a server-side key and the
        // path passed through get_parent_path agrees regardless of whether the
        // caller wrote "/dir" or "/dir/".
        while inner.len() > 1 && inner.ends_with('/') {
            inner = &inner[..inner.len() - 1];
        }
        // Map empty (caller path == base path exactly) to "/" so the server's
        // root metadata is referenced.
        if inner.is_empty() {
            inner = "/";
        }
        Some(inner)
    }

    fn convert_cstr_to_path_at(&self, dirfd: c_long, path: *const c_char) -> Result<String> {
        let path = unsafe { CStr::from_ptr(path).to_str().map_err(|_| ForwardToKernel)? };
        if path.starts_with('/') {
            return self
                .get_inner_path(path)
                .map(Self::normalize_inner_path)
                .ok_or(Error::ForwardToKernel);
        }
        if dirfd == libc::AT_FDCWD as c_long {
            return Err(Error::ForwardToKernel);
        }
        let dir = self.fd_table.get(dirfd).ok_or(Error::ForwardToKernel)?;
        let base = dir.access_ref(|file| file.path().to_owned());
        if path.is_empty() {
            return Ok(base);
        }
        let rel = path.trim_start_matches('/');
        let combined = if base == "/" {
            format!("/{}", rel)
        } else {
            format!("{}/{}", base.trim_end_matches('/'), rel)
        };
        Ok(Self::normalize_inner_path(&combined))
    }

    fn normalize_inner_path(path: &str) -> String {
        let mut parts = Vec::new();
        for part in path.split('/') {
            match part {
                "" | "." => {}
                ".." => {
                    parts.pop();
                }
                _ => parts.push(part),
            }
        }
        if parts.is_empty() {
            "/".to_owned()
        } else {
            format!("/{}", parts.join("/"))
        }
    }

    fn resolve_symlink_target(link_path: &str, target: &str) -> String {
        if target.starts_with('/') {
            return Self::normalize_inner_path(target);
        }
        let parent = link_path
            .rfind('/')
            .map(|index| if index == 0 { "/" } else { &link_path[..index] })
            .unwrap_or("/");
        let combined = if parent == "/" {
            format!("/{target}")
        } else {
            format!("{parent}/{target}")
        };
        Self::normalize_inner_path(&combined)
    }

    fn is_syscall(num: c_long, syscall: Option<c_long>) -> bool {
        syscall.map(|syscall| syscall == num).unwrap_or(false)
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_open() -> Option<c_long> {
        Some(libc::SYS_open as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_open() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_creat() -> Option<c_long> {
        Some(libc::SYS_creat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_creat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_unlink() -> Option<c_long> {
        Some(libc::SYS_unlink as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_unlink() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_rmdir() -> Option<c_long> {
        Some(libc::SYS_rmdir as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_rmdir() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_mkdir() -> Option<c_long> {
        Some(libc::SYS_mkdir as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_mkdir() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_stat() -> Option<c_long> {
        Some(libc::SYS_stat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_stat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_lstat() -> Option<c_long> {
        Some(libc::SYS_lstat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_lstat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_fstat() -> Option<c_long> {
        Some(libc::SYS_fstat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_fstat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_access() -> Option<c_long> {
        Some(libc::SYS_access as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_access() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_readlink() -> Option<c_long> {
        Some(libc::SYS_readlink as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_readlink() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_link() -> Option<c_long> {
        Some(libc::SYS_link as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_link() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_symlink() -> Option<c_long> {
        Some(libc::SYS_symlink as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_symlink() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_getdents() -> Option<c_long> {
        Some(libc::SYS_getdents as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_getdents() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_rename() -> Option<c_long> {
        Some(libc::SYS_rename as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_rename() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn sys_renameat() -> Option<c_long> {
        Some(libc::SYS_renameat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn sys_renameat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_truncate() -> Option<c_long> {
        Some(libc::SYS_truncate as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_truncate() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_chmod() -> Option<c_long> {
        Some(libc::SYS_chmod as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_chmod() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_chown() -> Option<c_long> {
        Some(libc::SYS_chown as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_chown() -> Option<c_long> {
        None
    }

    pub async fn syscall(
        &self,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        _a5: c_long,
    ) -> Result<c_long> {
        if Self::is_syscall(num, Self::legacy_sys_open()) {
            return self
                .open_at(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_openat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.open_at(&path, a2 as _, a3 as _).await;
        }
        if num == libc::SYS_close as c_long {
            return self.close(a0 as _).await;
        }
        if num == libc::SYS_read as c_long {
            return self.read_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_write as c_long {
            return self.write_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_pread64 as c_long {
            return self.pread_by_fd(a0 as _, a1 as _, a2 as _, a3 as _).await;
        }
        if num == libc::SYS_pwrite64 as c_long {
            return self.pwrite_by_fd(a0 as _, a1 as _, a2 as _, a3 as _).await;
        }
        if num == libc::SYS_readv as c_long {
            return self.readv_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_writev as c_long {
            return self.writev_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_dup as c_long {
            return self.dup(a0 as _);
        }
        if num == libc::SYS_dup3 as c_long {
            return self.dup3(a0 as _, a1 as _);
        }
        if Self::is_syscall(num, Self::legacy_sys_creat()) {
            return self
                .open_at(
                    self.convert_cstr_to_path(a0 as _)?,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
                    a1 as _,
                )
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_unlink()) {
            return self.unlink_at(self.convert_cstr_to_path(a0 as _)?).await;
        }
        if num == libc::SYS_unlinkat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.unlink_at(&path).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_rmdir()) {
            return self.unlink_at(self.convert_cstr_to_path(a0 as _)?).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_mkdir()) {
            return self
                .mkdir(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_mkdirat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.mkdir(&path, a2 as _).await;
        }
        if num == libc::SYS_lseek as c_long {
            return self.lseek(a0 as _, a1 as _, a2 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_stat()) {
            return self
                .stat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_lstat()) {
            return self
                .fstatat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_fstat()) {
            return self.fstat_by_fd(a0 as _, a1 as _).await;
        }
        if num == libc::SYS_newfstatat as c_long {
            let raw_path = unsafe {
                CStr::from_ptr(a1 as *const c_char)
                    .to_str()
                    .map_err(|_| ForwardToKernel)?
            };
            if raw_path.is_empty() && (a3 as c_int & libc::AT_EMPTY_PATH) != 0 {
                return self.fstat_by_fd(a0 as _, a2 as _).await;
            }
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.fstatat(&path, a2 as _).await;
        }
        if num == libc::SYS_statx as c_long {
            return self
                .statx_at(a0 as _, a1 as _, a2 as _, a3 as _, a4 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_access()) {
            return self
                .faccessat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_faccessat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.faccessat(&path, a2 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_getdents())
            || num == libc::SYS_getdents64 as c_long
        {
            return self.getdents64(a0 as _, a1 as _, a2 as _);
        }
        if Self::is_syscall(num, Self::legacy_sys_link()) {
            return self
                .link(
                    self.convert_cstr_to_path(a0 as _)?,
                    self.convert_cstr_to_path(a1 as _)?,
                )
                .await;
        }
        if num == libc::SYS_linkat as c_long {
            if a4 != 0 {
                return Err(Error::NotSupported);
            }
            let existing = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            let new_path = self.convert_cstr_to_path_at(a2 as _, a3 as _)?;
            return self.link(&existing, &new_path).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_symlink()) {
            let target = unsafe {
                CStr::from_ptr(a0 as *const c_char)
                    .to_str()
                    .map_err(|_| ForwardToKernel)?
                    .to_owned()
            };
            let path = self.convert_cstr_to_path(a1 as _)?.to_owned();
            return self.symlink(&target, &path).await;
        }
        if num == libc::SYS_symlinkat as c_long {
            let target = unsafe {
                CStr::from_ptr(a0 as *const c_char)
                    .to_str()
                    .map_err(|_| ForwardToKernel)?
                    .to_owned()
            };
            let path = self.convert_cstr_to_path_at(a1 as _, a2 as _)?;
            return self.symlink(&target, &path).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_readlink()) {
            return self
                .readlinkat(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_readlinkat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.readlinkat(&path, a2 as _, a3 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_rename()) {
            return self
                .rename(
                    self.convert_cstr_to_path(a0 as _)?,
                    self.convert_cstr_to_path(a1 as _)?,
                    0,
                )
                .await;
        }
        if Self::is_syscall(num, Self::sys_renameat()) {
            let from = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            let to = self.convert_cstr_to_path_at(a2 as _, a3 as _)?;
            return self.rename(&from, &to, 0).await;
        }
        if num == libc::SYS_renameat2 as c_long {
            let from = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            let to = self.convert_cstr_to_path_at(a2 as _, a3 as _)?;
            return self.rename(&from, &to, a4 as u32).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_truncate()) {
            return self
                .truncate(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_ftruncate as c_long {
            return self.ftruncate(a0 as _, a1 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_chmod()) {
            return self
                .chmod(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_fchmod as c_long {
            return self.fchmod(a0 as _, a1 as _).await;
        }
        if num == libc::SYS_fchmodat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.chmod(&path, a2 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_chown()) {
            return self
                .chown(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_fchown as c_long {
            return self.fchown(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_fchownat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.chown(&path, a2 as _, a3 as _).await;
        }
        if num == libc::SYS_utimensat as c_long {
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return self.utimensat(&path, a2 as _).await;
        }
        if num == libc::SYS_fsync as c_long || num == libc::SYS_fdatasync as c_long {
            return self.fsync(a0 as _).await;
        }
        if num == libc::SYS_flock as c_long {
            return self.flock(a0 as _, a1 as _).await;
        }
        if num == libc::SYS_fcntl as c_long {
            return self.fcntl(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_statfs as c_long {
            return self
                .statfs(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_fstatfs as c_long {
            return self.fstatfs(a0 as _, a1 as _).await;
        }
        Err(Error::ForwardToKernel)
    }

    async fn statfs(&self, _path: &str, buf: *mut libc::statfs) -> Result<c_long> {
        let s = self.clients[0]
            .statfs(self.context())
            .await
            .map_err(|_| Error::Io)?;
        unsafe {
            let mut tgt = std::mem::zeroed::<libc::statfs>();
            tgt.f_bsize = s.block_size as _;
            tgt.f_blocks = s.blocks;
            tgt.f_bfree = s.bfree;
            tgt.f_bavail = s.bavail;
            tgt.f_files = s.files;
            tgt.f_ffree = s.ffree;
            tgt.f_namelen = s.max_name_len as _;
            std::ptr::write(buf, tgt);
        }
        Ok(0)
    }

    async fn fstatfs(&self, fd: c_long, buf: *mut libc::statfs) -> Result<c_long> {
        let _ = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        self.statfs("/", buf).await
    }

    async fn flock(&self, fd: c_long, op: c_int) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        let host = self.distributor.locate_data(&path);
        let nonblock = (op & libc::LOCK_NB) != 0;
        let kind = match op & !libc::LOCK_NB {
            libc::LOCK_SH => LockKind::Shared,
            libc::LOCK_EX => LockKind::Exclusive,
            libc::LOCK_UN => LockKind::Unlock,
            _ => return Err(Error::Invalid),
        };
        self.clients[host]
            .lock_acquire(
                self.context(),
                self.cred(),
                self.owner,
                path,
                kind,
                LockScope::Whole,
                nonblock,
            )
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fcntl(&self, fd: c_long, cmd: c_int, arg: c_long) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        match cmd {
            libc::F_SETLK | libc::F_SETLKW | libc::F_GETLK => {}
            libc::F_GETFD => return Ok(0),
            libc::F_SETFD => return Ok(0),
            libc::F_GETFL => return Ok(file.access_ref(|f| f.flags() as c_long)),
            libc::F_SETFL => {
                file.access_mut(|f| f.set_flags(arg as i32));
                return Ok(0);
            }
            _ => return Err(Error::ForwardToKernel),
        }
        let path = file.access_ref(|f| f.path().to_owned());
        let host = self.distributor.locate_data(&path);
        let lock_ptr = arg as *mut libc::flock;
        let mut lock = unsafe { std::ptr::read_unaligned(lock_ptr) };
        let kind = match lock.l_type as i32 {
            x if x == libc::F_RDLCK as i32 => LockKind::Shared,
            x if x == libc::F_WRLCK as i32 => LockKind::Exclusive,
            x if x == libc::F_UNLCK as i32 => LockKind::Unlock,
            _ => return Err(Error::Invalid),
        };
        let start = lock.l_start as u64;
        let end = if lock.l_len == 0 {
            u64::MAX
        } else {
            start.saturating_add(lock.l_len as u64)
        };
        let scope = LockScope::Range { start, end };
        match cmd {
            libc::F_SETLK | libc::F_SETLKW => {
                let nonblock = cmd == libc::F_SETLK;
                self.clients[host]
                    .lock_acquire(
                        self.context(),
                        self.cred(),
                        self.owner,
                        path,
                        kind,
                        scope,
                        nonblock,
                    )
                    .await
                    .unwrap()?;
                Ok(0)
            }
            libc::F_GETLK => {
                let conflict = self.clients[host]
                    .lock_probe(self.context(), self.cred(), self.owner, path, kind, scope)
                    .await
                    .unwrap()?;
                match conflict {
                    None => {
                        lock.l_type = libc::F_UNLCK as _;
                    }
                    Some((k, s, _owner)) => {
                        lock.l_type = match k {
                            LockKind::Shared => libc::F_RDLCK as _,
                            LockKind::Exclusive => libc::F_WRLCK as _,
                            LockKind::Unlock => libc::F_UNLCK as _,
                        };
                        match s {
                            LockScope::Whole => {
                                lock.l_start = 0;
                                lock.l_len = 0;
                            }
                            LockScope::Range { start, end } => {
                                lock.l_start = start as _;
                                lock.l_len = if end == u64::MAX {
                                    0
                                } else {
                                    (end - start) as _
                                };
                            }
                        }
                    }
                }
                unsafe {
                    std::ptr::write_unaligned(lock_ptr, lock);
                }
                Ok(0)
            }
            _ => unreachable!(),
        }
    }

    async fn rename(&self, from: &str, to: &str, flags: u32) -> Result<c_long> {
        self.posix_counters.record_rename();
        let host = self.distributor.locate_data(from);
        if host != self.distributor.locate_data(to) {
            return Err(Error::Errno(libc::EXDEV));
        }
        let txn_id = self.txnlog.as_ref().and_then(|log| {
            let op = if flags == 0 {
                TxnOp::Rename {
                    from: from.into(),
                    to: to.into(),
                }
            } else {
                TxnOp::RenameWithFlags {
                    from: from.into(),
                    to: to.into(),
                    flags,
                }
            };
            log.begin(op).ok()
        });
        self.clients[host]
            .rename(self.context(), self.cred(), from.into(), to.into(), flags)
            .await
            .unwrap()?;
        for (index, client) in self.clients.iter().enumerate() {
            if index == host {
                continue;
            }
            client
                .rename_file_layout(self.context(), from.into(), to.into(), flags)
                .await
                .map_err(|_| Error::Io)??;
        }
        self.fd_table
            .rewrite_paths_after_rename(from, to, flags & 2 != 0);
        if let (Some(log), Some(id)) = (&self.txnlog, txn_id) {
            let _ = log.commit(id);
        }
        Ok(0)
    }

    async fn link(&self, existing: &str, new_path: &str) -> Result<c_long> {
        let host = self.distributor.locate_data(existing);
        if host != self.distributor.locate_data(new_path) {
            return Err(Error::Errno(libc::EXDEV));
        }
        self.clients[host]
            .link(
                self.context(),
                self.cred(),
                existing.into(),
                new_path.into(),
            )
            .await
            .map_err(|_| Error::Io)??;
        for (index, client) in self.clients.iter().enumerate() {
            if index == host {
                continue;
            }
            client
                .link_file_layout(self.context(), existing.into(), new_path.into())
                .await
                .map_err(|_| Error::Io)??;
        }
        Ok(0)
    }

    async fn symlink(&self, target: &str, path: &str) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .symlink(self.context(), self.cred(), target.into(), path.into())
            .await
            .map_err(|_| Error::Io)??;
        for (index, client) in self.clients.iter().enumerate() {
            if index == host {
                continue;
            }
            client
                .ensure_file_layout(self.context(), path.into())
                .await
                .map_err(|_| Error::Io)??;
        }
        Ok(0)
    }

    async fn truncate(&self, path: &str, new_size: i64) -> Result<c_long> {
        self.posix_counters.record_truncate();
        if new_size < 0 {
            return Err(Error::Invalid);
        }
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .truncate(self.context(), self.cred(), path.into(), new_size as usize)
            .await
            .map_err(|_| Error::Io)??;
        for (index, client) in self.clients.iter().enumerate() {
            if index == host {
                continue;
            }
            client
                .truncate_file_layout(self.context(), path.into(), new_size as usize)
                .await
                .map_err(|_| Error::Io)??;
        }
        Ok(0)
    }

    async fn ftruncate(&self, fd: c_long, new_size: i64) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.truncate(&path, new_size).await
    }

    async fn chmod(&self, path: &str, mode: mode_t) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .chmod(self.context(), self.cred(), path.into(), mode as u32)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fchmod(&self, fd: c_long, mode: mode_t) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.chmod(&path, mode).await
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .chown(self.context(), self.cred(), path.into(), uid, gid)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fchown(&self, fd: c_long, uid: u32, gid: u32) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.chown(&path, uid, gid).await
    }

    async fn utimensat(&self, path: &str, times_ptr: *const libc::timespec) -> Result<c_long> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let (atime, mtime) = if times_ptr.is_null() {
            (now, now)
        } else {
            unsafe {
                let times = std::slice::from_raw_parts(times_ptr, 2);
                (times[0].tv_sec as i64, times[1].tv_sec as i64)
            }
        };
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .utimens(self.context(), self.cred(), path.into(), atime, mtime)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fsync(&self, fd: c_long) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        self.posix_counters.record_sync();
        let (path, dirty_size, identity) =
            file.access_ref(|f| (f.path().to_owned(), f.dirty_size(), f.identity()));
        let host = self.distributor.locate_data(&path);
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        if let Some(file_size) = dirty_size {
            if lifecycle_fd_identity {
                let identity = identity.ok_or(Error::NotFound)?;
                self.update_lifecycle_visible_size_by_file_id(identity.file_id, file_size)
                    .await?;
            } else {
                self.clients[host]
                    .update_file_metadata_size(self.context(), self.cred(), path.clone(), file_size)
                    .await
                    .map_err(|_| Error::Io)??;
            }
        }
        if lifecycle_fd_identity {
            if let Some(identity) = identity {
                self.clients[0]
                    .lifecycle_file_info(self.context(), identity.file_id)
                    .await
                    .map_err(|_| Error::Io)??;
            }
            return Ok(0);
        }
        self.clients[host]
            .fsync(self.context(), self.cred(), path)
            .await
            .map_err(|_| Error::Io)??;
        Ok(0)
    }

    async fn mkdir(&self, path: &str, mode: mode_t) -> Result<c_long> {
        self.mknod(path, mode | libc::S_IFDIR).await?;
        Ok(0)
    }
    async fn lseek(&self, fd: c_long, offset: i64, whence: u64) -> Result<c_long> {
        let fd = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        let (metadata_host_id, file_path) = fd.access_ref(|file| {
            (
                self.distributor.locate_data(file.path()),
                file.path().to_owned(),
            )
        });
        // SEEK_END needs the current file size; if metadata isn't available
        // (raced unlink, server unreachable) we fall back to size 0 rather
        // than panicking and crashing the calling process.
        let end_size = match self.clients[metadata_host_id]
            .read_metadata(self.context(), file_path)
            .await
        {
            Ok(Some(m)) => m.size,
            _ => 0,
        };
        let new_offset = fd.access_mut(|file| -> Result<usize> {
            match whence as _ {
                libc::SEEK_SET => {
                    if offset < 0 {
                        return Err(Error::Invalid);
                    }
                    file.set_offset(offset as usize);
                }
                libc::SEEK_CUR => file.add_offset(offset as isize),
                libc::SEEK_END => {
                    let new = (end_size as i64 + offset).max(0) as usize;
                    file.set_offset(new);
                }
                _ => return Err(Error::Invalid),
            }
            Ok(file.offset())
        })?;
        Ok(new_offset as c_long)
    }

    async fn stat(&self, path: &str, buf: *mut libc::stat) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn close(&self, fd: c_long) -> Result<c_long> {
        let fd_wrapper = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        self.posix_counters.record_close();
        let (is_file, dirty_size, metadata_host_id, file_path, identity) =
            fd_wrapper.access_ref(|file| {
                (
                    {
                        match file {
                            SomethingOpen::OpenFile(_) => true,
                            SomethingOpen::OpenDir(_) => false,
                        }
                    },
                    file.dirty_size(),
                    self.distributor.locate_data(file.path()),
                    file.path().to_owned(),
                    file.identity(),
                )
            });
        let mut close_error = None;
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        if is_file {
            if let Some(file_size) = dirty_size {
                if lifecycle_fd_identity {
                    let result = match identity {
                        Some(identity) => {
                            self.update_lifecycle_visible_size_by_file_id(
                                identity.file_id,
                                file_size,
                            )
                            .await
                        }
                        None => Err(Error::NotFound),
                    };
                    if let Err(error) = result {
                        close_error = Some(error);
                    }
                } else {
                    let result = self.clients[metadata_host_id]
                        .update_file_metadata_size(
                            self.context(),
                            self.cred(),
                            file_path.clone(),
                            file_size,
                        )
                        .await;
                    if self.posix_data_path == PosixDataPath::Lifecycle {
                        close_error = match result {
                            Ok(Ok(())) => close_error,
                            Ok(Err(error)) => Some(error),
                            Err(_) => Some(Error::Io),
                        };
                    }
                }
            }
            if self.fsync_on_close {
                if lifecycle_fd_identity {
                    if let Some(identity) = identity {
                        let result = self.clients[0]
                            .lifecycle_file_info(self.context(), identity.file_id)
                            .await;
                        close_error = match result {
                            Ok(Ok(_)) => close_error,
                            Ok(Err(error)) => Some(error),
                            Err(_) => Some(Error::Io),
                        };
                    }
                } else {
                    let result = self.clients[metadata_host_id]
                        .fsync(self.context(), self.cred(), file_path.clone())
                        .await;
                    if self.posix_data_path == PosixDataPath::Lifecycle {
                        close_error = match result {
                            Ok(Ok(())) => close_error,
                            Ok(Err(error)) => Some(error),
                            Err(_) => Some(Error::Io),
                        };
                    }
                }
            }
            if self.track_open_set {
                // Notify every server we are no longer holding the fd open so the
                // open-set / lock manager can free unlink-deferred state.
                let cred = self.cred();
                let owner = self.owner;
                let _ = futures::future::join_all(self.clients.iter().map(|c| {
                    c.close_path(self.context(), cred.clone(), owner, fd, file_path.clone())
                }))
                .await;
            }
        }
        self.fd_table.remove(fd);
        match close_error {
            Some(error) => Err(error),
            None => Ok(0),
        }
    }

    async fn open_at(&self, path: &str, flags: c_int, mode: mode_t) -> Result<c_long> {
        self.posix_counters.record_open();
        let mut path = path.to_owned();
        let mut symlink_count = 0usize;
        let result: Option<Metadata> = loop {
            let client = &self.clients[self.distributor.locate_data(&path)];
            let metadata = client
                .read_metadata(self.context(), path.clone())
                .await
                .map_err(|_| Error::Io)?;
            match metadata {
                Some(metadata) if metadata.get_file_type() == FileType::Symlink => {
                    symlink_count += 1;
                    if symlink_count > 40 {
                        return Err(Error::Errno(libc::ELOOP));
                    }
                    if flags & libc::O_CREAT != 0 && flags & libc::O_EXCL != 0 {
                        return Err(Error::Exists);
                    }
                    if flags & libc::O_NOFOLLOW != 0 {
                        return Err(Error::Errno(libc::ELOOP));
                    }
                    let target = client
                        .readlink(self.context(), path.clone())
                        .await
                        .map_err(|_| Error::Io)??;
                    path = Self::resolve_symlink_target(&path, &target);
                    if path.len() > libc::PATH_MAX as usize {
                        return Err(Error::Errno(libc::ENAMETOOLONG));
                    }
                }
                other => break other,
            }
        };
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        return match result {
            None => {
                let _metadata = Metadata::new_file(mode, self.cred.uid, self.cred.gid, time);
                if flags & libc::O_CREAT == 0 {
                    return Err(Error::NotFound);
                }
                self.mknod(&path, mode | libc::S_IFREG).await?;
                let identity = if self.posix_data_path == PosixDataPath::Lifecycle {
                    let host = self.distributor.locate_data(&path);
                    let metadata = self.clients[host]
                        .read_metadata(self.context(), path.to_owned())
                        .await
                        .map_err(|_| Error::Io)?
                        .ok_or(Error::NotFound)?;
                    Some(OpenFileIdentity {
                        file_id: metadata.ino,
                        visible_size: metadata.size,
                    })
                } else {
                    None
                };
                let fd = self
                    .fd_table
                    .add(SomethingOpen::OpenFile(OpenFile::new_with_identity(
                        &path, flags, identity,
                    )));
                if self.track_open_set {
                    let cred = self.cred();
                    let owner = self.owner;
                    let _ = futures::future::join_all(self.clients.iter().map(|c| {
                        c.open_path(self.context(), cred.clone(), owner, fd, path.clone())
                    }))
                    .await;
                }
                Ok(fd)
            }
            Some(metadata) => {
                let open = match metadata.get_file_type() {
                    FileType::Regular => {
                        if flags & libc::O_TRUNC != 0 && (flags & libc::O_ACCMODE) != libc::O_RDONLY
                        {
                            self.truncate(&path, 0).await?;
                        }
                        let visible_size = if flags & libc::O_TRUNC != 0
                            && (flags & libc::O_ACCMODE) != libc::O_RDONLY
                        {
                            0
                        } else {
                            metadata.size
                        };
                        let identity = (self.posix_data_path == PosixDataPath::Lifecycle)
                            .then_some(OpenFileIdentity {
                                file_id: metadata.ino,
                                visible_size,
                            });
                        SomethingOpen::OpenFile(OpenFile::new_with_identity(&path, flags, identity))
                    }
                    FileType::Directory => {
                        let results = futures::future::join_all(
                            self.clients
                                .iter()
                                .map(|client| client.read_dirents(self.context(), path.clone())),
                        )
                        .await;
                        let mut dirents = DirEntries::new();
                        let mut seen = HashSet::new();
                        for result in results {
                            let blob = result.map_err(|_| Error::Io)?;
                            let tmp: Vec<u8> = blob.into();
                            dirents.extend_from_encoded_unique(tmp, &mut seen);
                        }
                        SomethingOpen::OpenDir(OpenDir::new(&path, flags, dirents))
                    }
                    FileType::Symlink => unreachable!("symlinks are resolved before open"),
                };
                let fd = self.fd_table.add(open);
                if self.track_open_set {
                    // Record open on every server so unlink-while-open works
                    // regardless of which server stripes the data.
                    let cred = self.cred();
                    let owner = self.owner;
                    let _ = futures::future::join_all(self.clients.iter().map(|c| {
                        c.open_path(self.context(), cred.clone(), owner, fd, path.clone())
                    }))
                    .await;
                }
                Ok(fd)
            }
        };
    }

    async fn mknod(&self, path: &str, mode: mode_t) -> Result<()> {
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        let is_dir = mode & libc::S_IFDIR != 0;
        let metadata = if is_dir {
            Metadata::new_dir(mode & 0o7777, self.cred.uid, self.cred.gid, time)
        } else {
            let mut m = Metadata::new_file(mode & 0o7777, self.cred.uid, self.cred.gid, time);
            m.mode = mode;
            m
        };
        if is_dir {
            // Directories must live on every server so that file creates
            // hashed onto any server can find their parent directory locally.
            // EEXIST from a peer that already heard the create is fine.
            let cred = self.cred();
            let results = futures::future::join_all(self.clients.iter().map(|client| {
                client.create_metadata(self.context(), cred.clone(), path.into(), metadata.clone())
            }))
            .await;
            for r in results {
                match r {
                    Ok(Ok(())) => {}
                    Ok(Err(Error::Exists)) => {}
                    Ok(Err(e)) => return Err(e),
                    Err(_) => return Err(Error::Io),
                }
            }
        } else {
            let host = self.distributor.locate_data(path);
            self.clients[host]
                .create_metadata(self.context(), self.cred(), path.into(), metadata)
                .await
                .map_err(|_| Error::Io)?
                .or_else(|e| {
                    if matches!(e, Error::Exists) {
                        Ok(())
                    } else {
                        Err(e)
                    }
                })?;
        }
        if self.posix_data_path == PosixDataPath::Lifecycle {
            if !is_dir {
                let host = self.distributor.locate_data(path);
                let metadata = self.clients[host]
                    .read_metadata(self.context(), path.to_owned())
                    .await
                    .map_err(|_| Error::Io)?
                    .ok_or(Error::Io)?;
                self.ensure_lifecycle_file(metadata.ino, path).await?;
            }
        } else {
            let layout_results = futures::future::join_all(
                self.clients
                    .iter()
                    .map(|client| client.ensure_file_layout(self.context(), path.into())),
            )
            .await;
            for result in layout_results {
                result.map_err(|_| Error::Io)??;
            }
        }
        Ok(())
    }

    async fn fstatat(&self, path: &str, buf: *mut libc::stat) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn fstat_by_fd(&self, fd: c_long, buf: *mut libc::stat) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|file| file.path().to_owned());
        self.fstatat(&path, buf).await
    }

    async fn statx_at(
        &self,
        dirfd: c_long,
        path_ptr: *const c_char,
        flags: c_int,
        _mask: u32,
        buf: *mut libc::statx,
    ) -> Result<c_long> {
        if buf.is_null() {
            return Err(Error::Invalid);
        }
        let path = if path_ptr.is_null() {
            if flags & libc::AT_EMPTY_PATH == 0 {
                return Err(Error::Invalid);
            }
            let file = self.fd_table.get(dirfd).ok_or(Error::ForwardToKernel)?;
            file.access_ref(|file| file.path().to_owned())
        } else {
            let raw_path = unsafe {
                CStr::from_ptr(path_ptr)
                    .to_str()
                    .map_err(|_| ForwardToKernel)?
            };
            if raw_path.is_empty() && flags & libc::AT_EMPTY_PATH != 0 {
                let file = self.fd_table.get(dirfd).ok_or(Error::ForwardToKernel)?;
                file.access_ref(|file| file.path().to_owned())
            } else {
                self.convert_cstr_to_path_at(dirfd, path_ptr)?
            }
        };
        let client = &self.clients[self.distributor.locate_data(&path)];
        let metadata = client
            .read_metadata(self.context(), path)
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        metadata.set_statx(unsafe { &mut *buf });
        Ok(0)
    }

    async fn faccessat(&self, path: &str, mode: libc::mode_t) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let meta = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let want = mode as u32 & (libc::R_OK | libc::W_OK | libc::X_OK) as u32;
        if want == libc::F_OK as u32 {
            return Ok(0);
        }
        if !self.cred.check_access(meta.mode, meta.uid, meta.gid, want) {
            return Err(Error::PermissionDenied);
        }
        Ok(0)
    }

    pub fn dup3(&self, oldfd: i32, newfd: i32) -> Result<c_long> {
        if !self.fd_table.contains(oldfd.into()) {
            return Err(Error::ForwardToKernel);
        }
        self.fd_table.dup2(oldfd.into(), newfd.into());
        Ok(newfd as i64)
    }

    pub fn dup(&self, oldfd: i32) -> Result<c_long> {
        if !self.fd_table.contains(oldfd.into()) {
            return Err(Error::ForwardToKernel);
        }
        Ok(self.fd_table.dup(oldfd.into()))
    }

    pub fn getdents64(&self, fd: i32, dirp: *mut u8, count: u32) -> Result<c_long> {
        use std::hash::Hasher;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        let file = self.fd_table.get(fd.into()).ok_or(Error::ForwardToKernel)?;
        file.access_mut(|file| {
            let dir = file.as_dir();
            let mut written_len = 0;
            while let Some((type_, name)) = dir.peek_entry() {
                let len = (8 + 8 + 2 + 1 + name.len() + 1 + 7) / 8 * 8;
                if written_len + len > count as usize {
                    break;
                }

                hasher.write(name.as_bytes());
                unsafe {
                    let entry = dirp.add(written_len);
                    std::ptr::write_unaligned(entry as *mut u64, hasher.finish());
                    std::ptr::write_unaligned(entry.add(8) as *mut i64, 0);
                    std::ptr::write_unaligned(entry.add(16) as *mut u16, len as u16);
                    std::ptr::write_unaligned(entry.add(18), type_ as u8);
                    std::ptr::copy_nonoverlapping(name.as_ptr(), entry.add(19), name.len());
                    std::ptr::write(entry.add(19 + name.len()), 0);
                    std::ptr::write_bytes(
                        entry.add(19 + name.len() + 1),
                        0,
                        len - 19 - name.len() - 1,
                    );
                }

                written_len += len;
                dir.move_next();
                unsafe {
                    std::ptr::write_unaligned(
                        dirp.add(written_len - len + 8) as *mut i64,
                        dir.offset() as i64,
                    );
                }
            }
            Ok(written_len as i64)
        })
    }
    async fn readlinkat(&self, path: &str, buf: *mut u8, bufsize: usize) -> Result<c_long> {
        if buf.is_null() || bufsize == 0 {
            return Err(Error::Invalid);
        }
        let client = &self.clients[self.distributor.locate_data(path)];
        let target = client
            .readlink(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)??;
        let bytes = target.as_bytes();
        let copied = bytes.len().min(bufsize);
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf, copied);
        }
        Ok(copied as c_long)
    }

    async fn read_by_fd(&self, fd: c_long, buf: *mut u8, count: usize) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, offset, readable, identity) = file.access_ref(|file| {
            (
                file.path().to_owned(),
                file.offset(),
                file.is_readable(),
                file.identity(),
            )
        });
        if !readable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, count) };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let identity = identity.ok_or(Error::NotFound)?;
            let visible_size = self.lifecycle_visible_size_for_open(identity).await?;
            self.read_at_lifecycle_file(identity.file_id, visible_size, offset, buf)
                .await
        } else {
            self.read_at(&path, offset, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_read(&result);
        }
        let len = result?;
        file.access_mut(|file| file.add_offset(len as isize));
        Ok(len)
    }

    async fn pread_by_fd(
        &self,
        fd: c_long,
        buf: *mut u8,
        count: usize,
        offset: i64,
    ) -> Result<c_long> {
        if offset < 0 {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, readable, identity) =
            file.access_ref(|file| (file.path().to_owned(), file.is_readable(), file.identity()));
        if !readable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, count) };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let identity = identity.ok_or(Error::NotFound)?;
            let visible_size = self.lifecycle_visible_size_for_open(identity).await?;
            self.read_at_lifecycle_file(identity.file_id, visible_size, offset as usize, buf)
                .await
        } else {
            self.read_at(&path, offset as usize, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_read(&result);
        }
        result
    }

    async fn write_by_fd(&self, fd: c_long, buf: *const u8, count: usize) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, offset, writable, identity) = file.access_ref(|file| {
            (
                file.path().to_owned(),
                file.offset(),
                file.is_writable(),
                file.identity(),
            )
        });
        if !writable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe {
            // this is safe because we do not change buf
            let buf = buf as *mut u8;
            std::slice::from_raw_parts_mut(buf, count)
        };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let identity = identity.ok_or(Error::NotFound)?;
            let mut visible_size = self.lifecycle_visible_size_for_open(identity).await?;
            self.write_at_lifecycle_file(identity.file_id, &mut visible_size, offset, buf, true)
                .await
        } else {
            self.write_at(&path, offset, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_write(&result);
        }
        let len = result?;
        file.access_mut(|file| {
            file.add_offset(len as isize);
            file.record_write_end(offset + len as usize);
        });
        Ok(len)
    }

    async fn pwrite_by_fd(
        &self,
        fd: c_long,
        buf: *const u8,
        count: usize,
        offset: i64,
    ) -> Result<c_long> {
        if offset < 0 {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, writable, identity) =
            file.access_ref(|file| (file.path().to_owned(), file.is_writable(), file.identity()));
        if !writable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, count) };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let identity = identity.ok_or(Error::NotFound)?;
            let mut visible_size = self.lifecycle_visible_size_for_open(identity).await?;
            self.write_at_lifecycle_file(
                identity.file_id,
                &mut visible_size,
                offset as usize,
                buf,
                true,
            )
            .await
        } else {
            self.write_at(&path, offset as usize, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_write(&result);
        }
        let len = result?;
        file.access_mut(|file| file.record_write_end(offset as usize + len as usize));
        Ok(len)
    }

    async fn readv_by_fd(
        &self,
        fd: c_long,
        iov: *const libc::iovec,
        iovcnt: usize,
    ) -> Result<c_long> {
        if iovcnt > BADFS_IOV_MAX {
            return Err(Error::Invalid);
        }
        let mut total = 0;
        for i in 0..iovcnt {
            let entry = unsafe { *iov.add(i) };
            if entry.iov_len == 0 {
                continue;
            }
            let n = self
                .read_by_fd(fd, entry.iov_base as *mut u8, entry.iov_len)
                .await?;
            total += n;
            if n < entry.iov_len as c_long {
                break;
            }
        }
        Ok(total)
    }

    async fn writev_by_fd(
        &self,
        fd: c_long,
        iov: *const libc::iovec,
        iovcnt: usize,
    ) -> Result<c_long> {
        if iovcnt > BADFS_IOV_MAX {
            return Err(Error::Invalid);
        }
        let mut total = 0;
        for i in 0..iovcnt {
            let entry = unsafe { *iov.add(i) };
            if entry.iov_len == 0 {
                continue;
            }
            let n = self
                .write_by_fd(fd, entry.iov_base as *const u8, entry.iov_len)
                .await?;
            total += n;
            if n < entry.iov_len as c_long {
                break;
            }
        }
        Ok(total)
    }

    async fn lifecycle_metadata(&self, path: &str) -> Result<Metadata> {
        let metadata = self.clients[0]
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        if metadata.is_dir() {
            return Err(Error::IsDir);
        }
        self.ensure_lifecycle_file(metadata.ino, path).await?;
        Ok(metadata)
    }

    async fn update_lifecycle_visible_size_by_file_id(
        &self,
        file_id: u64,
        new_size: usize,
    ) -> Result<()> {
        let mut last_error = Error::Io;
        for _ in 0..LIFECYCLE_WRITE_RETRY_LIMIT {
            match self.clients[0]
                .update_file_metadata_size_by_inode(self.context(), self.cred(), file_id, new_size)
                .await
            {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(Error::NotFound)) => {
                    // An open-but-unlinked descriptor has no namespace metadata
                    // left to update. The lifecycle file remains readable by
                    // this open handle until the final close unlinks it.
                    match self.clients[0]
                        .lifecycle_file_info(self.context(), file_id)
                        .await
                        .map_err(|_| Error::Io)?
                    {
                        Ok(info) if info.exists => return Ok(()),
                        Ok(_) | Err(Error::NotFound) => return Err(Error::NotFound),
                        Err(error) => return Err(error),
                    }
                }
                Ok(Err(error)) => last_error = error,
                Err(_) => last_error = Error::Io,
            }
            match self.clients[0]
                .read_metadata_by_inode(self.context(), file_id)
                .await
            {
                Ok(Some(metadata)) if metadata.size >= new_size => return Ok(()),
                Ok(None) => match self.clients[0]
                    .lifecycle_file_info(self.context(), file_id)
                    .await
                    .map_err(|_| Error::Io)?
                {
                    Ok(info) if info.exists => return Ok(()),
                    Ok(_) | Err(Error::NotFound) => return Err(Error::NotFound),
                    Err(error) => return Err(error),
                },
                _ => tokio::task::yield_now().await,
            }
        }
        Err(last_error)
    }

    async fn lifecycle_visible_size_for_open(&self, identity: OpenFileIdentity) -> Result<usize> {
        match self.clients[0]
            .read_metadata_by_inode(self.context(), identity.file_id)
            .await
        {
            Ok(Some(metadata)) => Ok(metadata.size),
            Ok(None) => match self.clients[0]
                .lifecycle_file_info(self.context(), identity.file_id)
                .await
                .map_err(|_| Error::Io)?
            {
                Ok(info) if info.exists => Ok(identity.visible_size),
                Ok(_) | Err(Error::NotFound) => Err(Error::NotFound),
                Err(error) => Err(error),
            },
            Err(_) => Err(Error::Io),
        }
    }

    fn canonical_lifecycle_range(offset: usize) -> Result<(LogicalRange, usize)> {
        let range_start = offset / BLOCK_SIZE * BLOCK_SIZE;
        let dirty_offset = offset - range_start;
        let start = u64::try_from(range_start).map_err(|_| Error::Invalid)?;
        let length = u32::try_from(BLOCK_SIZE).map_err(|_| Error::Invalid)?;
        Ok((LogicalRange::new(start, length)?, dirty_offset))
    }

    async fn release_lifecycle_direct_read(
        &self,
        server_id: usize,
        grant: LifecycleReadGrant,
        completed: bool,
    ) -> Result<()> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let release = client
            .lifecycle_release_read(self.context(), grant.lease, completed)
            .await
            .map_err(|_| Error::Io)??;
        if release.lease != grant.lease
            || !release.first_release
            || release.completed != completed
            || release.data_length != grant.data_length
        {
            return Err(Error::Io);
        }
        self.trace_direct_read_map_event("release", grant, None, &Ok(()))?;
        Ok(())
    }

    /// Return `Some(data)` for a completed direct read and `None` only when
    /// optional policy explicitly permits Blob fallback.
    async fn lifecycle_read_direct_range(
        &self,
        server_id: usize,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<Option<Vec<u8>>> {
        let Some(path) = self
            .lifecycle_direct_read_devices
            .get(server_id)
            .and_then(|path| path.as_deref())
        else {
            return if self.lifecycle_direct_read_required {
                Err(Error::Io)
            } else {
                Ok(None)
            };
        };
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        if !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)
            || session.selected_region.is_none()
            || session.region_size == 0
        {
            return if self.lifecycle_direct_read_required {
                Err(Error::Io)
            } else {
                Ok(None)
            };
        }
        let grant = match client
            .lifecycle_acquire_read(self.context(), file_id, range)
            .await
            .map_err(|_| Error::Io)?
        {
            Ok(grant) => grant,
            Err(Error::NotSupported) if !self.lifecycle_direct_read_required => return Ok(None),
            Err(error) => return Err(error),
        };
        if grant.lease.owner != self.owner
            || grant.lease.file_id != file_id
            || grant.lease.range != range
            || Some(grant.region_id) != session.selected_region
            || grant.data_length != range.length
            || grant.mapping_length < u64::from(grant.data_length)
            || grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .filter(|end| *end <= session.region_size)
                .is_none()
        {
            return Err(Error::Io);
        }
        let validation = client
            .lifecycle_validate_read(self.context(), grant.lease)
            .await
            .map_err(|_| Error::Io)??;
        if validation.lease != grant.lease
            || !matches!(
                validation.status,
                LifecycleReadLeaseStatus::Active | LifecycleReadLeaseStatus::Retired
            )
        {
            return Err(Error::Io);
        }
        let (mapping, facts) = match self.open_lifecycle_direct_read_mapping(path, grant) {
            Ok(mapping) => mapping,
            Err(error) => {
                self.release_lifecycle_direct_read(server_id, grant, false)
                    .await?;
                return if self.lifecycle_direct_read_required {
                    Err(error)
                } else {
                    Ok(None)
                };
            }
        };
        let data = mapping
            .read(grant.mapping_offset, grant.data_length as usize)
            .map_err(|_| Error::Io);
        self.drop_lifecycle_direct_read_mapping(mapping, grant, facts)?;
        let completed = matches!(
            &data,
            Ok(data)
                if data.len() == grant.data_length as usize
                    && fabric_checksum(data) == grant.checksum
        );
        self.release_lifecycle_direct_read(server_id, grant, completed)
            .await?;
        let data = data?;
        if !completed {
            return Err(Error::Io);
        }
        self.fabric_counters.record_data(
            FabricDataPath::TrustedDirect,
            FabricIoDirection::Read,
            data.len(),
        );
        Ok(Some(data))
    }

    async fn read_at_lifecycle(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let metadata = self.lifecycle_metadata(path).await?;
        self.read_at_lifecycle_file(metadata.ino, metadata.size, offset, buf)
            .await
    }

    async fn read_at_lifecycle_file(
        &self,
        file_id: u64,
        visible_size: usize,
        offset: usize,
        buf: &mut [u8],
    ) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        if offset >= visible_size {
            return Ok(0);
        }
        let read_length = buf.len().min(visible_size - offset);
        let mut copied = 0usize;
        while copied < read_length {
            let position = offset.checked_add(copied).ok_or(Error::Invalid)?;
            let (range, range_offset) = Self::canonical_lifecycle_range(position)?;
            let copy_length = (read_length - copied).min(BLOCK_SIZE - range_offset);
            let direct = self.lifecycle_read_direct_range(0, file_id, range).await;
            match direct {
                Ok(Some(data)) => {
                    let range_end = range_offset
                        .checked_add(copy_length)
                        .ok_or(Error::Invalid)?;
                    buf[copied..copied + copy_length]
                        .copy_from_slice(&data[range_offset..range_end]);
                }
                Err(Error::NotFound) => {
                    buf[copied..copied + copy_length].fill(0);
                }
                Err(error) => return Err(error),
                Ok(None) => match self.clients[0]
                    .lifecycle_read(self.context(), file_id, range)
                    .await
                    .map_err(|_| Error::Io)?
                {
                    Ok(read) => {
                        if read.file_id != file_id
                            || read.range != range
                            || read.data.len() != BLOCK_SIZE
                            || fabric_checksum(&read.data) != read.checksum
                        {
                            return Err(Error::Io);
                        }
                        let range_end = range_offset
                            .checked_add(copy_length)
                            .ok_or(Error::Invalid)?;
                        buf[copied..copied + copy_length]
                            .copy_from_slice(&read.data[range_offset..range_end]);
                        self.fabric_counters.record_data(
                            FabricDataPath::RpcBlob,
                            FabricIoDirection::Read,
                            read.data.len(),
                        );
                    }
                    Err(Error::NotFound) => {
                        buf[copied..copied + copy_length].fill(0);
                    }
                    Err(error) => return Err(error),
                },
            }
            copied += copy_length;
        }
        Ok(copied as c_long)
    }

    async fn write_at_lifecycle(&self, path: &str, offset: usize, buf: &[u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        offset.checked_add(buf.len()).ok_or(Error::Invalid)?;
        let metadata = self.lifecycle_metadata(path).await?;
        let mut visible_size = metadata.size;
        self.write_at_lifecycle_file(metadata.ino, &mut visible_size, offset, buf, true)
            .await
    }

    async fn write_at_lifecycle_file(
        &self,
        file_id: u64,
        visible_size: &mut usize,
        offset: usize,
        buf: &[u8],
        update_namespace_size: bool,
    ) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        offset.checked_add(buf.len()).ok_or(Error::Invalid)?;
        let mut written = 0usize;
        while written < buf.len() {
            let position = offset.checked_add(written).ok_or(Error::Invalid)?;
            let (range, range_offset) = Self::canonical_lifecycle_range(position)?;
            let piece_length = (buf.len() - written).min(BLOCK_SIZE - range_offset);
            let piece = &buf[written..written + piece_length];
            let dirty_offset = u32::try_from(range_offset).map_err(|_| Error::Invalid)?;
            let piece_result: Result<()> = async {
                for _ in 0..LIFECYCLE_WRITE_RETRY_LIMIT {
                    let generation = self.lifecycle_range_generation(0, file_id, range).await?;
                    let operation_id = self.next_lifecycle_operation_id().await?;
                    let result = self
                        .lifecycle_write_direct(
                            0,
                            operation_id,
                            file_id,
                            range,
                            LifecycleWritePrecondition::RangeGeneration(generation),
                            dirty_offset,
                            piece,
                            None,
                        )
                        .await?;
                    match result.status {
                        LifecycleOperationStatus::Success => return Ok(()),
                        LifecycleOperationStatus::Stale
                        | LifecycleOperationStatus::Conflict
                        | LifecycleOperationStatus::Retry => tokio::task::yield_now().await,
                        LifecycleOperationStatus::NotFound => return Err(Error::NotFound),
                        LifecycleOperationStatus::Eio => return Err(Error::Io),
                        LifecycleOperationStatus::Unknown | LifecycleOperationStatus::Pending => {
                            return Err(Error::Io)
                        }
                    }
                }
                Err(Error::Errno(libc::EAGAIN))
            }
            .await;
            if let Err(error) = piece_result {
                return if written == 0 {
                    Err(error)
                } else {
                    Ok(written as c_long)
                };
            }
            let piece_end = position.checked_add(piece_length).ok_or(Error::Invalid)?;
            if piece_end > *visible_size {
                if update_namespace_size {
                    self.update_lifecycle_visible_size_by_file_id(file_id, piece_end)
                        .await?;
                }
                *visible_size = piece_end;
            }
            written += piece_length;
        }
        Ok(written as c_long)
    }

    pub async fn read_at(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        let result = match self.posix_data_path {
            PosixDataPath::Legacy => self.read_at_legacy(path, offset, buf).await,
            PosixDataPath::Lifecycle => self.read_at_lifecycle(path, offset, buf).await,
        };
        self.posix_counters.record_read(&result);
        result
    }

    async fn read_at_legacy(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let pieces = self.access_pieces(path, buf.len(), offset);
        log::trace!(
            "read pieces path={path} offset={offset} len={} {pieces:?}",
            buf.len()
        );
        let mut staged_batch_outcomes = HashMap::new();
        let read_batches = staged_access_batches(&pieces, &self.fabric_sessions);
        if read_batches.len() == 1 && read_batches[0].pieces == pieces {
            let batch = &read_batches[0];
            if let Some(outcomes) = self.try_staged_read_batch(path, batch, buf).await {
                for (piece, outcome) in batch.pieces.iter().zip(outcomes) {
                    staged_batch_outcomes.insert(piece.buf_offset, outcome);
                }
            }
        }
        let mut bytes_read = 0;
        for piece in pieces {
            if piece.buf_offset != bytes_read {
                break;
            }
            if let Some(outcome) = staged_batch_outcomes.remove(&piece.buf_offset) {
                match outcome {
                    StagedBatchReadPieceOutcome::Data(copy_len) => {
                        bytes_read = piece.buf_offset + copy_len;
                        if copy_len < piece.length {
                            break;
                        }
                        continue;
                    }
                    StagedBatchReadPieceOutcome::Eof => break,
                    StagedBatchReadPieceOutcome::Fallback => {}
                }
            }
            match self.try_staged_read(path, piece).await {
                StagedReadOutcome::Data(data) => {
                    let copy_len = data.len().min(piece.length);
                    let end = piece.buf_offset + copy_len;
                    buf[piece.buf_offset..end].copy_from_slice(&data[..copy_len]);
                    bytes_read = end;
                    if copy_len < piece.length {
                        break;
                    }
                    continue;
                }
                StagedReadOutcome::Eof => break,
                StagedReadOutcome::Fallback => {}
            }
            let (available, handles) = self.clients[piece.client_id]
                .read_file_block(
                    self.context(),
                    path.into(),
                    piece.server_offset,
                    piece.length,
                )
                .await
                .map_err(|_| Error::Io)??;
            let read_length = available.min(piece.length);
            let Some(handle) = handles.into_iter().next() else {
                break;
            };
            if read_length == 0 {
                break;
            }
            let block_offset = piece.server_offset % BLOCK_SIZE;
            let data: Vec<u8> =
                if let Some(mapping) = self.fabric_mapping_for(piece.client_id, &handle) {
                    let abs_off = handle.device_offset + block_offset as u64;
                    let data = unsafe { mapping.read(abs_off, read_length).unwrap_or_default() };
                    if !data.is_empty() {
                        self.fabric_counters.record_data(
                            FabricDataPath::TrustedDirect,
                            FabricIoDirection::Read,
                            data.len(),
                        );
                    }
                    data
                } else {
                    let data: Vec<u8> = self.clients[piece.client_id]
                        .read_fabric_block(self.context(), handle, block_offset, read_length)
                        .await
                        .map_err(|_| Error::Io)?
                        .into();
                    if !data.is_empty() {
                        self.fabric_counters.record_data(
                            FabricDataPath::RpcBlob,
                            FabricIoDirection::Read,
                            data.len(),
                        );
                    }
                    data
                };
            let copy_len = data.len().min(read_length);
            if copy_len == 0 {
                break;
            }
            let end = piece.buf_offset + copy_len;
            buf[piece.buf_offset..end].copy_from_slice(&data[..copy_len]);
            bytes_read = end;
            if copy_len < piece.length {
                break;
            }
        }
        Ok(bytes_read as _)
    }

    pub async fn write_at(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        let result = match self.posix_data_path {
            PosixDataPath::Legacy => self.write_at_legacy(path, offset, buf).await,
            PosixDataPath::Lifecycle => self.write_at_lifecycle(path, offset, buf).await,
        };
        self.posix_counters.record_write(&result);
        result
    }

    async fn write_at_legacy(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let pieces = self.access_pieces(path, buf.len(), offset);
        log::trace!(
            "write pieces path={path} offset={offset} len={} {pieces:?}",
            buf.len()
        );
        let mut staged_batch_writes = HashSet::new();
        for batch in staged_access_batches(&pieces, &self.fabric_sessions) {
            if batch.pieces.len() < 2 {
                continue;
            }
            match self.try_staged_write_batch(path, &batch, buf).await {
                StagedBatchWriteOutcome::NotAvailable => {}
                StagedBatchWriteOutcome::Ambiguous => return Err(Error::Io),
                StagedBatchWriteOutcome::Results(results) => {
                    for (piece, written) in batch.pieces.iter().zip(results) {
                        if written {
                            staged_batch_writes.insert(piece.buf_offset);
                        }
                    }
                }
            }
        }
        for piece in pieces {
            if staged_batch_writes.contains(&piece.buf_offset) {
                continue;
            }
            let end = piece.buf_offset + piece.length;
            let slice = &buf[piece.buf_offset..end];
            match self.try_staged_write(path, piece, slice).await {
                StagedWriteOutcome::Written => continue,
                StagedWriteOutcome::Fallback => {}
                StagedWriteOutcome::Ambiguous => return Err(Error::Io),
            }
            let handles = self.clients[piece.client_id]
                .write_file_block(
                    self.context(),
                    self.cred(),
                    path.into(),
                    piece.server_offset,
                    piece.length,
                )
                .await
                .map_err(|_| Error::Io)??;
            let Some(handle) = handles.into_iter().next() else {
                return Err(Error::Io);
            };
            let block_offset = piece.server_offset % BLOCK_SIZE;
            if let Some(mapping) = self.fabric_mapping_for(piece.client_id, &handle) {
                let abs_off = handle.device_offset + block_offset as u64;
                unsafe {
                    mapping.write(abs_off, slice).ok_or(Error::Io)?;
                }
                self.fabric_counters.record_data(
                    FabricDataPath::TrustedDirect,
                    FabricIoDirection::Write,
                    slice.len(),
                );
            } else {
                let data = Blob::new(slice.to_vec());
                let written = self.clients[piece.client_id]
                    .write_fabric_block(self.context(), handle, block_offset, data)
                    .await
                    .map_err(|_| Error::Io)?;
                if written != slice.len() {
                    return Err(Error::Io);
                }
                self.fabric_counters.record_data(
                    FabricDataPath::RpcBlob,
                    FabricIoDirection::Write,
                    written,
                );
            }
        }
        Ok(buf.len() as _)
    }

    async fn try_staged_write_batch(
        &self,
        path: &str,
        batch: &StagedAccessBatch,
        data: &[u8],
    ) -> StagedBatchWriteOutcome {
        let Some((session, mappings)) = self.fabric_staging_for(batch.client_id) else {
            return StagedBatchWriteOutcome::NotAvailable;
        };
        if batch.pieces.len() < 2 || batch.pieces.len() > fabric_batch_limit(session) {
            return StagedBatchWriteOutcome::NotAvailable;
        }
        let Some(lengths) = batch
            .pieces
            .iter()
            .map(|piece| u32::try_from(piece.length).ok())
            .collect::<Option<Vec<_>>>()
        else {
            return StagedBatchWriteOutcome::NotAvailable;
        };
        let client = &self.clients[batch.client_id];
        let mut references = match client
            .reserve_staged_write_batch(self.context(), session.session_id, lengths)
            .await
        {
            Ok(Ok(references)) => references,
            Ok(Err(_)) => return StagedBatchWriteOutcome::NotAvailable,
            Err(_) => {
                self.resolve_ambiguous_staged(
                    batch.client_id,
                    session.session_id,
                    StagedRpcPhase::ReserveWrite,
                )
                .await;
                return StagedBatchWriteOutcome::NotAvailable;
            }
        };
        if references.len() != batch.pieces.len() {
            self.abort_staged_session(batch.client_id, session.session_id)
                .await;
            return StagedBatchWriteOutcome::Ambiguous;
        }

        let mut publish_ok = true;
        for (reference, piece) in references.iter_mut().zip(&batch.pieces) {
            let end = piece.buf_offset.saturating_add(piece.length);
            if end > data.len()
                || piece.length != reference.length as usize
                || mappings
                    .publish_client_write(reference, &data[piece.buf_offset..end])
                    .is_err()
            {
                publish_ok = false;
                break;
            }
        }
        if !publish_ok {
            self.quarantine_staged_references(batch.client_id, session.session_id, references)
                .await;
            return StagedBatchWriteOutcome::NotAvailable;
        }

        let requests = batch
            .pieces
            .iter()
            .zip(references.iter().copied())
            .map(|(piece, reference)| StagedWriteRequest {
                path: path.to_owned(),
                offset: piece.server_offset,
                reference,
            })
            .collect::<Vec<_>>();
        let results = match client
            .commit_staged_write_batch(self.context(), session.session_id, self.cred(), requests)
            .await
        {
            Ok(Ok(results)) => results,
            Ok(Err(_)) => {
                self.quarantine_staged_references(batch.client_id, session.session_id, references)
                    .await;
                return StagedBatchWriteOutcome::NotAvailable;
            }
            Err(_) => {
                self.resolve_ambiguous_staged(
                    batch.client_id,
                    session.session_id,
                    StagedRpcPhase::CommitWrite,
                )
                .await;
                return StagedBatchWriteOutcome::Ambiguous;
            }
        };
        if results.len() != batch.pieces.len() {
            self.abort_staged_session(batch.client_id, session.session_id)
                .await;
            return StagedBatchWriteOutcome::Ambiguous;
        }

        let mut written = Vec::with_capacity(results.len());
        for (piece, result) in batch.pieces.iter().zip(results) {
            let succeeded = matches!(result, Ok(length) if length == piece.length);
            if succeeded {
                self.fabric_counters.record_data(
                    FabricDataPath::Staged,
                    FabricIoDirection::Write,
                    piece.length,
                );
            }
            written.push(succeeded);
        }
        StagedBatchWriteOutcome::Results(written)
    }

    async fn try_staged_write(
        &self,
        path: &str,
        piece: AccessPiece,
        data: &[u8],
    ) -> StagedWriteOutcome {
        let Some((session, mappings)) = self.fabric_staging_for(piece.client_id) else {
            return StagedWriteOutcome::Fallback;
        };
        let Ok(length) = u32::try_from(data.len()) else {
            return StagedWriteOutcome::Fallback;
        };
        let client = &self.clients[piece.client_id];
        let mut reference = match client
            .reserve_staged_write(self.context(), session.session_id, length)
            .await
        {
            Ok(Ok(reference)) => reference,
            Ok(Err(_)) => return StagedWriteOutcome::Fallback,
            Err(_) => {
                return match self
                    .resolve_ambiguous_staged(
                        piece.client_id,
                        session.session_id,
                        StagedRpcPhase::ReserveWrite,
                    )
                    .await
                {
                    AmbiguousStagedAction::AbortThenFallback => StagedWriteOutcome::Fallback,
                    AmbiguousStagedAction::AbortThenFail => StagedWriteOutcome::Ambiguous,
                    AmbiguousStagedAction::AbortThenReturnRead => unreachable!(),
                };
            }
        };
        if mappings.publish_client_write(&mut reference, data).is_err() {
            let _ = client
                .quarantine_staged(self.context(), session.session_id, reference)
                .await;
            return StagedWriteOutcome::Fallback;
        }
        match client
            .commit_staged_write(
                self.context(),
                session.session_id,
                self.cred(),
                path.to_owned(),
                piece.server_offset,
                reference,
            )
            .await
        {
            Ok(Ok(written)) if written == data.len() => {
                self.fabric_counters.record_data(
                    FabricDataPath::Staged,
                    FabricIoDirection::Write,
                    written,
                );
                StagedWriteOutcome::Written
            }
            Ok(_) => {
                let _ = client
                    .quarantine_staged(self.context(), session.session_id, reference)
                    .await;
                StagedWriteOutcome::Fallback
            }
            Err(_) => {
                match self
                    .resolve_ambiguous_staged(
                        piece.client_id,
                        session.session_id,
                        StagedRpcPhase::CommitWrite,
                    )
                    .await
                {
                    AmbiguousStagedAction::AbortThenFallback => StagedWriteOutcome::Fallback,
                    AmbiguousStagedAction::AbortThenFail => StagedWriteOutcome::Ambiguous,
                    AmbiguousStagedAction::AbortThenReturnRead => unreachable!(),
                }
            }
        }
    }

    async fn try_staged_read(&self, path: &str, piece: AccessPiece) -> StagedReadOutcome {
        let Some((session, mappings)) = self.fabric_staging_for(piece.client_id) else {
            return StagedReadOutcome::Fallback;
        };
        let Ok(length) = u32::try_from(piece.length) else {
            return StagedReadOutcome::Fallback;
        };
        let client = &self.clients[piece.client_id];
        let reference = match client
            .read_to_staging(
                self.context(),
                session.session_id,
                path.to_owned(),
                piece.server_offset,
                length,
            )
            .await
        {
            Ok(Ok(Some(reference))) => reference,
            Ok(Ok(None)) => return StagedReadOutcome::Eof,
            Ok(Err(_)) => return StagedReadOutcome::Fallback,
            Err(_) => {
                return match self
                    .resolve_ambiguous_staged(
                        piece.client_id,
                        session.session_id,
                        StagedRpcPhase::ProduceRead,
                    )
                    .await
                {
                    AmbiguousStagedAction::AbortThenFallback => StagedReadOutcome::Fallback,
                    AmbiguousStagedAction::AbortThenFail
                    | AmbiguousStagedAction::AbortThenReturnRead => unreachable!(),
                };
            }
        };
        if reference.length as usize > piece.length {
            let _ = client
                .quarantine_staged(self.context(), session.session_id, reference)
                .await;
            return StagedReadOutcome::Fallback;
        }
        let private_copy = match mappings.copy_server_read(&reference) {
            Ok(data) => data,
            Err(_) => {
                let _ = client
                    .quarantine_staged(self.context(), session.session_id, reference)
                    .await;
                return StagedReadOutcome::Fallback;
            }
        };
        match client
            .release_staged_read(self.context(), session.session_id, reference)
            .await
        {
            Ok(Ok(())) => {
                self.fabric_counters.record_data(
                    FabricDataPath::Staged,
                    FabricIoDirection::Read,
                    private_copy.len(),
                );
                StagedReadOutcome::Data(private_copy)
            }
            Ok(_) => {
                let _ = client
                    .quarantine_staged(self.context(), session.session_id, reference)
                    .await;
                StagedReadOutcome::Fallback
            }
            Err(_) => {
                match self
                    .resolve_ambiguous_staged(
                        piece.client_id,
                        session.session_id,
                        StagedRpcPhase::ReleaseRead,
                    )
                    .await
                {
                    AmbiguousStagedAction::AbortThenReturnRead => {
                        self.fabric_counters.record_data(
                            FabricDataPath::Staged,
                            FabricIoDirection::Read,
                            private_copy.len(),
                        );
                        StagedReadOutcome::Data(private_copy)
                    }
                    AmbiguousStagedAction::AbortThenFallback
                    | AmbiguousStagedAction::AbortThenFail => unreachable!(),
                }
            }
        }
    }

    async fn try_staged_read_batch(
        &self,
        path: &str,
        batch: &StagedAccessBatch,
        output: &mut [u8],
    ) -> Option<Vec<StagedBatchReadPieceOutcome>> {
        let (session, mappings) = self.fabric_staging_for(batch.client_id)?;
        if batch.pieces.len() < 2 || batch.pieces.len() > fabric_batch_limit(session) {
            return None;
        }
        let requests = batch
            .pieces
            .iter()
            .map(|piece| {
                Some(StagedReadRequest {
                    path: path.to_owned(),
                    offset: piece.server_offset,
                    length: u32::try_from(piece.length).ok()?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        let client = &self.clients[batch.client_id];
        let results = match client
            .read_to_staging_batch(self.context(), session.session_id, requests)
            .await
        {
            Ok(Ok(results)) => results,
            Ok(Err(_)) => return None,
            Err(_) => {
                self.resolve_ambiguous_staged(
                    batch.client_id,
                    session.session_id,
                    StagedRpcPhase::ProduceRead,
                )
                .await;
                return None;
            }
        };
        if results.len() != batch.pieces.len() {
            self.abort_staged_session(batch.client_id, session.session_id)
                .await;
            return None;
        }

        let mut outcomes = Vec::with_capacity(results.len());
        let mut release = Vec::new();
        let mut quarantine = Vec::new();
        let mut expose_data = true;
        for (piece, result) in batch.pieces.iter().zip(results) {
            match result {
                Ok(Some(reference)) if reference.length as usize <= piece.length => {
                    match mappings.copy_server_read(&reference) {
                        Ok(data) => {
                            let end = piece.buf_offset.saturating_add(data.len());
                            release.push(reference);
                            if expose_data && end <= output.len() {
                                output[piece.buf_offset..end].copy_from_slice(&data);
                                self.fabric_counters.record_data(
                                    FabricDataPath::Staged,
                                    FabricIoDirection::Read,
                                    data.len(),
                                );
                                outcomes.push(StagedBatchReadPieceOutcome::Data(data.len()));
                            } else {
                                outcomes.push(StagedBatchReadPieceOutcome::Fallback);
                                expose_data = false;
                            }
                        }
                        Err(_) => {
                            quarantine.push(reference);
                            outcomes.push(StagedBatchReadPieceOutcome::Fallback);
                            expose_data = false;
                        }
                    }
                }
                Ok(Some(reference)) => {
                    quarantine.push(reference);
                    outcomes.push(StagedBatchReadPieceOutcome::Fallback);
                    expose_data = false;
                }
                Ok(None) => {
                    outcomes.push(StagedBatchReadPieceOutcome::Eof);
                    expose_data = false;
                }
                Err(_) => {
                    outcomes.push(StagedBatchReadPieceOutcome::Fallback);
                    expose_data = false;
                }
            }
        }

        if !release.is_empty() {
            let release_result = client
                .release_staged_read_batch(self.context(), session.session_id, release.clone())
                .await;
            let released = matches!(
                &release_result,
                Ok(Ok(results)) if results.len() == release.len() && results.iter().all(Result::is_ok)
            );
            if !released {
                self.resolve_ambiguous_staged(
                    batch.client_id,
                    session.session_id,
                    StagedRpcPhase::ReleaseRead,
                )
                .await;
            }
        }
        if !quarantine.is_empty() {
            self.quarantine_staged_references(batch.client_id, session.session_id, quarantine)
                .await;
        }
        Some(outcomes)
    }

    async fn quarantine_staged_references(
        &self,
        client_id: usize,
        session_id: u64,
        references: Vec<CxlBufferRef>,
    ) {
        if references.is_empty() {
            return;
        }
        let quarantined = matches!(
            self.clients[client_id]
                .quarantine_staged_batch(self.context(), session_id, references.clone())
                .await,
            Ok(Ok(results))
                if results.len() == references.len() && results.iter().all(Result::is_ok)
        );
        if !quarantined {
            self.abort_staged_session(client_id, session_id).await;
        }
    }

    async fn resolve_ambiguous_staged(
        &self,
        client_id: usize,
        session_id: u64,
        phase: StagedRpcPhase,
    ) -> AmbiguousStagedAction {
        let action = ambiguous_staged_action(phase);
        self.abort_staged_session(client_id, session_id).await;
        action
    }

    async fn abort_staged_session(&self, client_id: usize, session_id: u64) {
        let Some(Some(mappings)) = self.fabric_staging_mappings.get(client_id) else {
            return;
        };
        if !mappings.disable() {
            return;
        }
        let _ = self.clients[client_id]
            .abort_staged_session(self.context(), session_id)
            .await;
    }

    fn fabric_staging_for(
        &self,
        client_id: usize,
    ) -> Option<(&FabricSession, &FabricStagingMappings)> {
        let session = self.fabric_sessions.get(client_id)?;
        let mappings = self.fabric_staging_mappings.get(client_id)?.as_deref()?;
        mappings.is_enabled().then_some((session, mappings))
    }

    fn access_pieces(&self, path: &str, data_length: usize, offset: usize) -> Vec<AccessPiece> {
        access_pieces_for(
            self.clients.len(),
            self.distributor.locate_data(path),
            data_length,
            offset,
        )
    }
}

fn access_pieces_for(
    client_count: usize,
    client_start: usize,
    data_length: usize,
    offset: usize,
) -> Vec<AccessPiece> {
    let mut pieces = Vec::new();
    let mut pos = offset;
    let end = offset.saturating_add(data_length);
    while pos < end {
        let global_block = pos / BLOCK_SIZE;
        let block_offset = pos % BLOCK_SIZE;
        let length = (end - pos).min(BLOCK_SIZE - block_offset);
        let client_id = (client_start + global_block) % client_count;
        let local_block = global_block / client_count;
        pieces.push(AccessPiece {
            client_id,
            server_offset: local_block * BLOCK_SIZE + block_offset,
            buf_offset: pos - offset,
            length,
        });
        pos += length;
    }
    pieces
}

impl BadfsClient {
    pub async fn unlink_at(&self, path: &str) -> Result<c_long> {
        self.posix_counters.record_unlink();
        let cred = self.cred();
        let txn_id = self
            .txnlog
            .as_ref()
            .and_then(|log| log.begin(TxnOp::UnlinkAll { path: path.into() }).ok());
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .remove_metadata(self.context(), cred.clone(), path.into())
            .await
            .map_err(|_| Error::Io)??;
        let results = futures::future::join_all(self.clients.iter().enumerate().filter_map(
            |(index, client)| {
                (index != host)
                    .then(|| client.remove_file_block(self.context(), cred.clone(), path.into()))
            },
        ))
        .await;
        for result in results {
            result.map_err(|_| Error::Io)??;
        }
        if let (Some(log), Some(id)) = (&self.txnlog, txn_id) {
            let _ = log.commit(id);
        }
        Ok(0)
    }

    fn convert_cstr_to_path(&self, path: *const c_char) -> Result<&str> {
        let path = unsafe { CStr::from_ptr(path).to_str().map_err(|_| ForwardToKernel)? };
        let inner_path = self.get_inner_path(path);
        if let None = inner_path {
            return Err(Error::ForwardToKernel);
        }
        Ok(inner_path.unwrap())
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct AccessPiece {
    client_id: usize,
    server_offset: usize,
    buf_offset: usize,
    length: usize,
}

#[derive(Debug, Eq, PartialEq)]
struct StagedAccessBatch {
    client_id: usize,
    pieces: Vec<AccessPiece>,
}

fn staged_access_batches(
    pieces: &[AccessPiece],
    sessions: &[FabricSession],
) -> Vec<StagedAccessBatch> {
    let mut by_server = vec![Vec::new(); sessions.len()];
    for piece in pieces {
        if let Some(server_pieces) = by_server.get_mut(piece.client_id) {
            server_pieces.push(*piece);
        }
    }

    let mut batches = Vec::new();
    for (client_id, server_pieces) in by_server.into_iter().enumerate() {
        let limit = fabric_batch_limit(&sessions[client_id]);
        for pieces in server_pieces.chunks(limit) {
            batches.push(StagedAccessBatch {
                client_id,
                pieces: pieces.to_vec(),
            });
        }
    }
    batches
}

enum StagedReadOutcome {
    Data(Vec<u8>),
    Eof,
    Fallback,
}

enum StagedWriteOutcome {
    Written,
    Fallback,
    Ambiguous,
}

enum StagedBatchWriteOutcome {
    NotAvailable,
    Results(Vec<bool>),
    Ambiguous,
}

enum StagedBatchReadPieceOutcome {
    Data(usize),
    Eof,
    Fallback,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum StagedRpcPhase {
    ReserveWrite,
    CommitWrite,
    ProduceRead,
    ReleaseRead,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum AmbiguousStagedAction {
    AbortThenFallback,
    AbortThenFail,
    AbortThenReturnRead,
}

fn ambiguous_staged_action(phase: StagedRpcPhase) -> AmbiguousStagedAction {
    match phase {
        StagedRpcPhase::ReserveWrite | StagedRpcPhase::ProduceRead => {
            AmbiguousStagedAction::AbortThenFallback
        }
        StagedRpcPhase::CommitWrite => AmbiguousStagedAction::AbortThenFail,
        StagedRpcPhase::ReleaseRead => AmbiguousStagedAction::AbortThenReturnRead,
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[cfg(target_os = "linux")]
    async fn syscall_contract_client(
        persistence_faults: Option<Arc<badfs_common::persistence::PersistenceFaults>>,
    ) -> (BadfsClient, tokio::task::JoinHandle<()>, std::path::PathBuf) {
        use badfs_server::{BackendKind, BadfsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "badfs-client-posix-contract-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let config = ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: Some(data_dir.clone()),
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 8,
            cxl_map_alignment: 4096,
            cxl_persist_mode: badfs_server::CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: 5000,
            cxl_persist_trace_path: None,
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            trusted_direct_final: false,
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_device: None,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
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
        };
        let server = match persistence_faults {
            Some(faults) => BadfsServer::new_with_persistence_faults_for_test(&config, faults),
            None => BadfsServer::new(&config),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(server.serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let client = BadfsClient {
            clients: vec![rpc],
            fabric_sessions: Vec::new(),
            fabric_mappings: vec![None],
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![None],
            lifecycle_direct_required: false,
            lifecycle_direct_read_devices: vec![None],
            lifecycle_direct_read_required: false,
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(1)),
            cred: Cred::root(),
            owner: make_owner_id(),
            txnlog: None,
            fsync_on_close: false,
            track_open_set: false,
            posix_data_path: PosixDataPath::Legacy,
            lifecycle_operation_ids: tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()),
            lifecycle_files: tokio::sync::Mutex::new(HashSet::new()),
        };
        (client, server_task, data_dir)
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_direct_contract_client() -> (
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        lifecycle_direct_contract_client_with_max_extents(8).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_direct_contract_client_with_max_extents(
        max_extents: usize,
    ) -> (
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        use badfs_common::backend::CxlPoolGeometry;
        use badfs_server::{BackendKind, BadfsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "badfs-client-lifecycle-direct-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let pool = data_dir.join("lifecycle-aligned.pool");
        let trace = data_dir.join("lifecycle-direct-trace.jsonl");
        let config = ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: Some(data_dir.clone()),
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 8,
            cxl_map_alignment: 4096,
            cxl_persist_mode: badfs_server::CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: 5000,
            cxl_persist_trace_path: None,
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            trusted_direct_final: false,
            lifecycle_blob: true,
            lifecycle_direct_final: true,
            lifecycle_direct_read: true,
            lifecycle_device: Some(pool.display().to_string()),
            lifecycle_pool_size: CxlPoolGeometry::new(1, max_extents).unwrap().required_bytes
                as u64,
            lifecycle_max_extents: max_extents,
            lifecycle_failpoints: false,
            lifecycle_trace_path: Some(trace.clone()),
            lifecycle_run_id: "client-direct-contract".to_owned(),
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
        };
        let server = BadfsServer::new(&config).for_connection_for_test();
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            tarpc::server::BaseChannel::with_defaults(transport)
                .execute(server.serve())
                .await;
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let owner = make_owner_id();
        let session = rpc
            .connect_fabric(
                BadfsClient::new_context(),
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
                },
            )
            .await
            .unwrap();
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ));
        let client = BadfsClient {
            clients: vec![rpc],
            fabric_sessions: vec![session],
            fabric_mappings: vec![None],
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_required: false,
            lifecycle_direct_read_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_read_required: false,
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(1)),
            cred: Cred::root(),
            owner,
            txnlog: None,
            fsync_on_close: false,
            track_open_set: false,
            posix_data_path: PosixDataPath::Legacy,
            lifecycle_operation_ids: tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()),
            lifecycle_files: tokio::sync::Mutex::new(HashSet::new()),
        };
        (client, server_task, data_dir, trace)
    }

    #[cfg(target_os = "linux")]
    async fn posix_lifecycle_clients() -> (
        BadfsClient,
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        use badfs_server::{BackendKind, BadfsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "badfs-client-posix-lifecycle-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let trace = data_dir.join("posix-lifecycle-trace.jsonl");
        let config = ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: Some(data_dir.clone()),
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 8,
            cxl_map_alignment: 4096,
            cxl_persist_mode: badfs_server::CxlPersistMode::Msync,
            cxl_persist_helper: None,
            cxl_persist_timeout_ms: 5000,
            cxl_persist_trace_path: None,
            fabric_region_id: None,
            fabric_region_size: 0,
            fabric_device: None,
            fabric_slot_size: 4096,
            staged_io: false,
            batched_io: false,
            trusted_direct_final: false,
            lifecycle_blob: true,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_device: None,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_failpoints: false,
            lifecycle_trace_path: Some(trace.clone()),
            lifecycle_run_id: "posix-lifecycle-clients".to_owned(),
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
        };
        let server = BadfsServer::new(&config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let mut connection_tasks = Vec::new();
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let transport =
                    tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                let connection = server.for_connection_for_test();
                connection_tasks.push(tokio::spawn(async move {
                    tarpc::server::BaseChannel::with_defaults(transport)
                        .execute(connection.serve())
                        .await;
                }));
            }
            for task in connection_tasks {
                task.await.unwrap();
            }
        });

        async fn connect(address: std::net::SocketAddr) -> BadfsClient {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let owner = make_owner_id();
            let session = rpc
                .connect_fabric(
                    BadfsClient::new_context(),
                    FabricEndpoint {
                        protocol_version: FABRIC_PROTOCOL_VERSION,
                        owner,
                        kind: FabricKind::Cxl,
                        supported_region_ids: Vec::new(),
                        capabilities: FabricCapabilities::RPC_BLOB
                            | FabricCapabilities::LIFECYCLE_BLOB
                            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY,
                    },
                )
                .await
                .unwrap();
            assert!(session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_BLOB));
            assert!(session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY));
            BadfsClient {
                clients: vec![rpc],
                fabric_sessions: vec![session],
                fabric_mappings: vec![None],
                fabric_staging_mappings: vec![None],
                lifecycle_direct_devices: vec![None],
                lifecycle_direct_required: false,
                lifecycle_direct_read_devices: vec![None],
                lifecycle_direct_read_required: false,
                cxl_map_alignment: 4096,
                cxl_direct_trace: None,
                fabric_counters: FabricPathCounters::default(),
                posix_counters: PosixPathCounters::default(),
                base_path: "/contract".to_owned(),
                fd_table: HashmapFDTable::new(),
                distributor: Box::new(SimpleHashDistributor::new(1)),
                cred: Cred::root(),
                owner,
                txnlog: None,
                fsync_on_close: false,
                track_open_set: false,
                posix_data_path: PosixDataPath::Lifecycle,
                lifecycle_operation_ids: tokio::sync::Mutex::new(
                    LifecycleOperationIdCursor::default(),
                ),
                lifecycle_files: tokio::sync::Mutex::new(HashSet::new()),
            }
        }

        let first = connect(address).await;
        let second = connect(address).await;
        (first, second, server_task, data_dir, trace)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_client_drops_mapping_before_seal_and_recovers_lost_reply() {
        use badfs_common::lifecycle::{LifecycleFailpoint, LifecycleOperationStatus};

        let (client, server_task, data_dir, trace) = lifecycle_direct_contract_client().await;
        let range = LogicalRange::new(0, 4).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct")
            .await
            .unwrap();
        let direct = client
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"dir!",
                Some(LifecycleFailpointSpec::eio(
                    LifecycleFailpoint::AfterPublishBeforeReply,
                    91_001,
                )),
            )
            .await
            .unwrap();
        assert_eq!(direct.status, LifecycleOperationStatus::Success);
        let stats = client.fabric_path_stats();
        assert_eq!(stats.trusted_direct_write_ops, 1);
        assert_eq!(stats.trusted_direct_write_bytes, 4);

        let events: Vec<serde_json::Value> = std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let sealed = events
            .iter()
            .find(|event| event["op_id"] == 1 && event["event"] == "store_direct")
            .unwrap();
        assert_eq!(sealed["state_from"], "Prepared");
        assert_eq!(sealed["state_to"], "Writing");
        assert_eq!(sealed["fenced"], true);
        assert!(events.iter().any(|event| {
            event["op_id"] == 1
                && event["event"] == "fault_trigger"
                && event["fault_point"] == "publish_before_reply"
        }));
        assert!(events.iter().any(|event| {
            event["op_id"] == 1 && event["event"] == "status" && event["result"] == "success"
        }));

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_read_maps_published_extent_read_only_without_blob() {
        let (mut client, server_task, data_dir, _lifecycle_trace) =
            lifecycle_direct_contract_client().await;
        let direct_trace = data_dir.join("direct-read-map-trace.jsonl");
        client.cxl_direct_trace = Some(Arc::new(
            DirectMapTrace::new(direct_trace.clone(), false).unwrap(),
        ));
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct-read")
            .await
            .unwrap();
        let written = client
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"read",
                None,
            )
            .await
            .unwrap();
        assert_eq!(written.status, LifecycleOperationStatus::Success);

        let mut output = [0u8; 4];
        assert_eq!(
            client
                .read_at_lifecycle_file(1, output.len(), 0, &mut output)
                .await
                .unwrap(),
            4
        );
        assert_eq!(&output, b"read");

        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.trusted_direct_read_ops, 1);
        assert_eq!(client_stats.trusted_direct_read_bytes, BLOCK_SIZE as u64);
        assert_eq!(client_stats.blob_read_ops, 0);
        let server_stats = client.clients[0]
            .fabric_stats(BadfsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 1);
        assert_eq!(server_stats.trusted_direct_read_bytes, BLOCK_SIZE as u64);
        assert_eq!(server_stats.blob_read_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(BadfsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 1);

        let map_events: Vec<serde_json::Value> = std::fs::read_to_string(&direct_trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let read_events: Vec<&serde_json::Value> = map_events
            .iter()
            .filter(|event| event["access"] == "read_only")
            .collect();
        assert!(read_events
            .iter()
            .any(|event| event["event"] == "mmap" && event["rc"] == 0));
        assert!(read_events
            .iter()
            .any(|event| event["event"] == "drop" && event["rc"] == 0));
        assert!(read_events
            .iter()
            .all(|event| event["read_lease_id"].as_u64().unwrap_or(0) > 0));
        let mmap_seq = read_events
            .iter()
            .find(|event| event["event"] == "mmap" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        let drop_seq = read_events
            .iter()
            .find(|event| event["event"] == "drop" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        let release_seq = read_events
            .iter()
            .find(|event| event["event"] == "release" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        assert!(mmap_seq < drop_seq && drop_seq < release_seq);

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_read_required_rejects_map_failure_without_blob() {
        let (mut client, server_task, data_dir, _trace) = lifecycle_direct_contract_client().await;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct-read-required")
            .await
            .unwrap();
        client
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"read",
                None,
            )
            .await
            .unwrap();
        client.lifecycle_direct_read_required = true;
        client.lifecycle_direct_read_devices[0] = Some(
            data_dir
                .join("missing-direct-read-device")
                .display()
                .to_string(),
        );

        let mut output = [0u8; 4];
        assert!(matches!(
            client
                .read_at_lifecycle_file(1, output.len(), 0, &mut output)
                .await,
            Err(Error::Io)
        ));
        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.trusted_direct_read_ops, 0);
        assert_eq!(client_stats.blob_read_ops, 0);
        let server_stats = client.clients[0]
            .fabric_stats(BadfsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 0);
        assert_eq!(server_stats.blob_read_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(BadfsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 1);

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_read_optional_map_failure_uses_explicit_blob_fallback() {
        let (mut client, server_task, data_dir, _trace) = lifecycle_direct_contract_client().await;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct-read-fallback")
            .await
            .unwrap();
        client
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"read",
                None,
            )
            .await
            .unwrap();
        client.lifecycle_direct_read_devices[0] = Some(
            data_dir
                .join("missing-optional-direct-read-device")
                .display()
                .to_string(),
        );

        let mut output = [0u8; 4];
        assert_eq!(
            client
                .read_at_lifecycle_file(1, output.len(), 0, &mut output)
                .await
                .unwrap(),
            4
        );
        assert_eq!(&output, b"read");
        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.trusted_direct_read_ops, 0);
        assert_eq!(client_stats.blob_read_ops, 1);
        let server_stats = client.clients[0]
            .fabric_stats(BadfsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 0);
        assert_eq!(server_stats.blob_read_ops, 1);

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_client_uses_blob_fallback_on_mapping_failure() {
        let (mut client, server_task, data_dir, trace) = lifecycle_direct_contract_client().await;
        let range = LogicalRange::new(0, 4).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct")
            .await
            .unwrap();
        let direct = client
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"dir!",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            direct.status,
            badfs_common::lifecycle::LifecycleOperationStatus::Success
        );
        let direct_stats = client.fabric_path_stats();
        assert_eq!(direct_stats.trusted_direct_write_ops, 1);
        assert_eq!(direct_stats.trusted_direct_write_bytes, 4);

        // Preserve the negotiated capability but make local path resolution
        // fail. The helper must write through lifecycle Blob on the same new
        // candidate and never call the legacy in-place handle RPC.
        client.lifecycle_direct_devices[0] = Some(
            data_dir
                .join("missing-local-lifecycle.pool")
                .display()
                .to_string(),
        );
        let fallback = client
            .lifecycle_write_direct(
                0,
                2,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(direct.layout_epoch),
                0,
                b"blob",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            fallback.status,
            badfs_common::lifecycle::LifecycleOperationStatus::Success
        );
        let read = client.clients[0]
            .lifecycle_read(client.context(), 1, range)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.data, b"blob");
        let stats = client.fabric_path_stats();
        assert_eq!(stats.trusted_direct_write_ops, 1);
        assert_eq!(stats.blob_write_ops, 1);

        let events: Vec<serde_json::Value> = std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let sealed = events
            .iter()
            .find(|event| event["op_id"] == 1 && event["event"] == "store_direct")
            .unwrap();
        assert_eq!(sealed["state_from"], "Prepared");
        assert_eq!(sealed["state_to"], "Writing");
        assert_eq!(sealed["fenced"], true);
        assert!(events
            .iter()
            .any(|event| event["op_id"] == 2 && event["event"] == "grant_direct"));
        assert!(events
            .iter()
            .any(|event| event["op_id"] == 2 && event["event"] == "store"));
        assert!(!events
            .iter()
            .any(|event| event["op_id"] == 2 && event["event"] == "store_direct"));

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_required_rejects_mapping_failure_without_blob_fallback() {
        let (mut client, server_task, data_dir, lifecycle_trace) =
            lifecycle_direct_contract_client().await;
        let direct_trace = data_dir.join("direct-map-trace.jsonl");
        client.lifecycle_direct_required = true;
        client.cxl_map_alignment = 4096;
        client.cxl_direct_trace = Some(Arc::new(
            DirectMapTrace::new(direct_trace.clone(), true).unwrap(),
        ));
        client.lifecycle_direct_devices[0] = Some(
            data_dir
                .join("missing-required-device")
                .display()
                .to_string(),
        );
        let range = LogicalRange::new(0, 4).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/client-direct-required")
            .await
            .unwrap();

        assert!(matches!(
            client
                .lifecycle_write_direct(
                    0,
                    1,
                    1,
                    range,
                    LifecycleWritePrecondition::LayoutEpoch(1),
                    0,
                    b"data",
                    None,
                )
                .await,
            Err(Error::Io)
        ));
        assert_eq!(client.fabric_path_stats().blob_write_ops, 0);
        let map_events: Vec<serde_json::Value> = std::fs::read_to_string(&direct_trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(map_events
            .iter()
            .any(|event| { event["op_id"] == 1 && event["event"] == "open" && event["rc"] == -1 }));
        let lifecycle_events: Vec<serde_json::Value> = std::fs::read_to_string(&lifecycle_trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(!lifecycle_events.iter().any(|event| {
            event["op_id"] == 1
                && matches!(
                    event["event"].as_str(),
                    Some("store" | "persist" | "commit" | "publish")
                )
        }));

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[test]
    fn posix_data_path_parser_uses_only_semantic_values() {
        assert_eq!(
            PosixDataPath::parse("legacy").unwrap(),
            PosixDataPath::Legacy
        );
        assert_eq!(
            PosixDataPath::parse(" LIFECYCLE ").unwrap(),
            PosixDataPath::Lifecycle
        );
        assert!(matches!(
            PosixDataPath::parse("direct-final"),
            Err(Error::Invalid)
        ));
        assert!(matches!(PosixDataPath::parse(""), Err(Error::Invalid)));
    }

    #[test]
    fn posix_lifecycle_mode_rejects_missing_capability() {
        fn session(capabilities: FabricCapabilities) -> FabricSession {
            FabricSession {
                session_id: 1,
                client_owner: 2,
                server_owner: 3,
                protocol_version: FABRIC_PROTOCOL_VERSION,
                server_epoch: 4,
                kind: FabricKind::Cxl,
                selected_region: None,
                capabilities,
                region_size: 0,
                trusted_local_path: None,
                lease_epoch: 5,
                client_partition: None,
                server_partition: None,
                staging_slot_size: 0,
            }
        }

        let complete = session(
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY,
        );
        assert!(validate_posix_data_path_sessions(PosixDataPath::Lifecycle, &[complete]).is_ok());

        let missing_namespace =
            session(FabricCapabilities::RPC_BLOB | FabricCapabilities::LIFECYCLE_BLOB);
        assert!(matches!(
            validate_posix_data_path_sessions(PosixDataPath::Lifecycle, &[missing_namespace]),
            Err(Error::NotSupported)
        ));

        let missing_blob = session(FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY);
        assert!(matches!(
            validate_posix_data_path_sessions(PosixDataPath::Lifecycle, &[missing_blob]),
            Err(Error::NotSupported)
        ));
        assert!(matches!(
            validate_posix_data_path_sessions(PosixDataPath::Lifecycle, &[]),
            Err(Error::NotSupported)
        ));
        assert!(validate_posix_data_path_sessions(PosixDataPath::Legacy, &[]).is_ok());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn posix_lifecycle_mode_uses_published_ranges_without_legacy_layout() {
        let (mut client, server_task, data_dir, trace) = lifecycle_direct_contract_client().await;
        client.posix_data_path = PosixDataPath::Lifecycle;
        client.lifecycle_direct_devices[0] = Some(
            data_dir
                .join("missing-local-lifecycle.pool")
                .display()
                .to_string(),
        );
        client.lifecycle_direct_read_devices[0] = None;

        let fd = client
            .open_at("/posix-lifecycle", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let first = b"hello";
        assert_eq!(
            client
                .write_by_fd(fd, first.as_ptr(), first.len())
                .await
                .unwrap(),
            first.len() as c_long
        );
        let overwrite = b"XYZ";
        assert_eq!(
            client
                .pwrite_by_fd(fd, overwrite.as_ptr(), overwrite.len(), 1)
                .await
                .unwrap(),
            overwrite.len() as c_long
        );
        let tail = b"end";
        let tail_offset = BLOCK_SIZE + 3;
        assert_eq!(
            client
                .pwrite_by_fd(fd, tail.as_ptr(), tail.len(), tail_offset as i64)
                .await
                .unwrap(),
            tail.len() as c_long
        );
        assert_eq!(client.fsync(fd).await.unwrap(), 0);

        let metadata = client.clients[0]
            .read_metadata(client.context(), "/posix-lifecycle".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(metadata.ino, 0);
        assert_eq!(metadata.size, tail_offset + tail.len());

        let mut first_read = [0u8; 5];
        assert_eq!(
            client
                .pread_by_fd(fd, first_read.as_mut_ptr(), first_read.len(), 0)
                .await
                .unwrap(),
            first_read.len() as c_long
        );
        assert_eq!(&first_read, b"hXYZo");

        let mut sparse_read = [0xffu8; 8];
        assert_eq!(
            client
                .pread_by_fd(
                    fd,
                    sparse_read.as_mut_ptr(),
                    sparse_read.len(),
                    (BLOCK_SIZE - 2) as i64,
                )
                .await
                .unwrap(),
            sparse_read.len() as c_long
        );
        assert_eq!(&sparse_read, b"\0\0\0\0\0end");

        let posix_stats = client.posix_path_stats();
        assert_eq!(posix_stats.open_ops, 1);
        assert_eq!(posix_stats.write_ops, 3);
        assert_eq!(posix_stats.write_bytes, 11);
        assert_eq!(posix_stats.read_ops, 2);
        assert_eq!(posix_stats.read_bytes, 13);
        assert_eq!(posix_stats.sync_ops, 1);
        assert_eq!(posix_stats.close_ops, 0);

        let legacy_read = client.clients[0]
            .read_file_block(
                client.context(),
                "/posix-lifecycle".to_owned(),
                0,
                first.len(),
            )
            .await
            .unwrap();
        assert!(matches!(legacy_read, Err(Error::Invalid)));
        let server_stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(server_stats.len(), 1);
        assert_eq!(server_stats[0].blob_write_ops, 3);
        assert_eq!(server_stats[0].blob_read_ops, 3);
        assert_eq!(server_stats[0].legacy_write_file_block_ops, 0);
        assert_eq!(server_stats[0].legacy_write_fabric_block_ops, 0);
        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.blob_write_ops, 3);
        assert_eq!(client_stats.blob_read_ops, 3);

        let audits = client.lifecycle_audits().await.unwrap();
        assert_eq!(audits.len(), 1);
        let audit = &audits[0];
        assert_eq!(audit.published_ranges, 2);
        assert_eq!(audit.pending_operations, 0);
        let events: Vec<serde_json::Value> = std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for event in [
            "reserve", "prepare", "store", "persist", "commit", "publish", "read",
        ] {
            assert!(
                events.iter().any(|entry| entry["event"] == event),
                "missing {}",
                event
            );
        }
        assert!(events
            .iter()
            .filter(|entry| entry["op_id"] != 0)
            .all(|entry| {
                entry["logical_range"] == format!("0:{BLOCK_SIZE}")
                    || entry["logical_range"] == format!("{BLOCK_SIZE}:{BLOCK_SIZE}")
            }));

        assert_eq!(client.close(fd).await.unwrap(), 0);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_lifecycle_fd_uses_inode_after_cross_client_rename_and_unlink() {
        let (mut first, mut second, server_task, data_dir, _trace) =
            posix_lifecycle_clients().await;
        first.track_open_set = true;
        second.track_open_set = true;

        let rename_fd = first
            .open_at("/open-rename", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let rename_initial = b"rename-open-before-v1";
        let rename_after = b"rename-open-after!-v1";
        assert_eq!(
            first
                .pwrite_by_fd(rename_fd, rename_initial.as_ptr(), rename_initial.len(), 0)
                .await
                .unwrap(),
            rename_initial.len() as c_long
        );
        assert_eq!(first.fsync(rename_fd).await.unwrap(), 0);
        assert_eq!(
            second
                .rename("/open-rename", "/open-renamed", 0)
                .await
                .unwrap(),
            0
        );

        let mut rename_read = vec![0xff; rename_initial.len()];
        assert_eq!(
            first
                .pread_by_fd(rename_fd, rename_read.as_mut_ptr(), rename_read.len(), 0)
                .await
                .unwrap(),
            rename_read.len() as c_long
        );
        assert_eq!(&rename_read, rename_initial);
        assert_eq!(
            first
                .pwrite_by_fd(rename_fd, rename_after.as_ptr(), rename_after.len(), 0)
                .await
                .unwrap(),
            rename_after.len() as c_long
        );
        assert_eq!(first.fsync(rename_fd).await.unwrap(), 0);
        assert_eq!(first.close(rename_fd).await.unwrap(), 0);

        let verify_fd = second
            .open_at("/open-renamed", libc::O_RDONLY, 0o644)
            .await
            .unwrap();
        let mut verify_read = vec![0xff; rename_after.len()];
        assert_eq!(
            second
                .pread_by_fd(verify_fd, verify_read.as_mut_ptr(), verify_read.len(), 0)
                .await
                .unwrap(),
            verify_read.len() as c_long
        );
        assert_eq!(&verify_read, rename_after);
        assert_eq!(second.close(verify_fd).await.unwrap(), 0);

        let unlink_fd = first
            .open_at("/open-unlink", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let unlink_file_id = first.clients[0]
            .read_metadata(first.context(), "/open-unlink".to_owned())
            .await
            .unwrap()
            .unwrap()
            .ino;
        let unlink_initial = b"unlink-open-before-v1";
        let unlink_after = b"unlink-open-after!-v1";
        assert_eq!(
            first
                .pwrite_by_fd(unlink_fd, unlink_initial.as_ptr(), unlink_initial.len(), 0)
                .await
                .unwrap(),
            unlink_initial.len() as c_long
        );
        assert_eq!(first.fsync(unlink_fd).await.unwrap(), 0);
        assert_eq!(second.unlink_at("/open-unlink").await.unwrap(), 0);

        let mut unlink_read = vec![0xff; unlink_initial.len()];
        assert_eq!(
            first
                .pread_by_fd(unlink_fd, unlink_read.as_mut_ptr(), unlink_read.len(), 0)
                .await
                .unwrap(),
            unlink_read.len() as c_long
        );
        assert_eq!(&unlink_read, unlink_initial);
        assert_eq!(
            first
                .pwrite_by_fd(unlink_fd, unlink_after.as_ptr(), unlink_after.len(), 0)
                .await
                .unwrap(),
            unlink_after.len() as c_long
        );
        assert_eq!(first.fsync(unlink_fd).await.unwrap(), 0);
        assert_eq!(first.close(unlink_fd).await.unwrap(), 0);
        assert!(matches!(
            second.open_at("/open-unlink", libc::O_RDONLY, 0o644).await,
            Err(Error::NotFound)
        ));
        let file_info = second.clients[0]
            .lifecycle_file_info(second.context(), unlink_file_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!file_info.exists);

        drop(first);
        drop(second);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn multi_range_write_failure_returns_only_durable_visible_prefix() {
        let (mut client, server_task, data_dir, _trace) =
            lifecycle_direct_contract_client_with_max_extents(1).await;
        client.posix_data_path = PosixDataPath::Lifecycle;

        let fd = client
            .open_at("/partial-write", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let payload = vec![0x5a; BLOCK_SIZE + 4];
        assert_eq!(
            client
                .write_by_fd(fd, payload.as_ptr(), payload.len())
                .await
                .unwrap(),
            BLOCK_SIZE as c_long
        );

        let metadata = client.clients[0]
            .read_metadata(client.context(), "/partial-write".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.size, BLOCK_SIZE);
        let mut beyond_eof = [0xffu8; 4];
        assert_eq!(
            client
                .pread_by_fd(
                    fd,
                    beyond_eof.as_mut_ptr(),
                    beyond_eof.len(),
                    BLOCK_SIZE as i64,
                )
                .await
                .unwrap(),
            0
        );

        assert_eq!(
            client
                .truncate(
                    "/partial-write",
                    i64::try_from(BLOCK_SIZE + beyond_eof.len()).unwrap(),
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            client
                .pread_by_fd(
                    fd,
                    beyond_eof.as_mut_ptr(),
                    beyond_eof.len(),
                    BLOCK_SIZE as i64,
                )
                .await
                .unwrap(),
            beyond_eof.len() as c_long
        );
        assert_eq!(beyond_eof, [0; 4]);

        let stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(stats[0].legacy_write_file_block_ops, 0);
        assert_eq!(stats[0].legacy_write_fabric_block_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(client.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.published_ranges, 1);
        assert_eq!(audit.pending_operations, 0);

        assert_eq!(client.close(fd).await.unwrap(), 0);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn posix_lifecycle_clients_preserve_range_versions_without_legacy_writes() {
        let (first, second, server_task, data_dir, trace) = posix_lifecycle_clients().await;
        let first_fd = first
            .open_at("/shared", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let second_fd = second
            .open_at("/shared", libc::O_RDWR, 0o644)
            .await
            .unwrap();

        let left = b"left";
        let right = b"right";
        let (left_result, right_result) = tokio::join!(
            first.pwrite_by_fd(first_fd, left.as_ptr(), left.len(), 0),
            second.pwrite_by_fd(
                second_fd,
                right.as_ptr(),
                right.len(),
                (BLOCK_SIZE + 7) as i64,
            )
        );
        assert_eq!(left_result.unwrap(), left.len() as c_long);
        assert_eq!(right_result.unwrap(), right.len() as c_long);
        let expected_size = BLOCK_SIZE + 7 + right.len();
        first.clients[0]
            .update_file_metadata_size(
                first.context(),
                first.cred(),
                "/shared".to_owned(),
                left.len(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first.clients[0]
                .read_metadata(first.context(), "/shared".to_owned())
                .await
                .unwrap()
                .unwrap()
                .size,
            expected_size
        );

        let first_version = b"AAAA";
        let second_version = b"BBBB";
        let (first_result, second_result) = tokio::join!(
            first.pwrite_by_fd(first_fd, first_version.as_ptr(), first_version.len(), 0),
            second.pwrite_by_fd(second_fd, second_version.as_ptr(), second_version.len(), 0,)
        );
        assert_eq!(first_result.unwrap(), first_version.len() as c_long);
        assert_eq!(second_result.unwrap(), second_version.len() as c_long);
        let (first_sync, second_sync) =
            tokio::join!(first.fsync(first_fd), second.fsync(second_fd));
        assert_eq!(first_sync.unwrap(), 0);
        assert_eq!(second_sync.unwrap(), 0);

        let mut final_version = [0u8; 4];
        assert_eq!(
            first
                .pread_by_fd(first_fd, final_version.as_mut_ptr(), final_version.len(), 0,)
                .await
                .unwrap(),
            final_version.len() as c_long
        );
        assert!(final_version == *first_version || final_version == *second_version);
        let mut right_read = [0u8; 5];
        assert_eq!(
            first
                .pread_by_fd(
                    first_fd,
                    right_read.as_mut_ptr(),
                    right_read.len(),
                    (BLOCK_SIZE + 7) as i64,
                )
                .await
                .unwrap(),
            right_read.len() as c_long
        );
        assert_eq!(&right_read, right);

        let stats = first.fabric_server_stats().await.unwrap();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].legacy_write_file_block_ops, 0);
        assert_eq!(stats[0].legacy_write_fabric_block_ops, 0);
        let audit = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.published_ranges, 2);
        assert_eq!(audit.pending_operations, 0);

        let events: Vec<serde_json::Value> = std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let successful_operations: HashSet<u64> = events
            .iter()
            .filter(|event| event["event"] == "publish" && event["result"] == "success")
            .filter_map(|event| event["op_id"].as_u64())
            .collect();
        assert_eq!(successful_operations.len(), 4);
        assert!(successful_operations
            .iter()
            .all(|operation_id| *operation_id > 0));

        assert_eq!(first.close(first_fd).await.unwrap(), 0);
        assert_eq!(second.close(second_fd).await.unwrap(), 0);
        assert_eq!(first.rename("/shared", "/renamed", 0).await.unwrap(), 0);
        assert!(first.clients[0]
            .read_metadata(first.context(), "/shared".to_owned())
            .await
            .unwrap()
            .is_none());
        let renamed_file_id = first.clients[0]
            .read_metadata(first.context(), "/renamed".to_owned())
            .await
            .unwrap()
            .unwrap()
            .ino;
        assert_eq!(first.truncate("/renamed", 2).await.unwrap(), 0);
        let renamed_fd = first
            .open_at("/renamed", libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let mut short_read = [0xffu8; 8];
        assert_eq!(
            first
                .pread_by_fd(renamed_fd, short_read.as_mut_ptr(), short_read.len(), 0,)
                .await
                .unwrap(),
            2
        );
        assert_eq!(&short_read[..2], &final_version[..2]);
        assert_eq!(first.truncate("/renamed", 8).await.unwrap(), 0);
        let mut extended_read = [0xffu8; 8];
        assert_eq!(
            first
                .pread_by_fd(
                    renamed_fd,
                    extended_read.as_mut_ptr(),
                    extended_read.len(),
                    0,
                )
                .await
                .unwrap(),
            extended_read.len() as c_long
        );
        assert_eq!(&extended_read[..2], &final_version[..2]);
        assert!(extended_read[2..].iter().all(|byte| *byte == 0));
        assert_eq!(first.close(renamed_fd).await.unwrap(), 0);
        assert_eq!(first.unlink_at("/renamed").await.unwrap(), 0);
        let file_info = first.clients[0]
            .lifecycle_file_info(first.context(), renamed_file_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!file_info.exists);
        let final_audit = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(final_audit.published_ranges, 0);
        assert_eq!(final_audit.pending_operations, 0);
        drop(first);
        drop(second);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn posix_syscall_dispatch_uses_lifecycle_publication_without_legacy_writes() {
        use std::ffi::CString;

        let (client, observer, server_task, data_dir, trace) = posix_lifecycle_clients().await;
        let path = CString::new("/contract/syscall-lifecycle").unwrap();
        let moved = CString::new("/contract/syscall-renamed").unwrap();
        let fd = client
            .syscall(
                libc::SYS_openat as c_long,
                libc::AT_FDCWD as c_long,
                path.as_ptr() as c_long,
                (libc::O_CREAT | libc::O_RDWR) as c_long,
                0o644,
                0,
                0,
            )
            .await
            .unwrap();
        let payload = b"abcdef";
        assert_eq!(
            client
                .syscall(
                    libc::SYS_write as c_long,
                    fd,
                    payload.as_ptr() as c_long,
                    payload.len() as c_long,
                    0,
                    0,
                    0,
                )
                .await
                .unwrap(),
            payload.len() as c_long
        );
        assert_eq!(
            client
                .syscall(libc::SYS_fsync as c_long, fd, 0, 0, 0, 0, 0)
                .await
                .unwrap(),
            0
        );

        let mut readback = [0u8; 6];
        assert_eq!(
            client
                .syscall(
                    libc::SYS_pread64 as c_long,
                    fd,
                    readback.as_mut_ptr() as c_long,
                    readback.len() as c_long,
                    0,
                    0,
                    0,
                )
                .await
                .unwrap(),
            readback.len() as c_long
        );
        assert_eq!(&readback, payload);

        assert_eq!(
            client
                .syscall(libc::SYS_ftruncate as c_long, fd, 3, 0, 0, 0, 0)
                .await
                .unwrap(),
            0
        );
        let mut truncated = [0xffu8; 6];
        assert_eq!(
            client
                .syscall(
                    libc::SYS_pread64 as c_long,
                    fd,
                    truncated.as_mut_ptr() as c_long,
                    truncated.len() as c_long,
                    0,
                    0,
                    0,
                )
                .await
                .unwrap(),
            3
        );
        assert_eq!(&truncated[..3], b"abc");

        assert_eq!(
            client
                .syscall(
                    libc::SYS_renameat2 as c_long,
                    libc::AT_FDCWD as c_long,
                    path.as_ptr() as c_long,
                    libc::AT_FDCWD as c_long,
                    moved.as_ptr() as c_long,
                    0,
                    0,
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            client
                .syscall(libc::SYS_close as c_long, fd, 0, 0, 0, 0, 0)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            client
                .syscall(
                    libc::SYS_unlinkat as c_long,
                    libc::AT_FDCWD as c_long,
                    moved.as_ptr() as c_long,
                    0,
                    0,
                    0,
                    0,
                )
                .await
                .unwrap(),
            0
        );

        let stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].legacy_write_file_block_ops, 0);
        assert_eq!(stats[0].legacy_write_fabric_block_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(client.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.pending_operations, 0);
        assert_eq!(audit.published_ranges, 0);
        let events = std::fs::read_to_string(&trace).unwrap();
        for event in [
            "reserve",
            "publish",
            "read",
            "truncate_file",
            "rename",
            "unlink",
        ] {
            assert!(events.contains(&format!("\"event\":\"{event}\"")));
        }

        drop(client);
        drop(observer);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    async fn create_contract_file(client: &BadfsClient, path: &std::ffi::CString) {
        let fd = client
            .syscall(
                libc::SYS_openat as c_long,
                libc::AT_FDCWD as c_long,
                path.as_ptr() as c_long,
                (libc::O_CREAT | libc::O_RDWR) as c_long,
                0o644,
                0,
                0,
            )
            .await
            .unwrap();
        client
            .syscall(libc::SYS_close as c_long, fd, 0, 0, 0, 0, 0)
            .await
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    async fn contract_stat(client: &BadfsClient, path: &std::ffi::CString) -> libc::stat {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        client
            .syscall(
                libc::SYS_newfstatat as c_long,
                libc::AT_FDCWD as c_long,
                path.as_ptr() as c_long,
                (&mut stat as *mut libc::stat) as c_long,
                libc::AT_SYMLINK_NOFOLLOW as c_long,
                0,
                0,
            )
            .await
            .unwrap();
        stat
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn link_symlink_and_renameat2_syscalls_propagate_rpc_contracts() {
        use std::ffi::CString;

        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        let first = CString::new("/contract/first").unwrap();
        let alias = CString::new("/contract/alias").unwrap();
        create_contract_file(&client, &first).await;
        client
            .syscall(
                libc::SYS_linkat as c_long,
                libc::AT_FDCWD as c_long,
                first.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                alias.as_ptr() as c_long,
                0,
                0,
            )
            .await
            .unwrap();
        let first_stat = contract_stat(&client, &first).await;
        let alias_stat = contract_stat(&client, &alias).await;
        assert_eq!(first_stat.st_ino, alias_stat.st_ino);
        assert_eq!(first_stat.st_nlink, 2);
        assert_eq!(alias_stat.st_nlink, 2);

        let target = CString::new("../first/./payload").unwrap();
        let symlink = CString::new("/contract/symlink").unwrap();
        client
            .syscall(
                libc::SYS_symlinkat as c_long,
                target.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                symlink.as_ptr() as c_long,
                0,
                0,
                0,
            )
            .await
            .unwrap();
        let mut readlink = [0u8; 64];
        let length = client
            .syscall(
                libc::SYS_readlinkat as c_long,
                libc::AT_FDCWD as c_long,
                symlink.as_ptr() as c_long,
                readlink.as_mut_ptr() as c_long,
                readlink.len() as c_long,
                0,
                0,
            )
            .await
            .unwrap() as usize;
        assert_eq!(&readlink[..length], target.as_bytes());
        let symlink_stat = contract_stat(&client, &symlink).await;
        assert_eq!(symlink_stat.st_mode & libc::S_IFMT, libc::S_IFLNK);

        let left = CString::new("/contract/left").unwrap();
        let right = CString::new("/contract/right").unwrap();
        create_contract_file(&client, &left).await;
        create_contract_file(&client, &right).await;
        let left_ino = contract_stat(&client, &left).await.st_ino;
        let right_ino = contract_stat(&client, &right).await.st_ino;

        let no_replace = client
            .syscall(
                libc::SYS_renameat2 as c_long,
                libc::AT_FDCWD as c_long,
                left.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                right.as_ptr() as c_long,
                1,
                0,
            )
            .await;
        assert!(matches!(no_replace, Err(Error::Exists)));
        assert_eq!(contract_stat(&client, &left).await.st_ino, left_ino);
        assert_eq!(contract_stat(&client, &right).await.st_ino, right_ino);

        client
            .syscall(
                libc::SYS_renameat2 as c_long,
                libc::AT_FDCWD as c_long,
                left.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                right.as_ptr() as c_long,
                2,
                0,
            )
            .await
            .unwrap();
        assert_eq!(contract_stat(&client, &left).await.st_ino, right_ino);
        assert_eq!(contract_stat(&client, &right).await.st_ino, left_ino);

        let whiteout = client
            .syscall(
                libc::SYS_renameat2 as c_long,
                libc::AT_FDCWD as c_long,
                left.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                right.as_ptr() as c_long,
                4,
                0,
            )
            .await;
        assert!(matches!(whiteout, Err(Error::NotSupported)));
        let unknown = client
            .syscall(
                libc::SYS_renameat2 as c_long,
                libc::AT_FDCWD as c_long,
                left.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                right.as_ptr() as c_long,
                0x8000,
                0,
            )
            .await;
        assert!(matches!(unknown, Err(Error::Invalid)));

        drop(client);
        server_task.abort();
        let _ = server_task.await;
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn wal_append_and_fsync_eio_reach_syscall_without_publishing_name() {
        use badfs_common::persistence::{PersistenceFaultPoint, PersistenceFaults};
        use std::ffi::CString;

        for point in [
            PersistenceFaultPoint::WalAppend,
            PersistenceFaultPoint::WalFsync,
        ] {
            let faults = Arc::new(PersistenceFaults::default());
            let (client, server_task, data_dir) =
                syscall_contract_client(Some(faults.clone())).await;
            faults.fail_next(point);
            let path = CString::new(format!("/contract/must-not-exist-{point:?}")).unwrap();
            let result = client
                .syscall(
                    libc::SYS_openat as c_long,
                    libc::AT_FDCWD as c_long,
                    path.as_ptr() as c_long,
                    (libc::O_CREAT | libc::O_RDWR) as c_long,
                    0o644,
                    0,
                    0,
                )
                .await;
            assert!(matches!(result, Err(Error::Io)));

            let mut stat: libc::stat = unsafe { std::mem::zeroed() };
            let lookup = client
                .syscall(
                    libc::SYS_newfstatat as c_long,
                    libc::AT_FDCWD as c_long,
                    path.as_ptr() as c_long,
                    (&mut stat as *mut libc::stat) as c_long,
                    libc::AT_SYMLINK_NOFOLLOW as c_long,
                    0,
                    0,
                )
                .await;
            assert!(matches!(lookup, Err(Error::NotFound)));

            drop(client);
            server_task.abort();
            let _ = server_task.await;
            std::fs::remove_dir_all(data_dir).unwrap();
        }
    }

    async fn read(client: &BadfsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = Vec::with_capacity(length);
        client.read_at(filename, offset, &mut *vec).await.unwrap();
    }

    async fn write(client: &BadfsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = (0..1).cycle().take(length).collect();
        client.write_at(filename, offset, &mut *vec).await.unwrap();
    }

    /// Integration test: needs a running BadFS server at BADFS_SERVERS.
    /// Run with `cargo test -p badfs-client -- --ignored test_read`.
    #[tokio::test]
    #[ignore]
    async fn test_read() {
        let client = BadfsClient::new().await.unwrap();
        write(&client, "/filename", 1000, 0).await;
        write(&client, "/", 5, 36237).await;
        read(&client, "/", 10000, 36237).await;
        write(&client, "/", 5, 36237).await;
        read(&client, "/", 10000, 36237).await;
        write(&client, "/", 11, 0).await;
        read(&client, "/", 10000, 0).await;
        write(&client, "/", 11, 0).await;
        read(&client, "/", 10000, 0).await;
        write(&client, "/", 6, 5155).await;
        read(&client, "/", 10000, 5155).await;
        write(&client, "/", 6, 5155).await;
        read(&client, "/", 10000, 5155).await;
        read(&client, "/", 10000, 13107).await;
    }

    /// Integration test: needs a running BadFS server at BADFS_SERVERS.
    /// Run with `cargo test -p badfs-client -- --ignored test_write`.
    #[tokio::test]
    #[ignore]
    async fn test_write() {
        let client = BadfsClient::new().await.unwrap();
        const LEN: usize = 47008;
        let mut vector: Vec<u8> = (0..233).cycle().take(LEN * 5).collect();
        client
            .write_at("/QFR", 0, &mut vector[0..LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN, &mut vector[LEN..2 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 2, &mut vector[2 * LEN..3 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 3, &mut vector[3 * LEN..4 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 4, &mut vector[4 * LEN..5 * LEN])
            .await
            .unwrap();
        let mut buf = [0; 20];
        client.read_at("/QFR", 0, &mut buf).await.unwrap();
        // assert_eq!(&vector, &buf);
    }

    #[test]
    fn normalizes_inner_paths_for_directory_walkers() {
        assert_eq!(
            BadfsClient::normalize_inner_path("/io500//ior-easy/./file"),
            "/io500/ior-easy/file"
        );
        assert_eq!(
            BadfsClient::normalize_inner_path("/io500/a/../b/"),
            "/io500/b"
        );
    }

    #[test]
    fn access_pieces_map_global_blocks_to_server_local_offsets() {
        let pieces = access_pieces_for(2, 1, BLOCK_SIZE * 2 + 16, BLOCK_SIZE - 8);
        assert_eq!(
            pieces,
            vec![
                AccessPiece {
                    client_id: 1,
                    server_offset: BLOCK_SIZE - 8,
                    buf_offset: 0,
                    length: 8,
                },
                AccessPiece {
                    client_id: 0,
                    server_offset: 0,
                    buf_offset: 8,
                    length: BLOCK_SIZE,
                },
                AccessPiece {
                    client_id: 1,
                    server_offset: BLOCK_SIZE,
                    buf_offset: BLOCK_SIZE + 8,
                    length: BLOCK_SIZE,
                },
                AccessPiece {
                    client_id: 0,
                    server_offset: BLOCK_SIZE,
                    buf_offset: BLOCK_SIZE * 2 + 8,
                    length: 8,
                },
            ]
        );
    }

    #[test]
    fn trusted_mapping_uses_only_the_client_local_device() {
        let region = badfs_common::fabric::FabricRegionId::from_u128(7);
        let session = FabricSession {
            session_id: 1,
            client_owner: 2,
            server_owner: 3,
            protocol_version: badfs_common::fabric::FABRIC_PROTOCOL_VERSION,
            server_epoch: 4,
            kind: FabricKind::Cxl,
            selected_region: Some(region),
            capabilities: badfs_common::fabric::FabricCapabilities::RPC_BLOB
                | badfs_common::fabric::FabricCapabilities::SHARED_REGION
                | badfs_common::fabric::FabricCapabilities::TRUSTED_DIRECT_FINAL,
            region_size: 4096,
            trusted_local_path: Some("/server/path-must-not-be-opened".to_owned()),
            lease_epoch: 5,
            client_partition: None,
            server_partition: None,
            staging_slot_size: 0,
        };

        assert_eq!(
            trusted_mapping_spec(
                &session,
                Some(region),
                Some("/client/resolved-device"),
                true,
            ),
            Some(("/client/resolved-device", 4096))
        );
        assert_eq!(
            trusted_mapping_spec(
                &session,
                Some(badfs_common::fabric::FabricRegionId::from_u128(8)),
                Some("/client/resolved-device"),
                true,
            ),
            None
        );
        assert_eq!(
            trusted_mapping_spec(
                &session,
                Some(region),
                Some("/client/resolved-device"),
                false,
            ),
            None
        );
    }

    #[test]
    fn lifecycle_direct_mapping_resolves_only_the_client_local_device() {
        let region = FabricRegionId::from_u128(0x77);
        let session = FabricSession {
            session_id: 1,
            client_owner: 2,
            server_owner: 3,
            protocol_version: FABRIC_PROTOCOL_VERSION,
            server_epoch: 4,
            kind: FabricKind::Cxl,
            selected_region: Some(region),
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL,
            region_size: 4096,
            trusted_local_path: None,
            lease_epoch: 5,
            client_partition: None,
            server_partition: None,
            staging_slot_size: 0,
        };

        assert_eq!(
            lifecycle_direct_mapping_spec(
                &session,
                Some(region),
                Some("/client/lifecycle-v2.pool"),
                true,
            ),
            Some("/client/lifecycle-v2.pool")
        );
        assert_eq!(
            lifecycle_direct_mapping_spec(
                &session,
                Some(FabricRegionId::from_u128(0x88)),
                Some("/client/lifecycle-v2.pool"),
                true,
            ),
            None
        );
        assert_eq!(
            lifecycle_direct_mapping_spec(&session, Some(region), None, true),
            None
        );
    }

    #[test]
    fn staged_mapping_uses_only_the_client_local_device_and_fixed_partitions() {
        let region = badfs_common::fabric::FabricRegionId::from_u128(17);
        let client_partition = badfs_common::fabric::FabricPartition {
            region_id: region,
            owner: 2,
            offset: 4096,
            length: 4096,
        };
        let server_partition = badfs_common::fabric::FabricPartition {
            region_id: region,
            owner: 3,
            offset: 0,
            length: 4096,
        };
        let session = FabricSession {
            session_id: 11,
            client_owner: 2,
            server_owner: 3,
            protocol_version: badfs_common::fabric::FABRIC_PROTOCOL_VERSION,
            server_epoch: 4,
            kind: FabricKind::Cxl,
            selected_region: Some(region),
            capabilities: badfs_common::fabric::FabricCapabilities::RPC_BLOB
                | badfs_common::fabric::FabricCapabilities::SHARED_REGION
                | badfs_common::fabric::FabricCapabilities::STAGED_IO,
            region_size: 8192,
            trusted_local_path: None,
            lease_epoch: 5,
            client_partition: Some(client_partition),
            server_partition: Some(server_partition),
            staging_slot_size: 4096,
        };

        assert_eq!(
            staged_mapping_spec(&session, Some(region), Some("/client/staging-device"), true,),
            Some(("/client/staging-device", client_partition, server_partition,))
        );
        assert_eq!(
            staged_mapping_spec(
                &session,
                Some(badfs_common::fabric::FabricRegionId::from_u128(18)),
                Some("/client/staging-device"),
                true,
            ),
            None
        );
        assert_eq!(
            staged_mapping_spec(
                &session,
                Some(region),
                Some("/client/staging-device"),
                false,
            ),
            None
        );
    }

    #[test]
    fn staged_client_mapping_publishes_and_validates_private_copies() {
        use badfs_common::fabric::{fabric_checksum, CxlBufferRef};
        use std::fs::OpenOptions;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "badfs-client-staging-{}-{nonce}",
            std::process::id()
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(8192).unwrap();
        let region = FabricRegionId::from_u128(19);
        let mappings = FabricStagingMappings::try_open(
            path.to_str().unwrap(),
            FabricPartition {
                region_id: region,
                owner: 2,
                offset: 4096,
                length: 4096,
            },
            FabricPartition {
                region_id: region,
                owner: 3,
                offset: 0,
                length: 4096,
            },
        )
        .unwrap();
        assert!(mappings.is_enabled());
        assert!(mappings.disable());
        assert!(!mappings.is_enabled());
        assert!(!mappings.disable());

        let mut write_reference = CxlBufferRef {
            region_id: region,
            owner: 2,
            lease_id: 1,
            lease_epoch: 5,
            generation: 1,
            offset: 4096,
            length: 7,
            checksum: 0,
        };
        mappings
            .publish_client_write(&mut write_reference, b"publish")
            .unwrap();
        assert_eq!(write_reference.checksum, fabric_checksum(b"publish"));

        let server_write =
            FabricRegionMapping::open(&path, 0, 4096, FabricMapAccess::ReadWrite).unwrap();
        server_write.write(0, b"consume").unwrap();
        let mut read_reference = CxlBufferRef {
            region_id: region,
            owner: 3,
            lease_id: 2,
            lease_epoch: 5,
            generation: 1,
            offset: 0,
            length: 7,
            checksum: fabric_checksum(b"consume"),
        };
        assert_eq!(
            mappings.copy_server_read(&read_reference).unwrap(),
            b"consume"
        );
        read_reference.checksum = read_reference.checksum.wrapping_add(1);
        assert_eq!(
            mappings
                .copy_server_read(&read_reference)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn ambiguous_staged_responses_choose_side_effect_safe_actions() {
        assert_eq!(
            ambiguous_staged_action(StagedRpcPhase::ReserveWrite),
            AmbiguousStagedAction::AbortThenFallback
        );
        assert_eq!(
            ambiguous_staged_action(StagedRpcPhase::ProduceRead),
            AmbiguousStagedAction::AbortThenFallback
        );
        assert_eq!(
            ambiguous_staged_action(StagedRpcPhase::CommitWrite),
            AmbiguousStagedAction::AbortThenFail
        );
        assert_eq!(
            ambiguous_staged_action(StagedRpcPhase::ReleaseRead),
            AmbiguousStagedAction::AbortThenReturnRead
        );
    }

    #[test]
    fn staged_batches_group_by_server_and_respect_each_session_limit() {
        let region = FabricRegionId::from_u128(31);
        let partition = |owner, offset| FabricPartition {
            region_id: region,
            owner,
            offset,
            length: 8192,
        };
        let session = |owner, batched| FabricSession {
            session_id: owner,
            client_owner: owner,
            server_owner: owner + 100,
            protocol_version: FABRIC_PROTOCOL_VERSION,
            server_epoch: 4,
            kind: FabricKind::Cxl,
            selected_region: Some(region),
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::STAGED_IO
                | if batched {
                    FabricCapabilities::BATCHED_IO
                } else {
                    FabricCapabilities::NONE
                },
            region_size: 16 * 1024,
            trusted_local_path: None,
            lease_epoch: 5,
            client_partition: Some(partition(owner, 8192)),
            server_partition: Some(partition(owner + 100, 0)),
            staging_slot_size: 4096,
        };
        let sessions = vec![session(10, true), session(20, false)];
        let pieces = vec![
            AccessPiece {
                client_id: 0,
                server_offset: 0,
                buf_offset: 0,
                length: 8,
            },
            AccessPiece {
                client_id: 1,
                server_offset: 0,
                buf_offset: 8,
                length: 8,
            },
            AccessPiece {
                client_id: 0,
                server_offset: 8,
                buf_offset: 16,
                length: 8,
            },
            AccessPiece {
                client_id: 1,
                server_offset: 8,
                buf_offset: 24,
                length: 8,
            },
            AccessPiece {
                client_id: 0,
                server_offset: 16,
                buf_offset: 32,
                length: 8,
            },
        ];

        let batches = staged_access_batches(&pieces, &sessions);
        assert_eq!(batches.len(), 4);
        assert_eq!(batches[0].client_id, 0);
        assert_eq!(batches[0].pieces, vec![pieces[0], pieces[2]]);
        assert_eq!(batches[1].client_id, 0);
        assert_eq!(batches[1].pieces, vec![pieces[4]]);
        assert_eq!(batches[2].client_id, 1);
        assert_eq!(batches[2].pieces, vec![pieces[1]]);
        assert_eq!(batches[3].client_id, 1);
        assert_eq!(batches[3].pieces, vec![pieces[3]]);
    }
}
