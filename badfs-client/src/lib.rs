pub mod cxl_serving;
mod rpc;

use crate::cxl_serving::{CxlServingClient, CxlServingEvidence, ServingClient};

use badfs_common::backend::LifecyclePublicationDescriptor;
use badfs_common::cred::Cred;
use badfs_common::fabric::{
    fabric_batch_limit, fabric_checksum, CxlBufferRef, FabricCapabilities, FabricDataPath,
    FabricEndpoint, FabricIoDirection, FabricKind, FabricPartition, FabricPathCounters,
    FabricPathStats, FabricRegionId, FabricSession, FABRIC_PROTOCOL_VERSION,
    FABRIC_STAGING_ALIGNMENT,
};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::fs_ops::FIXED_READ_CONTROL_MAX_ITEMS;
#[cfg(test)]
use badfs_common::lifecycle::LIFECYCLE_DIRECT_ARENA_SLOT_BYTES;
use badfs_common::lifecycle::{
    lifecycle_data_placement, lifecycle_direct_arena_slot_length_valid,
    lifecycle_direct_semantic_range_length_valid, lifecycle_remote_shard_file_id,
    lifecycle_remote_shard_identity, LifecycleAudit, LifecycleDirectGrant,
    LifecycleDirectWriteBatchItem, LifecycleDirtySpan, LifecycleFailpointSpec, LifecycleFileInfo,
    LifecycleOperationIdGrant, LifecycleOperationResult, LifecycleOperationStatus,
    LifecycleReadGrant, LifecycleReadSnapshotEntry, LifecycleReadSnapshotGrant,
    LifecycleReadSnapshotRelease, LifecycleReserveRequest, LifecycleWritePrecondition,
    LogicalRange, LIFECYCLE_DIRECT_ARENA_MAX_SLOTS, LIFECYCLE_NO_PAYLOAD_CHECKSUM,
    LIFECYCLE_READ_BATCH_MAX, LIFECYCLE_READ_RELEASE_MAX,
};
use badfs_common::locks::{LockKind, LockScope};
use badfs_common::rpc::*;
use badfs_common::serving_transport::bootstrap::{
    ServingBootstrapRequest, ServingLaneRole, SERVING_FORMAT_GENERATION,
};
use badfs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use badfs_common::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryCleanAuthorization, RecoveryCleanStop, RecoveryControlIdentity,
    RecoveryControlOp, RecoveryControlResponse, RecoveryLaneRetirement,
};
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
use badfs_common::observation::{
    ComponentId, ObservationContext, ObservationKey, ObservationKind, ObservationResult,
    ObservationStatus, ObserverHandle, ProcessIdentity, ProcessRole, RootSyscallFamily, StageId,
};
use libc::{c_char, c_int, mode_t};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::convert::TryFrom;
use std::ffi::CStr;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

type Result<U> = std::result::Result<U, badfs_common::error::Error>;
const BADFS_IOV_MAX: usize = 1024;
const LIFECYCLE_OPERATION_ID_BATCH: u32 = 4096;
const METADATA_UPDATE_RETRY_LIMIT: usize = 64;
const DIRECT_TRACE_SCHEMA: &str = "badfs.direct-map-trace.v1";
const LIFECYCLE_SMALL_RANGE: usize = 4 * 1024;
const LIFECYCLE_MEDIUM_IO_MAX: usize = 64 * 1024;
// Bound each endpoint's owner-private dirty DAX residency. The reservation may
// be coarse, but close/fsync persists only bytes that the writer actually
// dirtied (plus a complete logical range when the writer established its zero
// base). Allocation, ownership, and persistence therefore remain independent
// granularities.
const LIFECYCLE_WRITE_WINDOW_MAX_BYTES: usize = 32 * BLOCK_SIZE;
const LIFECYCLE_WRITE_ARENA_REFILL_MAX_BYTES: usize = 16 * BLOCK_SIZE;
const DEFAULT_LIFECYCLE_READ_CACHE_ENTRIES: usize = 2048;
static RPC_CONTEXT_TEMPLATE: OnceLock<tarpc::context::Context> = OnceLock::new();

fn required_nonzero_env_u64(name: &str) -> Result<u64> {
    std::env::var(name)
        .map_err(|_| Error::Invalid)?
        .parse::<u64>()
        .ok()
        .filter(|value| *value != 0)
        .ok_or(Error::Invalid)
}

fn serving_incarnation_for(cluster_generation: u64, authority: u32) -> Result<u64> {
    if cluster_generation > u64::from(u32::MAX) {
        return Err(Error::Invalid);
    }
    Ok((cluster_generation << 32) | u64::from(authority) + 1)
}

struct DirectMapTrace {
    path: PathBuf,
    strict: bool,
    stdout: bool,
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

type LifecycleReadCacheKey = (usize, u64, LogicalRange);
type LifecycleWriteArena = HashMap<u32, Vec<LifecycleWriteArenaSlot>>;
type LifecycleWriteWindowKey = (usize, u64, LogicalRange);

#[derive(Clone, Copy)]
struct LifecycleWriteArenaSlot {
    grant: LifecycleDirectGrant,
    /// False only while the grant has never left the refill pool. Once a slot
    /// is selected for a write, conservatively retain the hardware-revoke
    /// requirement even if mapping or initialization later fails.
    possibly_mapped: bool,
}

struct PendingLifecycleWrite {
    grant: LifecycleDirectGrant,
    mapping: FabricRegionMapping,
    facts: DirectDeviceFacts,
    dirty_spans: Vec<LifecycleDirtySpan>,
    zero_initialized: bool,
}

struct CachedPublicationMapping {
    region_id: FabricRegionId,
    mapping_offset: u64,
    mapping_length: u64,
    mapping: FabricRegionMapping,
}

struct CachedLifecycleDataRegion {
    region_id: FabricRegionId,
    mapping_offset: u64,
    mapping_length: u64,
    mapping: FabricRegionMapping,
    facts: DirectDeviceFacts,
}

enum LifecycleReadMapping {
    /// The production path maps the authority's read-only data partition once
    /// during client setup and creates only logical range views thereafter.
    Shared(Arc<CachedLifecycleDataRegion>),
    /// Retained for small test/compatibility clients assembled without the
    /// normal constructor. Candidate IO500 runs must report zero uses.
    Dynamic(FabricRegionMapping),
}

impl LifecycleReadMapping {
    fn region(&self) -> &FabricRegionMapping {
        match self {
            Self::Shared(region) => &region.mapping,
            Self::Dynamic(mapping) => mapping,
        }
    }

    fn release(self) -> std::io::Result<()> {
        match self {
            Self::Shared(_) => Ok(()),
            Self::Dynamic(mapping) => mapping.unmap(),
        }
    }
}

struct CachedLifecycleRead {
    grant: LifecycleReadGrant,
    mapping: LifecycleReadMapping,
    facts: DirectDeviceFacts,
    publication: Arc<CachedPublicationMapping>,
    prefetched: bool,
    /// Per-range grants own a server lease. Snapshot-derived mappings borrow
    /// the enclosing file snapshot lifetime and therefore only unmap locally.
    owns_range_lease: bool,
}

struct CachedLifecycleReadSnapshot {
    grant: LifecycleReadSnapshotGrant,
    entries: BTreeMap<LogicalRange, LifecycleReadSnapshotEntry>,
    /// Exact canonical ranges for which this client installed a DAX mapping.
    /// The server validates this subset on release before accounting trusted
    /// direct reads; merely receiving layout metadata is not counted as I/O.
    mapped_ranges: BTreeSet<LogicalRange>,
}

struct PreparedLifecycleReadSnapshotClose {
    grant: LifecycleReadSnapshotGrant,
    mapped_ranges: Vec<LogicalRange>,
    completed: bool,
}

#[derive(Default)]
struct LifecycleReadCache {
    entries: HashMap<LifecycleReadCacheKey, CachedLifecycleRead>,
    insertion_order: VecDeque<LifecycleReadCacheKey>,
}

impl LifecycleReadCache {
    fn remove(&mut self, key: &LifecycleReadCacheKey) -> Option<CachedLifecycleRead> {
        self.entries.remove(key)
    }

    fn insert(
        &mut self,
        key: LifecycleReadCacheKey,
        entry: CachedLifecycleRead,
        capacity: usize,
    ) -> Option<(LifecycleReadCacheKey, CachedLifecycleRead)> {
        let replaced = self.entries.insert(key, entry);
        self.insertion_order.push_back(key);
        if let Some(replaced) = replaced {
            return Some((key, replaced));
        }
        while self.entries.len() > capacity {
            let Some(victim) = self.insertion_order.pop_front() else {
                break;
            };
            if victim != key {
                if let Some(entry) = self.remove(&victim) {
                    return Some((victim, entry));
                }
            }
        }
        None
    }

    fn drain(&mut self) -> Vec<(LifecycleReadCacheKey, CachedLifecycleRead)> {
        self.insertion_order.clear();
        self.entries.drain().collect()
    }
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
            stdout: std::env::var("BADFS_CXL_DIRECT_TRACE_STDOUT").as_deref() == Ok("1"),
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
        let encoded = serde_json::to_vec(&serde_json::json!({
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
        let result = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .and_then(|mut file| {
                file.write_all(&encoded)?;
                file.write_all(b"\n")?;
                file.flush()
            });
        match result {
            Ok(()) => {
                if self.stdout {
                    write_stdout_record(b"BADFS_DIRECT_MAP_TRACE_JSON ", &encoded)?;
                }
                Ok(())
            }
            Err(_) if !self.strict => {
                log::warn!("badfs: direct mapping trace write failed");
                Ok(())
            }
            Err(_) => Err(Error::Io),
        }
    }
}

fn write_stdout_record(prefix: &[u8], encoded: &[u8]) -> Result<()> {
    let mut line = Vec::with_capacity(prefix.len() + encoded.len() + 1);
    line.extend_from_slice(prefix);
    line.extend_from_slice(encoded);
    line.push(b'\n');
    // Avoid stdio splitting a proof record and allowing another guest process
    // to splice bytes into it on the shared console.
    let written = unsafe { libc::write(libc::STDOUT_FILENO, line.as_ptr().cast(), line.len()) };
    if written == line.len() as libc::ssize_t {
        Ok(())
    } else {
        Err(Error::Io)
    }
}

#[cfg(test)]
fn prefixed_encoded_trace_line(prefix: &str, encoded: &[u8]) -> Result<String> {
    let json = std::str::from_utf8(encoded).map_err(|_| Error::Io)?;
    Ok(format!("{prefix} {json}"))
}

#[cfg(test)]
fn prefixed_trace_line<T: Serialize>(prefix: &str, value: &T) -> Result<String> {
    let encoded = serde_json::to_vec(value).map_err(|_| Error::Io)?;
    prefixed_encoded_trace_line(prefix, &encoded)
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

pub struct BadfsConfig {
    pub server_address: Vec<String>,
    pub base_path: String,
    pub fsync_on_close: bool,
    pub track_open_set: bool,
    pub fabric_region_id: Option<FabricRegionId>,
    pub fabric_device: Option<String>,
    pub staged_io: bool,
    pub batched_io: bool,
    pub lifecycle_direct_final: bool,
    pub lifecycle_direct_required: bool,
    pub lifecycle_direct_read: bool,
    pub lifecycle_direct_read_required: bool,
    pub lifecycle_coherent_publication: bool,
    pub lifecycle_coherent_read_cache: bool,
    pub lifecycle_read_cache_entries: usize,
    /// Owner-private direct-write slots obtained per server and semantic
    /// size-class refill. Zero disables the arena fast path.
    pub lifecycle_write_arena_slots: u32,
    /// One client-local lifecycle mapping per configured server. A server
    /// owns its pool and file-id namespace independently.
    pub lifecycle_devices: Vec<Option<String>>,
    pub cxl_map_alignment: u64,
    pub cxl_direct_trace_path: Option<PathBuf>,
    pub posix_data_path: PosixDataPath,
    pub serving_transport: ServingTransport,
    pub lifecycle_region_size: u64,
    pub serving_max_clients: u32,
    pub client_endpoint_id: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServingTransport {
    Legacy,
    Cxl,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct RecoveryCheckpointEvidence {
    pub schema_version: &'static str,
    pub server: u32,
    pub retirement: RecoveryLaneRetirement,
    pub checkpoint: RecoveryCheckpoint,
    pub transport: CxlServingEvidence,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct CleanRestartControlEvidence {
    pub schema_version: &'static str,
    pub server: u32,
    pub retirement: RecoveryLaneRetirement,
    pub clean_stop: RecoveryCleanStop,
    pub authorization: RecoveryCleanAuthorization,
    pub transport: CxlServingEvidence,
}

impl ServingTransport {
    fn from_env() -> Result<Self> {
        match std::env::var("BADFS_SERVING_TRANSPORT") {
            Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
                "legacy" => Ok(Self::Legacy),
                "cxl" => Ok(Self::Cxl),
                _ => Err(Error::Invalid),
            },
            Err(std::env::VarError::NotPresent) => Ok(Self::Legacy),
            Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
        }
    }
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
    if !sessions.is_empty()
        && sessions
            .iter()
            .all(|session| session.capabilities.contains(required))
    {
        Ok(())
    } else {
        Err(Error::NotSupported)
    }
}

/// Validate the server-owned allocator ranges before opening any lifecycle
/// direct mapping. Several servers may intentionally share one CXL region,
/// but their attested partitions must be bounded and pairwise disjoint.
fn validate_lifecycle_direct_partitions(sessions: &[FabricSession]) -> Result<()> {
    let mut by_region = HashMap::<FabricRegionId, Vec<(u64, u64)>>::new();
    for session in sessions {
        if !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
            && !session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)
        {
            continue;
        }
        let region = session.selected_region.ok_or(Error::Invalid)?;
        let partition = session.server_partition.ok_or(Error::Invalid)?;
        let end = partition
            .offset
            .checked_add(partition.length)
            .filter(|end| {
                partition.length != 0
                    && partition.offset.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
                    && partition.length.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
                    && *end <= session.region_size
            })
            .ok_or(Error::Invalid)?;
        if partition.region_id != region || partition.owner != session.server_owner {
            return Err(Error::Invalid);
        }
        by_region
            .entry(region)
            .or_default()
            .push((partition.offset, end));
    }
    for partitions in by_region.values_mut() {
        partitions.sort_unstable_by_key(|partition| partition.0);
        if partitions.windows(2).any(|pair| pair[0].1 > pair[1].0) {
            return Err(Error::Invalid);
        }
    }
    Ok(())
}

fn parse_lifecycle_devices(
    server_count: usize,
    plural: Option<&str>,
    singular: Option<&str>,
) -> Result<Vec<Option<String>>> {
    if server_count == 0 {
        return Err(Error::Invalid);
    }
    if plural.is_some() && singular.is_some() {
        return Err(Error::Invalid);
    }
    if let Some(value) = plural {
        let devices = value
            .split(',')
            .map(str::trim)
            .map(|device| {
                if device.is_empty() {
                    Err(Error::Invalid)
                } else {
                    Ok(Some(device.to_owned()))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        if devices.len() != server_count {
            return Err(Error::Invalid);
        }
        return Ok(devices);
    }
    match singular.map(str::trim).filter(|device| !device.is_empty()) {
        Some(device) if server_count == 1 => Ok(vec![Some(device.to_owned())]),
        Some(_) => Err(Error::Invalid),
        None => Ok((0..server_count).map(|_| None).collect()),
    }
}

impl BadfsConfig {
    fn new() -> Result<Self> {
        reject_retired_trusted_direct_final_from_env()?;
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
        let lifecycle_direct_required = env_bool_checked("BADFS_LIFECYCLE_DIRECT_REQUIRED", false)?;
        if lifecycle_direct_required && !fabric_mmap_enabled {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_final = (env_bool("BADFS_LIFECYCLE_DIRECT_FINAL", false)
            || lifecycle_direct_required)
            && fabric_mmap_enabled;
        let lifecycle_direct_read_required =
            env_bool_checked("BADFS_LIFECYCLE_DIRECT_READ_REQUIRED", false)?;
        let lifecycle_coherent_read_cache =
            env_bool_checked("BADFS_LIFECYCLE_COHERENT_READ_CACHE", false)?;
        let lifecycle_coherent_publication = lifecycle_coherent_read_cache
            || env_bool_checked("BADFS_LIFECYCLE_COHERENT_PUBLICATION", false)?;
        if (lifecycle_direct_read_required || lifecycle_coherent_publication)
            && !fabric_mmap_enabled
        {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_read = (env_bool("BADFS_LIFECYCLE_DIRECT_READ", false)
            || lifecycle_direct_read_required
            || lifecycle_coherent_publication)
            && fabric_mmap_enabled;
        let lifecycle_device = std::env::var("BADFS_LIFECYCLE_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let lifecycle_devices_value = std::env::var("BADFS_LIFECYCLE_DEVICES")
            .ok()
            .map(|paths| paths.trim().to_owned())
            .filter(|paths| !paths.is_empty());
        let lifecycle_devices = parse_lifecycle_devices(
            server_address.len(),
            lifecycle_devices_value.as_deref(),
            lifecycle_device.as_deref(),
        )?;
        if (lifecycle_direct_required
            || lifecycle_direct_read_required
            || lifecycle_coherent_publication)
            && lifecycle_devices.iter().any(Option::is_none)
        {
            return Err(Error::NotSupported);
        }
        if server_address.len() > 1
            && fabric_region_id.is_some()
            && (lifecycle_direct_final || lifecycle_direct_read)
        {
            // A scalar expected region cannot describe independent pools.
            // Multi-server direct mode derives each region from its local
            // device path and therefore rejects this ambiguous override.
            return Err(Error::Invalid);
        }
        let lifecycle_read_cache_entries = std::env::var("BADFS_LIFECYCLE_READ_CACHE_ENTRIES")
            .ok()
            .map(|value| value.parse::<usize>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(DEFAULT_LIFECYCLE_READ_CACHE_ENTRIES);
        if lifecycle_coherent_read_cache && lifecycle_read_cache_entries == 0 {
            return Err(Error::Invalid);
        }
        let lifecycle_write_arena_slots = std::env::var("BADFS_LIFECYCLE_WRITE_ARENA_SLOTS")
            .ok()
            .map(|value| value.parse::<u32>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(0);
        if lifecycle_write_arena_slots > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS
            || (lifecycle_write_arena_slots != 0
                && (!lifecycle_direct_final || lifecycle_devices.iter().any(Option::is_none)))
        {
            return Err(Error::Invalid);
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
        let serving_transport = ServingTransport::from_env()?;
        let lifecycle_region_size = std::env::var("BADFS_LIFECYCLE_REGION_SIZE")
            .ok()
            .map(|value| value.parse::<u64>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(0);
        let serving_max_clients = std::env::var("BADFS_SERVING_MAX_CLIENTS")
            .ok()
            .map(|value| value.parse::<u32>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(64);
        let client_endpoint_id = std::env::var("BADFS_CLIENT_ENDPOINT_ID")
            .ok()
            .map(|value| value.parse::<u32>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(0);
        if serving_transport == ServingTransport::Cxl
            && (posix_data_path != PosixDataPath::Lifecycle
                || !track_open_set
                || !lifecycle_direct_required
                || !lifecycle_direct_read_required
                || lifecycle_region_size == 0
                || serving_max_clients == 0
                || client_endpoint_id
                    >= ServingRegionLayout::client_lane_count_for(serving_max_clients)
                || lifecycle_devices.iter().any(Option::is_none))
        {
            return Err(Error::Invalid);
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
            lifecycle_direct_final,
            lifecycle_direct_required,
            lifecycle_direct_read,
            lifecycle_direct_read_required,
            lifecycle_coherent_publication,
            lifecycle_coherent_read_cache,
            lifecycle_read_cache_entries,
            lifecycle_write_arena_slots,
            lifecycle_devices,
            cxl_map_alignment,
            cxl_direct_trace_path,
            posix_data_path,
            serving_transport,
            lifecycle_region_size,
            serving_max_clients,
            client_endpoint_id,
        })
    }

    fn lifecycle_device(&self, server_id: usize) -> Option<&str> {
        self.lifecycle_devices
            .get(server_id)
            .and_then(|path| path.as_deref())
    }

    fn local_region_id(&self, server_id: usize) -> Option<FabricRegionId> {
        if self.lifecycle_direct_final || self.lifecycle_direct_read {
            self.lifecycle_device(server_id).and_then(|path| {
                derived_region_id_for_path(path, self.fabric_region_id, "lifecycle direct-final")
            })
        } else if self.staged_io {
            self.fabric_device.as_ref().and_then(|path| {
                derived_region_id_for_path(path, self.fabric_region_id, "fabric mapping")
            })
        } else {
            None
        }
    }

    fn serving_layout(&self, server_id: usize) -> Result<ServingRegionLayout> {
        if server_id >= self.server_address.len() {
            return Err(Error::Invalid);
        }
        let server_count = u64::try_from(self.server_address.len()).map_err(|_| Error::Invalid)?;
        let partition_size = self
            .lifecycle_region_size
            .checked_div(server_count)
            .filter(|size| *size != 0 && size.is_multiple_of(self.cxl_map_alignment))
            .ok_or(Error::Invalid)?;
        let partition_offset = u64::try_from(server_id)
            .ok()
            .and_then(|id| id.checked_mul(partition_size))
            .ok_or(Error::Invalid)?;
        ServingRegionLayout::new(
            partition_offset,
            partition_size,
            self.serving_max_clients,
            DEFAULT_LANE_DEPTH,
            self.cxl_map_alignment,
        )
        .map_err(|_| Error::Invalid)
    }

    fn fabric_endpoint(&self, owner: u64, server_id: usize) -> FabricEndpoint {
        let local_region = self.local_region_id(server_id);
        let lifecycle_device = self.lifecycle_device(server_id);
        let has_local_region = local_region.is_some();
        let mut capabilities = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
        if has_local_region {
            capabilities = capabilities | FabricCapabilities::SHARED_REGION;
            if self.lifecycle_direct_final && lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
            }
            if self.lifecycle_direct_read && lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::LIFECYCLE_DIRECT_READ;
            }
            if self.lifecycle_coherent_publication && lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION;
                // Request the direct metadata view only alongside the shared
                // coherent-publication contract. The server advertises it
                // dynamically after the runtime store is installed.
                capabilities = capabilities | FabricCapabilities::DIRECT_METADATA_READ;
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
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
    }
}

/// Report whether preload initialization is operating under a strict lifecycle
/// direct contract. Invalid required-mode values are errors: silently treating
/// them as optional could route a claimed direct run to the host filesystem.
pub fn strict_lifecycle_direct_requested_from_env() -> Result<bool> {
    Ok(env_bool_checked("BADFS_LIFECYCLE_DIRECT_REQUIRED", false)?
        || env_bool_checked("BADFS_LIFECYCLE_DIRECT_READ_REQUIRED", false)?)
}

const RETIRED_TRUSTED_DIRECT_FINAL_TOKEN: &str = "BADFS_TRUSTED_DIRECT_FINAL_RETIRED";

fn parse_retired_trusted_direct_final(value: Option<&str>) -> Result<()> {
    match value.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("0" | "false" | "no" | "off") => Ok(()),
        Some("1" | "true" | "yes" | "on") => Err(Error::NotSupported),
        Some(_) => Err(Error::Invalid),
    }
}

/// Reject the retired whole-pool direct configuration before any network I/O.
/// Preload users call the same guard before deciding whether client-init errors
/// may safely fall back to the kernel.
pub fn reject_retired_trusted_direct_final_from_env() -> Result<()> {
    let parsed = match std::env::var("BADFS_TRUSTED_DIRECT_FINAL") {
        Ok(value) => parse_retired_trusted_direct_final(Some(&value)),
        Err(std::env::VarError::NotPresent) => parse_retired_trusted_direct_final(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
    };
    if let Err(error) = parsed {
        let message = format!(
            "{RETIRED_TRUSTED_DIRECT_FINAL_TOKEN}: BADFS_TRUSTED_DIRECT_FINAL is retired; use BADFS_LIFECYCLE_DIRECT_REQUIRED and BADFS_LIFECYCLE_DIRECT_READ_REQUIRED"
        );
        eprintln!("{message}");
        log::error!("{message}");
        return Err(error);
    }
    Ok(())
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
    pub realpath_ops: u64,
    pub read_ops: u64,
    pub read_bytes: u64,
    pub read_size_le_4k_ops: u64,
    pub read_size_4k_to_64k_ops: u64,
    pub read_size_64k_to_1m_ops: u64,
    pub read_size_gt_1m_ops: u64,
    pub read_max_bytes: u64,
    pub write_ops: u64,
    pub write_bytes: u64,
    pub write_size_le_4k_ops: u64,
    pub write_size_4k_to_64k_ops: u64,
    pub write_size_64k_to_1m_ops: u64,
    pub write_size_gt_1m_ops: u64,
    pub write_max_bytes: u64,
    pub sync_ops: u64,
    pub close_ops: u64,
    pub rename_ops: u64,
    pub truncate_ops: u64,
    pub unlink_ops: u64,
    pub direct_read_cache_hits: u64,
    pub direct_read_cache_misses: u64,
    pub direct_read_cache_cold_bypasses: u64,
    pub direct_read_cache_invalidations: u64,
    pub direct_read_descriptor_loads: u64,
    pub direct_read_data_maps: u64,
    pub direct_read_region_mmap_calls: u64,
    pub direct_read_dynamic_mmap_calls: u64,
    pub direct_read_acquire_rpcs: u64,
    pub direct_read_acquire_ns: u64,
    pub direct_read_release_rpcs: u64,
    pub direct_read_release_leases: u64,
    pub direct_read_release_ns: u64,
    pub direct_read_snapshot_acquire_rpcs: u64,
    pub direct_read_snapshot_entries: u64,
    pub direct_read_snapshot_acquire_ns: u64,
    pub direct_read_snapshot_release_rpcs: u64,
    pub direct_read_snapshot_release_ns: u64,
    pub lifecycle_metadata_lookup_rpcs: u64,
    pub lifecycle_metadata_lookup_ns: u64,
    pub lifecycle_metadata_update_rpcs: u64,
    pub lifecycle_metadata_update_ns: u64,
    pub lifecycle_metadata_readback_rpcs: u64,
    pub lifecycle_metadata_readback_ns: u64,
    pub lifecycle_file_info_rpcs: u64,
    pub lifecycle_file_info_ns: u64,
    pub lifecycle_operation_id_grant_rpcs: u64,
    pub lifecycle_operation_id_grant_ns: u64,
    pub lifecycle_blob_read_rpcs: u64,
    pub lifecycle_blob_read_ns: u64,
    pub lifecycle_blob_write_rpcs: u64,
    pub lifecycle_blob_write_ns: u64,
    pub lifecycle_direct_write_prepare_rpcs: u64,
    pub lifecycle_direct_write_prepare_ns: u64,
    pub lifecycle_direct_write_finish_rpcs: u64,
    pub lifecycle_direct_write_finish_ns: u64,
    pub lifecycle_write_arena_acquire_rpcs: u64,
    pub lifecycle_write_arena_acquire_ns: u64,
    pub lifecycle_write_arena_commit_rpcs: u64,
    pub lifecycle_write_arena_commit_ns: u64,
    pub lifecycle_write_arena_release_rpcs: u64,
    pub lifecycle_write_arena_release_ns: u64,
}

/// Exhaustive disposition totals for syscalls observed by one BadFS client.
///
/// A syscall belongs to exactly one bucket.  In particular,
/// `forbidden_badfs_forward` means that the syscall named a BadFS-owned path
/// or descriptor but the implementation attempted to return it to the host
/// kernel.  The public dispatcher converts that attempt to `ENOTSUP`.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize)]
pub struct SyscallDispositionTotals {
    pub handled: u64,
    pub rejected: u64,
    pub non_badfs_forward: u64,
    pub forbidden_badfs_forward: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SyscallDispositionStats {
    pub number: c_long,
    pub name: String,
    pub handled: u64,
    pub rejected: u64,
    pub non_badfs_forward: u64,
    pub forbidden_badfs_forward: u64,
}

#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize)]
pub struct SyscallDispositionSummary {
    pub totals: SyscallDispositionTotals,
    pub syscalls: Vec<SyscallDispositionStats>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum SyscallDisposition {
    Handled,
    Rejected,
    NonBadfsForward,
    ForbiddenBadfsForward,
}

#[derive(Debug, Default)]
struct SyscallDispositionCounters {
    by_number: Mutex<BTreeMap<c_long, SyscallDispositionTotals>>,
}

impl SyscallDispositionCounters {
    fn record(&self, number: c_long, disposition: SyscallDisposition) {
        let mut counters = self
            .by_number
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = counters.entry(number).or_default();
        match disposition {
            SyscallDisposition::Handled => entry.handled += 1,
            SyscallDisposition::Rejected => entry.rejected += 1,
            SyscallDisposition::NonBadfsForward => entry.non_badfs_forward += 1,
            SyscallDisposition::ForbiddenBadfsForward => entry.forbidden_badfs_forward += 1,
        }
    }

    fn snapshot(&self) -> SyscallDispositionSummary {
        let counters = self
            .by_number
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut totals = SyscallDispositionTotals::default();
        let syscalls = counters
            .iter()
            .map(|(&number, values)| {
                totals.handled += values.handled;
                totals.rejected += values.rejected;
                totals.non_badfs_forward += values.non_badfs_forward;
                totals.forbidden_badfs_forward += values.forbidden_badfs_forward;
                SyscallDispositionStats {
                    number,
                    name: BadfsClient::syscall_name(number),
                    handled: values.handled,
                    rejected: values.rejected,
                    non_badfs_forward: values.non_badfs_forward,
                    forbidden_badfs_forward: values.forbidden_badfs_forward,
                }
            })
            .collect();
        SyscallDispositionSummary { totals, syscalls }
    }
}

#[derive(Debug, Default)]
struct PosixPathCounters {
    open_ops: AtomicU64,
    realpath_ops: AtomicU64,
    read_ops: AtomicU64,
    read_bytes: AtomicU64,
    read_size_le_4k_ops: AtomicU64,
    read_size_4k_to_64k_ops: AtomicU64,
    read_size_64k_to_1m_ops: AtomicU64,
    read_size_gt_1m_ops: AtomicU64,
    read_max_bytes: AtomicU64,
    write_ops: AtomicU64,
    write_bytes: AtomicU64,
    write_size_le_4k_ops: AtomicU64,
    write_size_4k_to_64k_ops: AtomicU64,
    write_size_64k_to_1m_ops: AtomicU64,
    write_size_gt_1m_ops: AtomicU64,
    write_max_bytes: AtomicU64,
    sync_ops: AtomicU64,
    close_ops: AtomicU64,
    rename_ops: AtomicU64,
    truncate_ops: AtomicU64,
    unlink_ops: AtomicU64,
    direct_read_cache_hits: AtomicU64,
    direct_read_cache_misses: AtomicU64,
    direct_read_cache_cold_bypasses: AtomicU64,
    direct_read_cache_invalidations: AtomicU64,
    direct_read_descriptor_loads: AtomicU64,
    direct_read_data_maps: AtomicU64,
    direct_read_region_mmap_calls: AtomicU64,
    direct_read_dynamic_mmap_calls: AtomicU64,
    direct_read_acquire_rpcs: AtomicU64,
    direct_read_acquire_ns: AtomicU64,
    direct_read_release_rpcs: AtomicU64,
    direct_read_release_leases: AtomicU64,
    direct_read_release_ns: AtomicU64,
    direct_read_snapshot_acquire_rpcs: AtomicU64,
    direct_read_snapshot_entries: AtomicU64,
    direct_read_snapshot_acquire_ns: AtomicU64,
    direct_read_snapshot_release_rpcs: AtomicU64,
    direct_read_snapshot_release_ns: AtomicU64,
    lifecycle_metadata_lookup_rpcs: AtomicU64,
    lifecycle_metadata_lookup_ns: AtomicU64,
    lifecycle_metadata_update_rpcs: AtomicU64,
    lifecycle_metadata_update_ns: AtomicU64,
    lifecycle_metadata_readback_rpcs: AtomicU64,
    lifecycle_metadata_readback_ns: AtomicU64,
    lifecycle_file_info_rpcs: AtomicU64,
    lifecycle_file_info_ns: AtomicU64,
    lifecycle_operation_id_grant_rpcs: AtomicU64,
    lifecycle_operation_id_grant_ns: AtomicU64,
    lifecycle_blob_read_rpcs: AtomicU64,
    lifecycle_blob_read_ns: AtomicU64,
    lifecycle_blob_write_rpcs: AtomicU64,
    lifecycle_blob_write_ns: AtomicU64,
    lifecycle_direct_write_prepare_rpcs: AtomicU64,
    lifecycle_direct_write_prepare_ns: AtomicU64,
    lifecycle_direct_write_finish_rpcs: AtomicU64,
    lifecycle_direct_write_finish_ns: AtomicU64,
    lifecycle_write_arena_acquire_rpcs: AtomicU64,
    lifecycle_write_arena_acquire_ns: AtomicU64,
    lifecycle_write_arena_commit_rpcs: AtomicU64,
    lifecycle_write_arena_commit_ns: AtomicU64,
    lifecycle_write_arena_release_rpcs: AtomicU64,
    lifecycle_write_arena_release_ns: AtomicU64,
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

    fn record_realpath(&self) {
        Self::add(&self.realpath_ops, 1);
    }

    fn record_io_size(
        bytes: u64,
        le_4k: &AtomicU64,
        from_4k_to_64k: &AtomicU64,
        from_64k_to_1m: &AtomicU64,
        gt_1m: &AtomicU64,
        maximum: &AtomicU64,
    ) {
        if bytes == 0 {
            return;
        }
        let bucket = if bytes <= 4 * 1024 {
            le_4k
        } else if bytes <= 64 * 1024 {
            from_4k_to_64k
        } else if bytes <= 1024 * 1024 {
            from_64k_to_1m
        } else {
            gt_1m
        };
        Self::add(bucket, 1);
        maximum.fetch_max(bytes, Ordering::Relaxed);
    }

    fn record_read(&self, result: &Result<c_long>) {
        Self::add(&self.read_ops, 1);
        if let Ok(bytes) = result {
            let bytes = u64::try_from((*bytes).max(0)).unwrap_or(0);
            Self::add(&self.read_bytes, bytes);
            Self::record_io_size(
                bytes,
                &self.read_size_le_4k_ops,
                &self.read_size_4k_to_64k_ops,
                &self.read_size_64k_to_1m_ops,
                &self.read_size_gt_1m_ops,
                &self.read_max_bytes,
            );
        }
    }

    fn record_write(&self, result: &Result<c_long>) {
        Self::add(&self.write_ops, 1);
        if let Ok(bytes) = result {
            let bytes = u64::try_from((*bytes).max(0)).unwrap_or(0);
            Self::add(&self.write_bytes, bytes);
            Self::record_io_size(
                bytes,
                &self.write_size_le_4k_ops,
                &self.write_size_4k_to_64k_ops,
                &self.write_size_64k_to_1m_ops,
                &self.write_size_gt_1m_ops,
                &self.write_max_bytes,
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

    fn record_direct_read_cache_hit(&self) {
        Self::add(&self.direct_read_cache_hits, 1);
    }

    fn record_direct_read_cache_miss(&self) {
        Self::add(&self.direct_read_cache_misses, 1);
    }

    fn record_direct_read_cache_invalidation(&self) {
        Self::add(&self.direct_read_cache_invalidations, 1);
    }

    fn record_direct_read_descriptor_load(&self) {
        Self::add(&self.direct_read_descriptor_loads, 1);
    }

    fn record_direct_read_data_map(&self) {
        Self::add(&self.direct_read_data_maps, 1);
    }

    fn record_direct_read_region_mmap(&self) {
        Self::add(&self.direct_read_region_mmap_calls, 1);
    }

    fn record_direct_read_dynamic_mmap(&self) {
        Self::add(&self.direct_read_dynamic_mmap_calls, 1);
    }

    fn record_rpc(ops: &AtomicU64, nanoseconds: &AtomicU64, started: Instant) {
        Self::add(ops, 1);
        Self::add(
            nanoseconds,
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
    }

    fn record_direct_read_acquire_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.direct_read_acquire_rpcs,
            &self.direct_read_acquire_ns,
            started,
        );
    }

    fn record_direct_read_release_rpc(&self, started: Instant, leases: usize) {
        Self::record_rpc(
            &self.direct_read_release_rpcs,
            &self.direct_read_release_ns,
            started,
        );
        Self::add(&self.direct_read_release_leases, leases as u64);
    }

    fn record_direct_read_snapshot_acquire(&self, started: Instant, entries: usize) {
        Self::record_rpc(
            &self.direct_read_snapshot_acquire_rpcs,
            &self.direct_read_snapshot_acquire_ns,
            started,
        );
        Self::add(&self.direct_read_snapshot_entries, entries as u64);
    }

    fn record_direct_read_snapshot_release(&self, started: Instant) {
        Self::record_rpc(
            &self.direct_read_snapshot_release_rpcs,
            &self.direct_read_snapshot_release_ns,
            started,
        );
    }

    fn record_lifecycle_metadata_lookup_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_metadata_lookup_rpcs,
            &self.lifecycle_metadata_lookup_ns,
            started,
        );
    }

    fn record_lifecycle_metadata_update_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_metadata_update_rpcs,
            &self.lifecycle_metadata_update_ns,
            started,
        );
    }

    fn record_lifecycle_metadata_readback_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_metadata_readback_rpcs,
            &self.lifecycle_metadata_readback_ns,
            started,
        );
    }

    fn record_lifecycle_file_info_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_file_info_rpcs,
            &self.lifecycle_file_info_ns,
            started,
        );
    }

    fn record_lifecycle_operation_id_grant_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_operation_id_grant_rpcs,
            &self.lifecycle_operation_id_grant_ns,
            started,
        );
    }

    fn record_lifecycle_blob_read_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_blob_read_rpcs,
            &self.lifecycle_blob_read_ns,
            started,
        );
    }

    fn record_lifecycle_blob_write_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_blob_write_rpcs,
            &self.lifecycle_blob_write_ns,
            started,
        );
    }

    fn record_lifecycle_direct_write_prepare_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_direct_write_prepare_rpcs,
            &self.lifecycle_direct_write_prepare_ns,
            started,
        );
    }

    fn record_lifecycle_direct_write_finish_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_direct_write_finish_rpcs,
            &self.lifecycle_direct_write_finish_ns,
            started,
        );
    }

    fn record_lifecycle_write_arena_acquire_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_write_arena_acquire_rpcs,
            &self.lifecycle_write_arena_acquire_ns,
            started,
        );
    }

    fn record_lifecycle_write_arena_commit_rpc(&self, started: Instant) {
        Self::record_rpc(
            &self.lifecycle_write_arena_commit_rpcs,
            &self.lifecycle_write_arena_commit_ns,
            started,
        );
    }

    fn snapshot(&self) -> PosixPathStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PosixPathStats {
            open_ops: load(&self.open_ops),
            realpath_ops: load(&self.realpath_ops),
            read_ops: load(&self.read_ops),
            read_bytes: load(&self.read_bytes),
            read_size_le_4k_ops: load(&self.read_size_le_4k_ops),
            read_size_4k_to_64k_ops: load(&self.read_size_4k_to_64k_ops),
            read_size_64k_to_1m_ops: load(&self.read_size_64k_to_1m_ops),
            read_size_gt_1m_ops: load(&self.read_size_gt_1m_ops),
            read_max_bytes: load(&self.read_max_bytes),
            write_ops: load(&self.write_ops),
            write_bytes: load(&self.write_bytes),
            write_size_le_4k_ops: load(&self.write_size_le_4k_ops),
            write_size_4k_to_64k_ops: load(&self.write_size_4k_to_64k_ops),
            write_size_64k_to_1m_ops: load(&self.write_size_64k_to_1m_ops),
            write_size_gt_1m_ops: load(&self.write_size_gt_1m_ops),
            write_max_bytes: load(&self.write_max_bytes),
            sync_ops: load(&self.sync_ops),
            close_ops: load(&self.close_ops),
            rename_ops: load(&self.rename_ops),
            truncate_ops: load(&self.truncate_ops),
            unlink_ops: load(&self.unlink_ops),
            direct_read_cache_hits: load(&self.direct_read_cache_hits),
            direct_read_cache_misses: load(&self.direct_read_cache_misses),
            direct_read_cache_cold_bypasses: load(&self.direct_read_cache_cold_bypasses),
            direct_read_cache_invalidations: load(&self.direct_read_cache_invalidations),
            direct_read_descriptor_loads: load(&self.direct_read_descriptor_loads),
            direct_read_data_maps: load(&self.direct_read_data_maps),
            direct_read_region_mmap_calls: load(&self.direct_read_region_mmap_calls),
            direct_read_dynamic_mmap_calls: load(&self.direct_read_dynamic_mmap_calls),
            direct_read_acquire_rpcs: load(&self.direct_read_acquire_rpcs),
            direct_read_acquire_ns: load(&self.direct_read_acquire_ns),
            direct_read_release_rpcs: load(&self.direct_read_release_rpcs),
            direct_read_release_leases: load(&self.direct_read_release_leases),
            direct_read_release_ns: load(&self.direct_read_release_ns),
            direct_read_snapshot_acquire_rpcs: load(&self.direct_read_snapshot_acquire_rpcs),
            direct_read_snapshot_entries: load(&self.direct_read_snapshot_entries),
            direct_read_snapshot_acquire_ns: load(&self.direct_read_snapshot_acquire_ns),
            direct_read_snapshot_release_rpcs: load(&self.direct_read_snapshot_release_rpcs),
            direct_read_snapshot_release_ns: load(&self.direct_read_snapshot_release_ns),
            lifecycle_metadata_lookup_rpcs: load(&self.lifecycle_metadata_lookup_rpcs),
            lifecycle_metadata_lookup_ns: load(&self.lifecycle_metadata_lookup_ns),
            lifecycle_metadata_update_rpcs: load(&self.lifecycle_metadata_update_rpcs),
            lifecycle_metadata_update_ns: load(&self.lifecycle_metadata_update_ns),
            lifecycle_metadata_readback_rpcs: load(&self.lifecycle_metadata_readback_rpcs),
            lifecycle_metadata_readback_ns: load(&self.lifecycle_metadata_readback_ns),
            lifecycle_file_info_rpcs: load(&self.lifecycle_file_info_rpcs),
            lifecycle_file_info_ns: load(&self.lifecycle_file_info_ns),
            lifecycle_operation_id_grant_rpcs: load(&self.lifecycle_operation_id_grant_rpcs),
            lifecycle_operation_id_grant_ns: load(&self.lifecycle_operation_id_grant_ns),
            lifecycle_blob_read_rpcs: load(&self.lifecycle_blob_read_rpcs),
            lifecycle_blob_read_ns: load(&self.lifecycle_blob_read_ns),
            lifecycle_blob_write_rpcs: load(&self.lifecycle_blob_write_rpcs),
            lifecycle_blob_write_ns: load(&self.lifecycle_blob_write_ns),
            lifecycle_direct_write_prepare_rpcs: load(&self.lifecycle_direct_write_prepare_rpcs),
            lifecycle_direct_write_prepare_ns: load(&self.lifecycle_direct_write_prepare_ns),
            lifecycle_direct_write_finish_rpcs: load(&self.lifecycle_direct_write_finish_rpcs),
            lifecycle_direct_write_finish_ns: load(&self.lifecycle_direct_write_finish_ns),
            lifecycle_write_arena_acquire_rpcs: load(&self.lifecycle_write_arena_acquire_rpcs),
            lifecycle_write_arena_acquire_ns: load(&self.lifecycle_write_arena_acquire_ns),
            lifecycle_write_arena_commit_rpcs: load(&self.lifecycle_write_arena_commit_rpcs),
            lifecycle_write_arena_commit_ns: load(&self.lifecycle_write_arena_commit_ns),
            lifecycle_write_arena_release_rpcs: load(&self.lifecycle_write_arena_release_rpcs),
            lifecycle_write_arena_release_ns: load(&self.lifecycle_write_arena_release_ns),
        }
    }
}

pub struct BadfsClient {
    clients: Vec<ServingClient>,
    #[allow(dead_code)]
    fabric_sessions: Vec<FabricSession>,
    fabric_staging_mappings: Vec<Option<Arc<FabricStagingMappings>>>,
    lifecycle_direct_devices: Vec<Option<String>>,
    lifecycle_direct_required: bool,
    lifecycle_write_arena_slots: u32,
    lifecycle_write_arenas: Vec<tokio::sync::Mutex<LifecycleWriteArena>>,
    lifecycle_write_windows:
        tokio::sync::Mutex<HashMap<LifecycleWriteWindowKey, PendingLifecycleWrite>>,
    /// Lazily materialized non-home data identities. Payload never crosses
    /// this control path; the set only suppresses repeated idempotent ensure
    /// RPCs within one client process.
    lifecycle_data_shards: tokio::sync::Mutex<HashSet<(usize, u64)>>,
    lifecycle_direct_read_devices: Vec<Option<String>>,
    lifecycle_direct_read_regions: Vec<Option<Arc<CachedLifecycleDataRegion>>>,
    lifecycle_direct_read_required: bool,
    lifecycle_coherent_read_cache: bool,
    lifecycle_read_cache_entries: usize,
    lifecycle_publication_mappings: Vec<Mutex<Option<Arc<CachedPublicationMapping>>>>,
    lifecycle_read_cache: Mutex<LifecycleReadCache>,
    lifecycle_read_snapshots: Mutex<HashMap<(usize, u64), CachedLifecycleReadSnapshot>>,
    lifecycle_read_snapshot_bypass: Mutex<HashSet<(usize, u64)>>,
    lifecycle_read_snapshot_gate: tokio::sync::Mutex<()>,
    cxl_map_alignment: u64,
    cxl_direct_trace: Option<Arc<DirectMapTrace>>,
    fabric_counters: FabricPathCounters,
    posix_counters: PosixPathCounters,
    syscall_counters: SyscallDispositionCounters,
    observer: ObserverHandle,
    base_path: String,
    fd_table: HashmapFDTable,
    distributor: Box<dyn Distributor>,
    cred: Cred,
    owner: u64,
    next_ofd_id: AtomicU64,
    txnlog: Option<Arc<TxnLog>>,
    fsync_on_close: bool,
    track_open_set: bool,
    posix_data_path: PosixDataPath,
    lifecycle_operation_ids: Vec<tokio::sync::Mutex<LifecycleOperationIdCursor>>,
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

fn current_mpi_rank() -> Option<u32> {
    ["OMPI_COMM_WORLD_RANK", "PMI_RANK", "PMIX_RANK"]
        .iter()
        .find_map(|name| std::env::var(name).ok()?.parse().ok())
}

#[allow(clippy::too_many_arguments)]
#[allow(unused_variables)]
fn syscall_classification_flags(
    num: c_long,
    _a0: c_long,
    a1: c_long,
    a2: c_long,
    _a3: c_long,
    _a4: c_long,
    _a5: c_long,
) -> c_long {
    if num == libc::SYS_openat as c_long || num == libc::SYS_unlinkat as c_long {
        return a2;
    }
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    if num == libc::SYS_open as c_long {
        return a1;
    }
    0
}

/// Pure syscall-family classification for the observation root. `flags` is
/// the already available open/unlink flags word; this function never reads a
/// path pointer or descriptor table.
pub fn root_syscall_family(num: c_long, flags: c_long) -> RootSyscallFamily {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        if num == libc::SYS_creat as c_long {
            return RootSyscallFamily::Create;
        }
        if num == libc::SYS_open as c_long {
            return if flags & libc::O_CREAT as c_long != 0 {
                RootSyscallFamily::Create
            } else {
                RootSyscallFamily::Open
            };
        }
        if num == libc::SYS_mkdir as c_long {
            return RootSyscallFamily::Mkdir;
        }
        if num == libc::SYS_unlink as c_long {
            return RootSyscallFamily::Unlink;
        }
        if num == libc::SYS_rmdir as c_long {
            return RootSyscallFamily::Rmdir;
        }
        if num == libc::SYS_rename as c_long || num == libc::SYS_renameat as c_long {
            return RootSyscallFamily::Rename;
        }
        if num == libc::SYS_stat as c_long
            || num == libc::SYS_lstat as c_long
            || num == libc::SYS_access as c_long
        {
            return RootSyscallFamily::Stat;
        }
        if num == libc::SYS_getdents as c_long {
            return RootSyscallFamily::Readdir;
        }
    }

    if num == libc::SYS_openat as c_long {
        return if flags & libc::O_CREAT as c_long != 0 {
            RootSyscallFamily::Create
        } else {
            RootSyscallFamily::Open
        };
    }
    if num == libc::SYS_mkdirat as c_long {
        return RootSyscallFamily::Mkdir;
    }
    if num == libc::SYS_unlinkat as c_long {
        return if flags & libc::AT_REMOVEDIR as c_long != 0 {
            RootSyscallFamily::Rmdir
        } else {
            RootSyscallFamily::Unlink
        };
    }
    if num == libc::SYS_renameat2 as c_long {
        return RootSyscallFamily::Rename;
    }
    if num == libc::SYS_getdents64 as c_long {
        return RootSyscallFamily::Readdir;
    }
    if num == libc::SYS_close as c_long {
        return RootSyscallFamily::Close;
    }
    if num == libc::SYS_read as c_long
        || num == libc::SYS_pread64 as c_long
        || num == libc::SYS_readv as c_long
    {
        return RootSyscallFamily::Read;
    }
    if num == libc::SYS_write as c_long
        || num == libc::SYS_pwrite64 as c_long
        || num == libc::SYS_writev as c_long
    {
        return RootSyscallFamily::Write;
    }
    if num == libc::SYS_fsync as c_long || num == libc::SYS_fdatasync as c_long {
        return RootSyscallFamily::Fsync;
    }
    if num == libc::SYS_sync as c_long || num == libc::SYS_syncfs as c_long {
        return RootSyscallFamily::Sync;
    }
    if num == libc::SYS_newfstatat as c_long
        || num == libc::SYS_statx as c_long
        || num == libc::SYS_fstat as c_long
        || num == libc::SYS_faccessat as c_long
        || num == libc::SYS_statfs as c_long
        || num == libc::SYS_fstatfs as c_long
    {
        return RootSyscallFamily::Stat;
    }
    RootSyscallFamily::Other
}

fn syscall_observation_result(result: &Result<c_long>) -> ObservationResult {
    match result {
        Ok(_) => ObservationResult::Success,
        Err(Error::ForwardToKernel) => ObservationResult::Retry,
        Err(_) => ObservationResult::Error,
    }
}

impl BadfsClient {
    fn lifecycle_fd_identity_enabled(&self) -> bool {
        true
    }

    fn allocate_ofd_id(&self) -> Result<u64> {
        let id = self.next_ofd_id.fetch_add(1, Ordering::Relaxed);
        if id == 0 || id == u64::MAX {
            return Err(Error::NoSpace);
        }
        Ok(id)
    }

    fn posix_inode(server_id: usize, file_id: u64) -> Result<u64> {
        const LOCAL_INODE_BITS: u32 = 48;
        const LOCAL_INODE_MASK: u64 = (1u64 << LOCAL_INODE_BITS) - 1;
        if file_id > LOCAL_INODE_MASK || server_id > u16::MAX as usize {
            return Err(Error::Errno(libc::EOVERFLOW));
        }
        Ok(((server_id as u64) << LOCAL_INODE_BITS) | file_id)
    }

    fn metadata_identity(name_authority: usize, metadata: &Metadata) -> Result<(usize, u64)> {
        let home = metadata
            .home_authority
            .map(|authority| usize::try_from(authority).map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(name_authority);
        Ok((home, metadata.ino))
    }

    fn open_lifecycle_direct_read_region(
        path: &str,
        session: &FabricSession,
        require_character_device: bool,
        required_alignment: u64,
    ) -> Result<Arc<CachedLifecycleDataRegion>> {
        let region_id = session.selected_region.ok_or(Error::Invalid)?;
        let partition = session.server_partition.ok_or(Error::Invalid)?;
        let partition_end = partition
            .offset
            .checked_add(partition.length)
            .filter(|end| partition.length != 0 && *end <= session.region_size)
            .ok_or(Error::Invalid)?;
        if required_alignment == 0
            || partition.region_id != region_id
            || partition.owner != session.server_owner
            || !partition.offset.is_multiple_of(required_alignment)
            || !partition.length.is_multiple_of(required_alignment)
            || partition_end > session.region_size
        {
            return Err(Error::Invalid);
        }
        let file = OpenOptions::new()
            .read(true)
            .open(path)
            .map_err(|_| Error::Io)?;
        let metadata = file.metadata().map_err(|_| Error::Io)?;
        if require_character_device && !metadata.file_type().is_char_device() {
            return Err(Error::Io);
        }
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
        let mapping = FabricRegionMapping::open_file_aligned(
            &file,
            partition.offset,
            partition.length,
            FabricMapAccess::ReadOnly,
            required_alignment,
        )
        .map_err(|_| Error::Io)?;
        Ok(Arc::new(CachedLifecycleDataRegion {
            region_id,
            mapping_offset: partition.offset,
            mapping_length: partition.length,
            mapping,
            facts,
        }))
    }

    pub async fn new() -> Result<Self> {
        Self::new_impl(None).await
    }

    pub async fn new_with_observer(observer: ObserverHandle) -> Result<Self> {
        Self::new_impl(Some(observer)).await
    }

    async fn new_impl(observer: Option<ObserverHandle>) -> Result<Self> {
        // A tarpc context only carries tracing lineage and a deadline here.
        // Capture tracing lineage while its TLS is unquestionably live, then
        // reuse it so normal RPCs and process-exit cleanup need only refresh
        // the deadline rather than querying tracing TLS on every call.
        let _ = RPC_CONTEXT_TEMPLATE.get_or_init(tarpc::context::current);
        let config = BadfsConfig::new()?;
        let cxl_direct_trace = match config.cxl_direct_trace_path.clone() {
            Some(path) => match DirectMapTrace::new(
                path,
                config.lifecycle_direct_required
                    || config.lifecycle_direct_read_required
                    || config.lifecycle_coherent_read_cache,
            ) {
                Ok(trace) => Some(Arc::new(trace)),
                Err(error)
                    if config.lifecycle_direct_required
                        || config.lifecycle_direct_read_required
                        || config.lifecycle_coherent_read_cache =>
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
        let owner = make_owner_id().max(1);
        let observer = observer.unwrap_or_else(|| {
            ObserverHandle::initialize_from_env(ProcessIdentity {
                role: ProcessRole::ClientRank,
                endpoint_id: config.client_endpoint_id,
                pid: std::process::id(),
                exec_incarnation: owner,
                serving_generation: SERVING_FORMAT_GENERATION as u64,
                mpi_rank: current_mpi_rank(),
            })
        });
        // Connect to every configured server, surfacing the first failure as a
        // typed error rather than panicking. The intercept crate's library
        // ctor relies on this: a misconfigured BADFS_SERVERS environment must
        // not crash the host process.
        let local_regions = (0..config.server_address.len())
            .map(|server_id| config.local_region_id(server_id))
            .collect::<Vec<_>>();
        let (result, fabric_sessions) = match config.serving_transport {
            ServingTransport::Legacy => {
                let mut legacy = Vec::new();
                for server_address in &config.server_address {
                    let stream = tokio::net::TcpStream::connect(server_address)
                        .await
                        .map_err(|_| Error::Errno(libc::ENETUNREACH))?;
                    stream.set_nodelay(true).map_err(|_| Error::Io)?;
                    let transport =
                        tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                    legacy.push(
                        BadfsServiceClient::new(tarpc::client::Config::default(), transport)
                            .spawn(),
                    );
                }
                let fabric_replies = futures::future::join_all(legacy.iter().enumerate().map(
                    |(server_id, client)| {
                        client.connect_fabric(
                            Self::new_context(),
                            config.fabric_endpoint(owner, server_id),
                        )
                    },
                ))
                .await;
                let mut sessions = Vec::with_capacity(fabric_replies.len());
                for session in fabric_replies {
                    sessions.push(session.map_err(|_| Error::Io)?);
                }
                (
                    legacy.into_iter().map(ServingClient::Legacy).collect(),
                    sessions,
                )
            }
            ServingTransport::Cxl => {
                let mut clients = Vec::with_capacity(config.server_address.len());
                let mut sessions = Vec::with_capacity(config.server_address.len());
                for (server_id, server_address) in config.server_address.iter().enumerate() {
                    let region_id = local_regions[server_id].ok_or(Error::Invalid)?;
                    let layout = config.serving_layout(server_id)?;
                    let request = ServingBootstrapRequest {
                        requested_authority: server_id as u32,
                        lane_role: ServingLaneRole::CLIENT_FS,
                        endpoint_id: config.client_endpoint_id,
                        process_id: std::process::id(),
                        exec_incarnation: owner,
                        format_generation: SERVING_FORMAT_GENERATION,
                        layout_digest: layout.layout_digest(),
                        region_id,
                        endpoint: config.fabric_endpoint(owner, server_id),
                    };
                    let (client, session) = CxlServingClient::bootstrap(
                        server_address,
                        config.lifecycle_device(server_id).ok_or(Error::Invalid)?,
                        request,
                        config.cxl_map_alignment,
                    )
                    .await
                    .map_err(|error| {
                        log::warn!(
                            "badfs: CXL bootstrap failed for {}: {}",
                            server_address,
                            error
                        );
                        Error::Io
                    })?;
                    clients.push(ServingClient::Cxl(Arc::new(client)));
                    sessions.push(session);
                }
                (clients, sessions)
            }
        };
        if validate_posix_data_path_sessions(config.posix_data_path, &fabric_sessions).is_err() {
            log::warn!(
                "badfs: lifecycle POSIX data path selected but the server lacks lifecycle Blob or namespace-recovery support"
            );
            return Err(Error::NotSupported);
        }
        if validate_lifecycle_direct_partitions(&fabric_sessions).is_err() {
            log::warn!(
                "badfs: lifecycle direct server partitions are missing, invalid, or overlapping"
            );
            return Err(Error::Invalid);
        }

        let fabric_staging_mappings: Vec<Option<Arc<FabricStagingMappings>>> = fabric_sessions
            .iter()
            .zip(local_regions.iter().copied())
            .map(|(session, local_region)| {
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
            .enumerate()
            .map(|(server_id, session)| {
                lifecycle_direct_mapping_spec(
                    session,
                    local_regions[server_id],
                    config.lifecycle_device(server_id),
                    config.lifecycle_direct_final,
                )
                .map(str::to_owned)
            })
            .collect();
        let lifecycle_direct_read_devices: Vec<Option<String>> = fabric_sessions
            .iter()
            .enumerate()
            .map(|(server_id, session)| {
                lifecycle_direct_read_mapping_spec(
                    session,
                    local_regions[server_id],
                    config.lifecycle_device(server_id),
                    config.lifecycle_direct_read,
                )
                .map(str::to_owned)
            })
            .collect();
        if config.lifecycle_direct_required && lifecycle_direct_devices.iter().any(Option::is_none)
        {
            log::warn!(
                "badfs: required lifecycle direct capability was not negotiated; declining intercept"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_direct_read_required
            && lifecycle_direct_read_devices.iter().any(Option::is_none)
        {
            log::warn!(
                "badfs: required lifecycle direct-read capability was not negotiated; declining intercept"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_coherent_read_cache
            && (lifecycle_direct_read_devices.iter().any(Option::is_none)
                || fabric_sessions.iter().any(|session| {
                    !session
                        .capabilities
                        .contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION)
                }))
        {
            log::warn!(
                "badfs: coherent lifecycle read cache was requested but publication capability was not negotiated"
            );
            return Err(Error::NotSupported);
        }
        let require_read_region =
            config.lifecycle_direct_read_required || config.lifecycle_coherent_read_cache;
        let mut lifecycle_direct_read_regions = Vec::with_capacity(fabric_sessions.len());
        for (server_id, session) in fabric_sessions.iter().enumerate() {
            let mapping = match lifecycle_direct_read_devices[server_id].as_deref() {
                Some(path) => match Self::open_lifecycle_direct_read_region(
                    path,
                    session,
                    config.lifecycle_direct_read_required,
                    config.cxl_map_alignment,
                ) {
                    Ok(mapping) => Some(mapping),
                    Err(error) if require_read_region => {
                        log::warn!(
                            "badfs: required lifecycle read region pre-map failed for server {}: {:?}",
                            server_id,
                            error
                        );
                        return Err(error);
                    }
                    Err(error) => {
                        log::warn!(
                            "badfs: optional lifecycle read region pre-map failed for server {}: {:?}",
                            server_id,
                            error
                        );
                        None
                    }
                },
                None => None,
            };
            lifecycle_direct_read_regions.push(mapping);
        }
        let lifecycle_publication_mappings = (0..fabric_sessions.len())
            .map(|_| Mutex::new(None))
            .collect();
        let lifecycle_write_arenas = (0..fabric_sessions.len())
            .map(|_| tokio::sync::Mutex::new(HashMap::new()))
            .collect();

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
                                config.posix_data_path,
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

        let client = BadfsClient {
            clients: result,
            fabric_sessions,
            fabric_staging_mappings,
            lifecycle_direct_devices,
            lifecycle_direct_required: config.lifecycle_direct_required,
            lifecycle_write_arena_slots: config.lifecycle_write_arena_slots,
            lifecycle_write_arenas,
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices,
            lifecycle_direct_read_regions,
            lifecycle_direct_read_required: config.lifecycle_direct_read_required,
            lifecycle_coherent_read_cache: config.lifecycle_coherent_read_cache,
            lifecycle_read_cache_entries: config.lifecycle_read_cache_entries,
            lifecycle_publication_mappings,
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            cxl_map_alignment: config.cxl_map_alignment,
            cxl_direct_trace,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            observer,
            base_path: config.base_path.to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor,
            cred: Cred::from_current_process(),
            owner,
            next_ofd_id: AtomicU64::new(1),
            txnlog,
            fsync_on_close: config.fsync_on_close,
            track_open_set: config.track_open_set,
            posix_data_path: config.posix_data_path,
            lifecycle_operation_ids: (0..config.server_address.len())
                .map(|_| tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()))
                .collect(),
        };
        for _ in client
            .lifecycle_direct_read_regions
            .iter()
            .filter(|mapping| mapping.is_some())
        {
            client.posix_counters.record_direct_read_region_mmap();
        }
        Ok(client)
    }

    /// Best-effort: drive every uncommitted transaction to completion. We
    /// reuse the live client connections; if the call fails the next replay
    /// will retry. Idempotency: `remove_metadata` and `rename` both succeed
    /// silently if the source already moved.
    fn replay_pending(
        clients: &Vec<ServingClient>,
        distributor: &Box<dyn Distributor>,
        cred: &Cred,
        log: &Arc<TxnLog>,
        posix_data_path: PosixDataPath,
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
            let destination_host = match &op {
                TxnOp::Rename { to, .. } | TxnOp::RenameWithFlags { to, .. } => {
                    distributor.locate_data(to)
                }
                TxnOp::UnlinkAll { .. } => host,
            };
            let cred = cred.clone();
            rt.spawn(async move {
                let mut cx = tarpc::context::current();
                cx.deadline = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
                let ok = match op {
                    TxnOp::UnlinkAll { path } => {
                        // The lifecycle product has no legacy block replicas.
                        // Replaying an old client transaction must therefore
                        // not touch the retired block RPC surface (which is
                        // deliberately unavailable on CXL serving clients).
                        // Namespace removal remains idempotent and travels on
                        // the selected authority's CXL lane.  Legacy mode
                        // retains its historical replica cleanup for A/B
                        // compatibility only.
                        if posix_data_path == PosixDataPath::Legacy {
                            let _ = futures::future::join_all(clients.iter().map(|client| {
                                client.remove_file_block(cx, cred.clone(), path.clone())
                            }))
                            .await;
                        }
                        clients[host]
                            .remove_metadata(cx, cred.clone(), path.clone())
                            .await
                            .is_ok()
                    }
                    TxnOp::Rename { from, to } => clients[host]
                        .rename(
                            cx,
                            cred.clone(),
                            from.clone(),
                            to.clone(),
                            0,
                            destination_host as u32,
                            destination_host as u32,
                        )
                        .await
                        .is_ok(),
                    TxnOp::RenameWithFlags { from, to, flags } => clients[host]
                        .rename(
                            cx,
                            cred.clone(),
                            from.clone(),
                            to.clone(),
                            flags,
                            host as u32,
                            host as u32,
                        )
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

    pub fn syscall_disposition_summary(&self) -> SyscallDispositionSummary {
        self.syscall_counters.snapshot()
    }

    pub fn observer_handle(&self) -> ObserverHandle {
        self.observer.clone()
    }

    pub fn observation_status(&self) -> ObservationStatus {
        self.observer.status()
    }

    pub fn begin_syscall_observation(
        &self,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> ObservationContext {
        let flags = syscall_classification_flags(num, a0, a1, a2, a3, a4, a5);
        self.observer.begin_root(root_syscall_family(num, flags))
    }

    /// Capture the live shared-lane evidence after callers have quiesced the
    /// client (normally immediately after `shutdown`). Legacy clients are
    /// omitted so consumers can require one CXL record per authority when the
    /// run declares `BADFS_SERVING_TRANSPORT=cxl`.
    pub fn cxl_serving_evidence(
        &self,
    ) -> std::result::Result<
        Vec<CxlServingEvidence>,
        badfs_common::serving_transport::lane::ServingTransportError,
    > {
        self.clients
            .iter()
            .enumerate()
            .filter_map(|(authority_id, client)| match client {
                ServingClient::Cxl(client) => Some(client.evidence(authority_id as u32)),
                ServingClient::Legacy(_) => None,
            })
            .collect()
    }

    /// Issue one explicit durable checkpoint per authority through its
    /// role-separated RECOVERY_CONTROL lane. The bootstrap socket only
    /// provisions the lane and is closed before the operation is submitted.
    pub async fn recovery_checkpoints_from_env() -> Result<Vec<RecoveryCheckpointEvidence>> {
        let config = BadfsConfig::new()?;
        if config.serving_transport != ServingTransport::Cxl {
            return Err(Error::NotSupported);
        }
        let cluster_generation = std::env::var("BADFS_CLUSTER_GENERATION")
            .ok()
            .map(|value| value.parse::<u64>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(1);
        if cluster_generation == 0 {
            return Err(Error::Invalid);
        }
        let owner = make_owner_id().max(1);
        let mut records = Vec::with_capacity(config.server_address.len());
        for (server_id, server_address) in config.server_address.iter().enumerate() {
            let authority = u32::try_from(server_id).map_err(|_| Error::Invalid)?;
            let layout = config.serving_layout(server_id)?;
            let lane_id = layout
                .recovery_control_lane_id(authority)
                .map_err(|_| Error::Invalid)?;
            let region_id = config.local_region_id(server_id).ok_or(Error::Invalid)?;
            let request = ServingBootstrapRequest {
                requested_authority: authority,
                lane_role: ServingLaneRole::RECOVERY_CONTROL,
                endpoint_id: lane_id,
                process_id: std::process::id(),
                exec_incarnation: owner,
                format_generation: SERVING_FORMAT_GENERATION,
                layout_digest: layout.layout_digest(),
                region_id,
                endpoint: config.fabric_endpoint(owner, server_id),
            };
            let (client, _session) = CxlServingClient::bootstrap(
                server_address,
                config.lifecycle_device(server_id).ok_or(Error::Invalid)?,
                request,
                config.cxl_map_alignment,
            )
            .await
            .map_err(|error| {
                log::warn!(
                    "badfs: recovery-control CXL bootstrap failed for {}: {}",
                    server_address,
                    error
                );
                Error::Io
            })?;
            let identity = RecoveryControlIdentity {
                authority,
                serving_incarnation: (cluster_generation << 32) | u64::from(authority) + 1,
            };
            let retirement = match client
                .call_recovery(RecoveryControlOp::RetireCleanClientLanes { identity })
                .await
                .map_err(|error| {
                    log::warn!(
                        "badfs: recovery-control clean retirement failed for {}: {}",
                        server_address,
                        error
                    );
                    Error::Io
                })? {
                RecoveryControlResponse::RetiredClientLanes(result) => result?,
                RecoveryControlResponse::Checkpoint(_)
                | RecoveryControlResponse::CleanStopPrepared(_)
                | RecoveryControlResponse::CleanRestartAuthorized(_) => return Err(Error::Invalid),
            };
            retirement.validate().map_err(|_| Error::Invalid)?;
            let checkpoint = match client
                .call_recovery(RecoveryControlOp::Checkpoint { identity })
                .await
                .map_err(|error| {
                    log::warn!(
                        "badfs: recovery-control CXL checkpoint failed for {}: {}",
                        server_address,
                        error
                    );
                    Error::Io
                })? {
                RecoveryControlResponse::Checkpoint(result) => result?,
                RecoveryControlResponse::RetiredClientLanes(_)
                | RecoveryControlResponse::CleanStopPrepared(_)
                | RecoveryControlResponse::CleanRestartAuthorized(_) => return Err(Error::Invalid),
            };
            checkpoint.validate().map_err(|_| Error::Invalid)?;
            let transport = client.evidence(authority).map_err(|_| Error::Io)?;
            records.push(RecoveryCheckpointEvidence {
                schema_version: "badfs.recovery-control.inspection.v1",
                server: authority,
                retirement,
                checkpoint,
                transport,
            });
        }
        Ok(records)
    }

    /// Cooperatively close and authorize each authority over its typed CXL
    /// recovery lane. This is intentionally separate from post-run inspection
    /// because success leaves the old authority CLEAN_STOPPED.
    pub async fn prepare_clean_restart_from_env() -> Result<Vec<CleanRestartControlEvidence>> {
        let config = BadfsConfig::new()?;
        if config.serving_transport != ServingTransport::Cxl {
            return Err(Error::NotSupported);
        }
        let cluster_generation = required_nonzero_env_u64("BADFS_CLUSTER_GENERATION")?;
        let target_generation = required_nonzero_env_u64("BADFS_CLEAN_RESTART_TARGET_GENERATION")?;
        let nonce_base = required_nonzero_env_u64("BADFS_CLEAN_RESTART_NONCE")?;
        if target_generation <= cluster_generation {
            return Err(Error::Invalid);
        }
        let owner = make_owner_id().max(1);
        let mut records = Vec::with_capacity(config.server_address.len());
        for (server_id, server_address) in config.server_address.iter().enumerate() {
            let authority = u32::try_from(server_id).map_err(|_| Error::Invalid)?;
            let layout = config.serving_layout(server_id)?;
            let lane_id = layout
                .recovery_control_lane_id(authority)
                .map_err(|_| Error::Invalid)?;
            let region_id = config.local_region_id(server_id).ok_or(Error::Invalid)?;
            let request = ServingBootstrapRequest {
                requested_authority: authority,
                lane_role: ServingLaneRole::RECOVERY_CONTROL,
                endpoint_id: lane_id,
                process_id: std::process::id(),
                exec_incarnation: owner,
                format_generation: SERVING_FORMAT_GENERATION,
                layout_digest: layout.layout_digest(),
                region_id,
                endpoint: config.fabric_endpoint(owner, server_id),
            };
            let (client, _session) = CxlServingClient::bootstrap(
                server_address,
                config.lifecycle_device(server_id).ok_or(Error::Invalid)?,
                request,
                config.cxl_map_alignment,
            )
            .await
            .map_err(|_| Error::Io)?;
            let identity = RecoveryControlIdentity {
                authority,
                serving_incarnation: serving_incarnation_for(cluster_generation, authority)?,
            };
            let target_serving_incarnation = serving_incarnation_for(target_generation, authority)?;
            let retirement = match client
                .call_recovery(RecoveryControlOp::RetireCleanClientLanes { identity })
                .await
                .map_err(|_| Error::Io)?
            {
                RecoveryControlResponse::RetiredClientLanes(result) => result?,
                _ => return Err(Error::Invalid),
            };
            retirement.validate().map_err(|_| Error::Invalid)?;
            let clean_stop = match client
                .call_recovery(RecoveryControlOp::PrepareCleanStop { identity })
                .await
                .map_err(|_| Error::Io)?
            {
                RecoveryControlResponse::CleanStopPrepared(result) => result?,
                _ => return Err(Error::Invalid),
            };
            clean_stop.validate().map_err(|_| Error::Invalid)?;
            let authorization = match client
                .call_recovery(RecoveryControlOp::AuthorizeCleanRestart {
                    identity,
                    target_serving_incarnation,
                    controller_term: target_generation,
                    controller_token: target_serving_incarnation,
                    authorization_generation: 1,
                    one_use_nonce: nonce_base
                        .checked_add(u64::from(authority))
                        .ok_or(Error::Invalid)?,
                })
                .await
                .map_err(|_| Error::Io)?
            {
                RecoveryControlResponse::CleanRestartAuthorized(result) => result?,
                _ => return Err(Error::Invalid),
            };
            authorization.validate().map_err(|_| Error::Invalid)?;
            let transport = client.evidence(authority).map_err(|_| Error::Io)?;
            records.push(CleanRestartControlEvidence {
                schema_version: "badfs.clean-restart-control.v1",
                server: authority,
                retirement,
                clean_stop,
                authorization,
                transport,
            });
        }
        Ok(records)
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

    async fn next_lifecycle_operation_id(&self, server_id: usize) -> Result<u64> {
        let cursor = self
            .lifecycle_operation_ids
            .get(server_id)
            .ok_or(Error::Invalid)?;
        let mut cursor = cursor.lock().await;
        if let Some(operation_id) = cursor.take() {
            return Ok(operation_id);
        }
        let started = Instant::now();
        let grant = self
            .lifecycle_grant_operation_ids(server_id, LIFECYCLE_OPERATION_ID_BATCH)
            .await;
        self.posix_counters
            .record_lifecycle_operation_id_grant_rpc(started);
        let grant = grant?;
        cursor.install(grant, self.owner)?;
        cursor.take().ok_or(Error::Io)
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
        grant: LifecycleDirectGrant,
    ) -> Result<(FabricRegionMapping, DirectDeviceFacts)> {
        let op_id = grant.lease.op_id;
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
        grant: LifecycleDirectGrant,
        facts: DirectDeviceFacts,
    ) -> Result<()> {
        let op_id = grant.lease.op_id;
        let result = mapping.unmap();
        self.trace_direct_map_event("drop", op_id, grant, Some(facts), &result)?;
        result.map_err(|_| Error::Io)
    }

    fn open_lifecycle_direct_read_mapping(
        &self,
        server_id: usize,
        path: &str,
        session: &FabricSession,
        grant: LifecycleReadGrant,
    ) -> Result<(LifecycleReadMapping, DirectDeviceFacts)> {
        if let Some(region) = self
            .lifecycle_direct_read_regions
            .get(server_id)
            .and_then(Option::as_ref)
        {
            let mapping_end = grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .ok_or(Error::Invalid)?;
            let region_end = region
                .mapping_offset
                .checked_add(region.mapping_length)
                .ok_or(Error::Invalid)?;
            if Some(region.region_id) != session.selected_region
                || grant.region_id != region.region_id
                || grant.mapping_offset < region.mapping_offset
                || mapping_end > region_end
            {
                return Err(Error::Io);
            }
            return Ok((LifecycleReadMapping::Shared(region.clone()), region.facts));
        }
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
        self.posix_counters.record_direct_read_dynamic_mmap();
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
        Ok((LifecycleReadMapping::Dynamic(mapping), facts))
    }

    fn drop_lifecycle_direct_read_mapping(
        &self,
        mapping: LifecycleReadMapping,
        grant: LifecycleReadGrant,
        facts: DirectDeviceFacts,
    ) -> Result<()> {
        let event = match &mapping {
            LifecycleReadMapping::Shared(_) => "view_drop",
            LifecycleReadMapping::Dynamic(_) => "drop",
        };
        let result = mapping.release();
        self.trace_direct_read_map_event(event, grant, Some(facts), &result)?;
        result.map_err(|_| Error::Io)
    }

    fn lifecycle_publication_mapping(
        &self,
        server_id: usize,
        path: &str,
        session: &FabricSession,
        grant: LifecycleReadGrant,
    ) -> Result<Arc<CachedPublicationMapping>> {
        let publication = grant.publication.ok_or(Error::Io)?;
        let region_id = session.selected_region.ok_or(Error::Io)?;
        let end = publication
            .mapping_offset
            .checked_add(publication.mapping_length)
            .filter(|end| *end <= session.region_size)
            .ok_or(Error::Io)?;
        let descriptor_end = publication
            .descriptor_offset
            .checked_add(badfs_common::backend::CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
            .ok_or(Error::Io)?;
        if publication.mapping_length == 0
            || publication.descriptor_offset < publication.mapping_offset
            || descriptor_end > end
        {
            return Err(Error::Io);
        }
        let slot = self
            .lifecycle_publication_mappings
            .get(server_id)
            .ok_or(Error::Invalid)?;
        let mut cached = slot.lock().map_err(|_| Error::Io)?;
        if let Some(mapping) = cached.as_ref() {
            if mapping.region_id != region_id
                || mapping.mapping_offset != publication.mapping_offset
                || mapping.mapping_length != publication.mapping_length
            {
                return Err(Error::Io);
            }
            return Ok(mapping.clone());
        }
        let mapping = FabricRegionMapping::open_aligned(
            path,
            publication.mapping_offset,
            publication.mapping_length,
            FabricMapAccess::ReadOnly,
            self.cxl_map_alignment,
        )
        .map_err(|_| Error::Io)?;
        let mapping = Arc::new(CachedPublicationMapping {
            region_id,
            mapping_offset: publication.mapping_offset,
            mapping_length: publication.mapping_length,
            mapping,
        });
        *cached = Some(mapping.clone());
        Ok(mapping)
    }

    fn publication_matches(
        grant: LifecycleReadGrant,
        descriptor: LifecyclePublicationDescriptor,
    ) -> bool {
        descriptor.published
            && descriptor.server_epoch == grant.lease.server_epoch
            && descriptor.file_id == grant.lease.file_id
            && descriptor.range_start == grant.lease.range.start
            && descriptor.range_length == grant.lease.range.length
            && descriptor.extent_id == grant.lease.extent_id
            && descriptor.extent_generation == grant.lease.extent_generation
            && descriptor.layout_epoch == grant.lease.layout_epoch
    }

    fn read_lifecycle_mapping_into(
        mapping: &FabricRegionMapping,
        grant: LifecycleReadGrant,
        read_offset: usize,
        output: &mut [u8],
    ) -> Result<()> {
        let read_length = output.len();
        let read_end = read_offset
            .checked_add(read_length)
            .filter(|end| read_length != 0 && *end <= grant.data_length as usize)
            .ok_or(Error::Invalid)?;
        if grant.checksum == LIFECYCLE_NO_PAYLOAD_CHECKSUM {
            let absolute_offset = grant
                .mapping_offset
                .checked_add(read_offset as u64)
                .ok_or(Error::Invalid)?;
            mapping
                .read_into(absolute_offset, output)
                .map_err(|_| Error::Io)
        } else {
            mapping
                .read(grant.mapping_offset, grant.data_length as usize)
                .map_err(|_| Error::Io)
                .and_then(|full| {
                    if fabric_checksum(&full) != grant.checksum {
                        Err(Error::Io)
                    } else {
                        output.copy_from_slice(&full[read_offset..read_end]);
                        Ok(())
                    }
                })
        }
    }

    fn try_cached_lifecycle_read(
        &self,
        key: LifecycleReadCacheKey,
        read_offset: usize,
        output: &mut [u8],
    ) -> Result<(bool, Option<CachedLifecycleRead>)> {
        let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
        let Some(entry) = cache.entries.get(&key) else {
            return Ok((false, None));
        };
        self.posix_counters.record_direct_read_descriptor_load();
        let descriptor = match entry.grant.publication.and_then(|publication| {
            entry
                .publication
                .mapping
                .read_lifecycle_publication_descriptor(publication.descriptor_offset)
                .ok()
        }) {
            Some(descriptor) => descriptor,
            None => {
                let removed = cache.remove(&key);
                self.posix_counters.record_direct_read_cache_invalidation();
                return Ok((false, removed));
            }
        };
        if !Self::publication_matches(entry.grant, descriptor) {
            let removed = cache.remove(&key);
            self.posix_counters.record_direct_read_cache_invalidation();
            return Ok((false, removed));
        }
        let prefetched = entry.prefetched;
        Self::read_lifecycle_mapping_into(
            entry.mapping.region(),
            entry.grant,
            read_offset,
            output,
        )?;
        if prefetched {
            cache.entries.get_mut(&key).ok_or(Error::Io)?.prefetched = false;
        } else {
            self.posix_counters.record_direct_read_cache_hit();
        }
        Ok((true, None))
    }

    /// Retire logical read leases after their userspace mappings are gone.
    /// Clean hardware permissions are independently bounded and evicted by
    /// QEMU's coherence cache; a later conflicting writer is still protected
    /// by BI, so read retirement needs no endpoint-wide persistence fence.
    async fn retire_cached_lifecycle_reads(
        &self,
        entries: Vec<(LifecycleReadCacheKey, CachedLifecycleRead)>,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut first_error = None;
        let mut grants_by_server = BTreeMap::<usize, Vec<LifecycleReadGrant>>::new();
        for ((server_id, _, _), entry) in entries {
            let grant = entry.grant;
            if let Err(error) =
                self.drop_lifecycle_direct_read_mapping(entry.mapping, grant, entry.facts)
            {
                first_error.get_or_insert(error);
            }
            if entry.owns_range_lease {
                grants_by_server.entry(server_id).or_default().push(grant);
            }
        }

        let completed = first_error.is_none();
        for (server_id, grants) in grants_by_server {
            if let Err(error) = self
                .release_lifecycle_direct_read_grants(server_id, &grants, completed)
                .await
            {
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn release_lifecycle_direct_read_grants(
        &self,
        server_id: usize,
        grants: &[LifecycleReadGrant],
        completed: bool,
    ) -> Result<()> {
        if grants.is_empty() {
            return Ok(());
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        for chunk in grants.chunks(LIFECYCLE_READ_RELEASE_MAX) {
            let leases = chunk.iter().map(|grant| grant.lease).collect::<Vec<_>>();
            let started = Instant::now();
            let releases = client
                .lifecycle_release_reads(self.context(), leases, completed)
                .await;
            self.posix_counters
                .record_direct_read_release_rpc(started, chunk.len());
            match releases.map_err(|_| Error::Io)? {
                Ok(releases)
                    if releases.len() == chunk.len()
                        && releases.iter().zip(chunk).all(|(release, grant)| {
                            release.lease == grant.lease
                                && release.first_release
                                && release.completed == completed
                                && release.data_length == grant.data_length
                        }) => {}
                Ok(_) => return Err(Error::Io),
                Err(error) => return Err(error),
            }
        }
        Ok(())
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

    fn lifecycle_direct_write_available(&self, server_id: usize) -> bool {
        self.fabric_sessions.get(server_id).is_some_and(|session| {
            session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
                && session.selected_region.is_some()
                && session.region_size != 0
        }) && self
            .lifecycle_direct_devices
            .get(server_id)
            .and_then(Option::as_ref)
            .is_some()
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

        let use_two_barrier_direct = failpoint.is_none()
            && session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
            && local_device.is_some();
        let (mut result, prepared_grant) = if use_two_barrier_direct {
            let started = Instant::now();
            let prepared = client
                .lifecycle_prepare_direct_write(self.context(), request.clone())
                .await;
            self.posix_counters
                .record_lifecycle_direct_write_prepare_rpc(started);
            let prepared = prepared.map_err(|_| Error::Io)??;
            if prepared.operation.status.is_terminal() {
                return Ok(prepared.operation);
            }
            (prepared.operation, prepared.grant)
        } else {
            let mut operation = client
                .lifecycle_reserve(self.context(), request)
                .await
                .map_err(|_| Error::Io)??;
            if operation.status.is_terminal() {
                return Ok(operation);
            }
            let lease = operation.lease().ok_or(Error::Io)?;
            operation = client
                .lifecycle_prepare(self.context(), lease, failpoint.clone())
                .await
                .map_err(|_| Error::Io)??;
            if operation.status.is_terminal() {
                return Ok(operation);
            }
            (operation, None)
        };
        let lease = result.lease().ok_or(Error::Io)?;
        let prepared_by_two_barrier_protocol = prepared_grant.is_some();

        let mut stored_direct = None;
        if session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
        {
            if let Some(path) = local_device.as_deref() {
                let grant_result = match prepared_grant {
                    Some(grant) => Ok(grant),
                    None => client
                        .lifecycle_direct_grant(self.context(), lease)
                        .await
                        .map_err(|_| Error::Io)?,
                };
                match grant_result {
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
                        match self.open_lifecycle_direct_mapping(path, grant) {
                            Ok((mapping, facts)) => {
                                let write_offset = grant
                                    .mapping_offset
                                    .checked_add(u64::from(dirty_offset))
                                    .ok_or(Error::Invalid)?;
                                mapping.write(write_offset, data).map_err(|_| Error::Io)?;
                                // Drop is the trusted software fence required by
                                // the direct-final contract. No writable mapping
                                // is held across the seal RPC.
                                self.drop_lifecycle_direct_mapping(mapping, grant, facts)?;
                                let direct = if prepared_by_two_barrier_protocol {
                                    let started = Instant::now();
                                    let finish = client
                                        .lifecycle_finish_direct_write(
                                            self.context(),
                                            lease,
                                            dirty_offset,
                                            dirty_length,
                                            LIFECYCLE_NO_PAYLOAD_CHECKSUM,
                                        )
                                        .await;
                                    self.posix_counters
                                        .record_lifecycle_direct_write_finish_rpc(started);
                                    match finish {
                                        Ok(Ok(operation)) => operation,
                                        Ok(Err(error)) => {
                                            match client
                                                .lifecycle_status(self.context(), op_id)
                                                .await
                                            {
                                                Ok(Ok(status)) if status.status.is_terminal() => {
                                                    status
                                                }
                                                _ => return Err(error),
                                            }
                                        }
                                        Err(_) => {
                                            match client
                                                .lifecycle_status(self.context(), op_id)
                                                .await
                                            {
                                                Ok(Ok(status)) if status.status.is_terminal() => {
                                                    status
                                                }
                                                _ => return Err(Error::Io),
                                            }
                                        }
                                    }
                                } else {
                                    client
                                        .lifecycle_store_direct(
                                            self.context(),
                                            lease,
                                            dirty_offset,
                                            dirty_length,
                                            LIFECYCLE_NO_PAYLOAD_CHECKSUM,
                                            failpoint.clone(),
                                        )
                                        .await
                                        .map_err(|_| Error::Io)??
                                };
                                self.fabric_counters.record_data(
                                    FabricDataPath::TrustedDirect,
                                    FabricIoDirection::Write,
                                    data.len(),
                                );
                                if prepared_by_two_barrier_protocol && !direct.status.is_terminal()
                                {
                                    return Err(Error::Io);
                                }
                                stored_direct = Some(direct);
                            }
                            // Once a direct device and capability have been
                            // negotiated, a mapping failure must not silently
                            // move payload onto TCP. That would make both the
                            // performance contract and failure semantics
                            // depend on an incidental local error.
                            Err(error)
                                if self.lifecycle_direct_required || use_two_barrier_direct =>
                            {
                                return Err(error);
                            }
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

    /// Small server-owned ranges avoid setting up a DAX mapping and complete
    /// their whole persist-before-publish transaction in one RPC. This is a
    /// lifecycle data path, not a fallback to the legacy filesystem RPCs.
    async fn lifecycle_write_blob_atomic(
        &self,
        server_id: usize,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        precondition: LifecycleWritePrecondition,
        dirty_offset: u32,
        data: &[u8],
    ) -> Result<LifecycleOperationResult> {
        if data.is_empty()
            || (dirty_offset as usize)
                .checked_add(data.len())
                .filter(|end| *end <= range.length as usize)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let request = LifecycleReserveRequest {
            op_id,
            owner: self.owner,
            file_id,
            range,
            precondition,
            failpoint: None,
        };
        let started = Instant::now();
        let write = client
            .lifecycle_write_blob_atomic(
                self.context(),
                request,
                dirty_offset,
                Blob::new(data.to_vec()),
            )
            .await;
        self.posix_counters.record_lifecycle_blob_write_rpc(started);
        let result = match write {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => match client.lifecycle_status(self.context(), op_id).await {
                Ok(Ok(status)) if status.status.is_terminal() => status,
                _ => return Err(error),
            },
            Err(_) => match client.lifecycle_status(self.context(), op_id).await {
                Ok(Ok(status)) if status.status.is_terminal() => status,
                _ => return Err(Error::Io),
            },
        };
        if result.status == LifecycleOperationStatus::Success {
            self.fabric_counters.record_data(
                FabricDataPath::RpcBlob,
                FabricIoDirection::Write,
                data.len(),
            );
        }
        Ok(result)
    }

    fn validate_lifecycle_write_arena_grant(
        &self,
        server_id: usize,
        slot_length: u32,
        grant: LifecycleDirectGrant,
    ) -> Result<()> {
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        let invalid = !lifecycle_direct_arena_slot_length_valid(slot_length)
            || grant.lease.owner != self.owner
            || Some(grant.region_id) != session.selected_region
            || grant.data_length != slot_length
            || grant.lease.range.length != slot_length
            || grant.mapping_length < u64::from(grant.data_length)
            || !grant.mapping_offset.is_multiple_of(self.cxl_map_alignment)
            || !grant.mapping_length.is_multiple_of(self.cxl_map_alignment)
            || grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .filter(|end| *end <= session.region_size)
                .is_none();
        if invalid {
            log::warn!(
                "badfs: invalid arena grant server={} slot={} owner={}/{} region_match={} data_length={} lease_length={} offset={} mapping_length={} alignment={} region_size={}",
                server_id,
                slot_length,
                grant.lease.owner,
                self.owner,
                Some(grant.region_id) == session.selected_region,
                grant.data_length,
                grant.lease.range.length,
                grant.mapping_offset,
                grant.mapping_length,
                self.cxl_map_alignment,
                session.region_size,
            );
            return Err(Error::Io);
        }
        Ok(())
    }

    async fn take_lifecycle_write_arena_slot(
        &self,
        server_id: usize,
        slot_length: u32,
    ) -> Result<Option<LifecycleDirectGrant>> {
        if self.lifecycle_write_arena_slots == 0 {
            return Ok(None);
        }
        if !lifecycle_direct_arena_slot_length_valid(slot_length) {
            return Err(Error::Invalid);
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        if !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
            || self
                .lifecycle_direct_devices
                .get(server_id)
                .and_then(Option::as_ref)
                .is_none()
        {
            return Err(Error::NotSupported);
        }
        let arena = self
            .lifecycle_write_arenas
            .get(server_id)
            .ok_or(Error::Invalid)?;
        let mut arena = arena.lock().await;
        let slots = arena.entry(slot_length).or_default();
        if slots.is_empty() {
            // Slot count amortizes control RTT for small/medium ranges, while
            // the byte cap prevents one speculative refill from reserving an
            // entire fd window of large extents before demand is known.
            let refill_slots = Self::lifecycle_write_arena_refill_slots(
                self.lifecycle_write_arena_slots,
                slot_length,
            )?;
            let started = Instant::now();
            let acquired = client
                .lifecycle_acquire_direct_write_arena(self.context(), refill_slots, slot_length)
                .await;
            self.posix_counters
                .record_lifecycle_write_arena_acquire_rpc(started);
            let acquired = acquired
                .map_err(|error| {
                    log::warn!(
                        "badfs: direct arena transport failure server={} slot_length={}: {}",
                        server_id,
                        slot_length,
                        error
                    );
                    Error::Io
                })?
                .map_err(|error| {
                    log::warn!(
                        "badfs: direct arena refill failure server={} slot_length={}: {:?}",
                        server_id,
                        slot_length,
                        error
                    );
                    error
                })?;
            if acquired.len() != refill_slots as usize {
                return Err(Error::Io);
            }
            for grant in &acquired {
                self.validate_lifecycle_write_arena_grant(server_id, slot_length, *grant)?;
            }
            slots.extend(acquired.into_iter().map(|grant| LifecycleWriteArenaSlot {
                grant,
                possibly_mapped: false,
            }));
        }
        Ok(slots.pop().map(|slot| slot.grant))
    }

    async fn return_lifecycle_write_arena_slot(
        &self,
        server_id: usize,
        grant: LifecycleDirectGrant,
    ) -> Result<()> {
        self.validate_lifecycle_write_arena_grant(server_id, grant.data_length, grant)?;
        self.lifecycle_write_arenas
            .get(server_id)
            .ok_or(Error::Invalid)?
            .lock()
            .await
            .entry(grant.data_length)
            .or_default()
            .push(LifecycleWriteArenaSlot {
                grant,
                possibly_mapped: true,
            });
        Ok(())
    }

    fn merge_lifecycle_dirty_span(
        spans: &mut Vec<LifecycleDirtySpan>,
        offset: u32,
        length: u32,
    ) -> Result<()> {
        offset
            .checked_add(length)
            .filter(|_| length != 0)
            .ok_or(Error::Invalid)?;
        spans.push(LifecycleDirtySpan { offset, length });
        spans.sort_by_key(|span| span.offset);
        let mut merged: Vec<LifecycleDirtySpan> = Vec::with_capacity(spans.len());
        for span in spans.drain(..) {
            if let Some(previous) = merged.last_mut() {
                let previous_end = previous
                    .offset
                    .checked_add(previous.length)
                    .ok_or(Error::Invalid)?;
                if span.offset <= previous_end {
                    let span_end = span.offset.checked_add(span.length).ok_or(Error::Invalid)?;
                    previous.length = previous_end.max(span_end) - previous.offset;
                    continue;
                }
            }
            merged.push(span);
        }
        *spans = merged;
        Ok(())
    }

    fn initial_write_needs_zero_base(
        initialize_zero: bool,
        range_length: u32,
        dirty_offset: u32,
        dirty_length: u32,
    ) -> bool {
        initialize_zero && (dirty_offset != 0 || dirty_length != range_length)
    }

    fn lifecycle_local_persist_ranges(
        range_length: u32,
        dirty_spans: &[LifecycleDirtySpan],
        zero_initialized: bool,
    ) -> Result<Vec<(u32, u32)>> {
        if range_length == 0 || dirty_spans.is_empty() {
            return Err(Error::Invalid);
        }
        for span in dirty_spans {
            span.offset
                .checked_add(span.length)
                .filter(|end| span.length != 0 && *end <= range_length)
                .ok_or(Error::Invalid)?;
        }
        if zero_initialized {
            return Ok(vec![(0, range_length)]);
        }
        Ok(dirty_spans
            .iter()
            .map(|span| (span.offset, span.length))
            .collect())
    }

    fn lifecycle_write_arena_refill_slots(configured_slots: u32, slot_length: u32) -> Result<u32> {
        if configured_slots == 0 || !lifecycle_direct_arena_slot_length_valid(slot_length) {
            return Err(Error::Invalid);
        }
        let byte_limited =
            u32::try_from(LIFECYCLE_WRITE_ARENA_REFILL_MAX_BYTES / slot_length as usize)
                .map_err(|_| Error::Invalid)?
                .max(1);
        Ok(configured_slots.min(byte_limited))
    }

    /// Keep fd writes in an owner-private DAX extent until fsync/close. The
    /// syscall copies payload exactly once and performs no per-write control
    /// RPC; an established range is merged with its immutable COW base by the
    /// server at the batch publication boundary.
    #[allow(clippy::too_many_arguments)]
    async fn lifecycle_stage_write_window(
        &self,
        server_id: usize,
        file_id: u64,
        range: LogicalRange,
        dirty_offset: u32,
        initialize_zero: bool,
        data: &[u8],
    ) -> Result<Option<()>> {
        if self.lifecycle_write_arena_slots == 0 {
            return Ok(None);
        }
        let dirty_length = u32::try_from(data.len()).map_err(|_| Error::Invalid)?;
        let slot_length = Self::lifecycle_arena_slot_length(range.length)?;
        if data.is_empty()
            || !lifecycle_direct_semantic_range_length_valid(range.length)
            || dirty_offset
                .checked_add(dirty_length)
                .filter(|end| *end <= range.length)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let key = (server_id, file_id, range);
        loop {
            let mut windows = self.lifecycle_write_windows.lock().await;
            if let Some(pending) = windows.get_mut(&key) {
                let write_offset = pending
                    .grant
                    .mapping_offset
                    .checked_add(u64::from(dirty_offset))
                    .ok_or(Error::Invalid)?;
                pending
                    .mapping
                    .write(write_offset, data)
                    .map_err(|_| Error::Io)?;
                Self::merge_lifecycle_dirty_span(
                    &mut pending.dirty_spans,
                    dirty_offset,
                    dirty_length,
                )?;
                self.fabric_counters.record_data(
                    FabricDataPath::TrustedDirect,
                    FabricIoDirection::Write,
                    data.len(),
                );
                return Ok(Some(()));
            }

            let logical_file = Self::lifecycle_logical_identity(server_id, file_id);
            let (pending_count, pending_bytes) = windows
                .keys()
                .filter(|(candidate_server, candidate_file, _)| {
                    Self::lifecycle_logical_identity(*candidate_server, *candidate_file)
                        == logical_file
                })
                .fold((0usize, 0usize), |(count, bytes), (_, _, range)| {
                    (count + 1, bytes.saturating_add(range.length as usize))
                });
            let window_full = pending_count >= LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize
                || pending_bytes.saturating_add(range.length as usize)
                    > LIFECYCLE_WRITE_WINDOW_MAX_BYTES;
            if window_full {
                drop(windows);
                self.flush_lifecycle_logical_file(logical_file.0, logical_file.1, None)
                    .await?;
                continue;
            }

            // Hold the window map while refilling an arena size class so a
            // concurrent fd writer cannot overrun the bounded batch between
            // the capacity check and insertion.
            let Some(grant) = self
                .take_lifecycle_write_arena_slot(server_id, slot_length)
                .await?
            else {
                return Ok(None);
            };
            let path = self
                .lifecycle_direct_devices
                .get(server_id)
                .and_then(Option::as_deref)
                .ok_or(Error::NotSupported)?;
            let (mapping, facts) = match self.open_lifecycle_direct_mapping(path, grant) {
                Ok(opened) => opened,
                Err(error) => {
                    let _ = self
                        .return_lifecycle_write_arena_slot(server_id, grant)
                        .await;
                    return Err(error);
                }
            };
            // A partial write into a new logical range establishes its zero
            // base once in the writer's private candidate. A full-range write
            // already defines every byte, so zeroing immediately before the
            // application copy would only double DAX traffic.
            let needs_zero_base = Self::initial_write_needs_zero_base(
                initialize_zero,
                range.length,
                dirty_offset,
                dirty_length,
            );
            let write_offset = grant
                .mapping_offset
                .checked_add(u64::from(dirty_offset))
                .ok_or(Error::Invalid)?;
            if needs_zero_base
                && mapping
                    .zero(grant.mapping_offset, range.length as usize)
                    .is_err()
            {
                let unmapped = self.drop_lifecycle_direct_mapping(mapping, grant, facts);
                if unmapped.is_ok() {
                    let _ = self
                        .return_lifecycle_write_arena_slot(server_id, grant)
                        .await;
                }
                return Err(Error::Io);
            }
            let initialized = mapping.write(write_offset, data);
            if initialized.is_err() {
                let unmapped = self.drop_lifecycle_direct_mapping(mapping, grant, facts);
                if unmapped.is_ok() {
                    let _ = self
                        .return_lifecycle_write_arena_slot(server_id, grant)
                        .await;
                }
                return Err(Error::Io);
            }
            windows.insert(
                key,
                PendingLifecycleWrite {
                    grant,
                    mapping,
                    facts,
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: dirty_offset,
                        length: dirty_length,
                    }],
                    zero_initialized: needs_zero_base,
                },
            );
            self.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Write,
                data.len(),
            );
            return Ok(Some(()));
        }
    }

    async fn flush_lifecycle_write_window(
        &self,
        server_id: usize,
        file_id: u64,
        requested_size: Option<usize>,
    ) -> Result<bool> {
        let mut pending = {
            let mut windows = self.lifecycle_write_windows.lock().await;
            let keys = windows
                .keys()
                .filter(|(candidate_server, candidate_file, _)| {
                    *candidate_server == server_id && *candidate_file == file_id
                })
                .copied()
                .collect::<Vec<_>>();
            if keys.is_empty() {
                return Ok(false);
            }

            // A write syscall has already acknowledged every byte in this
            // window. Keep the candidates reachable until every local DAX
            // persistence fence succeeds. If one fence fails, the next
            // write/fsync/close retries the complete window instead of losing
            // earlier successful writes and continuing from an empty cache.
            // Holding the map lock also prevents a concurrent writer from
            // changing a candidate between its fence and extraction.
            for key in &keys {
                let item = windows.get(key).ok_or(Error::Io)?;
                let ranges = Self::lifecycle_local_persist_ranges(
                    key.2.length,
                    &item.dirty_spans,
                    item.zero_initialized,
                )?;
                if let Err(error) = item.mapping.persist_local_ranges(&ranges) {
                    log::warn!(
                        "badfs: direct write-window persist failed server={} file={} range={}:{}: {}",
                        server_id,
                        file_id,
                        key.2.start,
                        key.2.length,
                        error
                    );
                    return Err(Error::Io);
                }
            }

            // This marker is emitted only when direct-map tracing is
            // explicitly enabled. It proves that persistence completed before
            // any candidate is removed from the retryable window or unmapped.
            for key in &keys {
                let item = windows.get(key).ok_or(Error::Io)?;
                self.trace_direct_map_event(
                    "persisted",
                    item.grant.lease.op_id,
                    item.grant,
                    Some(item.facts),
                    &Ok(()),
                )?;
            }

            keys.into_iter()
                .filter_map(|key| windows.remove(&key).map(|pending| (key, pending)))
                .collect::<Vec<_>>()
        };
        pending.sort_by_key(|(key, _)| key.2);

        let mut visible_size = requested_size;
        let mut items = Vec::with_capacity(pending.len());
        for ((_, _, range), pending) in pending {
            if let Some(size) = visible_size.as_mut() {
                for span in &pending.dirty_spans {
                    let end = range
                        .start
                        .checked_add(u64::from(span.offset))
                        .and_then(|start| start.checked_add(u64::from(span.length)))
                        .and_then(|end| usize::try_from(end).ok())
                        .ok_or(Error::Invalid)?;
                    *size = (*size).max(end);
                }
            }
            if let Err(error) =
                self.drop_lifecycle_direct_mapping(pending.mapping, pending.grant, pending.facts)
            {
                log::warn!(
                    "badfs: direct write-window unmap failed server={} file={} range={}:{}",
                    server_id,
                    file_id,
                    range.start,
                    range.length
                );
                return Err(error);
            }
            items.push(LifecycleDirectWriteBatchItem {
                arena_lease: pending.grant.lease,
                request: LifecycleReserveRequest {
                    op_id: pending.grant.lease.op_id,
                    owner: self.owner,
                    file_id,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: pending.dirty_spans,
                writer_persisted: true,
                zero_initialized: pending.zero_initialized,
            });
        }

        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let cred = self.cred();
        let mut chunk_ranges = Vec::new();
        let mut cursor = 0usize;
        while cursor < items.len() {
            let semantic_end = cursor
                .saturating_add(LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize)
                .min(items.len());
            // Size every candidate with the final-size field present. Earlier
            // chunks omit it and are therefore no larger than this proof.
            let prefix = client.lifecycle_commit_direct_write_arena_batch_prefix_len(
                &cred,
                file_id,
                visible_size,
                &items[cursor..semantic_end],
            );
            if prefix == 0 {
                log::warn!(
                    "badfs: one direct write-window item exceeds serving request capacity server={} file={}",
                    server_id,
                    file_id,
                );
                return Err(Error::Invalid);
            }
            let end = cursor.checked_add(prefix).ok_or(Error::Invalid)?;
            chunk_ranges.push(cursor..end);
            cursor = end;
        }
        let chunk_count = chunk_ranges.len();
        for (index, range) in chunk_ranges.into_iter().enumerate() {
            let chunk = &items[range];
            let publish_size = if index + 1 == chunk_count {
                visible_size
            } else {
                None
            };
            let mut last_error = Error::Io;
            let mut completed = false;
            for _ in 0..2 {
                let started = Instant::now();
                let result = client
                    .lifecycle_commit_direct_write_arena_batch(
                        self.context(),
                        cred.clone(),
                        file_id,
                        publish_size,
                        chunk.to_vec(),
                    )
                    .await;
                self.posix_counters
                    .record_lifecycle_write_arena_commit_rpc(started);
                match result {
                    Ok(Ok(results))
                        if results.len() == chunk.len()
                            && results.iter().all(|result| {
                                result.status == LifecycleOperationStatus::Success
                            }) =>
                    {
                        completed = true;
                        break;
                    }
                    Ok(Ok(_)) => last_error = Error::Io,
                    Ok(Err(error)) => last_error = error,
                    Err(_) => last_error = Error::Io,
                }
            }
            if !completed {
                log::warn!(
                    "badfs: direct write-window commit failed server={} file={} items={}: {:?}",
                    server_id,
                    file_id,
                    chunk.len(),
                    last_error
                );
                return Err(last_error);
            }
        }
        Ok(true)
    }

    /// Drain every data-server window for one namespace inode. With one
    /// server the existing combined data+attribute commit remains unchanged.
    /// With several servers, data generations become durable in parallel;
    /// only after every participant succeeds does the home server publish the
    /// file high-watermark used by subsequent opens.
    async fn flush_lifecycle_logical_file(
        &self,
        home_server: usize,
        home_file_id: u64,
        requested_size: Option<usize>,
    ) -> Result<bool> {
        let participants = {
            let windows = self.lifecycle_write_windows.lock().await;
            windows
                .keys()
                .filter_map(|(server_id, file_id, _)| {
                    (Self::lifecycle_logical_identity(*server_id, *file_id)
                        == (home_server, home_file_id))
                        .then_some((*server_id, *file_id))
                })
                .collect::<BTreeSet<_>>()
        };
        if participants.is_empty() {
            return Ok(false);
        }
        if self.clients.len() == 1 {
            return self
                .flush_lifecycle_write_window(home_server, home_file_id, requested_size)
                .await;
        }

        let results = futures::future::join_all(participants.into_iter().map(
            |(server_id, file_id)| async move {
                self.flush_lifecycle_write_window(server_id, file_id, None)
                    .await
            },
        ))
        .await;
        for result in results {
            if !result? {
                return Err(Error::Io);
            }
        }
        if let Some(size) = requested_size {
            self.update_lifecycle_visible_size_by_file_id(home_server, home_file_id, size)
                .await?;
        }
        Ok(true)
    }

    async fn flush_all_lifecycle_write_windows(&self) -> Result<()> {
        let files = {
            let windows = self.lifecycle_write_windows.lock().await;
            let mut files = BTreeMap::<(usize, u64), usize>::new();
            for ((server_id, file_id, range), pending) in windows.iter() {
                let logical = Self::lifecycle_logical_identity(*server_id, *file_id);
                let end = pending
                    .dirty_spans
                    .iter()
                    .filter_map(|span| {
                        range
                            .start
                            .checked_add(u64::from(span.offset))
                            .and_then(|start| start.checked_add(u64::from(span.length)))
                            .and_then(|end| usize::try_from(end).ok())
                    })
                    .max()
                    .unwrap_or(0);
                files
                    .entry(logical)
                    .and_modify(|size| *size = (*size).max(end))
                    .or_insert(end);
            }
            files
        };
        for ((home_server, home_file_id), size) in files {
            self.flush_lifecycle_logical_file(home_server, home_file_id, Some(size))
                .await?;
        }
        Ok(())
    }

    /// Write a previously unused semantic range through a same-sized
    /// owner-local DAX slot. `None` means either the arena is disabled or
    /// generation zero lost a race; the caller then uses the regular COW path
    /// with the same operation id. No payload bytes are serialized into an
    /// RPC.
    #[allow(clippy::too_many_arguments)]
    async fn lifecycle_write_unused_range_from_arena(
        &self,
        server_id: usize,
        file_id: u64,
        range: LogicalRange,
        dirty_offset: u32,
        data: &[u8],
    ) -> Result<Option<LifecycleOperationResult>> {
        if self.lifecycle_write_arena_slots == 0 {
            return Ok(None);
        }
        let data_length = u32::try_from(data.len()).map_err(|_| Error::Invalid)?;
        let slot_length = Self::lifecycle_arena_slot_length(range.length)?;
        if data.is_empty()
            || !lifecycle_direct_semantic_range_length_valid(range.length)
            || dirty_offset
                .checked_add(data_length)
                .filter(|end| *end <= range.length)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let Some(grant) = self
            .take_lifecycle_write_arena_slot(server_id, slot_length)
            .await?
        else {
            return Ok(None);
        };
        let path = self
            .lifecycle_direct_devices
            .get(server_id)
            .and_then(Option::as_deref)
            .ok_or(Error::NotSupported)?;
        let (mapping, facts) = match self.open_lifecycle_direct_mapping(path, grant) {
            Ok(opened) => opened,
            Err(error) => {
                let _ = self
                    .return_lifecycle_write_arena_slot(server_id, grant)
                    .await;
                return Err(error);
            }
        };
        let mut padded = Vec::new();
        let payload = if dirty_offset == 0 && data.len() == range.length as usize {
            data
        } else {
            padded.resize(range.length as usize, 0);
            let start = dirty_offset as usize;
            padded[start..start + data.len()].copy_from_slice(data);
            &padded
        };
        if let Err(error) = mapping.write(grant.mapping_offset, payload) {
            let unmapped = self.drop_lifecycle_direct_mapping(mapping, grant, facts);
            if unmapped.is_ok() {
                let _ = self
                    .return_lifecycle_write_arena_slot(server_id, grant)
                    .await;
            }
            return Err(Error::Errno(error.raw_os_error().unwrap_or(libc::EIO)));
        }
        self.drop_lifecycle_direct_mapping(mapping, grant, facts)?;

        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let op_id = grant.lease.op_id;
        let request = LifecycleReserveRequest {
            op_id,
            owner: self.owner,
            file_id,
            range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        let mut last_error = Error::Io;
        for _ in 0..2 {
            let started = Instant::now();
            let commit = client
                .lifecycle_commit_direct_write_arena_slot(
                    self.context(),
                    grant.lease,
                    request.clone(),
                )
                .await;
            self.posix_counters
                .record_lifecycle_write_arena_commit_rpc(started);
            match commit {
                Ok(Ok(result)) => {
                    if result.status == LifecycleOperationStatus::Stale && result.extent_id == 0 {
                        self.return_lifecycle_write_arena_slot(server_id, grant)
                            .await?;
                        return Ok(None);
                    }
                    if result.status == LifecycleOperationStatus::Success {
                        self.fabric_counters.record_data(
                            FabricDataPath::TrustedDirect,
                            FabricIoDirection::Write,
                            data.len(),
                        );
                    }
                    return Ok(Some(result));
                }
                Ok(Err(error)) => last_error = error,
                Err(_) => last_error = Error::Io,
            }
            if let Ok(Ok(status)) = client.lifecycle_status(self.context(), op_id).await {
                if status.status.is_terminal() {
                    if status.status == LifecycleOperationStatus::Success {
                        self.fabric_counters.record_data(
                            FabricDataPath::TrustedDirect,
                            FabricIoDirection::Write,
                            data.len(),
                        );
                    }
                    return Ok(Some(status));
                }
            }
        }
        Err(last_error)
    }

    /// Best-effort graceful release. A server-side connection guard also
    /// quarantines uncertain staging leases if the process disappears.
    pub async fn shutdown(&self) {
        // Normal close/fsync has already drained these windows. This fallback
        // preserves successfully intercepted writes when a process exits with
        // an fd still open; an error remains fail-closed and owner teardown
        // quarantines any uncertain arena lease.
        let mut graceful = self.flush_all_lifecycle_write_windows().await.is_ok();
        let mut read_unmaps_complete = true;
        let cached_reads = match self.lifecycle_read_cache.lock() {
            Ok(mut cache) => cache.drain(),
            Err(_) => {
                graceful = false;
                read_unmaps_complete = false;
                Vec::new()
            }
        };
        if self
            .retire_cached_lifecycle_reads(cached_reads)
            .await
            .is_err()
        {
            graceful = false;
            read_unmaps_complete = false;
        }
        let snapshots = match self.lifecycle_read_snapshots.lock() {
            Ok(snapshots) => snapshots.keys().copied().collect::<Vec<_>>(),
            Err(_) => {
                graceful = false;
                read_unmaps_complete = false;
                Vec::new()
            }
        };
        for (server_id, file_id) in snapshots {
            if self
                .release_lifecycle_read_snapshot(server_id, file_id, read_unmaps_complete)
                .await
                .is_err()
            {
                graceful = false;
                read_unmaps_complete = false;
            }
        }
        for mapping in &self.lifecycle_publication_mappings {
            match mapping.lock() {
                Ok(mut mapping) => *mapping = None,
                Err(_) => graceful = false,
            }
        }
        // A refill slot that never left the local pool was never mapped. Carry
        // those exact leases in the one graceful release RPC so the server can
        // recycle them without issuing line-by-line BI. Any slot that was ever
        // selected remains conservative and is revoked by the server.
        let mut never_mapped_by_server = Vec::with_capacity(self.lifecycle_write_arenas.len());
        for arena in &self.lifecycle_write_arenas {
            let mut arena = arena.lock().await;
            let never_mapped = arena
                .drain()
                .flat_map(|(_, slots)| slots)
                .filter_map(|slot| (!slot.possibly_mapped).then_some(slot.grant.lease))
                .collect::<Vec<_>>();
            never_mapped_by_server.push(never_mapped);
        }
        if graceful {
            let owner = self.owner;
            let releases =
                futures::future::join_all(self.clients.iter().zip(never_mapped_by_server).map(
                    |(client, never_mapped)| {
                        client.release_owner(self.context(), owner, never_mapped)
                    },
                ))
                .await;
            for (server_id, release) in releases.into_iter().enumerate() {
                match release {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => log::warn!(
                        "badfs: owner release rejected server={} owner={} error={:?}",
                        server_id,
                        owner,
                        error
                    ),
                    Err(error) => log::warn!(
                        "badfs: owner release transport failure server={} owner={} error={:?}",
                        server_id,
                        owner,
                        error
                    ),
                }
            }
        }
    }

    async fn release_cached_reads_for_file(&self, server_id: usize, file_id: u64) -> Result<()> {
        let cached_reads = {
            let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
            let keys: Vec<_> = cache
                .entries
                .keys()
                .copied()
                .filter(|(cached_server_id, cached_file_id, _)| {
                    *cached_server_id == server_id && *cached_file_id == file_id
                })
                .collect();
            keys.into_iter()
                .filter_map(|key| cache.remove(&key).map(|entry| (key, entry)))
                .collect::<Vec<_>>()
        };
        let unmap = self.retire_cached_lifecycle_reads(cached_reads).await;
        let snapshot = self
            .release_lifecycle_read_snapshot(server_id, file_id, unmap.is_ok())
            .await;
        self.lifecycle_read_snapshot_bypass
            .lock()
            .map_err(|_| Error::Io)?
            .remove(&(server_id, file_id));
        unmap.and(snapshot)
    }

    /// Remove all local mappings before allowing one authority command to
    /// retire both the immutable-read snapshot and the OFD pin. The returned
    /// error is deliberately separate: even a failed unmap must not suppress
    /// the remote close or leak its snapshot lease.
    async fn prepare_single_authority_read_close(
        &self,
        server_id: usize,
        file_id: u64,
    ) -> (Option<PreparedLifecycleReadSnapshotClose>, Option<Error>) {
        let snapshot = match self.lifecycle_read_snapshots.lock() {
            Ok(mut snapshots) => snapshots.remove(&(server_id, file_id)),
            Err(_) => return (None, Some(Error::Io)),
        };
        let Some(snapshot) = snapshot else {
            return (None, None);
        };
        let cached_reads = match self.lifecycle_read_cache.lock() {
            Ok(mut cache) => {
                let keys = cache
                    .entries
                    .keys()
                    .copied()
                    .filter(|(cached_server_id, cached_file_id, _)| {
                        *cached_server_id == server_id && *cached_file_id == file_id
                    })
                    .collect::<Vec<_>>();
                keys.into_iter()
                    .filter_map(|key| cache.remove(&key).map(|entry| (key, entry)))
                    .collect::<Vec<_>>()
            }
            Err(_) => {
                if let Ok(mut snapshots) = self.lifecycle_read_snapshots.lock() {
                    snapshots.insert((server_id, file_id), snapshot);
                }
                return (None, Some(Error::Io));
            }
        };
        let mut first_error = self.retire_cached_lifecycle_reads(cached_reads).await.err();
        match self.lifecycle_read_snapshot_bypass.lock() {
            Ok(mut bypass) => {
                bypass.remove(&(server_id, file_id));
            }
            Err(_) => {
                first_error.get_or_insert(Error::Io);
            }
        }
        let completed = first_error.is_none();
        let prepared = PreparedLifecycleReadSnapshotClose {
            grant: snapshot.grant,
            mapped_ranges: snapshot.mapped_ranges.into_iter().collect(),
            completed,
        };
        (Some(prepared), first_error)
    }

    async fn release_cached_reads_for_logical_file(
        &self,
        home_server: usize,
        home_file_id: u64,
    ) -> Result<()> {
        let targets = (0..self.clients.len())
            .map(|server_id| {
                let file_id = if server_id == home_server {
                    Ok(home_file_id)
                } else {
                    lifecycle_remote_shard_file_id(home_server, home_file_id)
                }?;
                Ok((server_id, file_id))
            })
            .collect::<Result<Vec<_>>>()?;

        // All server shards use this guest's single CXL endpoint. Retire their
        // mappings with one hardware fence, then release independent server
        // snapshots concurrently. Per-server fences would repeat the same
        // endpoint-wide operation without strengthening correctness.
        let target_set = targets.iter().copied().collect::<HashSet<_>>();
        let cached_reads = {
            let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
            let keys = cache
                .entries
                .keys()
                .copied()
                .filter(|(server_id, file_id, _)| target_set.contains(&(*server_id, *file_id)))
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| cache.remove(&key).map(|entry| (key, entry)))
                .collect::<Vec<_>>()
        };
        let unmap = self.retire_cached_lifecycle_reads(cached_reads).await;
        let completed = unmap.is_ok();
        let snapshots = futures::future::join_all(targets.iter().map(|&(server_id, file_id)| {
            self.release_lifecycle_read_snapshot(server_id, file_id, completed)
        }))
        .await;
        {
            let mut bypass = self
                .lifecycle_read_snapshot_bypass
                .lock()
                .map_err(|_| Error::Io)?;
            for target in &targets {
                bypass.remove(target);
            }
        }

        let mut first_error = unmap.err();
        for snapshot in snapshots {
            if let Err(error) = snapshot {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    fn new_context() -> tarpc::context::Context {
        let mut cx = *RPC_CONTEXT_TEMPLATE.get_or_init(tarpc::context::current);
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

    /// Resolve an absolute process-visible BadFS path without consulting the
    /// host namespace. `realpath(3)` is a libc operation, not one syscall, so
    /// the preload layer calls this directly for paths owned by BadFS.
    pub async fn canonicalize_badfs_path(&self, external_path: &str) -> Result<String> {
        let inner = self
            .get_inner_path(external_path)
            .ok_or(Error::ForwardToKernel)?;
        self.posix_counters.record_realpath();
        let mut pending: VecDeque<String> = inner
            .split('/')
            .filter(|component| !component.is_empty())
            .map(str::to_owned)
            .collect();
        let mut resolved: Vec<String> = Vec::new();
        let mut symlink_count = 0usize;

        while let Some(component) = pending.pop_front() {
            match component.as_str() {
                "" | "." => continue,
                ".." => {
                    resolved.pop();
                    continue;
                }
                _ => {}
            }

            let candidate = if resolved.is_empty() {
                format!("/{component}")
            } else {
                format!("/{}/{component}", resolved.join("/"))
            };
            let client = &self.clients[self.distributor.locate_data(&candidate)];
            let metadata = client
                .read_metadata(self.context(), candidate)
                .await
                .map_err(|_| Error::Io)?
                .ok_or(Error::NotFound)?;

            if metadata.is_symlink() {
                symlink_count += 1;
                if symlink_count > 40 {
                    return Err(Error::Errno(libc::ELOOP));
                }
                let target = metadata.symlink_target.ok_or(Error::Io)?;
                if target.starts_with('/') {
                    resolved.clear();
                }
                for target_component in target.split('/').filter(|part| !part.is_empty()).rev() {
                    pending.push_front(target_component.to_owned());
                }
                continue;
            }

            if !pending.is_empty() && !metadata.is_dir() {
                return Err(Error::NotDir);
            }
            resolved.push(component);
        }

        let inner = if resolved.is_empty() {
            "/".to_owned()
        } else {
            format!("/{}", resolved.join("/"))
        };
        let external = if self.base_path == "/" {
            inner
        } else if inner == "/" {
            self.base_path.trim_end_matches('/').to_owned()
        } else {
            format!("{}{}", self.base_path.trim_end_matches('/'), inner)
        };
        if external.len() >= libc::PATH_MAX as usize {
            return Err(Error::Errno(libc::ENAMETOOLONG));
        }
        Ok(external)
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

    // Linux RISC-V retains fstat(2) even though most other legacy path
    // syscalls were replaced by their *at variants in the generic table.
    #[cfg(any(target_arch = "x86", target_arch = "x86_64", target_arch = "riscv64"))]
    fn legacy_sys_fstat() -> Option<c_long> {
        Some(libc::SYS_fstat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64", target_arch = "riscv64")))]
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

    fn fd_is_badfs(&self, fd: c_long) -> bool {
        self.fd_table.get(fd).is_some()
    }

    fn raw_path_is_badfs_at(&self, dirfd: c_long, path: c_long) -> bool {
        if path == 0 {
            return false;
        }
        let Ok(path) = (unsafe { CStr::from_ptr(path as *const c_char).to_str() }) else {
            return false;
        };
        if path.starts_with('/') {
            self.get_inner_path(path).is_some()
        } else {
            dirfd != libc::AT_FDCWD as c_long && self.fd_is_badfs(dirfd)
        }
    }

    fn raw_path_is_badfs(&self, path: c_long) -> bool {
        self.raw_path_is_badfs_at(libc::AT_FDCWD as c_long, path)
    }

    /// Determine ownership before dispatch.  The decision must happen while a
    /// descriptor still exists (notably for close) and before an unsupported
    /// operation can be returned to the host kernel.
    #[allow(clippy::too_many_arguments)]
    fn syscall_targets_badfs(
        &self,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        _a5: c_long,
    ) -> bool {
        // `sync(2)` has no path or descriptor with which to recover
        // ownership.  Once this client is active it nevertheless includes
        // BadFS in its process-visible durability contract, so forwarding it
        // only to the host kernel would be a silent partial sync.
        if num == libc::SYS_sync as c_long {
            return true;
        }

        if Self::is_syscall(num, Self::legacy_sys_open())
            || Self::is_syscall(num, Self::legacy_sys_creat())
            || Self::is_syscall(num, Self::legacy_sys_unlink())
            || Self::is_syscall(num, Self::legacy_sys_rmdir())
            || Self::is_syscall(num, Self::legacy_sys_mkdir())
            || Self::is_syscall(num, Self::legacy_sys_stat())
            || Self::is_syscall(num, Self::legacy_sys_lstat())
            || Self::is_syscall(num, Self::legacy_sys_access())
            || Self::is_syscall(num, Self::legacy_sys_readlink())
            || Self::is_syscall(num, Self::legacy_sys_truncate())
            || Self::is_syscall(num, Self::legacy_sys_chmod())
            || Self::is_syscall(num, Self::legacy_sys_chown())
            || num == libc::SYS_statfs as c_long
        {
            return self.raw_path_is_badfs(a0);
        }

        if num == libc::SYS_openat as c_long
            || num == libc::SYS_unlinkat as c_long
            || num == libc::SYS_mkdirat as c_long
            || num == libc::SYS_statx as c_long
            || num == libc::SYS_faccessat as c_long
            || num == libc::SYS_readlinkat as c_long
            || num == libc::SYS_fchmodat as c_long
            || num == libc::SYS_fchownat as c_long
            || num == libc::SYS_utimensat as c_long
        {
            return self.raw_path_is_badfs_at(a0, a1);
        }

        if num == libc::SYS_newfstatat as c_long {
            if a1 != 0 {
                let empty = unsafe { CStr::from_ptr(a1 as *const c_char).to_bytes().is_empty() };
                if empty && (a3 as c_int & libc::AT_EMPTY_PATH) != 0 {
                    return self.fd_is_badfs(a0);
                }
            }
            return self.raw_path_is_badfs_at(a0, a1);
        }

        if Self::is_syscall(num, Self::legacy_sys_link())
            || Self::is_syscall(num, Self::legacy_sys_rename())
        {
            return self.raw_path_is_badfs(a0) || self.raw_path_is_badfs(a1);
        }
        if Self::is_syscall(num, Self::legacy_sys_symlink()) {
            return self.raw_path_is_badfs(a1);
        }
        if num == libc::SYS_linkat as c_long
            || Self::is_syscall(num, Self::sys_renameat())
            || num == libc::SYS_renameat2 as c_long
        {
            return self.raw_path_is_badfs_at(a0, a1) || self.raw_path_is_badfs_at(a2, a3);
        }
        if num == libc::SYS_symlinkat as c_long {
            return self.raw_path_is_badfs_at(a1, a2);
        }

        // All implemented descriptor operations, plus descriptor operations
        // that workloads commonly issue but BadFS intentionally does not yet
        // implement.  The latter are the critical negative-control surface.
        if num == libc::SYS_close as c_long
            || num == libc::SYS_read as c_long
            || num == libc::SYS_write as c_long
            || num == libc::SYS_pread64 as c_long
            || num == libc::SYS_pwrite64 as c_long
            || num == libc::SYS_readv as c_long
            || num == libc::SYS_writev as c_long
            || num == libc::SYS_dup as c_long
            || Self::is_syscall(num, Self::legacy_sys_fstat())
            || Self::is_syscall(num, Self::legacy_sys_getdents())
            || num == libc::SYS_getdents64 as c_long
            || num == libc::SYS_lseek as c_long
            || num == libc::SYS_ftruncate as c_long
            || num == libc::SYS_fchmod as c_long
            || num == libc::SYS_fchown as c_long
            || num == libc::SYS_fsync as c_long
            || num == libc::SYS_fdatasync as c_long
            || num == libc::SYS_flock as c_long
            || num == libc::SYS_fcntl as c_long
            || num == libc::SYS_fstatfs as c_long
            || num == libc::SYS_ioctl as c_long
            || num == libc::SYS_fallocate as c_long
            || num == libc::SYS_syncfs as c_long
            || num == libc::SYS_fadvise64 as c_long
            || num == libc::SYS_readahead as c_long
        {
            return self.fd_is_badfs(a0);
        }
        if num == libc::SYS_dup3 as c_long {
            return self.fd_is_badfs(a0) || self.fd_is_badfs(a1);
        }
        if num == libc::SYS_sendfile as c_long || num == libc::SYS_tee as c_long {
            return self.fd_is_badfs(a0) || self.fd_is_badfs(a1);
        }
        if num == libc::SYS_splice as c_long || num == libc::SYS_copy_file_range as c_long {
            return self.fd_is_badfs(a0) || self.fd_is_badfs(a2);
        }
        if num == libc::SYS_mmap as c_long && (a3 as c_int & libc::MAP_ANONYMOUS) == 0 {
            return self.fd_is_badfs(a4);
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            if num == libc::SYS_chdir as c_long
                || num == libc::SYS_mknod as c_long
                || num == libc::SYS_getxattr as c_long
                || num == libc::SYS_lgetxattr as c_long
                || num == libc::SYS_setxattr as c_long
                || num == libc::SYS_lsetxattr as c_long
                || num == libc::SYS_listxattr as c_long
                || num == libc::SYS_llistxattr as c_long
                || num == libc::SYS_removexattr as c_long
                || num == libc::SYS_lremovexattr as c_long
            {
                return self.raw_path_is_badfs(a0);
            }
        }
        if num == libc::SYS_mknodat as c_long {
            return self.raw_path_is_badfs_at(a0, a1);
        }
        false
    }

    fn syscall_name(num: c_long) -> String {
        let legacy = [
            (Self::legacy_sys_open(), "open"),
            (Self::legacy_sys_creat(), "creat"),
            (Self::legacy_sys_unlink(), "unlink"),
            (Self::legacy_sys_rmdir(), "rmdir"),
            (Self::legacy_sys_mkdir(), "mkdir"),
            (Self::legacy_sys_stat(), "stat"),
            (Self::legacy_sys_lstat(), "lstat"),
            (Self::legacy_sys_fstat(), "fstat"),
            (Self::legacy_sys_access(), "access"),
            (Self::legacy_sys_readlink(), "readlink"),
            (Self::legacy_sys_link(), "link"),
            (Self::legacy_sys_symlink(), "symlink"),
            (Self::legacy_sys_getdents(), "getdents"),
            (Self::legacy_sys_rename(), "rename"),
            (Self::sys_renameat(), "renameat"),
            (Self::legacy_sys_truncate(), "truncate"),
            (Self::legacy_sys_chmod(), "chmod"),
            (Self::legacy_sys_chown(), "chown"),
        ];
        if let Some(name) = legacy
            .iter()
            .find_map(|(number, name)| (*number == Some(num)).then_some(*name))
        {
            return name.to_owned();
        }
        let known = [
            (libc::SYS_openat as c_long, "openat"),
            (libc::SYS_close as c_long, "close"),
            (libc::SYS_read as c_long, "read"),
            (libc::SYS_write as c_long, "write"),
            (libc::SYS_pread64 as c_long, "pread64"),
            (libc::SYS_pwrite64 as c_long, "pwrite64"),
            (libc::SYS_readv as c_long, "readv"),
            (libc::SYS_writev as c_long, "writev"),
            (libc::SYS_dup as c_long, "dup"),
            (libc::SYS_dup3 as c_long, "dup3"),
            (libc::SYS_unlinkat as c_long, "unlinkat"),
            (libc::SYS_mkdirat as c_long, "mkdirat"),
            (libc::SYS_lseek as c_long, "lseek"),
            (libc::SYS_newfstatat as c_long, "newfstatat"),
            (libc::SYS_statx as c_long, "statx"),
            (libc::SYS_faccessat as c_long, "faccessat"),
            (libc::SYS_getdents64 as c_long, "getdents64"),
            (libc::SYS_linkat as c_long, "linkat"),
            (libc::SYS_symlinkat as c_long, "symlinkat"),
            (libc::SYS_readlinkat as c_long, "readlinkat"),
            (libc::SYS_renameat2 as c_long, "renameat2"),
            (libc::SYS_ftruncate as c_long, "ftruncate"),
            (libc::SYS_fchmod as c_long, "fchmod"),
            (libc::SYS_fchmodat as c_long, "fchmodat"),
            (libc::SYS_fchown as c_long, "fchown"),
            (libc::SYS_fchownat as c_long, "fchownat"),
            (libc::SYS_utimensat as c_long, "utimensat"),
            (libc::SYS_fsync as c_long, "fsync"),
            (libc::SYS_fdatasync as c_long, "fdatasync"),
            (libc::SYS_flock as c_long, "flock"),
            (libc::SYS_fcntl as c_long, "fcntl"),
            (libc::SYS_statfs as c_long, "statfs"),
            (libc::SYS_fstatfs as c_long, "fstatfs"),
            (libc::SYS_ioctl as c_long, "ioctl"),
            (libc::SYS_fallocate as c_long, "fallocate"),
            (libc::SYS_syncfs as c_long, "syncfs"),
            (libc::SYS_sync as c_long, "sync"),
            (libc::SYS_fadvise64 as c_long, "fadvise64"),
            (libc::SYS_readahead as c_long, "readahead"),
            (libc::SYS_sendfile as c_long, "sendfile"),
            (libc::SYS_splice as c_long, "splice"),
            (libc::SYS_tee as c_long, "tee"),
            (libc::SYS_copy_file_range as c_long, "copy_file_range"),
            (libc::SYS_mmap as c_long, "mmap"),
            (libc::SYS_mknodat as c_long, "mknodat"),
        ];
        known
            .iter()
            .find_map(|(number, name)| (*number == num).then_some((*name).to_owned()))
            .unwrap_or_else(|| format!("syscall_{num}"))
    }

    /// Syscalls whose BadFS capability is deliberately absent in the current
    /// product profile.  Keep this list separate from ownership detection:
    /// an owned operation in this table is an explicit POSIX capability
    /// rejection, while an owned operation that accidentally falls through
    /// remains a `forbidden_badfs_forward` bug.
    fn explicitly_unsupported_badfs_syscall(num: c_long) -> bool {
        if num == libc::SYS_fallocate as c_long
            || num == libc::SYS_fadvise64 as c_long
            || num == libc::SYS_readahead as c_long
            || num == libc::SYS_sendfile as c_long
            || num == libc::SYS_splice as c_long
            || num == libc::SYS_tee as c_long
            || num == libc::SYS_copy_file_range as c_long
            || num == libc::SYS_mmap as c_long
            || num == libc::SYS_mknodat as c_long
        {
            return true;
        }
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            return num == libc::SYS_chdir as c_long
                || num == libc::SYS_mknod as c_long
                || num == libc::SYS_getxattr as c_long
                || num == libc::SYS_lgetxattr as c_long
                || num == libc::SYS_setxattr as c_long
                || num == libc::SYS_lsetxattr as c_long
                || num == libc::SYS_listxattr as c_long
                || num == libc::SYS_llistxattr as c_long
                || num == libc::SYS_removexattr as c_long
                || num == libc::SYS_lremovexattr as c_long;
        }
        #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
        false
    }

    pub async fn syscall(
        &self,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> Result<c_long> {
        let context = self.begin_syscall_observation(num, a0, a1, a2, a3, a4, a5);
        self.syscall_with_context(context, num, a0, a1, a2, a3, a4, a5)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn syscall_with_context(
        &self,
        context: ObservationContext,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> Result<c_long> {
        let scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::ClientSemantics,
                stage: StageId::NamespaceResolution,
                kind: ObservationKind::Parent,
            },
        );
        let badfs_target = self.syscall_targets_badfs(num, a0, a1, a2, a3, a4, a5);
        let result = self.syscall_inner(num, a0, a1, a2, a3, a4, a5).await;
        let disposition = match (badfs_target, &result) {
            (true, Ok(_)) => SyscallDisposition::Handled,
            (true, Err(Error::ForwardToKernel)) => SyscallDisposition::ForbiddenBadfsForward,
            (true, Err(_)) => SyscallDisposition::Rejected,
            (false, Err(Error::ForwardToKernel)) => SyscallDisposition::NonBadfsForward,
            (false, Ok(_)) => SyscallDisposition::Handled,
            (false, Err(_)) => SyscallDisposition::Rejected,
        };
        self.syscall_counters.record(num, disposition);
        let result = if disposition == SyscallDisposition::ForbiddenBadfsForward {
            Err(Error::NotSupported)
        } else {
            result
        };
        let observation_result = syscall_observation_result(&result);
        scope.finish(observation_result, 1, 0);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn syscall_inner(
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
            return self.dup3(a0 as _, a1 as _, a2 as _);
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
        if num == libc::SYS_sync as c_long {
            return self.sync_filesystem().await;
        }
        if num == libc::SYS_syncfs as c_long {
            if !self.fd_is_badfs(a0) {
                return Err(Error::ForwardToKernel);
            }
            return self.sync_filesystem().await;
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
        if num == libc::SYS_ioctl as c_long {
            if !self.fd_is_badfs(a0) {
                return Err(Error::ForwardToKernel);
            }
            // An ioctl that is not defined by a regular filesystem is still
            // owned by that filesystem.  Letting it escape would hand a
            // synthetic BadFS descriptor to the guest kernel; regular files
            // conventionally reject such commands with ENOTTY instead.
            return Err(Error::Errno(libc::ENOTTY));
        }
        if Self::explicitly_unsupported_badfs_syscall(num)
            && self.syscall_targets_badfs(num, a0, a1, a2, a3, a4, _a5)
        {
            return Err(Error::NotSupported);
        }
        Err(Error::ForwardToKernel)
    }

    async fn statfs(&self, _path: &str, buf: *mut libc::statfs) -> Result<c_long> {
        let replies = futures::future::join_all(
            self.clients
                .iter()
                .map(|client| client.statfs(self.context())),
        )
        .await;
        let mut replies = replies.into_iter();
        let mut s = replies.next().ok_or(Error::Io)?.map_err(|_| Error::Io)?;
        for reply in replies {
            let peer = reply.map_err(|_| Error::Io)?;
            if peer.block_size != s.block_size || peer.max_name_len != s.max_name_len {
                return Err(Error::Io);
            }
            s.blocks = s.blocks.saturating_add(peer.blocks);
            s.bfree = s.bfree.saturating_add(peer.bfree);
            s.bavail = s.bavail.saturating_add(peer.bavail);
            s.files = s.files.saturating_add(peer.files);
            s.ffree = s.ffree.saturating_add(peer.ffree);
        }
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
        let (path, identity) = file.access_ref(|open| (open.path().to_owned(), open.identity()));
        let nonblock = (op & libc::LOCK_NB) != 0;
        let kind = match op & !libc::LOCK_NB {
            libc::LOCK_SH => LockKind::Shared,
            libc::LOCK_EX => LockKind::Exclusive,
            libc::LOCK_UN => LockKind::Unlock,
            _ => return Err(Error::Invalid),
        };
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            let identity = identity.ok_or(Error::Io)?;
            self.clients[identity.server_id]
                .lock_acquire_by_inode(
                    self.context(),
                    self.cred(),
                    self.owner,
                    identity.ofd_id,
                    identity.file_id,
                    kind,
                    LockScope::Whole,
                    nonblock,
                )
                .await
                .map_err(|_| Error::Io)??;
        } else {
            let host = self.distributor.locate_data(&path);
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
                .map_err(|_| Error::Io)??;
        }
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
            // The descriptor is owned by BadFS. Unknown fcntl commands are a
            // filesystem capability rejection and must never escape with the
            // synthetic descriptor to the guest kernel.
            _ => return Err(Error::NotSupported),
        }
        let (path, identity) = file.access_ref(|open| (open.path().to_owned(), open.identity()));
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
                if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
                    let identity = identity.ok_or(Error::Io)?;
                    self.clients[identity.server_id]
                        .lock_acquire_by_inode(
                            self.context(),
                            self.cred(),
                            self.owner,
                            identity.ofd_id,
                            identity.file_id,
                            kind,
                            scope,
                            nonblock,
                        )
                        .await
                        .map_err(|_| Error::Io)??;
                } else {
                    let host = self.distributor.locate_data(&path);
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
                        .map_err(|_| Error::Io)??;
                }
                Ok(0)
            }
            libc::F_GETLK => {
                let conflict =
                    if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
                        let identity = identity.ok_or(Error::Io)?;
                        self.clients[identity.server_id]
                            .lock_probe_by_inode(
                                self.context(),
                                self.cred(),
                                self.owner,
                                identity.ofd_id,
                                identity.file_id,
                                kind,
                                scope,
                            )
                            .await
                            .map_err(|_| Error::Io)??
                    } else {
                        let host = self.distributor.locate_data(&path);
                        self.clients[host]
                            .lock_probe(self.context(), self.cred(), self.owner, path, kind, scope)
                            .await
                            .map_err(|_| Error::Io)??
                    };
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
        let destination_host = self.distributor.locate_data(to);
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
            .rename(
                self.context(),
                self.cred(),
                from.into(),
                to.into(),
                flags,
                host as u32,
                destination_host as u32,
            )
            .await
            .unwrap()?;
        if self.posix_data_path == PosixDataPath::Legacy {
            for (index, client) in self.clients.iter().enumerate() {
                if index == host {
                    continue;
                }
                client
                    .rename_file_layout(self.context(), from.into(), to.into(), flags)
                    .await
                    .map_err(|_| Error::Io)??;
            }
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
        let destination_host = self.distributor.locate_data(new_path);
        self.clients[host]
            .link(
                self.context(),
                self.cred(),
                existing.into(),
                new_path.into(),
                host as u32,
                destination_host as u32,
            )
            .await
            .map_err(|_| Error::Io)??;
        if self.posix_data_path == PosixDataPath::Legacy {
            for (index, client) in self.clients.iter().enumerate() {
                if index == host {
                    continue;
                }
                client
                    .link_file_layout(self.context(), existing.into(), new_path.into())
                    .await
                    .map_err(|_| Error::Io)??;
            }
        }
        Ok(0)
    }

    async fn symlink(&self, target: &str, path: &str) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .symlink(self.context(), self.cred(), target.into(), path.into())
            .await
            .map_err(|_| Error::Io)??;
        if self.posix_data_path == PosixDataPath::Legacy {
            for (index, client) in self.clients.iter().enumerate() {
                if index == host {
                    continue;
                }
                client
                    .ensure_file_layout(self.context(), path.into())
                    .await
                    .map_err(|_| Error::Io)??;
            }
        }
        Ok(0)
    }

    async fn truncate(&self, path: &str, new_size: i64) -> Result<c_long> {
        self.posix_counters.record_truncate();
        if new_size < 0 {
            return Err(Error::Invalid);
        }
        let host = self.distributor.locate_data(path);
        if self.posix_data_path == PosixDataPath::Lifecycle && self.clients.len() > 1 {
            let (_, metadata, _) = self.lifecycle_metadata(path).await?;
            if metadata.size > BLOCK_SIZE && new_size as usize != metadata.size {
                // Shrinking a striped file needs a home-published data epoch
                // before peer generations can be reclaimed. Fail before any
                // server mutation until that transaction is implemented;
                // silently truncating only the home shard would expose stale
                // peer data after a later extension.
                return Err(Error::Errno(libc::EOPNOTSUPP));
            }
        }
        self.clients[host]
            .truncate(self.context(), self.cred(), path.into(), new_size as usize)
            .await
            .map_err(|_| Error::Io)??;
        if self.posix_data_path == PosixDataPath::Legacy {
            for (index, client) in self.clients.iter().enumerate() {
                if index == host {
                    continue;
                }
                client
                    .truncate_file_layout(self.context(), path.into(), new_size as usize)
                    .await
                    .map_err(|_| Error::Io)??;
            }
        }
        self.fd_table
            .record_truncate_by_path(path, new_size as usize);
        Ok(0)
    }

    async fn ftruncate(&self, fd: c_long, new_size: i64) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        if new_size < 0 {
            return Err(Error::Invalid);
        }
        let (path, identity, writable) =
            file.access_ref(|open| (open.path().to_owned(), open.identity(), open.is_writable()));
        if !writable {
            return Err(Error::Errno(libc::EBADF));
        }
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            let identity = identity.ok_or(Error::Io)?;
            let metadata = self.clients[identity.server_id]
                .read_metadata_by_inode(self.context(), identity.file_id)
                .await
                .map_err(|_| Error::Io)?
                .ok_or(Error::NotFound)?;
            if metadata.size > BLOCK_SIZE && new_size as usize != metadata.size {
                return Err(Error::Errno(libc::EOPNOTSUPP));
            }
            self.clients[identity.server_id]
                .truncate_by_inode(
                    self.context(),
                    self.cred(),
                    self.owner,
                    identity.ofd_id,
                    identity.file_id,
                    new_size as usize,
                )
                .await
                .map_err(|_| Error::Io)??;
            file.access_mut(|open| open.record_truncate(new_size as usize));
            return Ok(0);
        }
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
        let (path, identity) = file.access_ref(|open| (open.path().to_owned(), open.identity()));
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            let identity = identity.ok_or(Error::Io)?;
            self.clients[identity.server_id]
                .chmod_by_inode(
                    self.context(),
                    self.cred(),
                    self.owner,
                    identity.ofd_id,
                    identity.file_id,
                    mode as u32,
                )
                .await
                .map_err(|_| Error::Io)??;
            return Ok(0);
        }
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
        let (path, identity) = file.access_ref(|open| (open.path().to_owned(), open.identity()));
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            let identity = identity.ok_or(Error::Io)?;
            self.clients[identity.server_id]
                .chown_by_inode(
                    self.context(),
                    self.cred(),
                    self.owner,
                    identity.ofd_id,
                    identity.file_id,
                    uid,
                    gid,
                )
                .await
                .map_err(|_| Error::Io)??;
            return Ok(0);
        }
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
        let window_flushed = if lifecycle_fd_identity {
            match identity {
                Some(identity) => {
                    self.flush_lifecycle_logical_file(
                        identity.server_id,
                        identity.file_id,
                        dirty_size,
                    )
                    .await?
                }
                None => false,
            }
        } else {
            false
        };
        if let Some(file_size) = dirty_size {
            if lifecycle_fd_identity {
                if !window_flushed {
                    let identity = identity.ok_or(Error::NotFound)?;
                    self.update_lifecycle_visible_size_by_file_id(
                        identity.server_id,
                        identity.file_id,
                        file_size,
                    )
                    .await?;
                }
            } else {
                self.clients[host]
                    .update_file_metadata_size(self.context(), self.cred(), path.clone(), file_size)
                    .await
                    .map_err(|_| Error::Io)??;
            }
        }
        if lifecycle_fd_identity {
            if let Some(identity) = identity {
                let started = Instant::now();
                let readback = self.clients[identity.server_id]
                    .read_metadata_by_inode(self.context(), identity.file_id)
                    .await;
                self.posix_counters
                    .record_lifecycle_metadata_readback_rpc(started);
                match readback.map_err(|_| Error::Io)? {
                    Some(metadata) => {
                        file.access_mut(|open| open.refresh_visible_size(metadata.size));
                    }
                    None => {
                        self.lifecycle_file_info_rpc(identity.server_id, identity.file_id)
                            .await?;
                    }
                }
            }
            // Refreshing the size here is a coherence read, not a durability
            // flush: another writer may have published a larger EOF while
            // this fd was dirty. Close does not need the same read-back.
            file.access_mut(|open| open.mark_synced());
            return Ok(0);
        }
        self.clients[host]
            .fsync(self.context(), self.cred(), path)
            .await
            .map_err(|_| Error::Io)??;
        Ok(0)
    }

    /// Lifecycle publication is already synchronous: payload persistence and
    /// the durable commit both precede publication, while namespace mutations
    /// append and fsync their WAL record before returning.  Therefore sync(2)
    /// needs no second data flush.  An authoritative audit on every server is
    /// the completion fence and rejects any incomplete lifecycle operation.
    async fn sync_filesystem(&self) -> Result<c_long> {
        self.posix_counters.record_sync();
        if self.posix_data_path != PosixDataPath::Lifecycle {
            return Err(Error::NotSupported);
        }
        self.flush_all_lifecycle_write_windows().await?;
        let audits = self.lifecycle_audits().await?;
        if audits
            .iter()
            .any(|audit| audit.pending_operations != audit.pending_arena_slots)
        {
            return Err(Error::Io);
        }
        Ok(0)
    }

    async fn mkdir(&self, path: &str, mode: mode_t) -> Result<c_long> {
        self.mknod(path, mode | libc::S_IFDIR).await?;
        Ok(0)
    }
    async fn lseek(&self, fd: c_long, offset: i64, whence: u64) -> Result<c_long> {
        let fd = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        let end_size = match whence as _ {
            libc::SEEK_SET | libc::SEEK_CUR => 0,
            libc::SEEK_END => {
                let (metadata_host_id, file_path) = fd.access_ref(|file| {
                    (
                        self.distributor.locate_data(file.path()),
                        file.path().to_owned(),
                    )
                });
                // SEEK_END alone depends on shared file metadata. If it raced
                // unlink or a server failure, retain the existing fail-soft
                // behavior instead of crashing the intercepted process.
                match self.clients[metadata_host_id]
                    .read_metadata(self.context(), file_path)
                    .await
                {
                    Ok(Some(metadata)) => metadata.size,
                    _ => 0,
                }
            }
            _ => return Err(Error::Invalid),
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
        let host = self.distributor.locate_data(path);
        let client = &self.clients[host];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let (home, file_id, mut metadata) = self.authoritative_metadata(host, metadata).await?;
        metadata.ino = Self::posix_inode(home, file_id)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn close(&self, fd: c_long) -> Result<c_long> {
        let (fd_wrapper, last_ofd_reference) = self.fd_table.remove(fd).ok_or(ForwardToKernel)?;
        self.posix_counters.record_close();
        if !last_ofd_reference {
            return Ok(0);
        }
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
        let fused_single_authority_candidate = is_file
            && lifecycle_fd_identity
            && self.track_open_set
            && self.lifecycle_coherent_read_cache
            && self.clients.len() == 1
            && identity.is_some_and(|identity| {
                identity.server_id == 0 && self.clients[0].fused_open_enabled()
            });
        let mut fused_single_authority_close = false;
        if is_file {
            let mut prepared_snapshot_close = None;
            let window_flushed = if lifecycle_fd_identity {
                match identity {
                    Some(identity) => match self
                        .flush_lifecycle_logical_file(
                            identity.server_id,
                            identity.file_id,
                            dirty_size,
                        )
                        .await
                    {
                        Ok(flushed) => flushed,
                        Err(error) => {
                            close_error = Some(error);
                            false
                        }
                    },
                    None => false,
                }
            } else {
                false
            };
            if let Some(file_size) = dirty_size {
                if lifecycle_fd_identity {
                    if !window_flushed && close_error.is_none() {
                        let result = match identity {
                            Some(identity) => {
                                self.update_lifecycle_visible_size_by_file_id(
                                    identity.server_id,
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
            // Lifecycle payload publication and the size update above are
            // already durable. Do not add a read-only confirmation RTT at
            // close; the legacy path still requires its explicit fsync RPC.
            if self.fsync_on_close && !lifecycle_fd_identity {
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
            if fused_single_authority_candidate {
                if let Some(identity) = identity {
                    let (prepared, local_error) = self
                        .prepare_single_authority_read_close(identity.server_id, identity.file_id)
                        .await;
                    prepared_snapshot_close = prepared;
                    fused_single_authority_close = prepared_snapshot_close.is_some();
                    if let Some(error) = local_error {
                        close_error.get_or_insert(error);
                    }
                }
            }
            if self.track_open_set {
                let cred = self.cred();
                let owner = self.owner;
                if lifecycle_fd_identity {
                    if let Some(identity) = identity {
                        if fused_single_authority_close {
                            let snapshot_started =
                                prepared_snapshot_close.as_ref().map(|_| Instant::now());
                            let read_snapshot = prepared_snapshot_close.as_ref().map(|prepared| {
                                LifecycleReadSnapshotClose {
                                    lease: prepared.grant.lease,
                                    mapped_ranges: prepared.mapped_ranges.clone(),
                                    completed: prepared.completed,
                                }
                            });
                            let result = self.clients[identity.server_id]
                                .close_lifecycle_path(
                                    self.context(),
                                    cred,
                                    owner,
                                    identity.ofd_id,
                                    file_path.clone(),
                                    Some(identity.file_id),
                                    read_snapshot,
                                )
                                .await;
                            if let Some(started) = snapshot_started {
                                self.posix_counters
                                    .record_direct_read_release_rpc(started, 1);
                                self.posix_counters
                                    .record_direct_read_snapshot_release(started);
                            }
                            match result {
                                Ok(Ok(result)) => match (
                                    prepared_snapshot_close.as_ref(),
                                    result.read_snapshot_release.as_ref(),
                                ) {
                                    (Some(prepared), Some(released)) => {
                                        if let Err(error) =
                                            Self::validate_lifecycle_read_snapshot_release(
                                                &prepared.grant,
                                                &prepared.mapped_ranges,
                                                prepared.completed,
                                                released,
                                            )
                                        {
                                            close_error.get_or_insert(error);
                                        }
                                    }
                                    (None, None) => {}
                                    _ => {
                                        close_error.get_or_insert(Error::Io);
                                    }
                                },
                                Ok(Err(error)) => {
                                    close_error.get_or_insert(error);
                                }
                                Err(_) => {
                                    close_error.get_or_insert(Error::Io);
                                }
                            }
                        } else {
                            let result = self.clients[identity.server_id]
                                .close_path(
                                    self.context(),
                                    cred,
                                    owner,
                                    identity.ofd_id,
                                    file_path.clone(),
                                    Some(identity.file_id),
                                )
                                .await;
                            close_error = match result {
                                Ok(Ok(())) => close_error,
                                Ok(Err(error)) => Some(error),
                                Err(_) => Some(Error::Io),
                            };
                        }
                    }
                } else {
                    let _ = futures::future::join_all(self.clients.iter().map(|c| {
                        c.close_path(
                            self.context(),
                            cred.clone(),
                            owner,
                            u64::try_from(fd).unwrap_or(0),
                            file_path.clone(),
                            None,
                        )
                    }))
                    .await;
                }
            }
            if lifecycle_fd_identity
                && self.lifecycle_coherent_read_cache
                && !fused_single_authority_close
            {
                if let Some(identity) = identity {
                    if let Err(error) = self
                        .release_cached_reads_for_logical_file(identity.server_id, identity.file_id)
                        .await
                    {
                        close_error.get_or_insert(error);
                    }
                }
            }
        }
        match close_error {
            Some(error) => Err(error),
            None => Ok(0),
        }
    }

    async fn open_at(&self, path: &str, flags: c_int, mode: mode_t) -> Result<c_long> {
        self.posix_counters.record_open();
        let mut path = path.to_owned();
        let mut symlink_count = 0usize;
        let acquire_read_snapshot = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_coherent_read_cache
            && (flags & libc::O_ACCMODE) == libc::O_RDONLY;
        let provisional_ofd_id = if self.posix_data_path == PosixDataPath::Lifecycle {
            Some(self.allocate_ofd_id()?)
        } else {
            None
        };
        let result: Option<(Metadata, u32, bool)> = loop {
            let server_id = self.distributor.locate_data(&path);
            let client = &self.clients[server_id];
            let view = if self.posix_data_path == PosixDataPath::Lifecycle {
                self.read_lifecycle_open_metadata_rpc(
                    server_id,
                    path.clone(),
                    provisional_ofd_id.ok_or(Error::Io)?,
                    acquire_read_snapshot,
                    flags & (libc::O_DIRECTORY | libc::O_CREAT) == 0,
                )
                .await?
                .map(|(view, open_pinned)| (view.metadata, view.range_length, open_pinned))
            } else {
                client
                    .read_metadata(self.context(), path.clone())
                    .await
                    .map_err(|_| Error::Io)?
                    .map(|metadata| (metadata, 0, false))
            };
            match view {
                Some((metadata, _, open_pinned))
                    if metadata.get_file_type() == FileType::Symlink =>
                {
                    if open_pinned {
                        return Err(Error::Io);
                    }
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
                let created = self.mknod(&path, mode | libc::S_IFREG).await?;
                if created.is_none() && flags & libc::O_EXCL != 0 {
                    return Err(Error::Exists);
                }
                let host = self.distributor.locate_data(&path);
                let identity = if self.posix_data_path == PosixDataPath::Lifecycle {
                    let view = match created {
                        Some(metadata) => LifecycleMetadataView {
                            metadata,
                            range_length: 0,
                            read_snapshot: None,
                        },
                        None => self
                            .read_lifecycle_metadata_rpc(host, path.to_owned())
                            .await?
                            .ok_or(Error::NotFound)?,
                    };
                    let (home, file_id) = Self::metadata_identity(host, &view.metadata)?;
                    let range_length = if view.range_length == 0 && view.metadata.size != 0 {
                        self.resolve_lifecycle_range_length(home, file_id).await?
                    } else {
                        view.range_length
                    };
                    Some(OpenFileIdentity {
                        server_id: home,
                        file_id,
                        ofd_id: provisional_ofd_id.ok_or(Error::Io)?,
                        visible_size: view.metadata.size,
                        range_length,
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
                    if self.posix_data_path == PosixDataPath::Lifecycle {
                        let identity = identity.ok_or(Error::Io)?;
                        let registration = self.clients[identity.server_id]
                            .open_path(
                                self.context(),
                                cred,
                                owner,
                                identity.ofd_id,
                                path.clone(),
                                Some(identity.file_id),
                            )
                            .await;
                        match registration {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                let _ = self.fd_table.remove(fd);
                                if self.lifecycle_coherent_read_cache {
                                    let _ = self
                                        .release_cached_reads_for_logical_file(
                                            identity.server_id,
                                            identity.file_id,
                                        )
                                        .await;
                                }
                                return Err(error);
                            }
                            Err(_) => {
                                let _ = self.fd_table.remove(fd);
                                if self.lifecycle_coherent_read_cache {
                                    let _ = self
                                        .release_cached_reads_for_logical_file(
                                            identity.server_id,
                                            identity.file_id,
                                        )
                                        .await;
                                }
                                return Err(Error::Io);
                            }
                        }
                    } else {
                        let _ = futures::future::join_all(self.clients.iter().map(|c| {
                            c.open_path(
                                self.context(),
                                cred.clone(),
                                owner,
                                u64::try_from(fd).unwrap_or(0),
                                path.clone(),
                                None,
                            )
                        }))
                        .await;
                    }
                }
                Ok(fd)
            }
            Some((metadata, range_length, open_pinned)) => {
                let file_type = metadata.get_file_type();
                let open = match file_type {
                    FileType::Regular => {
                        if flags & libc::O_TRUNC != 0 && (flags & libc::O_ACCMODE) != libc::O_RDONLY
                        {
                            if let Err(error) = self.truncate(&path, 0).await {
                                if open_pinned {
                                    let server_id = self.distributor.locate_data(&path);
                                    let cleanup = self.clients[server_id]
                                        .close_path(
                                            self.context(),
                                            self.cred(),
                                            self.owner,
                                            provisional_ofd_id.ok_or(Error::Io)?,
                                            path.clone(),
                                            Some(metadata.ino),
                                        )
                                        .await;
                                    if !matches!(cleanup, Ok(Ok(()))) {
                                        return Err(Error::Io);
                                    }
                                }
                                return Err(error);
                            }
                        }
                        let visible_size = if flags & libc::O_TRUNC != 0
                            && (flags & libc::O_ACCMODE) != libc::O_RDONLY
                        {
                            0
                        } else {
                            metadata.size
                        };
                        let identity = if self.posix_data_path == PosixDataPath::Lifecycle {
                            let name_authority = self.distributor.locate_data(&path);
                            let (home, file_id) =
                                Self::metadata_identity(name_authority, &metadata)?;
                            let range_length = if range_length == 0 && visible_size != 0 {
                                self.resolve_lifecycle_range_length(home, file_id).await?
                            } else {
                                range_length
                            };
                            Some(OpenFileIdentity {
                                server_id: home,
                                file_id,
                                ofd_id: provisional_ofd_id.ok_or(Error::Io)?,
                                visible_size,
                                range_length,
                            })
                        } else {
                            None
                        };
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
                    let cred = self.cred();
                    let owner = self.owner;
                    if self.posix_data_path == PosixDataPath::Lifecycle
                        && file_type == FileType::Regular
                    {
                        let identity = self
                            .fd_table
                            .get(fd)
                            .and_then(|file| file.access_ref(|open| open.identity()))
                            .ok_or(Error::Io)?;
                        let registration = if open_pinned {
                            Ok(Ok(()))
                        } else {
                            self.clients[identity.server_id]
                                .open_path(
                                    self.context(),
                                    cred,
                                    owner,
                                    identity.ofd_id,
                                    path.clone(),
                                    Some(identity.file_id),
                                )
                                .await
                        };
                        match registration {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                let _ = self.fd_table.remove(fd);
                                if self.lifecycle_coherent_read_cache {
                                    let _ = self
                                        .release_cached_reads_for_logical_file(
                                            identity.server_id,
                                            identity.file_id,
                                        )
                                        .await;
                                }
                                return Err(error);
                            }
                            Err(_) => {
                                let _ = self.fd_table.remove(fd);
                                if self.lifecycle_coherent_read_cache {
                                    let _ = self
                                        .release_cached_reads_for_logical_file(
                                            identity.server_id,
                                            identity.file_id,
                                        )
                                        .await;
                                }
                                return Err(Error::Io);
                            }
                        }
                    } else {
                        let _ = futures::future::join_all(self.clients.iter().map(|c| {
                            c.open_path(
                                self.context(),
                                cred.clone(),
                                owner,
                                u64::try_from(fd).unwrap_or(0),
                                path.clone(),
                                None,
                            )
                        }))
                        .await;
                    }
                }
                Ok(fd)
            }
        };
    }

    async fn mknod(&self, path: &str, mode: mode_t) -> Result<Option<Metadata>> {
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
            let mut created = None;
            for r in results {
                match r {
                    Ok(Ok(metadata)) => {
                        created.get_or_insert(metadata);
                    }
                    Ok(Err(Error::Exists)) => {}
                    Ok(Err(e)) => return Err(e),
                    Err(_) => return Err(Error::Io),
                };
            }
            return Ok(created);
        } else {
            let host = self.distributor.locate_data(path);
            let created = self.clients[host]
                .create_metadata(self.context(), self.cred(), path.into(), metadata)
                .await
                .map_err(|_| Error::Io)?
                .map(Some)
                .or_else(|error| match error {
                    Error::Exists => Ok(None),
                    error => Err(error),
                })?;
            if self.posix_data_path == PosixDataPath::Lifecycle {
                return Ok(created);
            }
        }
        if self.posix_data_path != PosixDataPath::Lifecycle {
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
        Ok(None)
    }

    async fn fstatat(&self, path: &str, buf: *mut libc::stat) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        let client = &self.clients[host];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let (home, file_id, mut metadata) = self.authoritative_metadata(host, metadata).await?;
        metadata.ino = Self::posix_inode(home, file_id)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn metadata_by_fd(&self, fd: c_long) -> Result<Metadata> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, identity) = file.access_ref(|file| (file.path().to_owned(), file.identity()));
        let mut metadata = if self.posix_data_path == PosixDataPath::Lifecycle {
            if let Some(identity) = identity {
                self.clients[identity.server_id]
                    .read_metadata_by_inode(self.context(), identity.file_id)
                    .await
                    .map_err(|_| Error::Io)?
                    .ok_or(Error::NotFound)?
            } else {
                let host = self.distributor.locate_data(&path);
                self.clients[host]
                    .read_metadata(self.context(), path)
                    .await
                    .map_err(|_| Error::Io)?
                    .ok_or(Error::NotFound)?
            }
        } else {
            let host = self.distributor.locate_data(&path);
            self.clients[host]
                .read_metadata(self.context(), path)
                .await
                .map_err(|_| Error::Io)?
                .ok_or(Error::NotFound)?
        };
        if let Some(identity) = identity {
            metadata.ino = Self::posix_inode(identity.server_id, identity.file_id)?;
        }
        Ok(metadata)
    }

    async fn fstat_by_fd(&self, fd: c_long, buf: *mut libc::stat) -> Result<c_long> {
        let metadata = self.metadata_by_fd(fd).await?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn statx_at(
        &self,
        dirfd: c_long,
        path_ptr: *const c_char,
        flags: c_int,
        _mask: u32,
        buf: *mut badfs_common::metadata::metadata::LinuxStatx,
    ) -> Result<c_long> {
        if buf.is_null() {
            return Err(Error::Invalid);
        }
        let fd_target = if path_ptr.is_null() {
            if flags & libc::AT_EMPTY_PATH == 0 {
                return Err(Error::Invalid);
            }
            true
        } else {
            let raw_path = unsafe {
                CStr::from_ptr(path_ptr)
                    .to_str()
                    .map_err(|_| ForwardToKernel)?
            };
            if raw_path.is_empty() && flags & libc::AT_EMPTY_PATH != 0 {
                true
            } else {
                false
            }
        };
        if fd_target {
            let metadata = self.metadata_by_fd(dirfd).await?;
            metadata.set_statx(unsafe { &mut *buf });
            return Ok(0);
        }
        let path = self.convert_cstr_to_path_at(dirfd, path_ptr)?;
        let host = self.distributor.locate_data(&path);
        let client = &self.clients[host];
        let metadata = client
            .read_metadata(self.context(), path)
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let (home, file_id, mut metadata) = self.authoritative_metadata(host, metadata).await?;
        metadata.ino = Self::posix_inode(home, file_id)?;
        metadata.set_statx(unsafe { &mut *buf });
        Ok(0)
    }

    async fn faccessat(&self, path: &str, mode: libc::mode_t) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        let client = &self.clients[host];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let (_, _, meta) = self.authoritative_metadata(host, metadata).await?;
        let want = mode as u32 & (libc::R_OK | libc::W_OK | libc::X_OK) as u32;
        if want == libc::F_OK as u32 {
            return Ok(0);
        }
        if !self.cred.check_access(meta.mode, meta.uid, meta.gid, want) {
            return Err(Error::PermissionDenied);
        }
        Ok(0)
    }

    pub fn dup3(&self, oldfd: i32, newfd: i32, flags: i32) -> Result<c_long> {
        if !self.fd_table.contains(oldfd.into()) {
            return Err(Error::ForwardToKernel);
        }
        if oldfd == newfd {
            return Err(Error::Invalid);
        }
        if flags != 0 || self.fd_table.contains(newfd.into()) {
            // Replacing an existing synthetic descriptor needs an async final
            // OFD close; fail closed until that syscall capability is wired.
            return Err(Error::NotSupported);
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
        let (path, offset, readable, identity, dirty_size) = file.access_ref(|file| {
            (
                file.path().to_owned(),
                file.offset(),
                file.is_readable(),
                file.identity(),
                file.dirty_size(),
            )
        });
        if !readable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, count) };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let mut identity = identity.ok_or(Error::NotFound)?;
            if self
                .flush_lifecycle_logical_file(identity.server_id, identity.file_id, dirty_size)
                .await?
            {
                file.access_mut(|open| open.mark_synced());
            }
            if identity.range_length == 0 && identity.visible_size != 0 {
                identity.range_length = self
                    .resolve_lifecycle_range_length(identity.server_id, identity.file_id)
                    .await?;
                file.access_mut(|open| open.set_range_length(identity.range_length));
            }
            // Lifecycle fds use close-to-open metadata coherence. The open
            // result is the size view for this fd, and local writes advance
            // it in `record_write_end`; data-generation validity remains
            // guarded independently by the coherent publication descriptor.
            self.read_at_lifecycle_file(
                identity.server_id,
                identity.file_id,
                identity.visible_size,
                identity.range_length,
                offset,
                buf,
            )
            .await
        } else {
            self.read_at(&path, offset, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_read(&result);
        }
        match result {
            Ok(len) => {
                file.access_mut(|file| {
                    file.add_offset(len as isize);
                    if self.lifecycle_coherent_read_cache && len > 0 {
                        file.record_cached_read();
                    }
                });
                Ok(len)
            }
            Err(error) => {
                // A multi-range read can install an early entry before a
                // later range fails. Do not leave that entry hidden from the
                // fd's close-time release marker.
                if lifecycle_fd_identity && self.lifecycle_coherent_read_cache {
                    if let Some(identity) = identity {
                        self.release_cached_reads_for_logical_file(
                            identity.server_id,
                            identity.file_id,
                        )
                        .await?;
                    }
                }
                Err(error)
            }
        }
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
        let (path, readable, identity, dirty_size) = file.access_ref(|file| {
            (
                file.path().to_owned(),
                file.is_readable(),
                file.identity(),
                file.dirty_size(),
            )
        });
        if !readable {
            return Err(Error::Errno(libc::EBADF));
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, count) };
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();
        let result = if lifecycle_fd_identity {
            let mut identity = identity.ok_or(Error::NotFound)?;
            if self
                .flush_lifecycle_logical_file(identity.server_id, identity.file_id, dirty_size)
                .await?
            {
                file.access_mut(|open| open.mark_synced());
            }
            if identity.range_length == 0 && identity.visible_size != 0 {
                identity.range_length = self
                    .resolve_lifecycle_range_length(identity.server_id, identity.file_id)
                    .await?;
                file.access_mut(|open| open.set_range_length(identity.range_length));
            }
            self.read_at_lifecycle_file(
                identity.server_id,
                identity.file_id,
                identity.visible_size,
                identity.range_length,
                offset as usize,
                buf,
            )
            .await
        } else {
            self.read_at(&path, offset as usize, buf).await
        };
        if lifecycle_fd_identity {
            self.posix_counters.record_read(&result);
        }
        match result {
            Ok(len) => {
                if self.lifecycle_coherent_read_cache && len > 0 {
                    file.access_mut(|file| file.record_cached_read());
                }
                Ok(len)
            }
            Err(error) => {
                if lifecycle_fd_identity && self.lifecycle_coherent_read_cache {
                    if let Some(identity) = identity {
                        self.release_cached_reads_for_logical_file(
                            identity.server_id,
                            identity.file_id,
                        )
                        .await?;
                    }
                }
                Err(error)
            }
        }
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
        let mut lifecycle_range_length = 0u32;
        let result = if lifecycle_fd_identity {
            let mut identity = identity.ok_or(Error::NotFound)?;
            if identity.range_length == 0 {
                identity.range_length = if identity.visible_size == 0 {
                    Self::adaptive_lifecycle_range_length(count)
                } else {
                    self.resolve_lifecycle_range_length(identity.server_id, identity.file_id)
                        .await?
                };
            }
            lifecycle_range_length = identity.range_length;
            let mut visible_size = identity.visible_size;
            // The fd owns its size view until fsync/close. Payload generations
            // remain durably published per range, but extending the namespace
            // size on every write would add one metadata WAL RPC/barrier per
            // transfer and violates the selected close-to-open policy.
            self.write_at_lifecycle_file(
                identity.server_id,
                identity.file_id,
                &mut visible_size,
                identity.range_length,
                offset,
                buf,
                false,
                true,
            )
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
            if lifecycle_range_length != 0 && len > 0 {
                file.set_range_length(lifecycle_range_length);
            }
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
        let mut lifecycle_range_length = 0u32;
        let result = if lifecycle_fd_identity {
            let mut identity = identity.ok_or(Error::NotFound)?;
            if identity.range_length == 0 {
                identity.range_length = if identity.visible_size == 0 {
                    Self::adaptive_lifecycle_range_length(count)
                } else {
                    self.resolve_lifecycle_range_length(identity.server_id, identity.file_id)
                        .await?
                };
            }
            lifecycle_range_length = identity.range_length;
            let mut visible_size = identity.visible_size;
            self.write_at_lifecycle_file(
                identity.server_id,
                identity.file_id,
                &mut visible_size,
                identity.range_length,
                offset as usize,
                buf,
                false,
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
        file.access_mut(|file| {
            file.record_write_end(offset as usize + len as usize);
            if lifecycle_range_length != 0 && len > 0 {
                file.set_range_length(lifecycle_range_length);
            }
        });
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

    async fn authoritative_metadata(
        &self,
        name_authority: usize,
        metadata: Metadata,
    ) -> Result<(usize, u64, Metadata)> {
        let (home, file_id) = Self::metadata_identity(name_authority, &metadata)?;
        if self.posix_data_path != PosixDataPath::Lifecycle || home == name_authority {
            return Ok((home, file_id, metadata));
        }
        let authoritative = self.clients[home]
            .read_metadata_by_inode(self.context(), file_id)
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let resolved = Self::metadata_identity(home, &authoritative)?;
        if resolved != (home, file_id) {
            return Err(Error::Io);
        }
        Ok((home, file_id, authoritative))
    }

    async fn read_lifecycle_metadata_rpc(
        &self,
        server_id: usize,
        path: String,
    ) -> Result<Option<LifecycleMetadataView>> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let view = client
            .read_lifecycle_metadata(self.context(), path, false)
            .await;
        self.posix_counters
            .record_lifecycle_metadata_lookup_rpc(started);
        let mut view = view.map_err(|_| Error::Io)??;
        if let Some(view) = &mut view {
            let (_, _, metadata) = self
                .authoritative_metadata(server_id, view.metadata.clone())
                .await?;
            view.metadata = metadata;
        }
        Ok(view)
    }

    async fn read_lifecycle_open_metadata_rpc(
        &self,
        server_id: usize,
        path: String,
        ofd_id: u64,
        acquire_read_snapshot: bool,
        allow_fused_open: bool,
    ) -> Result<Option<(LifecycleMetadataView, bool)>> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let fused = allow_fused_open && client.fused_open_enabled();
        let opened = if fused {
            client
                .open_lifecycle_path(
                    self.context(),
                    self.cred(),
                    self.owner,
                    ofd_id,
                    path.clone(),
                    acquire_read_snapshot,
                )
                .await
                .map(|result| result.map(|view| view.map(|view| (view.view, view.open_pinned))))
        } else {
            client
                .read_lifecycle_metadata(self.context(), path.clone(), acquire_read_snapshot)
                .await
                .map(|result| result.map(|view| view.map(|view| (view, false))))
        };
        self.posix_counters
            .record_lifecycle_metadata_lookup_rpc(started);
        let Some((mut view, open_pinned)) = opened.map_err(|_| Error::Io)?? else {
            return Ok(None);
        };
        let post_open = async {
            if open_pinned
                && (view.metadata.home_authority.is_some()
                    || view.metadata.is_dir()
                    || view.metadata.is_symlink()
                    || view.metadata.ino == 0
                    || view.metadata.nlink == 0)
            {
                return Err(Error::Io);
            }
            if let Some(snapshot) = view.read_snapshot.take() {
                self.install_lifecycle_read_snapshot(
                    server_id,
                    view.metadata.ino,
                    snapshot,
                    started,
                )
                .await?;
            }
            let (_, _, metadata) = self
                .authoritative_metadata(server_id, view.metadata.clone())
                .await?;
            view.metadata = metadata;
            Ok(())
        }
        .await;
        if let Err(error) = post_open {
            if open_pinned {
                let cleanup = client
                    .close_path(
                        self.context(),
                        self.cred(),
                        self.owner,
                        ofd_id,
                        path,
                        Some(view.metadata.ino),
                    )
                    .await;
                match cleanup {
                    Ok(Ok(())) => {}
                    _ => return Err(Error::Io),
                }
            }
            return Err(error);
        }
        Ok(Some((view, open_pinned)))
    }

    async fn lifecycle_metadata(&self, path: &str) -> Result<(usize, Metadata, u32)> {
        let server_id = self.distributor.locate_data(path);
        let view = self
            .read_lifecycle_metadata_rpc(server_id, path.to_owned())
            .await?
            .ok_or(Error::NotFound)?;
        if view.metadata.is_dir() {
            return Err(Error::IsDir);
        }
        let (home, file_id) = Self::metadata_identity(server_id, &view.metadata)?;
        let range_length = if view.range_length == 0 && view.metadata.size != 0 {
            self.resolve_lifecycle_range_length(home, file_id).await?
        } else {
            view.range_length
        };
        Ok((home, view.metadata, range_length))
    }

    async fn lifecycle_file_info_rpc(
        &self,
        server_id: usize,
        file_id: u64,
    ) -> Result<LifecycleFileInfo> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let info = client.lifecycle_file_info(self.context(), file_id).await;
        self.posix_counters.record_lifecycle_file_info_rpc(started);
        info.map_err(|_| Error::Io)?
    }

    async fn update_lifecycle_visible_size_by_file_id(
        &self,
        server_id: usize,
        file_id: u64,
        new_size: usize,
    ) -> Result<()> {
        let mut last_error = Error::Io;
        for _ in 0..METADATA_UPDATE_RETRY_LIMIT {
            let started = Instant::now();
            let update = self.clients[server_id]
                .update_file_metadata_size_by_inode(self.context(), self.cred(), file_id, new_size)
                .await;
            self.posix_counters
                .record_lifecycle_metadata_update_rpc(started);
            match update {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(Error::NotFound)) => {
                    // An open-but-unlinked descriptor has no namespace metadata
                    // left to update. The lifecycle file remains readable by
                    // this open handle until the final close unlinks it.
                    match self.lifecycle_file_info_rpc(server_id, file_id).await {
                        Ok(info) if info.exists => return Ok(()),
                        Ok(_) | Err(Error::NotFound) => return Err(Error::NotFound),
                        Err(error) => return Err(error),
                    }
                }
                Ok(Err(error)) => last_error = error,
                Err(_) => last_error = Error::Io,
            }
            let started = Instant::now();
            let readback = self.clients[server_id]
                .read_metadata_by_inode(self.context(), file_id)
                .await;
            self.posix_counters
                .record_lifecycle_metadata_readback_rpc(started);
            match readback {
                Ok(Some(metadata)) if metadata.size >= new_size => return Ok(()),
                Ok(None) => match self.lifecycle_file_info_rpc(server_id, file_id).await {
                    Ok(info) if info.exists => return Ok(()),
                    Ok(_) | Err(Error::NotFound) => return Err(Error::NotFound),
                    Err(error) => return Err(error),
                },
                _ => tokio::task::yield_now().await,
            }
        }
        Err(last_error)
    }

    fn adaptive_lifecycle_range_length(io_length: usize) -> u32 {
        if io_length <= LIFECYCLE_SMALL_RANGE {
            LIFECYCLE_SMALL_RANGE as u32
        } else if io_length <= LIFECYCLE_MEDIUM_IO_MAX {
            u32::try_from(io_length).unwrap_or(BLOCK_SIZE as u32)
        } else {
            BLOCK_SIZE as u32
        }
    }

    /// Semantic conflict/publication ranges follow medium transfer geometry;
    /// the DAX allocation envelope remains a provider-friendly power of two.
    fn lifecycle_arena_slot_length(range_length: u32) -> Result<u32> {
        if !lifecycle_direct_semantic_range_length_valid(range_length) {
            return Err(Error::Invalid);
        }
        let slot_length = range_length
            .checked_next_power_of_two()
            .ok_or(Error::Invalid)?;
        if !lifecycle_direct_arena_slot_length_valid(slot_length) {
            return Err(Error::Invalid);
        }
        Ok(slot_length)
    }

    fn validate_lifecycle_range_length(range_length: u32) -> Result<usize> {
        let range_length = range_length as usize;
        if range_length == 0 || range_length > BLOCK_SIZE {
            return Err(Error::Io);
        }
        Ok(range_length)
    }

    async fn resolve_lifecycle_range_length(&self, server_id: usize, file_id: u64) -> Result<u32> {
        let info = self.lifecycle_file_info_rpc(server_id, file_id).await?;
        if !info.exists || info.range_length == 0 {
            return Err(Error::Io);
        }
        Self::validate_lifecycle_range_length(info.range_length)?;
        Ok(info.range_length)
    }

    fn canonical_lifecycle_range(
        offset: usize,
        range_length: u32,
    ) -> Result<(LogicalRange, usize)> {
        let range_length = Self::validate_lifecycle_range_length(range_length)?;
        let range_start = offset / range_length * range_length;
        let dirty_offset = offset - range_start;
        let start = u64::try_from(range_start).map_err(|_| Error::Invalid)?;
        Ok((LogicalRange::new(start, range_length as u32)?, dirty_offset))
    }

    fn lifecycle_data_target(
        &self,
        home_server: usize,
        home_file_id: u64,
        range: LogicalRange,
    ) -> Result<(usize, u64)> {
        lifecycle_data_placement(self.clients.len(), home_server, home_file_id, range)
    }

    async fn ensure_lifecycle_data_shard(&self, server_id: usize, file_id: u64) -> Result<()> {
        let Some((home_server, home_file_id)) = lifecycle_remote_shard_identity(file_id) else {
            return Ok(());
        };
        let key = (server_id, file_id);
        if self.lifecycle_data_shards.lock().await.contains(&key) {
            return Ok(());
        }
        let name = format!("\0badfs-data-shard/{home_server}/{home_file_id}");
        self.clients
            .get(server_id)
            .ok_or(Error::Invalid)?
            .lifecycle_ensure_file(self.context(), file_id, name)
            .await
            .map_err(|_| Error::Io)??;
        self.lifecycle_data_shards.lock().await.insert(key);
        Ok(())
    }

    fn lifecycle_logical_identity(server_id: usize, file_id: u64) -> (usize, u64) {
        lifecycle_remote_shard_identity(file_id).unwrap_or((server_id, file_id))
    }

    async fn release_lifecycle_direct_read(
        &self,
        server_id: usize,
        grant: LifecycleReadGrant,
        completed: bool,
    ) -> Result<()> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let release = client
            .lifecycle_release_read(self.context(), grant.lease, completed)
            .await;
        self.posix_counters
            .record_direct_read_release_rpc(started, 1);
        let release = release.map_err(|_| Error::Io)??;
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

    async fn lifecycle_read_uncached_direct_range(
        &self,
        server_id: usize,
        path: &str,
        session: &FabricSession,
        file_id: u64,
        range: LogicalRange,
        read_offset: usize,
        output: &mut [u8],
    ) -> Result<bool> {
        let read_length = output.len();
        read_offset
            .checked_add(read_length)
            .filter(|end| read_length != 0 && *end <= range.length as usize)
            .ok_or(Error::Invalid)?;
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let grant = client
            .lifecycle_acquire_read(self.context(), file_id, range)
            .await;
        self.posix_counters.record_direct_read_acquire_rpc(started);
        let grant = match grant.map_err(|_| Error::Io)? {
            Ok(grant) => grant,
            Err(Error::NotSupported) if !self.lifecycle_direct_read_required => return Ok(false),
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
        let (mapping, facts) =
            match self.open_lifecycle_direct_read_mapping(server_id, path, session, grant) {
                Ok(mapping) => mapping,
                Err(error) => {
                    self.release_lifecycle_direct_read(server_id, grant, false)
                        .await?;
                    return if self.lifecycle_direct_read_required {
                        Err(error)
                    } else {
                        Ok(false)
                    };
                }
            };
        self.posix_counters.record_direct_read_data_map();
        let data = Self::read_lifecycle_mapping_into(mapping.region(), grant, read_offset, output);
        self.drop_lifecycle_direct_read_mapping(mapping, grant, facts)?;
        let completed = data.is_ok();
        self.release_lifecycle_direct_read(server_id, grant, completed)
            .await?;
        data?;
        if !completed {
            return Err(Error::Io);
        }
        self.fabric_counters.record_data(
            FabricDataPath::TrustedDirect,
            FabricIoDirection::Read,
            read_length,
        );
        Ok(true)
    }

    async fn lifecycle_read_coherent_cached_range(
        &self,
        server_id: usize,
        path: &str,
        session: &FabricSession,
        file_id: u64,
        range: LogicalRange,
        read_offset: usize,
        output: &mut [u8],
    ) -> Result<bool> {
        let key = (server_id, file_id, range);
        let (cached, invalidated) = self.try_cached_lifecycle_read(key, read_offset, output)?;
        if cached {
            self.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Read,
                output.len(),
            );
            return Ok(true);
        }
        if let Some(entry) = invalidated {
            let snapshot_backed = !entry.owns_range_lease;
            self.retire_cached_lifecycle_reads(vec![(key, entry)])
                .await?;
            if snapshot_backed {
                // The mapping remains lifetime-safe, but this immutable file
                // view is no longer current. Drop all borrowed mappings and
                // the one enclosing lease before falling back for this read;
                // the next POSIX read acquires a fresh snapshot.
                self.release_cached_reads_for_file(server_id, file_id)
                    .await?;
            }
        }
        if self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .get(&(server_id, file_id))
            .is_some_and(|snapshot| !snapshot.entries.contains_key(&range))
        {
            return Err(Error::NotFound);
        }
        self.posix_counters.record_direct_read_cache_miss();
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        for _ in 0..8 {
            let started = Instant::now();
            let grant = client
                .lifecycle_acquire_read(self.context(), file_id, range)
                .await;
            self.posix_counters.record_direct_read_acquire_rpc(started);
            let grant = grant.map_err(|_| Error::Io)??;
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
                || grant.publication.is_none()
            {
                return Err(Error::Io);
            }
            let (mapping, facts) =
                match self.open_lifecycle_direct_read_mapping(server_id, path, session, grant) {
                    Ok(mapping) => mapping,
                    Err(error) => {
                        self.release_lifecycle_direct_read(server_id, grant, false)
                            .await?;
                        return Err(error);
                    }
                };
            self.posix_counters.record_direct_read_data_map();
            let publication =
                match self.lifecycle_publication_mapping(server_id, path, session, grant) {
                    Ok(publication) => publication,
                    Err(error) => {
                        self.drop_lifecycle_direct_read_mapping(mapping, grant, facts)?;
                        self.release_lifecycle_direct_read(server_id, grant, false)
                            .await?;
                        return Err(error);
                    }
                };
            self.posix_counters.record_direct_read_descriptor_load();
            let descriptor = grant.publication.and_then(|publication_grant| {
                publication
                    .mapping
                    .read_lifecycle_publication_descriptor(publication_grant.descriptor_offset)
                    .ok()
            });
            if !descriptor
                .map(|descriptor| Self::publication_matches(grant, descriptor))
                .unwrap_or(false)
            {
                self.drop_lifecycle_direct_read_mapping(mapping, grant, facts)?;
                self.release_lifecycle_direct_read(server_id, grant, false)
                    .await?;
                continue;
            }
            match Self::read_lifecycle_mapping_into(mapping.region(), grant, read_offset, output) {
                Ok(()) => {}
                Err(error) => {
                    self.drop_lifecycle_direct_read_mapping(mapping, grant, facts)?;
                    self.release_lifecycle_direct_read(server_id, grant, false)
                        .await?;
                    return Err(error);
                }
            };
            let entry = CachedLifecycleRead {
                grant,
                mapping,
                facts,
                publication,
                prefetched: false,
                owns_range_lease: true,
            };
            let victim = {
                let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
                cache.insert(key, entry, self.lifecycle_read_cache_entries)
            };
            if let Some(victim) = victim {
                self.retire_cached_lifecycle_reads(vec![victim]).await?;
            }
            self.fabric_counters.record_data(
                FabricDataPath::TrustedDirect,
                FabricIoDirection::Read,
                output.len(),
            );
            return Ok(true);
        }
        Err(Error::Io)
    }

    fn snapshot_entry_grant(
        snapshot: &LifecycleReadSnapshotGrant,
        entry: LifecycleReadSnapshotEntry,
    ) -> LifecycleReadGrant {
        LifecycleReadGrant {
            lease: badfs_common::lifecycle::LifecycleReadLease {
                // Local synthetic identity: the server sees only the
                // enclosing snapshot lease, never this per-range view.
                read_lease_id: snapshot.lease.read_snapshot_id,
                owner: snapshot.lease.owner,
                server_epoch: snapshot.lease.server_epoch,
                file_id: snapshot.lease.file_id,
                range: entry.range,
                extent_id: entry.extent_id,
                extent_generation: entry.extent_generation,
                layout_epoch: entry.layout_epoch,
            },
            region_id: snapshot.region_id,
            mapping_offset: entry.mapping_offset,
            mapping_length: entry.mapping_length,
            data_length: entry.data_length,
            checksum: entry.checksum,
            publication: entry.publication,
        }
    }

    fn validate_lifecycle_read_snapshot_grant(
        &self,
        server_id: usize,
        file_id: u64,
        grant: &LifecycleReadSnapshotGrant,
    ) -> Result<BTreeMap<LogicalRange, LifecycleReadSnapshotEntry>> {
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        if grant.lease.read_snapshot_id == 0
            || grant.lease.owner != self.owner
            || grant.lease.file_id != file_id
            || grant.lease.server_epoch == 0
            || Some(grant.region_id) != session.selected_region
        {
            return Err(Error::Io);
        }
        let mut entries = BTreeMap::new();
        for entry in &grant.entries {
            if entry.range.length == 0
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
                    .filter(|end| *end <= session.region_size)
                    .is_none()
                || entry.publication.is_none()
                || entries.insert(entry.range, *entry).is_some()
            {
                return Err(Error::Io);
            }
        }
        Ok(entries)
    }

    async fn release_lifecycle_read_snapshot_grant(
        &self,
        server_id: usize,
        grant: LifecycleReadSnapshotGrant,
        mapped_ranges: Vec<LogicalRange>,
        completed: bool,
    ) -> Result<()> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let released = client
            .lifecycle_release_read_snapshot(
                self.context(),
                grant.lease,
                mapped_ranges.clone(),
                completed,
            )
            .await;
        self.posix_counters
            .record_direct_read_release_rpc(started, 1);
        self.posix_counters
            .record_direct_read_snapshot_release(started);
        let released = released.map_err(|_| Error::Io)??;
        Self::validate_lifecycle_read_snapshot_release(&grant, &mapped_ranges, completed, &released)
    }

    fn validate_lifecycle_read_snapshot_release(
        grant: &LifecycleReadSnapshotGrant,
        mapped_ranges: &[LogicalRange],
        completed: bool,
        released: &LifecycleReadSnapshotRelease,
    ) -> Result<()> {
        let mapped_bytes = mapped_ranges
            .iter()
            .map(|range| u64::from(range.length))
            .sum::<u64>();
        if released.lease != grant.lease
            || !released.first_release
            || released.completed != completed
            || released.range_count as usize != grant.entries.len()
            || released.mapped_range_count as usize != mapped_ranges.len()
            || released.mapped_bytes != mapped_bytes
        {
            return Err(Error::Io);
        }
        Ok(())
    }

    async fn install_lifecycle_read_snapshot(
        &self,
        server_id: usize,
        file_id: u64,
        grant: LifecycleReadSnapshotGrant,
        started: Instant,
    ) -> Result<()> {
        let entries = match self.validate_lifecycle_read_snapshot_grant(server_id, file_id, &grant)
        {
            Ok(entries) => entries,
            Err(error) => {
                let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
                let _ = client
                    .lifecycle_release_read_snapshot(self.context(), grant.lease, Vec::new(), false)
                    .await;
                return Err(error);
            }
        };
        self.posix_counters
            .record_direct_read_snapshot_acquire(started, grant.entries.len());

        let _gate = self.lifecycle_read_snapshot_gate.lock().await;
        if self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .contains_key(&(server_id, file_id))
        {
            return self
                .release_lifecycle_read_snapshot_grant(server_id, grant, Vec::new(), true)
                .await;
        }
        self.lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .insert(
                (server_id, file_id),
                CachedLifecycleReadSnapshot {
                    grant,
                    entries,
                    mapped_ranges: BTreeSet::new(),
                },
            );
        Ok(())
    }

    async fn ensure_lifecycle_read_snapshot(&self, server_id: usize, file_id: u64) -> Result<bool> {
        let key = (server_id, file_id);
        if self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .contains_key(&key)
        {
            return Ok(true);
        }
        if self
            .lifecycle_read_snapshot_bypass
            .lock()
            .map_err(|_| Error::Io)?
            .contains(&key)
        {
            return Ok(false);
        }
        let _gate = self.lifecycle_read_snapshot_gate.lock().await;
        if self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .contains_key(&key)
        {
            return Ok(true);
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let grant = client
            .lifecycle_acquire_read_snapshot(self.context(), file_id)
            .await;
        let grant = match grant.map_err(|_| Error::Io)? {
            Ok(grant) => grant,
            Err(Error::NotSupported) => {
                self.lifecycle_read_snapshot_bypass
                    .lock()
                    .map_err(|_| Error::Io)?
                    .insert(key);
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        let entries = match self.validate_lifecycle_read_snapshot_grant(server_id, file_id, &grant)
        {
            Ok(entries) => entries,
            Err(error) => {
                let _ = client
                    .lifecycle_release_read_snapshot(self.context(), grant.lease, Vec::new(), false)
                    .await;
                return Err(error);
            }
        };
        self.posix_counters
            .record_direct_read_snapshot_acquire(started, grant.entries.len());
        self.lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .insert(
                key,
                CachedLifecycleReadSnapshot {
                    grant,
                    entries,
                    mapped_ranges: BTreeSet::new(),
                },
            );
        Ok(true)
    }

    async fn release_lifecycle_read_snapshot(
        &self,
        server_id: usize,
        file_id: u64,
        completed: bool,
    ) -> Result<()> {
        let snapshot = self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .remove(&(server_id, file_id));
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let mapped_ranges = snapshot.mapped_ranges.into_iter().collect::<Vec<_>>();
        self.release_lifecycle_read_snapshot_grant(
            server_id,
            snapshot.grant,
            mapped_ranges,
            completed,
        )
        .await
    }

    /// Install only the ranges needed by the current POSIX read. The snapshot
    /// transfers immutable layout metadata once, while data mmap and copy stay
    /// demand-driven. `false` means a coherent descriptor changed and the
    /// caller must release/reacquire the complete snapshot.
    async fn populate_lifecycle_reads_from_snapshot(
        &self,
        server_id: usize,
        file_id: u64,
        ranges: &[LogicalRange],
    ) -> Result<bool> {
        let Some(path) = self
            .lifecycle_direct_read_devices
            .get(server_id)
            .and_then(|path| path.as_deref())
        else {
            return Err(Error::Io);
        };
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        let (snapshot, selected) = {
            let snapshots = self
                .lifecycle_read_snapshots
                .lock()
                .map_err(|_| Error::Io)?;
            let snapshot = snapshots.get(&(server_id, file_id)).ok_or(Error::Io)?;
            let selected = ranges
                .iter()
                .filter_map(|range| snapshot.entries.get(range).copied())
                .collect::<Vec<_>>();
            (snapshot.grant.clone(), selected)
        };
        let mut built: Vec<(LifecycleReadCacheKey, CachedLifecycleRead)> =
            Vec::with_capacity(selected.len());
        for entry in selected {
            let key = (server_id, file_id, entry.range);
            if self
                .lifecycle_read_cache
                .lock()
                .map_err(|_| Error::Io)?
                .entries
                .contains_key(&key)
            {
                continue;
            }
            let grant = Self::snapshot_entry_grant(&snapshot, entry);
            let (mapping, facts) =
                match self.open_lifecycle_direct_read_mapping(server_id, path, session, grant) {
                    Ok(mapping) => mapping,
                    Err(error) => {
                        for (_, entry) in built {
                            let _ = self.drop_lifecycle_direct_read_mapping(
                                entry.mapping,
                                entry.grant,
                                entry.facts,
                            );
                        }
                        return Err(error);
                    }
                };
            self.posix_counters.record_direct_read_data_map();
            let publication =
                match self.lifecycle_publication_mapping(server_id, path, session, grant) {
                    Ok(publication) => publication,
                    Err(error) => {
                        let _ = self.drop_lifecycle_direct_read_mapping(mapping, grant, facts);
                        for (_, entry) in built {
                            let _ = self.drop_lifecycle_direct_read_mapping(
                                entry.mapping,
                                entry.grant,
                                entry.facts,
                            );
                        }
                        return Err(error);
                    }
                };
            self.posix_counters.record_direct_read_descriptor_load();
            let matches = grant
                .publication
                .and_then(|publication_grant| {
                    publication
                        .mapping
                        .read_lifecycle_publication_descriptor(publication_grant.descriptor_offset)
                        .ok()
                })
                .map(|descriptor| Self::publication_matches(grant, descriptor))
                .unwrap_or(false);
            if !matches {
                let _ = self.drop_lifecycle_direct_read_mapping(mapping, grant, facts);
                for (_, entry) in built {
                    let _ = self.drop_lifecycle_direct_read_mapping(
                        entry.mapping,
                        entry.grant,
                        entry.facts,
                    );
                }
                return Ok(false);
            }
            built.push((
                key,
                CachedLifecycleRead {
                    grant,
                    mapping,
                    facts,
                    publication,
                    prefetched: true,
                    owns_range_lease: false,
                },
            ));
        }
        let newly_mapped_ranges = built.iter().map(|(key, _)| key.2).collect::<Vec<_>>();
        {
            let mut snapshots = self
                .lifecycle_read_snapshots
                .lock()
                .map_err(|_| Error::Io)?;
            let cached = snapshots
                .get_mut(&(server_id, file_id))
                .filter(|cached| cached.grant.lease == snapshot.lease)
                .ok_or(Error::Io)?;
            cached.mapped_ranges.extend(newly_mapped_ranges);
        }
        let victims = {
            let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
            built
                .into_iter()
                .filter_map(|(key, entry)| {
                    cache.insert(key, entry, self.lifecycle_read_cache_entries)
                })
                .collect::<Vec<_>>()
        };
        self.retire_cached_lifecycle_reads(victims).await?;
        Ok(true)
    }

    /// Populate the coherent read cache for all canonical ranges touched by
    /// one application read. Payload remains on the DAX path; only the small
    /// immutable mapping grants are coalesced into one control RPC.
    async fn prefetch_lifecycle_direct_read_ranges(
        &self,
        server_id: usize,
        file_id: u64,
        ranges: &[LogicalRange],
    ) -> Result<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let Some(path) = self
            .lifecycle_direct_read_devices
            .get(server_id)
            .and_then(|path| path.as_deref())
        else {
            return Err(Error::Io);
        };
        let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        if !session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)
            || !session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION)
            || session.selected_region.is_none()
            || session.region_size == 0
        {
            return Err(Error::Io);
        }
        let missing = {
            let cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
            ranges
                .iter()
                .copied()
                .filter(|range| !cache.entries.contains_key(&(server_id, file_id, *range)))
                .collect::<Vec<_>>()
        };
        if missing.is_empty() {
            return Ok(());
        }
        for _ in &missing {
            self.posix_counters.record_direct_read_cache_miss();
        }
        for _ in 0..2 {
            if !self
                .ensure_lifecycle_read_snapshot(server_id, file_id)
                .await?
            {
                break;
            }
            if self
                .populate_lifecycle_reads_from_snapshot(server_id, file_id, &missing)
                .await?
            {
                return Ok(());
            }
            self.release_cached_reads_for_file(server_id, file_id)
                .await?;
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        for range_batch in missing.chunks(LIFECYCLE_READ_BATCH_MAX) {
            let started = Instant::now();
            let grants = client
                .lifecycle_acquire_reads(self.context(), file_id, range_batch.to_vec())
                .await;
            self.posix_counters.record_direct_read_acquire_rpc(started);
            let grants = grants.map_err(|_| Error::Io)??;
            if grants.len() != range_batch.len() {
                return Err(Error::Io);
            }
            let active_grants = grants.iter().flatten().copied().collect::<Vec<_>>();
            let mut entries = Vec::with_capacity(active_grants.len());
            let mut build_error = None;
            for (range, grant) in range_batch.iter().zip(grants) {
                let Some(grant) = grant else {
                    continue;
                };
                if grant.lease.owner != self.owner
                    || grant.lease.file_id != file_id
                    || grant.lease.range != *range
                    || Some(grant.region_id) != session.selected_region
                    || grant.data_length != range.length
                    || grant.mapping_length < u64::from(grant.data_length)
                    || grant
                        .mapping_offset
                        .checked_add(grant.mapping_length)
                        .filter(|end| *end <= session.region_size)
                        .is_none()
                    || grant.publication.is_none()
                {
                    build_error = Some(Error::Io);
                    break;
                }
                let (mapping, facts) = match self
                    .open_lifecycle_direct_read_mapping(server_id, path, session, grant)
                {
                    Ok(mapping) => mapping,
                    Err(error) => {
                        build_error = Some(error);
                        break;
                    }
                };
                self.posix_counters.record_direct_read_data_map();
                let publication =
                    match self.lifecycle_publication_mapping(server_id, path, session, grant) {
                        Ok(publication) => publication,
                        Err(error) => {
                            let _ = self.drop_lifecycle_direct_read_mapping(mapping, grant, facts);
                            build_error = Some(error);
                            break;
                        }
                    };
                entries.push((
                    (server_id, file_id, *range),
                    CachedLifecycleRead {
                        grant,
                        mapping,
                        facts,
                        publication,
                        prefetched: true,
                        owns_range_lease: true,
                    },
                ));
            }
            if let Some(error) = build_error {
                for (_, entry) in entries {
                    let _ = self.drop_lifecycle_direct_read_mapping(
                        entry.mapping,
                        entry.grant,
                        entry.facts,
                    );
                }
                self.release_lifecycle_direct_read_grants(server_id, &active_grants, false)
                    .await?;
                return Err(error);
            }
            let victims = {
                let mut cache = self.lifecycle_read_cache.lock().map_err(|_| Error::Io)?;
                entries
                    .into_iter()
                    .filter_map(|(key, entry)| {
                        cache.insert(key, entry, self.lifecycle_read_cache_entries)
                    })
                    .collect::<Vec<_>>()
            };
            self.retire_cached_lifecycle_reads(victims).await?;
        }
        Ok(())
    }

    /// Return `true` for a completed direct read and `false` only when optional
    /// policy explicitly permits Blob fallback.
    async fn lifecycle_read_direct_range(
        &self,
        server_id: usize,
        file_id: u64,
        range: LogicalRange,
        read_offset: usize,
        output: &mut [u8],
    ) -> Result<bool> {
        let read_length = output.len();
        read_offset
            .checked_add(read_length)
            .filter(|end| read_length != 0 && *end <= range.length as usize)
            .ok_or(Error::Invalid)?;
        let Some(path) = self
            .lifecycle_direct_read_devices
            .get(server_id)
            .and_then(|path| path.as_deref())
        else {
            return if self.lifecycle_direct_read_required {
                Err(Error::Io)
            } else {
                Ok(false)
            };
        };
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
                Ok(false)
            };
        }
        if self.lifecycle_coherent_read_cache {
            if !session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION)
            {
                return Err(Error::Io);
            }
            return self
                .lifecycle_read_coherent_cached_range(
                    server_id,
                    path,
                    session,
                    file_id,
                    range,
                    read_offset,
                    output,
                )
                .await;
        }
        self.lifecycle_read_uncached_direct_range(
            server_id,
            path,
            session,
            file_id,
            range,
            read_offset,
            output,
        )
        .await
    }

    async fn read_at_lifecycle(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let (server_id, metadata, established_range_length) = self.lifecycle_metadata(path).await?;
        let range_length = if metadata.size == 0 {
            0
        } else {
            established_range_length
        };
        self.read_at_lifecycle_file(
            server_id,
            metadata.ino,
            metadata.size,
            range_length,
            offset,
            buf,
        )
        .await
    }

    async fn read_at_lifecycle_file(
        &self,
        server_id: usize,
        file_id: u64,
        visible_size: usize,
        range_length: u32,
        offset: usize,
        buf: &mut [u8],
    ) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        if offset >= visible_size {
            return Ok(0);
        }
        let range_length = Self::validate_lifecycle_range_length(range_length)?;
        let read_length = buf.len().min(visible_size - offset);
        let mut copied = 0usize;
        while copied < read_length {
            let mut window = Vec::with_capacity(FIXED_READ_CONTROL_MAX_ITEMS);
            let mut planned = copied;
            while planned < read_length && window.len() < FIXED_READ_CONTROL_MAX_ITEMS {
                let position = offset.checked_add(planned).ok_or(Error::Invalid)?;
                let (range, range_offset) =
                    Self::canonical_lifecycle_range(position, range_length as u32)?;
                let copy_length = (read_length - planned).min(range_length - range_offset);
                let (data_server_id, data_file_id) =
                    self.lifecycle_data_target(server_id, file_id, range)?;
                window.push((
                    range,
                    range_offset,
                    copy_length,
                    data_server_id,
                    data_file_id,
                ));
                planned += copy_length;
            }
            if self.lifecycle_coherent_read_cache {
                let mut ranges = BTreeMap::<(usize, u64), BTreeSet<LogicalRange>>::new();
                for &(range, _, _, data_server_id, data_file_id) in &window {
                    ranges
                        .entry((data_server_id, data_file_id))
                        .or_default()
                        .insert(range);
                }
                let results = futures::future::join_all(ranges.into_iter().map(
                    |((data_server_id, data_file_id), ranges)| async move {
                        self.ensure_lifecycle_data_shard(data_server_id, data_file_id)
                            .await?;
                        self.prefetch_lifecycle_direct_read_ranges(
                            data_server_id,
                            data_file_id,
                            &ranges.into_iter().collect::<Vec<_>>(),
                        )
                        .await
                    },
                ))
                .await;
                for result in results {
                    result?;
                }
            }
            for (range, range_offset, copy_length, data_server_id, data_file_id) in window {
                self.ensure_lifecycle_data_shard(data_server_id, data_file_id)
                    .await?;
                let output = &mut buf[copied..copied + copy_length];
                // Range size selects the DAX allocation/publication granularity,
                // not a second data transport.  In particular, a 4 KiB object on
                // a direct-capable CXL pool must not be copied through the TCP
                // control RPC merely because it is small.  Optional deployments
                // without a usable direct mapping can still take the explicit
                // compatibility fallback below.
                let direct = self
                    .lifecycle_read_direct_range(
                        data_server_id,
                        data_file_id,
                        range,
                        range_offset,
                        output,
                    )
                    .await;
                match direct {
                    Ok(true) => {}
                    Err(Error::NotFound) => {
                        output.fill(0);
                    }
                    Err(error) => return Err(error),
                    Ok(false) => {
                        let started = Instant::now();
                        let read = self.clients[data_server_id]
                            .lifecycle_read(self.context(), data_file_id, range)
                            .await;
                        self.posix_counters.record_lifecycle_blob_read_rpc(started);
                        match read.map_err(|_| Error::Io)? {
                            Ok(read) => {
                                if read.file_id != data_file_id
                                    || read.range != range
                                    || read.data.len() != range_length
                                    || (read.checksum != LIFECYCLE_NO_PAYLOAD_CHECKSUM
                                        && fabric_checksum(&read.data) != read.checksum)
                                {
                                    return Err(Error::Io);
                                }
                                let range_end = range_offset
                                    .checked_add(copy_length)
                                    .ok_or(Error::Invalid)?;
                                output.copy_from_slice(&read.data[range_offset..range_end]);
                                self.fabric_counters.record_data(
                                    FabricDataPath::RpcBlob,
                                    FabricIoDirection::Read,
                                    read.data.len(),
                                );
                            }
                            Err(Error::NotFound) => {
                                output.fill(0);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                copied += copy_length;
            }
        }
        Ok(copied as c_long)
    }

    async fn write_at_lifecycle(&self, path: &str, offset: usize, buf: &[u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        offset.checked_add(buf.len()).ok_or(Error::Invalid)?;
        let (server_id, metadata, established_range_length) = self.lifecycle_metadata(path).await?;
        let mut visible_size = metadata.size;
        let range_length = if visible_size == 0 {
            Self::adaptive_lifecycle_range_length(buf.len())
        } else {
            established_range_length
        };
        self.write_at_lifecycle_file(
            server_id,
            metadata.ino,
            &mut visible_size,
            range_length,
            offset,
            buf,
            true,
            false,
        )
        .await
    }

    async fn write_at_lifecycle_file(
        &self,
        server_id: usize,
        file_id: u64,
        visible_size: &mut usize,
        range_length: u32,
        offset: usize,
        buf: &[u8],
        update_namespace_size: bool,
        defer_arena_publish: bool,
    ) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        offset.checked_add(buf.len()).ok_or(Error::Invalid)?;
        let range_length = Self::validate_lifecycle_range_length(range_length)?;
        let mut written = 0usize;
        while written < buf.len() {
            let position = offset.checked_add(written).ok_or(Error::Invalid)?;
            let (range, range_offset) =
                Self::canonical_lifecycle_range(position, range_length as u32)?;
            let (data_server_id, data_file_id) =
                self.lifecycle_data_target(server_id, file_id, range)?;
            self.ensure_lifecycle_data_shard(data_server_id, data_file_id)
                .await?;
            let piece_length = (buf.len() - written).min(range_length - range_offset);
            let piece = &buf[written..written + piece_length];
            let dirty_offset = u32::try_from(range_offset).map_err(|_| Error::Invalid)?;
            let piece_result: Result<()> = async {
                let unused_range = lifecycle_direct_semantic_range_length_valid(range.length)
                    && range.start >= u64::try_from(*visible_size).map_err(|_| Error::Invalid)?;
                if defer_arena_publish
                    && self
                        .lifecycle_stage_write_window(
                            data_server_id,
                            data_file_id,
                            range,
                            dirty_offset,
                            unused_range,
                            piece,
                        )
                        .await?
                        .is_some()
                {
                    return Ok(());
                }
                let arena_result = if unused_range {
                    self.lifecycle_write_unused_range_from_arena(
                        data_server_id,
                        data_file_id,
                        range,
                        dirty_offset,
                        piece,
                    )
                    .await?
                } else {
                    None
                };
                let result = if let Some(result) = arena_result {
                    result
                } else {
                    // Arena grants already carry a durable operation identity.
                    // Only paths that did not consume an arena slot need a
                    // separate ID grant from the server.
                    let operation_id = self.next_lifecycle_operation_id(data_server_id).await?;
                    if range_length <= LIFECYCLE_SMALL_RANGE
                        && !self.lifecycle_direct_required
                        && !self.lifecycle_direct_write_available(data_server_id)
                    {
                        self.lifecycle_write_blob_atomic(
                            data_server_id,
                            operation_id,
                            data_file_id,
                            range,
                            LifecycleWritePrecondition::CurrentRange,
                            dirty_offset,
                            piece,
                        )
                        .await?
                    } else {
                        self.lifecycle_write_direct(
                            data_server_id,
                            operation_id,
                            data_file_id,
                            range,
                            LifecycleWritePrecondition::CurrentRange,
                            dirty_offset,
                            piece,
                            None,
                        )
                        .await?
                    }
                };
                match result.status {
                    LifecycleOperationStatus::Success => Ok(()),
                    LifecycleOperationStatus::Stale
                    | LifecycleOperationStatus::Conflict
                    | LifecycleOperationStatus::Retry => Err(Error::Errno(libc::EAGAIN)),
                    LifecycleOperationStatus::NotFound => Err(Error::NotFound),
                    LifecycleOperationStatus::Eio => Err(Error::Io),
                    LifecycleOperationStatus::Unknown | LifecycleOperationStatus::Pending => {
                        Err(Error::Io)
                    }
                }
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
                    self.update_lifecycle_visible_size_by_file_id(server_id, file_id, piece_end)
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
        if self.posix_data_path == PosixDataPath::Lifecycle {
            let metadata = self.clients[host]
                .read_metadata(self.context(), path.to_owned())
                .await
                .map_err(|_| Error::Io)?
                .ok_or(Error::NotFound)?;
            if metadata.is_dir() {
                // Directories are replicated so every file-home server can
                // validate parent permissions locally. Check every shard
                // before changing any replica.
                let dirents = futures::future::join_all(
                    self.clients
                        .iter()
                        .map(|client| client.read_dirents(self.context(), path.to_owned())),
                )
                .await;
                for entries in dirents {
                    if !entries.map_err(|_| Error::Io)?.is_empty() {
                        return Err(Error::NotEmpty);
                    }
                }
                let results = futures::future::join_all(self.clients.iter().map(|client| {
                    client.remove_metadata(self.context(), cred.clone(), path.to_owned())
                }))
                .await;
                for result in results {
                    result.map_err(|_| Error::Io)??;
                }
            } else {
                self.clients[host]
                    .remove_metadata(self.context(), cred.clone(), path.into())
                    .await
                    .map_err(|_| Error::Io)??;
                let (home, _) = Self::metadata_identity(host, &metadata)?;
                if self.clients.len() > 1 && home == host && metadata.nlink <= 1 {
                    let shard_file_id = lifecycle_remote_shard_file_id(host, metadata.ino)?;
                    let results = futures::future::join_all(
                        self.clients
                            .iter()
                            .enumerate()
                            .filter(|(server_id, _)| *server_id != host)
                            .map(|(_, client)| {
                                client.lifecycle_unlink_data_shard(self.context(), shard_file_id)
                            }),
                    )
                    .await;
                    for result in results {
                        result.map_err(|_| Error::Io)??;
                    }
                    self.lifecycle_data_shards
                        .lock()
                        .await
                        .retain(|(_, file_id)| *file_id != shard_file_id);
                }
            }
        } else {
            self.clients[host]
                .remove_metadata(self.context(), cred.clone(), path.into())
                .await
                .map_err(|_| Error::Io)??;
            let results = futures::future::join_all(self.clients.iter().enumerate().filter_map(
                |(index, client)| {
                    (index != host).then(|| {
                        client.remove_file_block(self.context(), cred.clone(), path.into())
                    })
                },
            ))
            .await;
            for result in results {
                result.map_err(|_| Error::Io)??;
            }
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

    #[test]
    fn observation_root_classification_is_path_free_and_stable() {
        assert_eq!(
            root_syscall_family(libc::SYS_openat as c_long, libc::O_CREAT as c_long),
            RootSyscallFamily::Create
        );
        assert_eq!(
            root_syscall_family(libc::SYS_openat as c_long, libc::O_RDONLY as c_long),
            RootSyscallFamily::Open
        );
        assert_eq!(
            root_syscall_family(libc::SYS_unlinkat as c_long, libc::AT_REMOVEDIR as c_long),
            RootSyscallFamily::Rmdir
        );
        assert_eq!(
            root_syscall_family(libc::SYS_unlinkat as c_long, 0),
            RootSyscallFamily::Unlink
        );
        assert_eq!(
            root_syscall_family(libc::SYS_getdents64 as c_long, 0),
            RootSyscallFamily::Readdir
        );
        assert_eq!(
            root_syscall_family(libc::SYS_write as c_long, 0),
            RootSyscallFamily::Write
        );
    }

    #[test]
    fn observation_result_keeps_kernel_forward_distinct_from_errors() {
        assert_eq!(
            syscall_observation_result(&Ok(0)),
            ObservationResult::Success
        );
        assert_eq!(
            syscall_observation_result(&Err(Error::ForwardToKernel)),
            ObservationResult::Retry
        );
        assert_eq!(
            syscall_observation_result(&Err(Error::NotSupported)),
            ObservationResult::Error
        );
    }

    #[test]
    fn lifecycle_range_selection_preserves_medium_transfer_geometry() {
        assert_eq!(BadfsClient::adaptive_lifecycle_range_length(1), 4_096);
        assert_eq!(BadfsClient::adaptive_lifecycle_range_length(4_096), 4_096);
        assert_eq!(BadfsClient::adaptive_lifecycle_range_length(4_097), 4_097);
        assert_eq!(BadfsClient::adaptive_lifecycle_range_length(47_008), 47_008);
        assert_eq!(
            BadfsClient::adaptive_lifecycle_range_length(64 * 1024),
            64 * 1024
        );
        assert_eq!(
            BadfsClient::adaptive_lifecycle_range_length(64 * 1024 + 1),
            BLOCK_SIZE as u32
        );
        assert_eq!(
            BadfsClient::canonical_lifecycle_range(65_535, 65_536).unwrap(),
            (LogicalRange::new(0, 65_536).unwrap(), 65_535)
        );
        assert_eq!(
            BadfsClient::canonical_lifecycle_range(65_536, 65_536).unwrap(),
            (LogicalRange::new(65_536, 65_536).unwrap(), 0)
        );
        assert!(!BadfsClient::initial_write_needs_zero_base(
            true, 65_536, 0, 65_536
        ));
        assert!(BadfsClient::initial_write_needs_zero_base(
            true, 65_536, 0, 4_096
        ));
        assert_eq!(
            BadfsClient::lifecycle_arena_slot_length(4_096).unwrap(),
            4_096
        );
        assert_eq!(
            BadfsClient::lifecycle_arena_slot_length(47_008).unwrap(),
            65_536
        );
        assert!(BadfsClient::initial_write_needs_zero_base(
            true, 65_536, 4_096, 61_440
        ));
        assert!(!BadfsClient::initial_write_needs_zero_base(
            false, 65_536, 0, 4_096
        ));
    }

    #[test]
    fn lifecycle_write_arena_refill_bounds_slots_and_private_bytes() {
        assert_eq!(
            BadfsClient::lifecycle_write_arena_refill_slots(64, 4 * 1024).unwrap(),
            64
        );
        assert_eq!(
            BadfsClient::lifecycle_write_arena_refill_slots(64, 16 * 1024).unwrap(),
            64
        );
        assert_eq!(
            BadfsClient::lifecycle_write_arena_refill_slots(64, BLOCK_SIZE as u32).unwrap(),
            16
        );
        assert_eq!(
            BadfsClient::lifecycle_write_arena_refill_slots(64, (2 * BLOCK_SIZE) as u32).unwrap(),
            8
        );
        assert!(BadfsClient::lifecycle_write_arena_refill_slots(0, 16 * 1024).is_err());
    }

    #[test]
    fn lifecycle_persistence_uses_dirty_bytes_not_reservation_envelope() {
        let full_megabyte = [LifecycleDirtySpan {
            offset: 0,
            length: BLOCK_SIZE as u32,
        }];
        assert_eq!(
            BadfsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &full_megabyte, false,)
                .unwrap(),
            vec![(0, BLOCK_SIZE as u32)]
        );

        let sparse = [
            LifecycleDirtySpan {
                offset: 4_096,
                length: 4_096,
            },
            LifecycleDirtySpan {
                offset: 64 * 1024,
                length: 8_192,
            },
        ];
        assert_eq!(
            BadfsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &sparse, false).unwrap(),
            vec![(4_096, 4_096), (64 * 1024, 8_192)]
        );
        assert_eq!(
            BadfsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &sparse, true).unwrap(),
            vec![(0, BLOCK_SIZE as u32)]
        );
    }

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
            lifecycle_blob: false,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_coherent_read_cache: false,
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
                .execute(server.clone().serve())
                .await;
            server.finish_connection().await.unwrap();
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let client = BadfsClient {
            clients: vec![ServingClient::Legacy(rpc)],
            fabric_sessions: Vec::new(),
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![None],
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 0,
            lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: vec![None],
            lifecycle_direct_read_regions: vec![None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            observer: ObserverHandle::off(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(1)),
            cred: Cred::root(),
            owner: make_owner_id(),
            next_ofd_id: AtomicU64::new(1),
            txnlog: None,
            fsync_on_close: false,
            track_open_set: false,
            posix_data_path: PosixDataPath::Legacy,
            lifecycle_operation_ids: vec![tokio::sync::Mutex::new(
                LifecycleOperationIdCursor::default(),
            )],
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
    async fn lifecycle_coherent_contract_client() -> (
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        lifecycle_direct_contract_client_with_options(8, true).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients() -> (
        BadfsClient,
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        lifecycle_coherent_contract_clients_with_max_extents(8).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients_with_max_extents(
        max_extents: usize,
    ) -> (
        BadfsClient,
        BadfsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        let (mut clients, server_task, data_dir) =
            lifecycle_coherent_contract_clients_many(max_extents, 2).await;
        let second = clients.pop().unwrap();
        let first = clients.pop().unwrap();
        (first, second, server_task, data_dir)
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients_many(
        max_extents: usize,
        client_count: usize,
    ) -> (
        Vec<BadfsClient>,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        lifecycle_coherent_contract_clients_many_with_alignment(max_extents, client_count, 4096)
            .await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients_many_with_alignment(
        max_extents: usize,
        client_count: usize,
        map_alignment: usize,
    ) -> (
        Vec<BadfsClient>,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        assert!(client_count > 0);
        use badfs_common::backend::CxlPoolGeometry;
        use badfs_server::{BackendKind, BadfsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "badfs-client-coherent-multiclient-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let pool = data_dir.join("lifecycle-v5.pool");
        let config = ServerConfig {
            backend_kind: BackendKind::Memory,
            data_dir: Some(data_dir.clone()),
            cxl_device: None,
            cxl_pool_size: 0,
            cxl_window_size_blocks: 1,
            cxl_max_windows: 8,
            cxl_map_alignment: map_alignment,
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
            lifecycle_blob: true,
            lifecycle_direct_final: true,
            lifecycle_direct_read: true,
            lifecycle_coherent_read_cache: true,
            lifecycle_device: Some(pool.display().to_string()),
            lifecycle_region_size: CxlPoolGeometry::new_coherent_publication_aligned(
                1,
                max_extents,
                map_alignment,
            )
            .unwrap()
            .required_bytes as u64,
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: CxlPoolGeometry::new_coherent_publication_aligned(
                1,
                max_extents,
                map_alignment,
            )
            .unwrap()
            .required_bytes as u64,
            lifecycle_max_extents: max_extents,
            lifecycle_clean_free_pool: true,
            lifecycle_failpoints: false,
            lifecycle_trace_path: Some(data_dir.join("lifecycle-trace.jsonl")),
            lifecycle_run_id: "coherent-multiclient".to_owned(),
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
        let region = FabricRegionId::derive_from_local_path(&pool).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let mut tasks = Vec::new();
            for _ in 0..client_count {
                let (stream, _) = listener.accept().await.unwrap();
                let transport =
                    tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                let connection = server.for_connection_for_test();
                tasks.push(tokio::spawn(async move {
                    tarpc::server::BaseChannel::with_defaults(transport)
                        .execute(connection.clone().serve())
                        .await;
                    connection.finish_connection().await.unwrap();
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
        });

        async fn connect(
            address: std::net::SocketAddr,
            region: FabricRegionId,
            pool: &std::path::Path,
        ) -> BadfsClient {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let owner = make_owner_id();
            let capabilities = FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                | FabricCapabilities::LIFECYCLE_DIRECT_READ
                | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION;
            let session = rpc
                .connect_fabric(
                    BadfsClient::new_context(),
                    FabricEndpoint {
                        protocol_version: FABRIC_PROTOCOL_VERSION,
                        owner,
                        kind: FabricKind::Cxl,
                        supported_region_ids: vec![region],
                        capabilities,
                    },
                )
                .await
                .unwrap();
            assert!(session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION));
            BadfsClient {
                clients: vec![ServingClient::Legacy(rpc)],
                fabric_sessions: vec![session],
                fabric_staging_mappings: vec![None],
                lifecycle_direct_devices: vec![Some(pool.display().to_string())],
                lifecycle_direct_required: false,
                lifecycle_write_arena_slots: 0,
                lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
                lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
                lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
                lifecycle_direct_read_devices: vec![Some(pool.display().to_string())],
                lifecycle_direct_read_regions: vec![None],
                lifecycle_direct_read_required: false,
                lifecycle_coherent_read_cache: true,
                lifecycle_read_cache_entries: 8,
                lifecycle_publication_mappings: vec![Mutex::new(None)],
                lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
                lifecycle_read_snapshots: Mutex::new(HashMap::new()),
                lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
                lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
                cxl_map_alignment: 4096,
                cxl_direct_trace: None,
                fabric_counters: FabricPathCounters::default(),
                posix_counters: PosixPathCounters::default(),
                syscall_counters: SyscallDispositionCounters::default(),
                observer: ObserverHandle::off(),
                base_path: "/contract".to_owned(),
                fd_table: HashmapFDTable::new(),
                distributor: Box::new(SimpleHashDistributor::new(1)),
                cred: Cred::root(),
                owner,
                next_ofd_id: AtomicU64::new(1),
                txnlog: None,
                fsync_on_close: false,
                track_open_set: false,
                posix_data_path: PosixDataPath::Legacy,
                lifecycle_operation_ids: vec![tokio::sync::Mutex::new(
                    LifecycleOperationIdCursor::default(),
                )],
            }
        }

        let mut clients = Vec::with_capacity(client_count);
        for _ in 0..client_count {
            clients.push(connect(address, region, &pool).await);
        }
        (clients, server_task, data_dir)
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
        lifecycle_direct_contract_client_with_options(max_extents, false).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_direct_contract_client_with_options(
        max_extents: usize,
        coherent_read_cache: bool,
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
            lifecycle_blob: true,
            lifecycle_direct_final: true,
            lifecycle_direct_read: true,
            lifecycle_coherent_read_cache: coherent_read_cache,
            lifecycle_device: Some(pool.display().to_string()),
            lifecycle_region_size: if coherent_read_cache {
                CxlPoolGeometry::new_coherent_publication_aligned(1, max_extents, 4096)
                    .unwrap()
                    .required_bytes as u64
            } else {
                CxlPoolGeometry::new(1, max_extents).unwrap().required_bytes as u64
            },
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: if coherent_read_cache {
                CxlPoolGeometry::new_coherent_publication_aligned(1, max_extents, 4096)
                    .unwrap()
                    .required_bytes as u64
            } else {
                CxlPoolGeometry::new(1, max_extents).unwrap().required_bytes as u64
            },
            lifecycle_max_extents: max_extents,
            lifecycle_clean_free_pool: false,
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
                .execute(server.clone().serve())
                .await;
            server.finish_connection().await.unwrap();
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let owner = make_owner_id();
        let mut endpoint_capabilities = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
            | FabricCapabilities::LIFECYCLE_DIRECT_READ;
        if coherent_read_cache {
            endpoint_capabilities =
                endpoint_capabilities | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION;
        }
        let session = rpc
            .connect_fabric(
                BadfsClient::new_context(),
                FabricEndpoint {
                    protocol_version: FABRIC_PROTOCOL_VERSION,
                    owner,
                    kind: FabricKind::Cxl,
                    supported_region_ids: vec![region],
                    capabilities: endpoint_capabilities,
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
        assert_eq!(
            session
                .capabilities
                .contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION),
            coherent_read_cache
        );
        let client = BadfsClient {
            clients: vec![ServingClient::Legacy(rpc)],
            fabric_sessions: vec![session],
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 0,
            lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_read_regions: vec![None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: coherent_read_cache,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            observer: ObserverHandle::off(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(1)),
            cred: Cred::root(),
            owner,
            next_ofd_id: AtomicU64::new(1),
            txnlog: None,
            fsync_on_close: false,
            track_open_set: false,
            posix_data_path: PosixDataPath::Legacy,
            lifecycle_operation_ids: vec![tokio::sync::Mutex::new(
                LifecycleOperationIdCursor::default(),
            )],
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
            lifecycle_blob: true,
            lifecycle_direct_final: false,
            lifecycle_direct_read: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_device: None,
            lifecycle_region_size: 0,
            lifecycle_pool_offset: 0,
            lifecycle_pool_size: 0,
            lifecycle_max_extents: 0,
            lifecycle_clean_free_pool: false,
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
                        .execute(connection.clone().serve())
                        .await;
                    connection.finish_connection().await.unwrap();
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
                clients: vec![ServingClient::Legacy(rpc)],
                fabric_sessions: vec![session],
                fabric_staging_mappings: vec![None],
                lifecycle_direct_devices: vec![None],
                lifecycle_direct_required: false,
                lifecycle_write_arena_slots: 0,
                lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
                lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
                lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
                lifecycle_direct_read_devices: vec![None],
                lifecycle_direct_read_regions: vec![None],
                lifecycle_direct_read_required: false,
                lifecycle_coherent_read_cache: false,
                lifecycle_read_cache_entries: 512,
                lifecycle_publication_mappings: vec![Mutex::new(None)],
                lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
                lifecycle_read_snapshots: Mutex::new(HashMap::new()),
                lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
                lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
                cxl_map_alignment: 4096,
                cxl_direct_trace: None,
                fabric_counters: FabricPathCounters::default(),
                posix_counters: PosixPathCounters::default(),
                syscall_counters: SyscallDispositionCounters::default(),
                observer: ObserverHandle::off(),
                base_path: "/contract".to_owned(),
                fd_table: HashmapFDTable::new(),
                distributor: Box::new(SimpleHashDistributor::new(1)),
                cred: Cred::root(),
                owner,
                next_ofd_id: AtomicU64::new(1),
                txnlog: None,
                fsync_on_close: false,
                track_open_set: false,
                posix_data_path: PosixDataPath::Lifecycle,
                lifecycle_operation_ids: vec![tokio::sync::Mutex::new(
                    LifecycleOperationIdCursor::default(),
                )],
            }
        }

        let first = connect(address).await;
        let second = connect(address).await;
        (first, second, server_task, data_dir, trace)
    }

    #[cfg(target_os = "linux")]
    async fn posix_lifecycle_multiserver_client(
        direct: bool,
    ) -> (
        BadfsClient,
        Vec<tokio::task::JoinHandle<()>>,
        std::path::PathBuf,
    ) {
        use badfs_common::backend::CxlPoolGeometry;
        use badfs_server::{BackendKind, BadfsServer, ServerConfig};
        use tarpc::server::Channel;

        fn config(
            data_dir: std::path::PathBuf,
            pool: &std::path::Path,
            server_id: usize,
            direct: bool,
        ) -> ServerConfig {
            let max_extents = 8;
            let partition_size =
                CxlPoolGeometry::new_coherent_publication_aligned(1, max_extents, 4096)
                    .unwrap()
                    .required_bytes as u64;
            ServerConfig {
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
                lifecycle_blob: true,
                lifecycle_direct_final: direct,
                lifecycle_direct_read: direct,
                lifecycle_coherent_read_cache: direct,
                lifecycle_device: direct.then(|| pool.display().to_string()),
                lifecycle_region_size: if direct { 2 * partition_size } else { 0 },
                lifecycle_pool_offset: if direct {
                    server_id as u64 * partition_size
                } else {
                    0
                },
                lifecycle_pool_size: if direct { partition_size } else { 0 },
                lifecycle_max_extents: if direct { max_extents } else { 0 },
                lifecycle_clean_free_pool: direct,
                lifecycle_failpoints: false,
                lifecycle_trace_path: Some(data_dir.join("lifecycle.jsonl")),
                lifecycle_run_id: format!("posix-multiserver-{server_id}"),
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

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "badfs-client-posix-multiserver-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let shared_pool = root.join("shared-lifecycle.pool");

        let mut addresses = Vec::new();
        let pools = vec![shared_pool.clone(), shared_pool.clone()];
        let mut server_tasks = Vec::new();
        for server_id in 0..2 {
            let data_dir = root.join(format!("server-{server_id}"));
            std::fs::create_dir_all(&data_dir).unwrap();
            let server = BadfsServer::new(&config(data_dir, &shared_pool, server_id, direct));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            server_tasks.push(tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let transport =
                    tarpc::serde_transport::Transport::from((stream, Bincode::default()));
                let connection = server.for_connection_for_test();
                tarpc::server::BaseChannel::with_defaults(transport)
                    .execute(connection.clone().serve())
                    .await;
                connection.finish_connection().await.unwrap();
            }));
        }

        let owner = make_owner_id();
        let mut clients = Vec::new();
        let mut sessions = Vec::new();
        for (server_id, address) in addresses.into_iter().enumerate() {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream.set_nodelay(true).unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let mut capabilities = FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
            let supported_region_ids = if direct {
                capabilities = capabilities
                    | FabricCapabilities::SHARED_REGION
                    | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                    | FabricCapabilities::LIFECYCLE_DIRECT_READ
                    | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION;
                vec![FabricRegionId::derive_from_local_path(&pools[server_id]).unwrap()]
            } else {
                Vec::new()
            };
            let session = rpc
                .connect_fabric(
                    BadfsClient::new_context(),
                    FabricEndpoint {
                        protocol_version: FABRIC_PROTOCOL_VERSION,
                        owner,
                        kind: FabricKind::Cxl,
                        supported_region_ids,
                        capabilities,
                    },
                )
                .await
                .unwrap();
            clients.push(ServingClient::Legacy(rpc));
            sessions.push(session);
        }
        validate_lifecycle_direct_partitions(&sessions).unwrap();

        let client = BadfsClient {
            clients,
            fabric_sessions: sessions,
            fabric_staging_mappings: vec![None, None],
            lifecycle_direct_devices: if direct {
                pools
                    .iter()
                    .map(|pool| Some(pool.display().to_string()))
                    .collect()
            } else {
                vec![None, None]
            },
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 0,
            lifecycle_write_arenas: vec![
                tokio::sync::Mutex::new(HashMap::new()),
                tokio::sync::Mutex::new(HashMap::new()),
            ],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: if direct {
                pools
                    .iter()
                    .map(|pool| Some(pool.display().to_string()))
                    .collect()
            } else {
                vec![None, None]
            },
            lifecycle_direct_read_regions: vec![None, None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: direct,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None), Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            observer: ObserverHandle::off(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(2)),
            cred: Cred::root(),
            owner,
            next_ofd_id: AtomicU64::new(1),
            txnlog: None,
            fsync_on_close: false,
            track_open_set: false,
            posix_data_path: PosixDataPath::Lifecycle,
            lifecycle_operation_ids: vec![
                tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()),
                tokio::sync::Mutex::new(LifecycleOperationIdCursor::default()),
            ],
        };
        (client, server_tasks, root)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_posix_routes_same_numbered_files_to_independent_servers() {
        let (client, server_tasks, root) = posix_lifecycle_multiserver_client(false).await;
        let path_for = |target: usize| {
            (0..10_000)
                .map(|index| format!("/server-{target}-file-{index}"))
                .find(|path| client.distributor.locate_data(path) == target)
                .unwrap()
        };
        let paths = [path_for(0), path_for(1)];
        let payloads = [vec![b'a'; 3901], vec![b'b'; 3901]];
        let mut identities = Vec::new();

        for server_id in 0..2 {
            let fd = client
                .open_at(&paths[server_id], libc::O_CREAT | libc::O_RDWR, 0o644)
                .await
                .unwrap();
            let identity = client
                .fd_table
                .get(fd)
                .unwrap()
                .access_ref(|open| open.identity().unwrap());
            assert_eq!(identity.server_id, server_id);
            identities.push(identity);
            assert_eq!(
                client
                    .write_by_fd(fd, payloads[server_id].as_ptr(), payloads[server_id].len())
                    .await
                    .unwrap(),
                payloads[server_id].len() as c_long
            );
            client.fsync(fd).await.unwrap();
            client.close(fd).await.unwrap();
        }

        // Each server starts its inode and operation-id allocators locally.
        // Equal numeric IDs are valid only because every data-plane call now
        // carries the server scope.
        assert_eq!(identities[0].file_id, identities[1].file_id);
        for server_id in 0..2 {
            assert!(client.clients[server_id]
                .read_metadata(BadfsClient::new_context(), paths[server_id].clone())
                .await
                .unwrap()
                .is_some());
            assert!(client.clients[1 - server_id]
                .read_metadata(BadfsClient::new_context(), paths[server_id].clone())
                .await
                .unwrap()
                .is_none());

            let fd = client
                .open_at(&paths[server_id], libc::O_RDONLY, 0)
                .await
                .unwrap();
            let mut output = vec![0; payloads[server_id].len()];
            assert_eq!(
                client
                    .read_by_fd(fd, output.as_mut_ptr(), output.len())
                    .await
                    .unwrap(),
                output.len() as c_long
            );
            assert_eq!(output, payloads[server_id]);
            client.close(fd).await.unwrap();
        }

        let server_stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(server_stats.len(), 2);
        assert!(server_stats.iter().all(|stats| stats.blob_write_ops == 1));
        assert!(server_stats.iter().all(|stats| stats.blob_read_ops == 1));
        let audits = client.lifecycle_audits().await.unwrap();
        assert_eq!(audits.len(), 2);
        assert!(audits.iter().all(|audit| audit.pending_operations == 0));
        assert!(audits.iter().all(|audit| audit.published_ranges == 1));

        client.shutdown().await;
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_read_only_open_piggybacks_and_releases_snapshot_without_read() {
        let (client, server_tasks, root) = posix_lifecycle_multiserver_client(true).await;
        let paths = (0..10_000)
            .map(|index| format!("/open-snapshot-{index}"))
            .filter(|path| client.distributor.locate_data(path) == 0)
            .take(4)
            .collect::<Vec<_>>();
        assert_eq!(paths.len(), 4);
        let payload = b"open carries the immutable layout lifetime";
        for path in &paths {
            let writer = client
                .open_at(path, libc::O_CREAT | libc::O_RDWR, 0o644)
                .await
                .unwrap();
            assert_eq!(
                client
                    .write_by_fd(writer, payload.as_ptr(), payload.len())
                    .await
                    .unwrap(),
                payload.len() as c_long
            );
            client.close(writer).await.unwrap();
        }

        let before = client.posix_path_stats();
        let mut readers = Vec::new();
        for path in &paths {
            readers.push(client.open_at(path, libc::O_RDONLY, 0).await.unwrap());
        }
        let opened = client.posix_path_stats();
        assert_eq!(
            opened.lifecycle_metadata_lookup_rpcs,
            before.lifecycle_metadata_lookup_rpcs + paths.len() as u64
        );
        assert_eq!(
            opened.direct_read_snapshot_acquire_rpcs,
            before.direct_read_snapshot_acquire_rpcs + paths.len() as u64
        );
        assert_eq!(
            opened.direct_read_acquire_rpcs,
            before.direct_read_acquire_rpcs
        );
        assert_eq!(
            client
                .lifecycle_audits()
                .await
                .unwrap()
                .iter()
                .map(|audit| audit.active_read_leases)
                .sum::<usize>(),
            paths.len()
        );

        for reader in readers {
            client.close(reader).await.unwrap();
        }
        let closed = client.posix_path_stats();
        assert_eq!(
            closed.direct_read_snapshot_release_rpcs,
            before.direct_read_snapshot_release_rpcs + paths.len() as u64
        );
        assert_eq!(
            closed.direct_read_release_rpcs,
            before.direct_read_release_rpcs + paths.len() as u64
        );
        assert_eq!(
            client
                .lifecycle_audits()
                .await
                .unwrap()
                .iter()
                .map(|audit| audit.active_read_leases)
                .sum::<usize>(),
            0
        );

        client.shutdown().await;
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_direct_and_coherent_cache_route_to_each_server_pool() {
        let (client, server_tasks, root) = posix_lifecycle_multiserver_client(true).await;
        let path_for = |target: usize| {
            (0..10_000)
                .map(|index| format!("/direct-server-{target}-file-{index}"))
                .find(|path| client.distributor.locate_data(path) == target)
                .unwrap()
        };

        for server_id in 0..2 {
            let path = path_for(server_id);
            let payload = vec![b'x' + server_id as u8; 32 * 1024];
            let fd = client
                .open_at(&path, libc::O_CREAT | libc::O_RDWR, 0o644)
                .await
                .unwrap();
            assert_eq!(
                client
                    .write_by_fd(fd, payload.as_ptr(), payload.len())
                    .await
                    .unwrap(),
                payload.len() as c_long
            );
            for _ in 0..3 {
                let mut output = vec![0; payload.len()];
                assert_eq!(
                    client
                        .pread_by_fd(fd, output.as_mut_ptr(), output.len(), 0)
                        .await
                        .unwrap(),
                    output.len() as c_long
                );
                assert_eq!(output, payload);
            }
            client.fsync(fd).await.unwrap();
            client.close(fd).await.unwrap();
        }
        let range_length = BadfsClient::adaptive_lifecycle_range_length(32 * 1024) as usize;
        let ranges_per_file = (32 * 1024usize).div_ceil(range_length) as u64;
        let total_ranges = 2 * ranges_per_file;
        let local = client.fabric_path_stats();
        assert_eq!(local.trusted_direct_write_ops, total_ranges);
        assert_eq!(local.trusted_direct_read_ops, 3 * total_ranges);
        assert_eq!(local.blob_write_ops, 0);
        assert_eq!(local.blob_read_ops, 0);
        let posix = client.posix_path_stats();
        assert_eq!(posix.direct_read_cache_hits, 2 * total_ranges);
        assert_eq!(posix.direct_read_cache_misses, total_ranges);
        assert_eq!(posix.direct_read_acquire_rpcs, 0);
        assert_eq!(posix.direct_read_snapshot_acquire_rpcs, 2);
        assert_eq!(posix.direct_read_snapshot_entries, total_ranges);
        assert_eq!(posix.direct_read_data_maps, total_ranges);
        assert_eq!(posix.direct_read_release_rpcs, 2);
        assert_eq!(posix.direct_read_release_leases, 2);
        assert_eq!(posix.direct_read_snapshot_release_rpcs, 2);
        let audits = client.lifecycle_audits().await.unwrap();
        assert!(audits.iter().all(|audit| audit.pending_operations == 0));
        assert!(audits.iter().all(|audit| audit.active_read_leases == 0));
        assert!(audits
            .iter()
            .all(|audit| audit.published_ranges == ranges_per_file as usize));

        client.shutdown().await;
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_large_file_stripes_one_inode_across_servers_without_blob() {
        let (mut client, server_tasks, root) = posix_lifecycle_multiserver_client(true).await;
        client.lifecycle_write_arena_slots = 4;
        let path = (0..10_000)
            .map(|index| format!("/striped-file-{index}"))
            .find(|path| client.distributor.locate_data(path) == 0)
            .unwrap();
        let payload = (0..(2 * BLOCK_SIZE + 64 * 1024))
            .map(|offset| ((offset / 4096) % 251) as u8)
            .collect::<Vec<_>>();

        let fd = client
            .open_at(&path, libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let identity = client
            .fd_table
            .get(fd)
            .unwrap()
            .access_ref(|open| open.identity().unwrap());
        assert_eq!(identity.server_id, 0);
        assert_eq!(
            client
                .write_by_fd(fd, payload.as_ptr(), payload.len())
                .await
                .unwrap(),
            payload.len() as c_long
        );
        client.fsync(fd).await.unwrap();

        let mut output = vec![0; payload.len()];
        assert_eq!(
            client
                .pread_by_fd(fd, output.as_mut_ptr(), output.len(), 0)
                .await
                .unwrap(),
            output.len() as c_long
        );
        assert_eq!(output, payload);

        client.close(fd).await.unwrap();
        let server_stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(server_stats.len(), 2);
        // The server records one successful close/fsync request, while the
        // item counter records the semantic ranges carried by that request.
        assert_eq!(server_stats[0].trusted_direct_write_ops, 1);
        assert_eq!(server_stats[1].trusted_direct_write_ops, 1);
        assert_eq!(server_stats[0].direct_write_commit_items, 2);
        assert_eq!(server_stats[1].direct_write_commit_items, 1);
        assert_eq!(server_stats[0].trusted_direct_read_ops, 2);
        assert_eq!(server_stats[1].trusted_direct_read_ops, 1);
        assert!(server_stats.iter().all(|stats| stats.blob_write_ops == 0));
        assert!(server_stats.iter().all(|stats| stats.blob_read_ops == 0));
        let audits = client.lifecycle_audits().await.unwrap();
        assert_eq!(audits[0].published_ranges, 2);
        assert_eq!(audits[1].published_ranges, 1);

        client.unlink_at(&path).await.unwrap();
        let audits = client.lifecycle_audits().await.unwrap();
        assert!(audits.iter().all(|audit| audit.published_ranges == 0));

        client.shutdown().await;
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_owner_write_arenas_are_server_scoped() {
        let (mut client, server_tasks, root) = posix_lifecycle_multiserver_client(true).await;
        client.lifecycle_write_arena_slots = 4;
        let path_for = |target: usize| {
            (0..10_000)
                .map(|index| format!("/arena-server-{target}-file-{index}"))
                .find(|path| client.distributor.locate_data(path) == target)
                .unwrap()
        };
        for server_id in 0..2 {
            let path = path_for(server_id);
            let payload = vec![b'a' + server_id as u8; 3_901];
            let fd = client
                .open_at(&path, libc::O_CREAT | libc::O_RDWR, 0o644)
                .await
                .unwrap();
            assert_eq!(
                client
                    .write_by_fd(fd, payload.as_ptr(), payload.len())
                    .await
                    .unwrap(),
                payload.len() as c_long
            );
            client.fsync(fd).await.unwrap();
            client.close(fd).await.unwrap();
        }

        let posix = client.posix_path_stats();
        assert_eq!(posix.lifecycle_write_arena_acquire_rpcs, 2);
        assert_eq!(posix.lifecycle_write_arena_commit_rpcs, 2);
        assert_eq!(posix.lifecycle_blob_write_rpcs, 0);
        let server_stats = client.fabric_server_stats().await.unwrap();
        assert!(server_stats
            .iter()
            .all(|stats| stats.trusted_direct_write_ops == 1));
        assert!(server_stats.iter().all(|stats| stats.blob_write_ops == 0));
        let audits = client.lifecycle_audits().await.unwrap();
        assert!(audits.iter().all(|audit| audit.pending_operations == 3));
        assert!(audits.iter().all(|audit| audit.pending_arena_slots == 3));
        assert!(audits.iter().all(|audit| audit.published_ranges == 1));
        assert_eq!(client.sync_filesystem().await.unwrap(), 0);

        client.shutdown().await;
        assert_eq!(
            client.posix_path_stats().lifecycle_write_arena_release_rpcs,
            0
        );
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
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

        // Lifecycle tracing is intentionally buffered off the mutation path;
        // audit is its explicit observation/flush boundary.
        client.lifecycle_audits().await.unwrap();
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
    async fn lifecycle_owner_arena_keeps_unused_extent_payload_off_tcp() {
        let (mut client, server_task, data_dir, _trace) = lifecycle_direct_contract_client().await;
        client.lifecycle_write_arena_slots = 4;
        for file_id in [1, 2] {
            client
                .lifecycle_ensure_file(0, file_id, format!("/arena-{file_id}"))
                .await
                .unwrap();
            let mut visible_size = 0;
            assert_eq!(
                client
                    .write_at_lifecycle_file(
                        0,
                        file_id,
                        &mut visible_size,
                        LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
                        0,
                        &vec![file_id as u8; 3_901],
                        false,
                        false,
                    )
                    .await
                    .unwrap(),
                3_901
            );
            assert_eq!(visible_size, 3_901);
            let read = client.clients[0]
                .lifecycle_read(
                    client.context(),
                    file_id,
                    LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&read.data[..3_901], &vec![file_id as u8; 3_901]);
            assert!(read.data[3_901..].iter().all(|byte| *byte == 0));
        }

        client
            .lifecycle_ensure_file(0, 3, "/arena-large")
            .await
            .unwrap();
        let large = vec![0xabu8; BLOCK_SIZE];
        let mut visible_size = 0;
        assert_eq!(
            client
                .write_at_lifecycle_file(
                    0,
                    3,
                    &mut visible_size,
                    BLOCK_SIZE as u32,
                    0,
                    &large,
                    false,
                    false,
                )
                .await
                .unwrap(),
            BLOCK_SIZE as c_long
        );
        assert_eq!(visible_size, BLOCK_SIZE);
        let read = client.clients[0]
            .lifecycle_read(
                client.context(),
                3,
                LogicalRange::new(0, BLOCK_SIZE as u32).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.data, large);

        let posix = client.posix_path_stats();
        assert_eq!(posix.lifecycle_write_arena_acquire_rpcs, 2);
        assert_eq!(posix.lifecycle_write_arena_commit_rpcs, 3);
        assert_eq!(posix.lifecycle_operation_id_grant_rpcs, 0);
        assert_eq!(posix.lifecycle_blob_write_rpcs, 0);
        assert_eq!(posix.lifecycle_direct_write_prepare_rpcs, 0);
        assert_eq!(posix.lifecycle_direct_write_finish_rpcs, 0);
        let paths = client.fabric_path_stats();
        assert_eq!(paths.trusted_direct_write_ops, 3);
        assert_eq!(
            paths.trusted_direct_write_bytes,
            2 * 3_901 + BLOCK_SIZE as u64
        );
        assert_eq!(paths.blob_write_ops, 0);

        client.shutdown().await;
        assert_eq!(
            client.posix_path_stats().lifecycle_write_arena_release_rpcs,
            0
        );
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_fd_dax_window_publishes_once_at_close() {
        let (mut client, server_task, data_dir, lifecycle_trace) =
            lifecycle_direct_contract_client().await;
        let direct_trace = data_dir.join("window-direct-trace.jsonl");
        client.cxl_direct_trace = Some(Arc::new(
            DirectMapTrace::new(direct_trace.clone(), true).unwrap(),
        ));
        client.posix_data_path = PosixDataPath::Lifecycle;
        client.lifecycle_write_arena_slots = 4;
        client
            .mknod("/window", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        let fd = client
            .open_at("/window", libc::O_WRONLY, 0o644)
            .await
            .unwrap();
        let payload = vec![0x5au8; 3_901];
        assert_eq!(
            client
                .write_by_fd(fd, payload.as_ptr(), payload.len())
                .await
                .unwrap(),
            payload.len() as c_long
        );
        let identity = client
            .fd_table
            .get(fd)
            .unwrap()
            .access_ref(|file| file.identity().unwrap());
        assert!(matches!(
            client.clients[0]
                .lifecycle_read(
                    client.context(),
                    identity.file_id,
                    LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap(),
                )
                .await
                .unwrap(),
            Err(Error::NotFound)
        ));

        client.close(fd).await.unwrap();
        let metadata = client.clients[0]
            .read_metadata_by_inode(client.context(), identity.file_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.size, payload.len());
        let published = client.clients[0]
            .lifecycle_read(
                client.context(),
                identity.file_id,
                LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&published.data[..payload.len()], payload);
        assert!(published.data[payload.len()..]
            .iter()
            .all(|byte| *byte == 0));
        let stats = client.posix_path_stats();
        assert_eq!(stats.lifecycle_write_arena_acquire_rpcs, 1);
        assert_eq!(stats.lifecycle_write_arena_commit_rpcs, 1);
        assert_eq!(stats.lifecycle_operation_id_grant_rpcs, 0);
        assert_eq!(stats.lifecycle_blob_write_rpcs, 0);
        assert_eq!(stats.lifecycle_direct_write_prepare_rpcs, 0);
        assert_eq!(stats.lifecycle_direct_write_finish_rpcs, 0);
        let direct_events = std::fs::read_to_string(&direct_trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        let persisted = direct_events
            .iter()
            .find(|event| event["event"] == "persisted" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        let dropped = direct_events
            .iter()
            .find(|event| event["event"] == "drop" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        assert!(persisted < dropped);
        client.shutdown().await;
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let lifecycle_events = std::fs::read_to_string(&lifecycle_trace)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert!(lifecycle_events.iter().any(|event| {
            event["event"] == "store_direct_begin" && event["fault_point"] == "writer_persisted"
        }));
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn concurrent_dax_windows_merge_shared_range_in_one_commit() {
        let (mut first, mut second, server_task, data_dir) =
            lifecycle_coherent_contract_clients().await;
        for client in [&mut first, &mut second] {
            client.posix_data_path = PosixDataPath::Lifecycle;
            client.lifecycle_write_arena_slots = 2;
        }
        first.mknod("/shared", libc::S_IFREG | 0o644).await.unwrap();
        let first_fd = first.open_at("/shared", libc::O_RDWR, 0o644).await.unwrap();
        let second_fd = second
            .open_at("/shared", libc::O_RDWR, 0o644)
            .await
            .unwrap();
        assert_eq!(
            first
                .pwrite_by_fd(first_fd, b"left".as_ptr(), 4, 0)
                .await
                .unwrap(),
            4
        );
        assert_eq!(
            second
                .pwrite_by_fd(second_fd, b"right".as_ptr(), 5, 8)
                .await
                .unwrap(),
            5
        );
        let before = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        let (first_close, second_close) =
            tokio::join!(first.close(first_fd), second.close(second_fd));
        first_close.unwrap();
        second_close.unwrap();
        let after = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(after.direct_write_merged_ranges, 1);
        assert_eq!(after.direct_write_merged_items, 2);
        assert_eq!(after.direct_write_merged_dirty_bytes, 9);
        assert_eq!(
            first.posix_path_stats().lifecycle_operation_id_grant_rpcs,
            0
        );
        assert_eq!(
            second.posix_path_stats().lifecycle_operation_id_grant_rpcs,
            0
        );

        let view = first
            .read_lifecycle_metadata_rpc(0, "/shared".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.metadata.size, 13);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let data = first.clients[0]
            .lifecycle_read(first.context(), view.metadata.ino, range)
            .await
            .unwrap()
            .unwrap()
            .data;
        assert_eq!(&data[..4], b"left");
        assert!(data[4..8].iter().all(|byte| *byte == 0));
        assert_eq!(&data[8..13], b"right");
        assert_eq!(
            first.posix_path_stats().lifecycle_write_arena_commit_rpcs,
            1
        );
        assert_eq!(
            second.posix_path_stats().lifecycle_write_arena_commit_rpcs,
            1
        );

        first.shutdown().await;
        second.shutdown().await;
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
    async fn ten_clients_interleaved_47008_writes_survive_window_rollover() {
        const RECORD_BYTES: usize = 47_008;
        // Release coverage crosses the official failure point near record 668;
        // debug coverage still crosses the 64-slot refill and 256-range window
        // without making exhaustive invariant assertions dominate the suite.
        let records_per_client = if cfg!(debug_assertions) { 32 } else { 72 };
        const CLIENTS: usize = 10;

        let (mut clients, server_task, data_dir) =
            lifecycle_coherent_contract_clients_many_with_alignment(
                32_760,
                CLIENTS,
                2 * 1024 * 1024,
            )
            .await;
        for client in &mut clients {
            client.posix_data_path = PosixDataPath::Lifecycle;
            client.lifecycle_write_arena_slots = 64;
        }
        clients[0]
            .mknod("/shared-ior-10", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        // The official hard path's first 47,008-byte transfer selects an exact
        // 47,008-byte semantic range in a padded 64 KiB arena slot. Do not
        // manufacture a small header write: that would silently exercise the
        // 4 KiB layout instead of the IO500 transfer geometry.
        let mut fds = Vec::with_capacity(CLIENTS);
        for client in &clients {
            fds.push(
                client
                    .open_at("/shared-ior-10", libc::O_RDWR, 0o644)
                    .await
                    .unwrap(),
            );
        }

        let mut expected = vec![0u8; RECORD_BYTES * records_per_client * CLIENTS];
        for record in 0..records_per_client {
            for rank in 0..CLIENTS {
                let record_index = record * CLIENTS + rank;
                let offset = record_index * RECORD_BYTES;
                for index in 0..RECORD_BYTES {
                    expected[offset + index] = ((record_index * 17 + index) % 251) as u8;
                }
            }
        }
        // IOR ranks advance independently; a barrier after every transfer
        // hides the real rollover race because all clients flush the same
        // generation window together.
        let writes =
            futures::future::join_all(clients.iter().zip(fds.iter().copied()).enumerate().map(
                |(rank, (client, fd))| async move {
                    for record in 0..records_per_client {
                        let record_index = record * CLIENTS + rank;
                        let offset = record_index * RECORD_BYTES;
                        let payload = (0..RECORD_BYTES)
                            .map(|index| ((record_index * 17 + index) % 251) as u8)
                            .collect::<Vec<_>>();
                        assert_eq!(
                            client
                                .pwrite_by_fd(fd, payload.as_ptr(), payload.len(), offset as i64)
                                .await
                                .unwrap(),
                            RECORD_BYTES as c_long
                        );
                    }
                },
            ))
            .await;
        assert_eq!(writes.len(), CLIENTS);
        let closes =
            futures::future::join_all(clients.iter().zip(fds).map(|(client, fd)| client.close(fd)))
                .await;
        for close in closes {
            close.unwrap();
        }

        let mut observed = vec![0u8; expected.len()];
        assert_eq!(
            clients[0]
                .read_at("/shared-ior-10", 0, &mut observed)
                .await
                .unwrap(),
            expected.len() as c_long
        );
        assert_eq!(observed, expected);

        for client in &clients {
            client.shutdown().await;
        }
        drop(clients);
        tokio::time::timeout(Duration::from_secs(10), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_precommit_flush_retains_the_acknowledged_write_window() {
        let (mut client, second, server_task, data_dir) =
            lifecycle_coherent_contract_clients_with_max_extents(16).await;
        client.posix_data_path = PosixDataPath::Lifecycle;
        client.lifecycle_write_arena_slots = 4;
        let trace_path = data_dir.join("retryable-window-trace.jsonl");
        client.cxl_direct_trace = Some(Arc::new(
            DirectMapTrace::new(trace_path.clone(), true).unwrap(),
        ));

        client
            .mknod("/retryable-window", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        let metadata = client.clients[0]
            .read_metadata(client.context(), "/retryable-window".to_owned())
            .await
            .unwrap()
            .unwrap();
        let fd = client
            .open_at("/retryable-window", libc::O_WRONLY, 0o644)
            .await
            .unwrap();
        let payload = vec![0x5au8; LIFECYCLE_SMALL_RANGE];
        assert_eq!(
            client
                .pwrite_by_fd(fd, payload.as_ptr(), payload.len(), 0)
                .await
                .unwrap(),
            payload.len() as c_long
        );

        // Make the strict precommit trace fail after local persistence. The
        // data is already acknowledged to the application, so it must remain
        // reachable for a later flush attempt.
        std::fs::remove_file(&trace_path).unwrap();
        assert!(client
            .flush_lifecycle_write_window(0, metadata.ino, Some(payload.len()))
            .await
            .is_err());
        assert_eq!(client.lifecycle_write_windows.lock().await.len(), 1);

        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&trace_path)
            .unwrap();
        assert!(client
            .flush_lifecycle_write_window(0, metadata.ino, Some(payload.len()))
            .await
            .unwrap());
        assert!(client.lifecycle_write_windows.lock().await.is_empty());
        let mut observed = vec![0u8; payload.len()];
        assert_eq!(
            client
                .read_at("/retryable-window", 0, &mut observed)
                .await
                .unwrap(),
            payload.len() as c_long
        );
        assert_eq!(observed, payload);

        client.close(fd).await.unwrap();
        client.shutdown().await;
        second.shutdown().await;
        drop(client);
        drop(second);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn concurrent_disjoint_file_closes_share_one_durability_group() {
        let (mut first, mut second, server_task, data_dir) =
            lifecycle_coherent_contract_clients().await;
        for client in [&mut first, &mut second] {
            client.posix_data_path = PosixDataPath::Lifecycle;
            client.lifecycle_write_arena_slots = 2;
        }
        first
            .mknod("/group-a", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        first
            .mknod("/group-b", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        let first_fd = first
            .open_at("/group-a", libc::O_WRONLY, 0o644)
            .await
            .unwrap();
        let second_fd = second
            .open_at("/group-b", libc::O_WRONLY, 0o644)
            .await
            .unwrap();
        assert_eq!(
            first
                .write_by_fd(first_fd, b"first".as_ptr(), 5)
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            second
                .write_by_fd(second_fd, b"second".as_ptr(), 6)
                .await
                .unwrap(),
            6
        );
        let before = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        let (first_close, second_close) =
            tokio::join!(first.close(first_fd), second.close(second_fd));
        first_close.unwrap();
        second_close.unwrap();
        let after = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        // Data/layout publication is the single semantic lifecycle cut. The
        // later durable metadata-size WAL only advances an in-memory recovery
        // cursor, which piggybacks on the next real lifecycle commit.
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);

        let first_view = first
            .read_lifecycle_metadata_rpc(0, "/group-a".to_owned())
            .await
            .unwrap()
            .unwrap();
        let second_view = second
            .read_lifecycle_metadata_rpc(0, "/group-b".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_view.metadata.size, 5);
        assert_eq!(second_view.metadata.size, 6);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        assert_eq!(
            &first.clients[0]
                .lifecycle_read(first.context(), first_view.metadata.ino, range)
                .await
                .unwrap()
                .unwrap()
                .data[..5],
            b"first"
        );
        assert_eq!(
            &second.clients[0]
                .lifecycle_read(second.context(), second_view.metadata.ino, range)
                .await
                .unwrap()
                .unwrap()
                .data[..6],
            b"second"
        );

        first.shutdown().await;
        second.shutdown().await;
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
    async fn concurrent_disjoint_creates_share_one_lifecycle_cut() {
        let (mut first, mut second, server_task, data_dir) =
            lifecycle_coherent_contract_clients().await;
        for client in [&mut first, &mut second] {
            client.posix_data_path = PosixDataPath::Lifecycle;
        }
        let before = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        let (first_create, second_create) = tokio::join!(
            first.mknod("/create-a", libc::S_IFREG | 0o644),
            second.mknod("/create-b", libc::S_IFREG | 0o600),
        );
        let first_created = first_create.unwrap().unwrap();
        let second_created = second_create.unwrap().unwrap();
        assert_ne!(first_created.ino, 0);
        assert_ne!(second_created.ino, 0);
        assert_ne!(first_created.ino, second_created.ino);
        let after = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        // The durable namespace WAL is sufficient for an empty file. Its
        // live lifecycle identity is rebuilt after a crash or piggybacks on
        // the first data/layout publication.
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert!(first
            .read_lifecycle_metadata_rpc(0, "/create-a".to_owned())
            .await
            .unwrap()
            .is_some());
        assert!(second
            .read_lifecycle_metadata_rpc(0, "/create-b".to_owned())
            .await
            .unwrap()
            .is_some());
        let stats = first.clients[0]
            .fabric_stats(first.context())
            .await
            .unwrap();
        assert_eq!(stats.namespace_create_commit_groups, 1);
        assert_eq!(stats.namespace_create_commit_requests, 2);
        assert_eq!(stats.namespace_create_commit_grouped_requests, 2);

        first.shutdown().await;
        second.shutdown().await;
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
    async fn concurrent_namespace_only_unlinks_need_no_lifecycle_cut() {
        let (mut first, mut second, server_task, data_dir) =
            lifecycle_coherent_contract_clients().await;
        for client in [&mut first, &mut second] {
            client.posix_data_path = PosixDataPath::Lifecycle;
        }
        first
            .mknod("/delete-a", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        first
            .mknod("/delete-b", libc::S_IFREG | 0o644)
            .await
            .unwrap();
        let first_id = first
            .read_lifecycle_metadata_rpc(0, "/delete-a".to_owned())
            .await
            .unwrap()
            .unwrap()
            .metadata
            .ino;
        let second_id = second
            .read_lifecycle_metadata_rpc(0, "/delete-b".to_owned())
            .await
            .unwrap()
            .unwrap()
            .metadata
            .ino;
        let before = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        let (first_unlink, second_unlink) =
            tokio::join!(first.unlink_at("/delete-a"), second.unlink_at("/delete-b"));
        first_unlink.unwrap();
        second_unlink.unwrap();
        let after = first.clients[0]
            .lifecycle_audit(first.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert!(first
            .read_lifecycle_metadata_rpc(0, "/delete-a".to_owned())
            .await
            .unwrap()
            .is_none());
        assert!(second
            .read_lifecycle_metadata_rpc(0, "/delete-b".to_owned())
            .await
            .unwrap()
            .is_none());
        assert!(
            !first.clients[0]
                .lifecycle_file_info(first.context(), first_id)
                .await
                .unwrap()
                .unwrap()
                .exists
        );
        assert!(
            !second.clients[0]
                .lifecycle_file_info(second.context(), second_id)
                .await
                .unwrap()
                .unwrap()
                .exists
        );

        first.shutdown().await;
        second.shutdown().await;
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
    async fn lifecycle_direct_read_reuses_premapped_region_without_blob() {
        let (mut client, server_task, data_dir, _lifecycle_trace) =
            lifecycle_direct_contract_client().await;
        let direct_trace = data_dir.join("direct-read-map-trace.jsonl");
        client.cxl_direct_trace = Some(Arc::new(
            DirectMapTrace::new(direct_trace.clone(), false).unwrap(),
        ));
        let range = LogicalRange::new(0, LIFECYCLE_SMALL_RANGE as u32).unwrap();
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
        client.lifecycle_direct_read_regions[0] = Some(
            BadfsClient::open_lifecycle_direct_read_region(
                client.lifecycle_direct_read_devices[0].as_deref().unwrap(),
                &client.fabric_sessions[0],
                false,
                client.cxl_map_alignment,
            )
            .unwrap(),
        );
        client.posix_counters.record_direct_read_region_mmap();

        let mut output = [0u8; 4];
        assert_eq!(
            client
                .read_at_lifecycle_file(
                    0,
                    1,
                    output.len(),
                    LIFECYCLE_SMALL_RANGE as u32,
                    0,
                    &mut output,
                )
                .await
                .unwrap(),
            4
        );
        assert_eq!(&output, b"read");

        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.trusted_direct_read_ops, 1);
        assert_eq!(client_stats.trusted_direct_read_bytes, output.len() as u64);
        assert_eq!(client_stats.blob_read_ops, 0);
        let posix = client.posix_path_stats();
        assert_eq!(posix.direct_read_region_mmap_calls, 1);
        assert_eq!(posix.direct_read_dynamic_mmap_calls, 0);
        let server_stats = client.clients[0]
            .fabric_stats(BadfsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 1);
        assert_eq!(
            server_stats.trusted_direct_read_bytes,
            LIFECYCLE_SMALL_RANGE as u64
        );
        assert_eq!(server_stats.blob_read_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(BadfsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 0);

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
            .any(|event| event["event"] == "view_drop" && event["rc"] == 0));
        assert!(read_events
            .iter()
            .all(|event| event["read_lease_id"].as_u64().unwrap_or(0) > 0));
        let drop_seq = read_events
            .iter()
            .find(|event| event["event"] == "view_drop" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        let release_seq = read_events
            .iter()
            .find(|event| event["event"] == "release" && event["rc"] == 0)
            .and_then(|event| event["seq"].as_u64())
            .unwrap();
        assert!(drop_seq < release_seq);

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn coherent_read_cache_reuses_one_grant_and_mapping_for_repeated_reads() {
        let (client, server_task, data_dir, _trace) = lifecycle_coherent_contract_client().await;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        client
            .lifecycle_ensure_file(0, 1, "/coherent-cache")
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
                b"cache",
                None,
            )
            .await
            .unwrap();
        assert_eq!(written.status, LifecycleOperationStatus::Success);

        for _ in 0..3 {
            let mut output = [0u8; 5];
            assert_eq!(
                client
                    .read_at_lifecycle_file(0, 1, output.len(), BLOCK_SIZE as u32, 0, &mut output)
                    .await
                    .unwrap(),
                output.len() as c_long
            );
            assert_eq!(&output, b"cache");
        }
        let stats = client.posix_path_stats();
        assert_eq!(stats.direct_read_cache_misses, 1);
        assert_eq!(stats.direct_read_cache_hits, 2);
        assert_eq!(stats.direct_read_cache_cold_bypasses, 0);
        assert_eq!(stats.direct_read_acquire_rpcs, 0);
        assert_eq!(stats.direct_read_snapshot_acquire_rpcs, 1);
        assert_eq!(stats.direct_read_snapshot_entries, 1);
        assert_eq!(stats.direct_read_data_maps, 1);
        // Snapshot installation validates once before the three data reads.
        assert_eq!(stats.direct_read_descriptor_loads, 4);
        let audit = client.clients[0]
            .lifecycle_audit(BadfsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.active_read_leases, 1);

        client.release_cached_reads_for_file(0, 1).await.unwrap();
        assert_eq!(client.posix_path_stats().direct_read_release_rpcs, 1);
        assert_eq!(client.posix_path_stats().direct_read_release_leases, 1);
        assert_eq!(
            client.posix_path_stats().direct_read_snapshot_release_rpcs,
            1
        );
        let audit = client.clients[0]
            .lifecycle_audit(BadfsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audit.active_read_leases, 0);

        client.shutdown().await;
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn coherent_read_cache_invalidates_open_reader_after_other_client_publish() {
        let (reader, writer, server_task, data_dir) = lifecycle_coherent_contract_clients().await;
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        reader
            .lifecycle_ensure_file(0, 1, "/coherent-shared")
            .await
            .unwrap();
        let first = writer
            .lifecycle_write_direct(
                0,
                1,
                1,
                range,
                LifecycleWritePrecondition::LayoutEpoch(1),
                0,
                b"old!",
                None,
            )
            .await
            .unwrap();
        assert_eq!(first.status, LifecycleOperationStatus::Success);

        for _ in 0..3 {
            let mut output = [0u8; 4];
            reader
                .read_at_lifecycle_file(0, 1, output.len(), BLOCK_SIZE as u32, 0, &mut output)
                .await
                .unwrap();
            assert_eq!(&output, b"old!");
        }
        let replacement = writer
            .lifecycle_write_direct(
                0,
                2,
                1,
                range,
                LifecycleWritePrecondition::RangeGeneration(first.extent_generation),
                0,
                b"new!",
                None,
            )
            .await
            .unwrap();
        assert_eq!(replacement.status, LifecycleOperationStatus::Success);

        let mut output = [0u8; 4];
        reader
            .read_at_lifecycle_file(0, 1, output.len(), BLOCK_SIZE as u32, 0, &mut output)
            .await
            .unwrap();
        assert_eq!(&output, b"new!");
        let stats = reader.posix_path_stats();
        assert_eq!(stats.direct_read_cache_hits, 2);
        assert_eq!(stats.direct_read_cache_misses, 2);
        assert_eq!(stats.direct_read_cache_cold_bypasses, 0);
        assert_eq!(stats.direct_read_cache_invalidations, 1);
        // The invalidating read discards the stale snapshot and uses one
        // standalone range lease for that attempt; snapshot acquisition is
        // accounted separately.
        assert_eq!(stats.direct_read_acquire_rpcs, 1);
        assert_eq!(stats.direct_read_data_maps, 2);

        reader.shutdown().await;
        writer.shutdown().await;
        drop(reader);
        drop(writer);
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
                .read_at_lifecycle_file(0, 1, output.len(), BLOCK_SIZE as u32, 0, &mut output)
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
                .read_at_lifecycle_file(0, 1, output.len(), BLOCK_SIZE as u32, 0, &mut output)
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
    async fn lifecycle_direct_client_does_not_hide_mapping_failure_with_blob() {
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
        // fail. A negotiated direct path must fail closed instead of silently
        // changing the payload transport and its performance semantics.
        client.lifecycle_direct_devices[0] = Some(
            data_dir
                .join("missing-local-lifecycle.pool")
                .display()
                .to_string(),
        );
        let failure = client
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
            .await;
        assert!(matches!(failure, Err(Error::Io)));
        let read = client.clients[0]
            .lifecycle_read(client.context(), 1, range)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.data, b"dir!");
        let stats = client.fabric_path_stats();
        assert_eq!(stats.trusted_direct_write_ops, 1);
        assert_eq!(stats.blob_write_ops, 0);

        client.lifecycle_audits().await.unwrap();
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
        assert!(!events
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
    fn lifecycle_devices_are_aligned_one_to_one_with_servers() {
        assert_eq!(
            parse_lifecycle_devices(1, None, Some("/dev/dax0.0")).unwrap(),
            vec![Some("/dev/dax0.0".to_owned())]
        );
        assert_eq!(
            parse_lifecycle_devices(2, Some("/dev/dax0.0, /dev/dax1.0"), None).unwrap(),
            vec![
                Some("/dev/dax0.0".to_owned()),
                Some("/dev/dax1.0".to_owned())
            ]
        );
        assert!(matches!(
            parse_lifecycle_devices(2, None, Some("/dev/dax0.0")),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            parse_lifecycle_devices(2, Some("/dev/dax0.0"), None),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            parse_lifecycle_devices(2, Some("/dev/dax0.0,/dev/dax1.0"), Some("/dev/dax2.0")),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn lifecycle_direct_shared_region_requires_disjoint_server_partitions() {
        fn session(server: u64, region: FabricRegionId, offset: u64) -> FabricSession {
            FabricSession {
                session_id: server + 1,
                client_owner: 77,
                server_owner: server,
                protocol_version: FABRIC_PROTOCOL_VERSION,
                server_epoch: server,
                kind: FabricKind::Cxl,
                selected_region: Some(region),
                capabilities: FabricCapabilities::SHARED_REGION
                    | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                    | FabricCapabilities::LIFECYCLE_DIRECT_READ,
                region_size: 16 * 1024,
                trusted_local_path: None,
                lease_epoch: server + 9,
                client_partition: None,
                server_partition: Some(FabricPartition {
                    region_id: region,
                    owner: server,
                    offset,
                    length: 8 * 1024,
                }),
                staging_slot_size: 0,
            }
        }

        let region = FabricRegionId::from_u128(42);
        assert!(validate_lifecycle_direct_partitions(&[
            session(10, region, 0),
            session(11, region, 8 * 1024),
        ])
        .is_ok());
        assert!(matches!(
            validate_lifecycle_direct_partitions(&[
                session(10, region, 0),
                session(11, region, 4 * 1024),
            ]),
            Err(Error::Invalid)
        ));
        let mut missing = session(11, region, 8 * 1024);
        missing.server_partition = None;
        assert!(matches!(
            validate_lifecycle_direct_partitions(&[session(10, region, 0), missing]),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn retired_trusted_direct_parser_is_fail_closed_without_environment_mutation() {
        assert!(parse_retired_trusted_direct_final(None).is_ok());
        for value in ["0", "false", "NO", " Off "] {
            assert!(parse_retired_trusted_direct_final(Some(value)).is_ok());
        }
        for value in ["1", "true", "YES", " On "] {
            assert!(matches!(
                parse_retired_trusted_direct_final(Some(value)),
                Err(Error::NotSupported)
            ));
        }
        for value in ["", "enabled", "2"] {
            assert!(matches!(
                parse_retired_trusted_direct_final(Some(value)),
                Err(Error::Invalid)
            ));
        }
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
        let complete_pair = [
            session(
                FabricCapabilities::RPC_BLOB
                    | FabricCapabilities::LIFECYCLE_BLOB
                    | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY,
            ),
            session(
                FabricCapabilities::RPC_BLOB
                    | FabricCapabilities::LIFECYCLE_BLOB
                    | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY,
            ),
        ];
        assert!(
            validate_posix_data_path_sessions(PosixDataPath::Lifecycle, &complete_pair).is_ok()
        );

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
        // Exercise an explicitly unavailable direct path. A negotiated path
        // that later fails to map is intentionally fail-closed.
        client.lifecycle_direct_devices[0] = None;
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
        assert_eq!(posix_stats.lifecycle_metadata_lookup_rpcs, 1);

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
        assert_eq!(server_stats[0].blob_read_ops, 2);
        assert_eq!(server_stats[0].legacy_write_file_block_ops, 0);
        assert_eq!(server_stats[0].legacy_write_fabric_block_ops, 0);
        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.blob_write_ops, 3);
        assert_eq!(client_stats.blob_read_ops, 2);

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
                entry["logical_range"] == format!("0:{LIFECYCLE_SMALL_RANGE}")
                    || entry["logical_range"] == format!("{BLOCK_SIZE}:{LIFECYCLE_SMALL_RANGE}")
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
        assert_eq!(
            first
                .flock(rename_fd, libc::LOCK_EX | libc::LOCK_NB)
                .await
                .unwrap(),
            0
        );
        assert_eq!(first.flock(rename_fd, libc::LOCK_UN).await.unwrap(), 0);
        let mut record_lock = unsafe { std::mem::zeroed::<libc::flock>() };
        record_lock.l_type = libc::F_WRLCK as _;
        record_lock.l_whence = libc::SEEK_SET as _;
        record_lock.l_start = 0;
        record_lock.l_len = 8;
        assert_eq!(
            first
                .fcntl(
                    rename_fd,
                    libc::F_SETLK,
                    (&mut record_lock as *mut libc::flock) as c_long,
                )
                .await
                .unwrap(),
            0
        );
        record_lock.l_type = libc::F_UNLCK as _;
        assert_eq!(
            first
                .fcntl(
                    rename_fd,
                    libc::F_SETLK,
                    (&mut record_lock as *mut libc::flock) as c_long,
                )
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
        let unlink_alias = first.dup(unlink_fd as i32).unwrap();
        assert_eq!(second.unlink_at("/open-unlink").await.unwrap(), 0);

        let mut unlinked_stat = std::mem::MaybeUninit::<libc::stat>::zeroed();
        assert_eq!(
            first
                .fstat_by_fd(unlink_alias, unlinked_stat.as_mut_ptr())
                .await
                .unwrap(),
            0
        );
        let unlinked_stat = unsafe { unlinked_stat.assume_init() };
        assert_eq!(unlinked_stat.st_nlink, 0);
        assert_eq!(
            unlinked_stat.st_ino,
            BadfsClient::posix_inode(0, unlink_file_id).unwrap()
        );
        assert_eq!(
            usize::try_from(unlinked_stat.st_size).unwrap(),
            unlink_initial.len()
        );

        // Closing one numeric descriptor must not release the shared OFD pin.
        assert_eq!(first.close(unlink_fd).await.unwrap(), 0);

        // Every fd-scoped metadata operation must use the stable inode home,
        // not the now-detached path cached by the opener.
        assert_eq!(first.fchmod(unlink_alias, 0o600).await.unwrap(), 0);
        assert_eq!(first.fchown(unlink_alias, 31, 32).await.unwrap(), 0);
        assert_eq!(first.ftruncate(unlink_alias, 8).await.unwrap(), 0);
        let mut changed_stat = std::mem::MaybeUninit::<libc::stat>::zeroed();
        assert_eq!(
            first
                .fstat_by_fd(unlink_alias, changed_stat.as_mut_ptr())
                .await
                .unwrap(),
            0
        );
        let changed_stat = unsafe { changed_stat.assume_init() };
        assert_eq!(changed_stat.st_mode & 0o7777, 0o600);
        assert_eq!((changed_stat.st_uid, changed_stat.st_gid), (31, 32));
        assert_eq!(changed_stat.st_size, 8);

        let mut unlink_read = vec![0xff; unlink_initial.len()];
        assert_eq!(
            first
                .pread_by_fd(unlink_alias, unlink_read.as_mut_ptr(), unlink_read.len(), 0,)
                .await
                .unwrap(),
            8
        );
        assert_eq!(&unlink_read[..8], &unlink_initial[..8]);
        assert_eq!(
            first
                .pwrite_by_fd(unlink_alias, unlink_after.as_ptr(), unlink_after.len(), 0)
                .await
                .unwrap(),
            unlink_after.len() as c_long
        );
        assert_eq!(first.fsync(unlink_alias).await.unwrap(), 0);
        assert_eq!(first.close(unlink_alias).await.unwrap(), 0);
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
        assert!(second.clients[0]
            .read_metadata_by_inode(second.context(), unlink_file_id)
            .await
            .unwrap()
            .is_none());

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

        let metadata_before_fsync = client.clients[0]
            .read_metadata(client.context(), "/partial-write".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata_before_fsync.size, 0);
        assert_eq!(client.fsync(fd).await.unwrap(), 0);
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
        assert_eq!(
            first.clients[0]
                .read_metadata(first.context(), "/shared".to_owned())
                .await
                .unwrap()
                .unwrap()
                .size,
            0
        );
        let (first_sync, second_sync) =
            tokio::join!(first.fsync(first_fd), second.fsync(second_fd));
        assert_eq!(first_sync.unwrap(), 0);
        assert_eq!(second_sync.unwrap(), 0);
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
                .syscall(libc::SYS_sync as c_long, 0, 0, 0, 0, 0, 0)
                .await
                .unwrap(),
            0
        );
        let dispositions = client.syscall_disposition_summary();
        let sync = dispositions
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_sync as c_long)
            .unwrap();
        assert_eq!(sync.handled, 1);
        assert_eq!(sync.forbidden_badfs_forward, 0);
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
    async fn badfs_owned_syscalls_are_rejected_without_kernel_forward() {
        use std::ffi::CString;

        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        let path = CString::new("/contract/forward-gate").unwrap();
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

        let owned_error = client
            .syscall(
                libc::SYS_fcntl as c_long,
                fd,
                libc::F_GETOWN as c_long,
                0,
                0,
                0,
                0,
            )
            .await
            .unwrap_err();
        assert!(matches!(owned_error, Error::NotSupported));

        let kernel_error = client
            .syscall(
                libc::SYS_fcntl as c_long,
                libc::STDIN_FILENO as c_long,
                libc::F_GETOWN as c_long,
                0,
                0,
                0,
                0,
            )
            .await
            .unwrap_err();
        assert!(matches!(kernel_error, Error::ForwardToKernel));

        let ioctl_error = client
            .syscall(libc::SYS_ioctl as c_long, fd, 0, 0, 0, 0, 0)
            .await
            .unwrap_err();
        assert!(matches!(ioctl_error, Error::Errno(code) if code == libc::ENOTTY));

        let kernel_ioctl = client
            .syscall(
                libc::SYS_ioctl as c_long,
                libc::STDIN_FILENO as c_long,
                0,
                0,
                0,
                0,
                0,
            )
            .await
            .unwrap_err();
        assert!(matches!(kernel_ioctl, Error::ForwardToKernel));

        let unsupported_path = CString::new("/contract/device-node").unwrap();
        let path_error = client
            .syscall(
                libc::SYS_mknodat as c_long,
                libc::AT_FDCWD as c_long,
                unsupported_path.as_ptr() as c_long,
                0o600,
                0,
                0,
                0,
            )
            .await
            .unwrap_err();
        assert!(matches!(path_error, Error::NotSupported));

        let sync_error = client
            .syscall(libc::SYS_sync as c_long, 0, 0, 0, 0, 0, 0)
            .await
            .unwrap_err();
        assert!(matches!(sync_error, Error::NotSupported));

        let summary = client.syscall_disposition_summary();
        assert_eq!(summary.totals.forbidden_badfs_forward, 0);
        assert_eq!(summary.totals.rejected, 4);
        assert_eq!(summary.totals.non_badfs_forward, 2);
        let fcntl = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_fcntl as c_long)
            .unwrap();
        assert_eq!(fcntl.rejected, 1);
        assert_eq!(fcntl.forbidden_badfs_forward, 0);
        assert_eq!(fcntl.non_badfs_forward, 1);
        let ioctl = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_ioctl as c_long)
            .unwrap();
        assert_eq!(ioctl.rejected, 1);
        assert_eq!(ioctl.non_badfs_forward, 1);
        assert_eq!(ioctl.forbidden_badfs_forward, 0);
        let mknodat = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_mknodat as c_long)
            .unwrap();
        assert_eq!(mknodat.rejected, 1);
        assert_eq!(mknodat.forbidden_badfs_forward, 0);
        let sync = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_sync as c_long)
            .unwrap();
        assert_eq!(sync.name, "sync");
        assert_eq!(sync.rejected, 1);
        assert_eq!(sync.forbidden_badfs_forward, 0);

        client
            .syscall(libc::SYS_close as c_long, fd, 0, 0, 0, 0, 0)
            .await
            .unwrap();
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn ordinary_legacy_blob_dispatch_never_counts_as_direct() {
        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        let fd = client
            .open_at("/legacy-blob", libc::O_CREAT | libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let payload = b"blob";
        assert_eq!(
            client
                .write_by_fd(fd, payload.as_ptr(), payload.len())
                .await
                .unwrap(),
            payload.len() as c_long
        );
        let mut observed = [0u8; 4];
        assert_eq!(
            client
                .pread_by_fd(fd, observed.as_mut_ptr(), observed.len(), 0)
                .await
                .unwrap(),
            observed.len() as c_long
        );
        assert_eq!(&observed, payload);

        let client_stats = client.fabric_path_stats();
        assert_eq!(client_stats.blob_write_ops, 1);
        assert_eq!(client_stats.blob_write_bytes, payload.len() as u64);
        assert_eq!(client_stats.blob_read_ops, 1);
        assert_eq!(client_stats.blob_read_bytes, payload.len() as u64);
        assert_eq!(client_stats.trusted_direct_write_ops, 0);
        assert_eq!(client_stats.trusted_direct_write_bytes, 0);
        assert_eq!(client_stats.trusted_direct_read_ops, 0);
        assert_eq!(client_stats.trusted_direct_read_bytes, 0);

        let server_stats = client.fabric_server_stats().await.unwrap();
        assert_eq!(server_stats.len(), 1);
        assert_eq!(server_stats[0].blob_write_ops, 1);
        assert_eq!(server_stats[0].blob_read_ops, 1);
        assert_eq!(server_stats[0].trusted_direct_write_ops, 0);
        assert_eq!(server_stats[0].trusted_direct_write_bytes, 0);
        assert_eq!(server_stats[0].trusted_direct_read_ops, 0);
        assert_eq!(server_stats[0].trusted_direct_read_bytes, 0);

        assert_eq!(client.close(fd).await.unwrap(), 0);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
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
    async fn canonicalize_badfs_path_resolves_components_and_symlinks() {
        use std::ffi::CString;

        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        for path in ["/contract/a", "/contract/a/b"] {
            let path = CString::new(path).unwrap();
            client
                .syscall(
                    libc::SYS_mkdirat as c_long,
                    libc::AT_FDCWD as c_long,
                    path.as_ptr() as c_long,
                    0o755,
                    0,
                    0,
                    0,
                )
                .await
                .unwrap();
        }
        let target = CString::new("a/b").unwrap();
        let link = CString::new("/contract/link").unwrap();
        client
            .syscall(
                libc::SYS_symlinkat as c_long,
                target.as_ptr() as c_long,
                libc::AT_FDCWD as c_long,
                link.as_ptr() as c_long,
                0,
                0,
                0,
            )
            .await
            .unwrap();

        assert_eq!(
            client
                .canonicalize_badfs_path("/contract/a/./b")
                .await
                .unwrap(),
            "/contract/a/b"
        );
        assert_eq!(
            client
                .canonicalize_badfs_path("/contract/link/..")
                .await
                .unwrap(),
            "/contract/a"
        );
        assert!(matches!(
            client.canonicalize_badfs_path("/contract/missing").await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            client.canonicalize_badfs_path("/outside").await,
            Err(Error::ForwardToKernel)
        ));
        assert_eq!(client.posix_path_stats().realpath_ops, 3);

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

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    #[test]
    fn names_legacy_path_syscalls_in_measurement_output() {
        assert_eq!(
            BadfsClient::syscall_name(libc::SYS_fstat as c_long),
            "fstat"
        );
        assert_eq!(
            BadfsClient::syscall_name(libc::SYS_access as c_long),
            "access"
        );
        assert_eq!(
            BadfsClient::syscall_name(libc::SYS_mkdir as c_long),
            "mkdir"
        );
        assert_eq!(
            BadfsClient::syscall_name(libc::SYS_rmdir as c_long),
            "rmdir"
        );
        assert_eq!(
            BadfsClient::syscall_name(libc::SYS_unlink as c_long),
            "unlink"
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
    fn direct_trace_console_line_is_parseable() {
        let json = serde_json::json!({"op_id": 9, "offset": 4096, "length": 4096});
        let line = prefixed_trace_line("BADFS_DIRECT_MAP_TRACE_JSON", &json).unwrap();
        assert!(line.starts_with("BADFS_DIRECT_MAP_TRACE_JSON "));
        serde_json::from_str::<serde_json::Value>(line.split_once(' ').unwrap().1).unwrap();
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
