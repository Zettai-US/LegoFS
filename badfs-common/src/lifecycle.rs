//! Crash-recoverable candidate-extent lifecycle.
//!
//! Blob payloads remain the compatibility baseline. The optional direct-write
//! path exposes only an exact unpublished backend extent after the same
//! reserve/prepare contract. Direct reads expose only an immutable published
//! generation under a read lease; no whole-pool mapping is returned.

use crate::backend::{atomic_write, fsync_file, BackendDirectMapping, BlockBackend};
use crate::data::data::BLOCK_SIZE;
use crate::error::Error;
use crate::fabric::{fabric_checksum, FabricRegionId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::TryInto;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

const LIFECYCLE_MAGIC: [u8; 8] = *b"BDFSLFC1";
const LIFECYCLE_VERSION_V1: u16 = 1;
const LIFECYCLE_VERSION: u16 = 2;
const MAX_OPERATION_ID_GRANT: u32 = 65_536;
const MAX_READ_RELEASE_TOMBSTONES: usize = 65_536;
pub const LIFECYCLE_RECOVERY_OWNER: u64 = u64::MAX;
const PROCESS_EXIT_CODE: i32 = 73;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum ExtentLifecycleState {
    Free,
    Reserved,
    Prepared,
    Writing,
    Committed,
    Published,
    Retired,
    Quarantined,
}

impl ExtentLifecycleState {
    fn is_candidate(self) -> bool {
        matches!(
            self,
            Self::Reserved | Self::Prepared | Self::Writing | Self::Committed
        )
    }

    fn as_trace(self) -> &'static str {
        match self {
            Self::Free => "Free",
            Self::Reserved => "Reserved",
            Self::Prepared => "Prepared",
            Self::Writing => "Writing",
            Self::Committed => "Committed",
            Self::Published => "Published",
            Self::Retired => "Retired",
            Self::Quarantined => "Quarantined",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleOperationStatus {
    Unknown,
    Pending,
    Success,
    Conflict,
    Eio,
    Stale,
    NotFound,
    Retry,
}

impl LifecycleOperationStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Success | Self::Conflict | Self::Eio | Self::Stale | Self::NotFound
        )
    }

    fn as_trace(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Pending => "pending",
            Self::Success => "success",
            Self::Conflict => "conflict",
            Self::Eio => "eio",
            Self::Stale => "stale",
            Self::NotFound => "not_found",
            Self::Retry => "retry",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleFailpoint {
    AfterAllocateBeforeReserveRecord,
    AfterReserve,
    AfterPrepare,
    AfterStoreBeforeCommit,
    PersistEio,
    AfterPersistBeforeCommit,
    AfterCommitBeforePublish,
    AfterPublishBeforeReply,
    RevokeInFlight,
}

impl LifecycleFailpoint {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AfterAllocateBeforeReserveRecord => "layout_after_alloc",
            Self::AfterReserve => "after_reserve",
            Self::AfterPrepare => "after_prepare",
            Self::AfterStoreBeforeCommit => "store_before_commit",
            Self::PersistEio => "persist_eio",
            Self::AfterPersistBeforeCommit => "persist_before_commit",
            Self::AfterCommitBeforePublish => "commit_before_publish",
            Self::AfterPublishBeforeReply => "publish_before_reply",
            Self::RevokeInFlight => "revoke_in_flight",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleFaultAction {
    Eio,
    ProcessExit,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleFailpointSpec {
    pub point: LifecycleFailpoint,
    pub action: LifecycleFaultAction,
    pub seed: u64,
    pub trigger_at: u32,
    pub trigger_limit: u32,
}

impl LifecycleFailpointSpec {
    pub fn crash(point: LifecycleFailpoint, seed: u64) -> Self {
        Self {
            point,
            action: LifecycleFaultAction::ProcessExit,
            seed,
            trigger_at: 1,
            trigger_limit: 1,
        }
    }

    pub fn eio(point: LifecycleFailpoint, seed: u64) -> Self {
        Self {
            point,
            action: LifecycleFaultAction::Eio,
            seed,
            trigger_at: 1,
            trigger_limit: 1,
        }
    }

    fn valid(&self) -> bool {
        self.seed != 0 && self.trigger_at != 0 && self.trigger_limit != 0
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LogicalRange {
    pub start: u64,
    pub length: u32,
}

impl LogicalRange {
    pub fn new(start: u64, length: u32) -> Result<Self, Error> {
        let range = Self { start, length };
        range.validate()?;
        Ok(range)
    }

    fn validate(self) -> Result<(), Error> {
        if self.length == 0 || self.length as usize > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        self.start
            .checked_add(u64::from(self.length))
            .ok_or(Error::Invalid)?;
        Ok(())
    }

    fn overlaps(self, other: Self) -> bool {
        let self_end = self.start + u64::from(self.length);
        let other_end = other.start + u64::from(other.length);
        self.start < other_end && other.start < self_end
    }

    fn as_trace(self) -> String {
        format!("{}:{}", self.start, self.length)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReserveRequest {
    pub op_id: u64,
    pub owner: u64,
    pub file_id: u64,
    pub range: LogicalRange,
    pub precondition: LifecycleWritePrecondition,
    pub failpoint: Option<LifecycleFailpointSpec>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleWritePrecondition {
    LayoutEpoch(u64),
    RangeGeneration(u64),
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleOperationIdGrant {
    pub owner: u64,
    pub first: u64,
    pub count: u32,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleLease {
    pub op_id: u64,
    pub owner: u64,
    pub file_id: u64,
    pub range: LogicalRange,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub lease_epoch: u64,
    pub prepared_layout_epoch: u64,
}

/// Wire-safe description of one unpublished lifecycle candidate mapping.
///
/// The stable region ID is the only cross-host identity. `mapping_offset` and
/// `mapping_length` cover the exact physical pages owned by this candidate;
/// `data_length` bounds the logical bytes the client may access inside them.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleDirectGrant {
    pub lease: LifecycleLease,
    pub region_id: FabricRegionId,
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_length: u32,
}

/// Identity of one server-authoritative read lease over an immutable
/// published lifecycle generation.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadLease {
    pub read_lease_id: u64,
    pub owner: u64,
    pub server_epoch: u64,
    pub file_id: u64,
    pub range: LogicalRange,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub layout_epoch: u64,
}

/// Wire-safe read-only mapping description. No device path crosses the wire;
/// the client must independently resolve `region_id` to its local device.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadGrant {
    pub lease: LifecycleReadLease,
    pub region_id: FabricRegionId,
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_length: u32,
    pub checksum: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleReadLeaseStatus {
    Active,
    Retired,
    Released,
    Stale,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadValidation {
    pub lease: LifecycleReadLease,
    pub status: LifecycleReadLeaseStatus,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadRelease {
    pub lease: LifecycleReadLease,
    /// True only for the transition from active to released. Replays are
    /// accepted but return false so path counters cannot double count bytes.
    pub first_release: bool,
    pub completed: bool,
    pub data_length: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleOperationResult {
    pub op_id: u64,
    pub owner: u64,
    pub file_id: u64,
    pub range: LogicalRange,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub lease_epoch: u64,
    pub layout_epoch: u64,
    pub status: LifecycleOperationStatus,
    pub checksum: u64,
    pub error: String,
}

impl LifecycleOperationResult {
    pub fn lease(&self) -> Option<LifecycleLease> {
        (self.extent_id != 0).then_some(LifecycleLease {
            op_id: self.op_id,
            owner: self.owner,
            file_id: self.file_id,
            range: self.range,
            extent_id: self.extent_id,
            extent_generation: self.extent_generation,
            lease_epoch: self.lease_epoch,
            prepared_layout_epoch: self.layout_epoch,
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadResult {
    pub file_id: u64,
    pub range: LogicalRange,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub layout_epoch: u64,
    pub checksum: u64,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleAudit {
    pub server_epoch: u64,
    pub layout_epoch: u64,
    pub namespace_epoch: u64,
    pub metadata_lsn: u64,
    pub extent_states: BTreeMap<u64, ExtentLifecycleState>,
    pub published_ranges: usize,
    pub pending_operations: usize,
    pub quarantined_extents: usize,
    pub reusable_extents: usize,
    pub backend_live_extents: usize,
    pub active_read_leases: usize,
    pub direct_mapped_extents: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleFileInfo {
    pub file_id: u64,
    pub name: String,
    pub exists: bool,
    pub namespace_epoch: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleNamespaceEntry {
    pub file_id: u64,
    pub name: String,
    pub size: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct FileRecord {
    name: String,
    exists: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct ExtentRecord {
    state: ExtentLifecycleState,
    generation: u64,
    owner: u64,
    lease_epoch: u64,
    file_id: u64,
    range: LogicalRange,
    op_id: u64,
    committed: bool,
    persisted: bool,
    published: bool,
    live_lease: bool,
    fenced: bool,
    #[serde(default)]
    direct_mapped: bool,
    checksum: u64,
}

impl ExtentRecord {
    fn free(generation: u64, lease_epoch: u64) -> Self {
        Self {
            state: ExtentLifecycleState::Free,
            generation,
            owner: 0,
            lease_epoch,
            file_id: 0,
            range: LogicalRange {
                start: 0,
                length: 1,
            },
            op_id: 0,
            committed: false,
            persisted: false,
            published: false,
            live_lease: false,
            fenced: true,
            direct_mapped: false,
            checksum: 0,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct LayoutRecord {
    extent_id: u64,
    generation: u64,
    layout_epoch: u64,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
struct FaultCounter {
    seen: u32,
    fired: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct LifecycleDurableState {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    next_operation_id: u64,
    metadata_lsn: u64,
    files: BTreeMap<u64, FileRecord>,
    extents: BTreeMap<u64, ExtentRecord>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecord>,
    operations: BTreeMap<u64, LifecycleOperationResult>,
    reusable: BTreeSet<u64>,
    fault_counters: BTreeMap<String, FaultCounter>,
}

impl Default for LifecycleDurableState {
    fn default() -> Self {
        Self {
            server_epoch: 0,
            layout_epoch: 1,
            namespace_epoch: 1,
            next_extent_id: 1,
            next_operation_id: 1,
            metadata_lsn: 0,
            files: BTreeMap::new(),
            extents: BTreeMap::new(),
            layouts: BTreeMap::new(),
            operations: BTreeMap::new(),
            reusable: BTreeSet::new(),
            fault_counters: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct LifecycleDurableStateV1 {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    files: BTreeMap<u64, FileRecord>,
    extents: BTreeMap<u64, ExtentRecord>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecord>,
    operations: BTreeMap<u64, LifecycleOperationResult>,
    reusable: BTreeSet<u64>,
    fault_counters: BTreeMap<String, FaultCounter>,
}

impl From<LifecycleDurableStateV1> for LifecycleDurableState {
    fn from(old: LifecycleDurableStateV1) -> Self {
        let next_operation_id = old
            .operations
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .saturating_add(1)
            .max(1);
        Self {
            server_epoch: old.server_epoch,
            layout_epoch: old.layout_epoch,
            namespace_epoch: old.namespace_epoch,
            next_extent_id: old.next_extent_id,
            next_operation_id,
            metadata_lsn: 0,
            files: old.files,
            extents: old.extents,
            layouts: old.layouts,
            operations: old.operations,
            reusable: old.reusable,
            fault_counters: old.fault_counters,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelope {
    magic: [u8; 8],
    version: u16,
    state: LifecycleDurableState,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV1 {
    magic: [u8; 8],
    version: u16,
    state: LifecycleDurableStateV1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LifecycleTraceEvent {
    pub schema_version: String,
    pub run_id: String,
    pub seq: u64,
    /// Legacy field name retained for trace compatibility. This is the same
    /// process-local append sequence as `seq`, not a wall-clock timestamp.
    pub monotonic_ns: u64,
    pub actor: String,
    pub host: String,
    pub pid: u32,
    pub op_id: u64,
    pub file_id: u64,
    pub logical_range: String,
    pub layout_epoch: u64,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub owner: u64,
    /// POSIX client owner that requested a direct read; zero for other events.
    #[serde(default)]
    pub request_owner: u64,
    /// Exact server-issued direct-read lease; zero for other events.
    #[serde(default)]
    pub read_lease_id: u64,
    /// Candidate operation IDs observed together while holding the durable
    /// lifecycle-state mutex. Populated only when the event needs a sound
    /// concurrency witness; empty in older traces and unrelated events.
    #[serde(default)]
    pub active_candidate_op_ids: Vec<u64>,
    /// Direct-read lease IDs observed together while holding the read-lease
    /// registry mutex. Populated only when the event needs a sound
    /// concurrency witness; empty in older traces and unrelated events.
    #[serde(default)]
    pub active_read_lease_ids: Vec<u64>,
    pub lease_id: String,
    pub lease_epoch: u64,
    pub state_from: String,
    pub state_to: String,
    pub wal_lsn: u64,
    pub snapshot_lsn: u64,
    pub fault_point: String,
    pub fault_seed: u64,
    pub fault_trigger_limit: u32,
    pub result: String,
    pub error: String,
    pub checksum: String,
    pub persist_state: String,
    pub committed: bool,
    pub published: bool,
    pub fenced: bool,
    /// Exact backend byte range associated with a direct operation.
    #[serde(default)]
    pub mapping_offset: u64,
    /// Length of the exact backend byte range associated with a direct operation.
    #[serde(default)]
    pub mapping_length: u64,
    pub event: String,
}

#[derive(Clone, Copy, Default)]
struct LifecycleTraceReadIdentity {
    request_owner: u64,
    read_lease_id: u64,
}

#[derive(Clone, Default)]
struct LifecycleTraceConcurrencySnapshot {
    active_candidate_op_ids: Vec<u64>,
    active_read_lease_ids: Vec<u64>,
}

#[derive(Clone, Copy, Default)]
struct LifecycleTracePhysicalRange {
    mapping_offset: u64,
    mapping_length: u64,
}

struct TraceInner {
    file: File,
    next_seq: u64,
}

struct LifecycleTrace {
    run_id: String,
    host: String,
    stdout: bool,
    inner: Mutex<TraceInner>,
}

impl LifecycleTrace {
    fn open(path: &Path, run_id: String) -> std::io::Result<Self> {
        let stdout = std::env::var("BADFS_LIFECYCLE_TRACE_STDOUT").as_deref() == Ok("1");
        Self::open_with_stdout(path, run_id, stdout)
    }

    fn open_with_stdout(path: &Path, run_id: String, stdout: bool) -> std::io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut next_seq = 1;
        if path.exists() {
            let reader = BufReader::new(File::open(path)?);
            for line in reader.lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<LifecycleTraceEvent>(&line) {
                    next_seq = next_seq.max(event.seq.saturating_add(1));
                }
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            run_id,
            host: std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_owned()),
            stdout,
            inner: Mutex::new(TraceInner { file, next_seq }),
        })
    }

    fn emit(&self, mut event: LifecycleTraceEvent) -> Result<(), Error> {
        let mut inner = self.inner.lock().map_err(|_| Error::Io)?;
        event.seq = inner.next_seq;
        event.monotonic_ns = inner.next_seq;
        event.run_id = self.run_id.clone();
        event.host = self.host.clone();
        inner.next_seq = inner.next_seq.saturating_add(1);
        let encoded = serde_json::to_vec(&event).map_err(|_| Error::Io)?;
        inner.file.write_all(&encoded).map_err(|_| Error::Io)?;
        inner.file.write_all(b"\n").map_err(|_| Error::Io)?;
        inner.file.flush().map_err(|_| Error::Io)?;
        fsync_file(&inner.file).map_err(|_| Error::Io)?;
        if self.stdout {
            let encoded = std::str::from_utf8(&encoded).map_err(|_| Error::Io)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout, "BADFS_LIFECYCLE_TRACE_JSON {encoded}").map_err(|_| Error::Io)?;
            stdout.flush().map_err(|_| Error::Io)?;
        }
        Ok(())
    }
}

/// Authoritative lifecycle store. State changes remain serialized; direct
/// mappings cover only prepared unpublished candidates, and lock splitting is
/// a post-correctness optimization.
pub struct LifecycleStore {
    backend: Arc<dyn BlockBackend>,
    max_extents: Option<usize>,
    direct_grants: Mutex<BTreeMap<(u64, u64, u64, u64, u64), BackendDirectMapping>>,
    read_leases: Mutex<ReadLeaseRegistry>,
    next_read_lease_id: std::sync::atomic::AtomicU64,
    destructive_files: Mutex<BTreeSet<u64>>,
    state_path: PathBuf,
    state: Mutex<LifecycleDurableState>,
    trace: LifecycleTrace,
    allow_process_exit: bool,
    healthy: AtomicBool,
}

#[derive(Default)]
struct ReadLeaseRegistry {
    active: BTreeMap<u64, LifecycleReadLease>,
    released: BTreeMap<u64, (LifecycleReadLease, bool)>,
}

impl LifecycleStore {
    pub fn open<P: AsRef<Path>, Q: AsRef<Path>>(
        backend: Arc<dyn BlockBackend>,
        state_path: P,
        trace_path: Q,
        run_id: impl Into<String>,
        allow_process_exit: bool,
    ) -> Result<Self, Error> {
        Self::open_with_extent_limit(
            backend,
            state_path,
            trace_path,
            run_id,
            allow_process_exit,
            None,
        )
    }

    pub fn open_bounded<P: AsRef<Path>, Q: AsRef<Path>>(
        backend: Arc<dyn BlockBackend>,
        state_path: P,
        trace_path: Q,
        run_id: impl Into<String>,
        allow_process_exit: bool,
        max_extents: usize,
    ) -> Result<Self, Error> {
        if max_extents == 0 {
            return Err(Error::Invalid);
        }
        Self::open_with_extent_limit(
            backend,
            state_path,
            trace_path,
            run_id,
            allow_process_exit,
            Some(max_extents),
        )
    }

    fn open_with_extent_limit<P: AsRef<Path>, Q: AsRef<Path>>(
        backend: Arc<dyn BlockBackend>,
        state_path: P,
        trace_path: Q,
        run_id: impl Into<String>,
        allow_process_exit: bool,
        max_extents: Option<usize>,
    ) -> Result<Self, Error> {
        let state_path = state_path.as_ref().to_path_buf();
        if let Some(parent) = state_path.parent() {
            std::fs::create_dir_all(parent).map_err(|_| Error::Io)?;
        }
        let trace =
            LifecycleTrace::open(trace_path.as_ref(), run_id.into()).map_err(|_| Error::Io)?;
        let mut state = Self::load_state(&state_path)?;
        let operation_floor = state
            .operations
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(Error::NoSpace)?
            .max(1);
        state.next_operation_id = state.next_operation_id.max(operation_floor);
        if matches!(max_extents, Some(max) if state.extents.len() > max) {
            return Err(Error::Io);
        }
        let old_epoch = state.server_epoch;
        state.server_epoch = state.server_epoch.saturating_add(1).max(1);

        let backend_ids: BTreeSet<u64> = backend.live_window_ids().into_iter().collect();
        let mut recovery_events = Vec::new();
        let extent_ids: Vec<u64> = state.extents.keys().copied().collect();
        for extent_id in extent_ids {
            let present = backend_ids.contains(&extent_id);
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            let mut new = old.clone();
            let event = match old.state {
                ExtentLifecycleState::Free => None,
                ExtentLifecycleState::Reserved
                | ExtentLifecycleState::Prepared
                | ExtentLifecycleState::Writing => {
                    if present {
                        backend.recover_window(extent_id)?;
                    }
                    new.state = ExtentLifecycleState::Quarantined;
                    new.live_lease = false;
                    new.published = false;
                    new.fenced = false;
                    if let Some(operation) = state.operations.get_mut(&new.op_id) {
                        operation.status = LifecycleOperationStatus::Eio;
                        operation.error = "uncertain_after_restart".to_owned();
                    }
                    Some("restart_quarantine")
                }
                ExtentLifecycleState::Committed if old.persisted => {
                    if !present {
                        return Err(Error::Io);
                    }
                    backend.recover_window(extent_id)?;
                    new.live_lease = false;
                    Some("restart_preserve_committed")
                }
                ExtentLifecycleState::Committed => {
                    if present {
                        backend.recover_window(extent_id)?;
                    }
                    new.state = ExtentLifecycleState::Quarantined;
                    new.live_lease = false;
                    new.published = false;
                    new.fenced = false;
                    if let Some(operation) = state.operations.get_mut(&new.op_id) {
                        operation.status = LifecycleOperationStatus::Eio;
                        operation.error = "unpersisted_after_restart".to_owned();
                    }
                    Some("restart_quarantine")
                }
                ExtentLifecycleState::Published | ExtentLifecycleState::Retired => {
                    if !present {
                        return Err(Error::Io);
                    }
                    backend.recover_window(extent_id)?;
                    None
                }
                ExtentLifecycleState::Quarantined => {
                    if present {
                        backend.recover_window(extent_id)?;
                        None
                    } else if old.fenced {
                        new = ExtentRecord::free(old.generation, old.lease_epoch);
                        state.reusable.insert(extent_id);
                        Some("restart_finish_reclaim")
                    } else {
                        None
                    }
                }
            };
            state.extents.insert(extent_id, new.clone());
            if let Some(event) = event {
                recovery_events.push((event, extent_id, old, new));
            }
        }

        let state_ids: BTreeSet<u64> = state
            .extents
            .iter()
            .filter_map(|(id, extent)| (extent.state != ExtentLifecycleState::Free).then_some(*id))
            .collect();
        for orphan in backend_ids.difference(&state_ids) {
            backend.release_checked(*orphan)?;
        }
        Self::validate_state(&state)?;
        Self::persist_state_path(&state_path, &state)?;

        let store = Self {
            backend,
            max_extents,
            direct_grants: Mutex::new(BTreeMap::new()),
            read_leases: Mutex::new(ReadLeaseRegistry::default()),
            next_read_lease_id: std::sync::atomic::AtomicU64::new(1),
            destructive_files: Mutex::new(BTreeSet::new()),
            state_path,
            state: Mutex::new(state),
            trace,
            allow_process_exit,
            healthy: AtomicBool::new(true),
        };
        for (event, extent_id, old, new) in recovery_events {
            store.emit_transition(
                event,
                &old,
                &new,
                extent_id,
                "server_restart",
                LifecycleOperationStatus::Retry,
                "",
                None,
            )?;
        }
        store.emit_anchor(
            0,
            0,
            LogicalRange {
                start: 0,
                length: 1,
            },
            "server_restart",
            "server_restart",
            LifecycleOperationStatus::Success,
            &format!("server_epoch:{}->{}", old_epoch, store.server_epoch()),
            None,
        )?;
        Ok(store)
    }

    fn load_state(path: &Path) -> Result<LifecycleDurableState, Error> {
        if !path.exists() {
            return Ok(LifecycleDurableState::default());
        }
        let bytes = std::fs::read(path).map_err(|_| Error::Io)?;
        if bytes.len() < LIFECYCLE_MAGIC.len() + std::mem::size_of::<u16>()
            || bytes[..LIFECYCLE_MAGIC.len()] != LIFECYCLE_MAGIC
        {
            return Err(Error::Io);
        }
        let version_offset = LIFECYCLE_MAGIC.len();
        let version = u16::from_le_bytes(
            bytes[version_offset..version_offset + std::mem::size_of::<u16>()]
                .try_into()
                .map_err(|_| Error::Io)?,
        );
        match version {
            LIFECYCLE_VERSION_V1 => {
                let envelope: LifecycleEnvelopeV1 =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC || envelope.version != LIFECYCLE_VERSION_V1 {
                    return Err(Error::Io);
                }
                Ok(envelope.state.into())
            }
            LIFECYCLE_VERSION => {
                let envelope: LifecycleEnvelope =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC || envelope.version != LIFECYCLE_VERSION {
                    return Err(Error::Io);
                }
                Ok(envelope.state)
            }
            _ => Err(Error::Io),
        }
    }

    fn persist_state_path(path: &Path, state: &LifecycleDurableState) -> Result<(), Error> {
        let envelope = LifecycleEnvelope {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION,
            state: state.clone(),
        };
        let bytes = bincode::serialize(&envelope).map_err(|_| Error::Io)?;
        atomic_write(path, &bytes).map_err(|_| Error::Io)
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, LifecycleDurableState>, Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        self.state.lock().map_err(|_| Error::Io)
    }

    fn persist_locked(&self, state: &LifecycleDurableState) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let result = Self::validate_state(state)
            .and_then(|()| Self::persist_state_path(&self.state_path, state));
        if result.is_err() {
            // The in-memory mutation may be newer than the last durable cut.
            // Refuse every later request in this process and recover from the
            // atomically replaced state file after restart.
            self.healthy.store(false, Ordering::Release);
        }
        result
    }

    pub fn server_epoch(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.server_epoch)
            .unwrap_or(0)
    }

    pub fn layout_epoch(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.layout_epoch)
            .unwrap_or(0)
    }

    pub fn grant_operation_ids(
        &self,
        owner: u64,
        count: u32,
    ) -> Result<LifecycleOperationIdGrant, Error> {
        if owner == 0 || count == 0 || count > MAX_OPERATION_ID_GRANT {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let first = state.next_operation_id.max(1);
        let next = first.checked_add(u64::from(count)).ok_or(Error::NoSpace)?;
        state.next_operation_id = next;
        self.persist_locked(&state)?;
        Ok(LifecycleOperationIdGrant {
            owner,
            first,
            count,
        })
    }

    pub fn range_generation(&self, file_id: u64, range: LogicalRange) -> Result<u64, Error> {
        range.validate()?;
        let state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        Ok(state
            .layouts
            .get(&(file_id, range))
            .map(|layout| layout.generation)
            .unwrap_or(0))
    }

    pub fn ensure_file(&self, file_id: u64, name: impl Into<String>) -> Result<(), Error> {
        if file_id == 0 {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        if let Some(file) = state.files.get(&file_id) {
            return if file.exists {
                Ok(())
            } else {
                Err(Error::NotFound)
            };
        }
        state.files.insert(
            file_id,
            FileRecord {
                name: name.into(),
                exists: true,
            },
        );
        self.persist_locked(&state)
    }

    pub fn file_info(&self, file_id: u64) -> Result<LifecycleFileInfo, Error> {
        let state = self.lock_state()?;
        let file = state.files.get(&file_id).ok_or(Error::NotFound)?;
        Ok(LifecycleFileInfo {
            file_id,
            name: file.name.clone(),
            exists: file.exists,
            namespace_epoch: state.namespace_epoch,
        })
    }

    pub fn published_prefix_covers(&self, file_id: u64, size: u64) -> Result<bool, Error> {
        if size == 0 {
            return Ok(true);
        }
        let state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Ok(false);
        }
        let mut covered_until = 0u64;
        while covered_until < size {
            let mut advanced = false;
            for ((candidate, range), layout) in &state.layouts {
                if *candidate != file_id {
                    continue;
                }
                let range_end = range
                    .start
                    .checked_add(u64::from(range.length))
                    .ok_or(Error::Invalid)?;
                if range.start > covered_until || range_end <= covered_until {
                    continue;
                }
                let Some(extent) = state.extents.get(&layout.extent_id) else {
                    return Ok(false);
                };
                if extent.state != ExtentLifecycleState::Published
                    || !extent.committed
                    || !extent.persisted
                    || !extent.published
                    || extent.generation != layout.generation
                {
                    return Ok(false);
                }
                covered_until = covered_until.max(range_end).min(size);
                advanced = true;
                break;
            }
            if !advanced {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn audit(&self) -> Result<LifecycleAudit, Error> {
        let state = self.lock_state()?;
        let active_read_leases = self.read_leases.lock().map_err(|_| Error::Io)?.active.len();
        Ok(LifecycleAudit {
            server_epoch: state.server_epoch,
            layout_epoch: state.layout_epoch,
            namespace_epoch: state.namespace_epoch,
            metadata_lsn: state.metadata_lsn,
            extent_states: state
                .extents
                .iter()
                .map(|(id, extent)| (*id, extent.state))
                .collect(),
            published_ranges: state.layouts.len(),
            pending_operations: state
                .operations
                .values()
                .filter(|operation| operation.status == LifecycleOperationStatus::Pending)
                .count(),
            quarantined_extents: state
                .extents
                .values()
                .filter(|extent| extent.state == ExtentLifecycleState::Quarantined)
                .count(),
            reusable_extents: state.reusable.len(),
            backend_live_extents: self.backend.live_window_ids().len(),
            active_read_leases,
            direct_mapped_extents: state
                .extents
                .values()
                .filter(|extent| extent.direct_mapped)
                .count(),
        })
    }
}

impl LifecycleStore {
    fn validate_state(state: &LifecycleDurableState) -> Result<(), Error> {
        let operation_id_boundary_invalid = match state.operations.keys().next_back() {
            Some(op_id) => *op_id >= state.next_operation_id,
            None => false,
        };
        if state.next_operation_id == 0 || operation_id_boundary_invalid {
            return Err(Error::Io);
        }
        let candidates: Vec<&ExtentRecord> = state
            .extents
            .values()
            .filter(|extent| extent.state.is_candidate())
            .collect();
        for (index, extent) in candidates.iter().enumerate() {
            if extent.owner == 0 || extent.op_id == 0 || extent.file_id == 0 {
                return Err(Error::Io);
            }
            // Blob Writing retains a live server-mediated lease. A sealed
            // lifecycle-direct Writing candidate has already been unmapped by
            // the trusted client and records that software fence instead.
            if extent.state != ExtentLifecycleState::Committed
                && !extent.live_lease
                && !(extent.state == ExtentLifecycleState::Writing && extent.fenced)
            {
                return Err(Error::Io);
            }
            if extent.published {
                return Err(Error::Io);
            }
            for other in candidates.iter().skip(index + 1) {
                if extent.file_id == other.file_id && extent.range.overlaps(other.range) {
                    return Err(Error::Io);
                }
            }
        }

        for (extent_id, extent) in &state.extents {
            match extent.state {
                ExtentLifecycleState::Free => {
                    if extent.owner != 0
                        || extent.op_id != 0
                        || extent.file_id != 0
                        || extent.live_lease
                        || extent.committed
                        || extent.persisted
                        || extent.published
                        || !extent.fenced
                        || extent.direct_mapped
                    {
                        return Err(Error::Io);
                    }
                }
                ExtentLifecycleState::Published => {
                    if !extent.committed
                        || !extent.persisted
                        || !extent.published
                        || extent.live_lease
                        || extent.owner != 0
                    {
                        return Err(Error::Io);
                    }
                    let layout = state
                        .layouts
                        .get(&(extent.file_id, extent.range))
                        .ok_or(Error::Io)?;
                    if layout.extent_id != *extent_id || layout.generation != extent.generation {
                        return Err(Error::Io);
                    }
                }
                ExtentLifecycleState::Retired | ExtentLifecycleState::Quarantined => {
                    if extent.live_lease || extent.published {
                        return Err(Error::Io);
                    }
                }
                _ => {}
            }
            if state.reusable.contains(extent_id) && extent.state != ExtentLifecycleState::Free {
                return Err(Error::Io);
            }
        }

        for ((file_id, range), layout) in &state.layouts {
            let file = state.files.get(file_id).ok_or(Error::Io)?;
            if !file.exists || layout.layout_epoch > state.layout_epoch {
                return Err(Error::Io);
            }
            let extent = state.extents.get(&layout.extent_id).ok_or(Error::Io)?;
            if extent.state != ExtentLifecycleState::Published
                || !extent.published
                || extent.file_id != *file_id
                || extent.range != *range
                || extent.generation != layout.generation
            {
                return Err(Error::Io);
            }
        }

        for operation in state.operations.values() {
            if operation.op_id == 0 || operation.owner == 0 || operation.file_id == 0 {
                return Err(Error::Io);
            }
            if operation.extent_id != 0 {
                let extent = state.extents.get(&operation.extent_id).ok_or(Error::Io)?;
                // A terminal result retains the generation it completed on
                // even after the physical extent is fenced, reclaimed, and
                // reused. Compare to current extent identity only while that
                // extent still carries this operation binding.
                if extent.op_id == operation.op_id
                    && (extent.generation != operation.extent_generation
                        || extent.lease_epoch != operation.lease_epoch)
                {
                    return Err(Error::Io);
                }
            }
            if operation.status == LifecycleOperationStatus::Success
                && operation.layout_epoch > state.layout_epoch
            {
                return Err(Error::Io);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_transition(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        extent_id: u64,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
    ) -> Result<(), Error> {
        self.emit_transition_with_read_identity(
            event,
            old,
            new,
            extent_id,
            fault_point,
            result,
            error,
            failpoint,
            LifecycleTraceReadIdentity::default(),
            LifecycleTraceConcurrencySnapshot::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_transition_with_concurrency_snapshot(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        extent_id: u64,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
        concurrency: LifecycleTraceConcurrencySnapshot,
    ) -> Result<(), Error> {
        self.emit_transition_with_read_identity(
            event,
            old,
            new,
            extent_id,
            fault_point,
            result,
            error,
            failpoint,
            LifecycleTraceReadIdentity::default(),
            concurrency,
        )
    }

    fn emit_read_transition(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        lease: LifecycleReadLease,
        error: &str,
        concurrency: LifecycleTraceConcurrencySnapshot,
    ) -> Result<(), Error> {
        self.emit_transition_with_read_identity(
            event,
            old,
            new,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Success,
            error,
            None,
            LifecycleTraceReadIdentity {
                request_owner: lease.owner,
                read_lease_id: lease.read_lease_id,
            },
            concurrency,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_transition_with_read_identity(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        extent_id: u64,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
        read_identity: LifecycleTraceReadIdentity,
        concurrency: LifecycleTraceConcurrencySnapshot,
    ) -> Result<(), Error> {
        self.emit_transition_with_evidence(
            event,
            old,
            new,
            extent_id,
            fault_point,
            result,
            error,
            failpoint,
            read_identity,
            concurrency,
            LifecycleTracePhysicalRange::default(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_transition_with_physical_range(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        extent_id: u64,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
        mapping: BackendDirectMapping,
        layout_epoch: u64,
    ) -> Result<(), Error> {
        self.emit_transition_with_evidence(
            event,
            old,
            new,
            extent_id,
            fault_point,
            result,
            error,
            failpoint,
            LifecycleTraceReadIdentity::default(),
            LifecycleTraceConcurrencySnapshot::default(),
            LifecycleTracePhysicalRange {
                mapping_offset: mapping.offset,
                mapping_length: mapping.length,
            },
            Some(layout_epoch),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_transition_with_evidence(
        &self,
        event: &str,
        old: &ExtentRecord,
        new: &ExtentRecord,
        extent_id: u64,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
        read_identity: LifecycleTraceReadIdentity,
        concurrency: LifecycleTraceConcurrencySnapshot,
        physical_range: LifecycleTracePhysicalRange,
        layout_epoch: Option<u64>,
    ) -> Result<(), Error> {
        let layout_epoch = layout_epoch.unwrap_or_else(|| self.layout_epoch());
        self.trace.emit(LifecycleTraceEvent {
            schema_version: "badfs.lifecycle.v1".to_owned(),
            run_id: String::new(),
            seq: 0,
            monotonic_ns: 0,
            actor: format!("client-{}", new.owner.max(old.owner)),
            host: String::new(),
            pid: std::process::id(),
            op_id: new.op_id.max(old.op_id),
            file_id: new.file_id.max(old.file_id),
            logical_range: if new.file_id != 0 {
                new.range.as_trace()
            } else {
                old.range.as_trace()
            },
            layout_epoch,
            extent_id,
            extent_generation: new.generation,
            owner: new.owner,
            request_owner: read_identity.request_owner,
            read_lease_id: read_identity.read_lease_id,
            active_candidate_op_ids: concurrency.active_candidate_op_ids,
            active_read_lease_ids: concurrency.active_read_lease_ids,
            lease_id: if extent_id == 0 {
                String::new()
            } else {
                format!("extent-{extent_id}-{}", new.generation)
            },
            lease_epoch: new.lease_epoch,
            state_from: old.state.as_trace().to_owned(),
            state_to: new.state.as_trace().to_owned(),
            wal_lsn: 0,
            snapshot_lsn: 0,
            fault_point: fault_point.to_owned(),
            fault_seed: failpoint.map(|spec| spec.seed).unwrap_or(0),
            fault_trigger_limit: failpoint.map(|spec| spec.trigger_limit).unwrap_or(0),
            result: result.as_trace().to_owned(),
            error: error.to_owned(),
            checksum: format!("{:016x}", new.checksum),
            persist_state: if new.persisted {
                "persisted".to_owned()
            } else {
                "not_persisted".to_owned()
            },
            committed: new.committed,
            published: new.published,
            fenced: new.fenced,
            mapping_offset: physical_range.mapping_offset,
            mapping_length: physical_range.mapping_length,
            event: event.to_owned(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_anchor(
        &self,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        event: &str,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
    ) -> Result<(), Error> {
        self.emit_anchor_with_owner(
            0,
            op_id,
            file_id,
            range,
            event,
            fault_point,
            result,
            error,
            failpoint,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_anchor_with_owner(
        &self,
        owner: u64,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        event: &str,
        fault_point: &str,
        result: LifecycleOperationStatus,
        error: &str,
        failpoint: Option<&LifecycleFailpointSpec>,
    ) -> Result<(), Error> {
        self.trace.emit(LifecycleTraceEvent {
            schema_version: "badfs.lifecycle.v1".to_owned(),
            run_id: String::new(),
            seq: 0,
            monotonic_ns: 0,
            actor: if owner == 0 {
                "server".to_owned()
            } else {
                format!("client-{owner}")
            },
            host: String::new(),
            pid: std::process::id(),
            op_id,
            file_id,
            logical_range: range.as_trace(),
            layout_epoch: self.layout_epoch(),
            extent_id: 0,
            extent_generation: 0,
            owner,
            request_owner: 0,
            read_lease_id: 0,
            active_candidate_op_ids: Vec::new(),
            active_read_lease_ids: Vec::new(),
            lease_id: String::new(),
            lease_epoch: self.server_epoch(),
            state_from: "Free".to_owned(),
            state_to: "Free".to_owned(),
            wal_lsn: 0,
            snapshot_lsn: 0,
            fault_point: fault_point.to_owned(),
            fault_seed: failpoint.map(|spec| spec.seed).unwrap_or(0),
            fault_trigger_limit: failpoint.map(|spec| spec.trigger_limit).unwrap_or(0),
            result: result.as_trace().to_owned(),
            error: error.to_owned(),
            checksum: "0000000000000000".to_owned(),
            persist_state: "not_persisted".to_owned(),
            committed: false,
            published: false,
            fenced: true,
            mapping_offset: 0,
            mapping_length: 0,
            event: event.to_owned(),
        })
    }

    fn arm_failpoint(
        &self,
        state: &mut LifecycleDurableState,
        op_id: u64,
        expected: LifecycleFailpoint,
        spec: Option<&LifecycleFailpointSpec>,
    ) -> Result<Option<LifecycleFailpointSpec>, Error> {
        let Some(spec) = spec.filter(|spec| spec.point == expected) else {
            return Ok(None);
        };
        if !spec.valid() {
            return Err(Error::Invalid);
        }
        let key = format!("{}:{}:{}", op_id, expected.as_str(), spec.seed);
        let counter = state.fault_counters.entry(key).or_default();
        counter.seen = counter.seen.saturating_add(1);
        let should_fire = counter.seen >= spec.trigger_at && counter.fired < spec.trigger_limit;
        if should_fire {
            counter.fired = counter.fired.saturating_add(1);
        }
        // Persist the count before the action, so replay with the same scoped
        // request cannot loop forever at one crash barrier.
        self.persist_locked(state)?;
        Ok(should_fire.then(|| spec.clone()))
    }

    fn execute_fault(
        &self,
        spec: LifecycleFailpointSpec,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
    ) -> Result<(), Error> {
        self.emit_anchor(
            op_id,
            file_id,
            range,
            "fault_trigger",
            spec.point.as_str(),
            match spec.action {
                LifecycleFaultAction::Eio => LifecycleOperationStatus::Eio,
                LifecycleFaultAction::ProcessExit => LifecycleOperationStatus::Retry,
            },
            match spec.action {
                LifecycleFaultAction::Eio => "injected_eio",
                LifecycleFaultAction::ProcessExit => "injected_process_exit",
            },
            Some(&spec),
        )?;
        match spec.action {
            LifecycleFaultAction::Eio => Err(Error::Io),
            LifecycleFaultAction::ProcessExit if self.allow_process_exit => {
                std::process::exit(PROCESS_EXIT_CODE)
            }
            LifecycleFaultAction::ProcessExit => Err(Error::Io),
        }
    }

    fn candidate_matches(extent: &ExtentRecord, lease: LifecycleLease) -> bool {
        extent.op_id == lease.op_id
            && extent.owner == lease.owner
            && extent.file_id == lease.file_id
            && extent.range == lease.range
            && extent.generation == lease.extent_generation
            && extent.lease_epoch == lease.lease_epoch
    }

    fn operation_matches_lease(
        operation: &LifecycleOperationResult,
        lease: LifecycleLease,
    ) -> bool {
        operation.op_id == lease.op_id
            && operation.owner == lease.owner
            && operation.file_id == lease.file_id
            && operation.range == lease.range
            && operation.extent_id == lease.extent_id
            && operation.extent_generation == lease.extent_generation
            && operation.lease_epoch == lease.lease_epoch
    }

    fn direct_grant_key(lease: LifecycleLease) -> (u64, u64, u64, u64, u64) {
        (
            lease.owner,
            lease.op_id,
            lease.extent_id,
            lease.extent_generation,
            lease.lease_epoch,
        )
    }

    fn remember_direct_grant(
        &self,
        lease: LifecycleLease,
        mapping: BackendDirectMapping,
    ) -> Result<(), Error> {
        self.direct_grants
            .lock()
            .map_err(|_| Error::Io)?
            .insert(Self::direct_grant_key(lease), mapping);
        Ok(())
    }

    fn direct_grant_mapping(
        &self,
        lease: LifecycleLease,
    ) -> Result<Option<BackendDirectMapping>, Error> {
        Ok(self
            .direct_grants
            .lock()
            .map_err(|_| Error::Io)?
            .get(&Self::direct_grant_key(lease))
            .copied())
    }

    fn forget_direct_grant(&self, lease: LifecycleLease) -> Result<(), Error> {
        self.direct_grants
            .lock()
            .map_err(|_| Error::Io)?
            .remove(&Self::direct_grant_key(lease));
        Ok(())
    }

    fn forget_owner_direct_grants(&self, owner: u64) -> Result<(), Error> {
        self.direct_grants
            .lock()
            .map_err(|_| Error::Io)?
            .retain(|key, _| key.0 != owner);
        Ok(())
    }

    fn candidate_checksum(&self, lease: LifecycleLease) -> Result<u64, Error> {
        let data = self
            .backend
            .read(lease.extent_id, 0, 0, lease.range.length as usize);
        if data.len() != lease.range.length as usize {
            return Err(Error::Io);
        }
        Ok(fabric_checksum(&data))
    }

    fn quarantine_checksum_mismatch(
        &self,
        state: &mut LifecycleDurableState,
        lease: LifecycleLease,
        old: &ExtentRecord,
        error: &str,
    ) -> Result<(ExtentRecord, LifecycleOperationResult), Error> {
        let mut quarantined = old.clone();
        quarantined.state = ExtentLifecycleState::Quarantined;
        quarantined.live_lease = false;
        quarantined.published = false;
        // A checksum mismatch is evidence that the trusted-unmap assumption
        // did not hold. Keep the physical range permanently out of reuse until
        // a later explicit fence, even though the protocol never reassigns
        // owners.
        quarantined.fenced = false;
        state.extents.insert(lease.extent_id, quarantined.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Eio;
        result.error = error.to_owned();
        let result = result.clone();
        self.persist_locked(state)?;
        Ok((quarantined, result))
    }

    fn terminal_without_extent(
        request: &LifecycleReserveRequest,
        status: LifecycleOperationStatus,
        layout_epoch: u64,
        error: &str,
    ) -> LifecycleOperationResult {
        LifecycleOperationResult {
            op_id: request.op_id,
            owner: request.owner,
            file_id: request.file_id,
            range: request.range,
            extent_id: 0,
            extent_generation: 0,
            lease_epoch: 0,
            layout_epoch,
            status,
            checksum: 0,
            error: error.to_owned(),
        }
    }
}

impl LifecycleStore {
    pub fn reserve(
        &self,
        request: LifecycleReserveRequest,
    ) -> Result<LifecycleOperationResult, Error> {
        if request.op_id == 0 || request.owner == 0 || request.file_id == 0 {
            return Err(Error::Invalid);
        }
        request.range.validate()?;
        let destructive_files = self.destructive_files.lock().map_err(|_| Error::Io)?;
        let destructive_transition = request.owner != LIFECYCLE_RECOVERY_OWNER
            && destructive_files.contains(&request.file_id);
        let mut state = self.lock_state()?;
        drop(destructive_files);

        if let Some(previous) = state.operations.get(&request.op_id).cloned() {
            if previous.owner != request.owner
                || previous.file_id != request.file_id
                || previous.range != request.range
            {
                return Err(Error::Invalid);
            }
            let extent = state.extents.get(&previous.extent_id).cloned();
            drop(state);
            if let Some(extent) = extent {
                self.emit_transition(
                    "retry_status",
                    &extent,
                    &extent,
                    previous.extent_id,
                    "lost_response",
                    previous.status,
                    &previous.error,
                    request.failpoint.as_ref(),
                )?;
            } else {
                self.emit_anchor(
                    previous.op_id,
                    previous.file_id,
                    previous.range,
                    "retry_status",
                    "lost_response",
                    previous.status,
                    &previous.error,
                    request.failpoint.as_ref(),
                )?;
            }
            return Ok(previous);
        }

        state.next_operation_id = state
            .next_operation_id
            .max(request.op_id.checked_add(1).ok_or(Error::NoSpace)?);

        if destructive_transition {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Conflict,
                state.layout_epoch,
                "file_destructive_transition",
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&state)?;
            drop(state);
            self.emit_anchor_with_owner(
                request.owner,
                request.op_id,
                request.file_id,
                request.range,
                "reserve_rejected",
                "destructive_transition",
                result.status,
                &result.error,
                request.failpoint.as_ref(),
            )?;
            return Ok(result);
        }

        let file_exists = state
            .files
            .get(&request.file_id)
            .map(|file| file.exists)
            .unwrap_or(false);
        if !file_exists {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::NotFound,
                state.layout_epoch,
                "file_not_found",
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&state)?;
            drop(state);
            self.emit_anchor_with_owner(
                request.owner,
                request.op_id,
                request.file_id,
                request.range,
                "reserve_rejected",
                "",
                result.status,
                &result.error,
                request.failpoint.as_ref(),
            )?;
            return Ok(result);
        }
        let range_generation = state
            .layouts
            .get(&(request.file_id, request.range))
            .map(|layout| layout.generation)
            .unwrap_or(0);
        let precondition_matches = match request.precondition {
            LifecycleWritePrecondition::LayoutEpoch(expected) => expected == state.layout_epoch,
            LifecycleWritePrecondition::RangeGeneration(expected) => expected == range_generation,
        };
        if !precondition_matches {
            let error = match request.precondition {
                LifecycleWritePrecondition::LayoutEpoch(_) => "layout_epoch_mismatch",
                LifecycleWritePrecondition::RangeGeneration(_) => "range_generation_mismatch",
            };
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Stale,
                state.layout_epoch,
                error,
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&state)?;
            drop(state);
            self.emit_anchor_with_owner(
                request.owner,
                request.op_id,
                request.file_id,
                request.range,
                "reserve_rejected",
                "",
                result.status,
                &result.error,
                request.failpoint.as_ref(),
            )?;
            return Ok(result);
        }
        let candidate_conflict = state.extents.values().any(|extent| {
            extent.state.is_candidate()
                && extent.file_id == request.file_id
                && extent.range.overlaps(request.range)
        });
        // The lifecycle protocol supports exact-range replacement only. An
        // incompatible overlap with an already-published key must be rejected
        // rather than creating two simultaneously visible interpretations.
        let published_range_conflict = state.layouts.keys().any(|(file_id, range)| {
            *file_id == request.file_id && *range != request.range && range.overlaps(request.range)
        });
        if candidate_conflict || published_range_conflict {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Conflict,
                state.layout_epoch,
                "range_conflict",
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&state)?;
            drop(state);
            self.emit_anchor_with_owner(
                request.owner,
                request.op_id,
                request.file_id,
                request.range,
                "reserve_rejected",
                "",
                result.status,
                &result.error,
                request.failpoint.as_ref(),
            )?;
            return Ok(result);
        }

        let extent_id = state
            .reusable
            .iter()
            .next()
            .copied()
            .unwrap_or(state.next_extent_id.max(1));
        if !state.extents.contains_key(&extent_id)
            && matches!(
                self.max_extents,
                Some(max_extents) if state.extents.len() >= max_extents
            )
        {
            return Err(Error::NoSpace);
        }
        let old_extent = state
            .extents
            .get(&extent_id)
            .cloned()
            .unwrap_or_else(|| ExtentRecord::free(0, 0));
        if old_extent.state != ExtentLifecycleState::Free || !old_extent.fenced {
            return Err(Error::Io);
        }

        let before_record_fault = self.arm_failpoint(
            &mut state,
            request.op_id,
            LifecycleFailpoint::AfterAllocateBeforeReserveRecord,
            request.failpoint.as_ref(),
        )?;
        self.backend
            .reserve_block(extent_id, 0, 0, request.range.length as usize)?;
        if let Some(spec) = before_record_fault {
            drop(state);
            return self
                .execute_fault(spec, request.op_id, request.file_id, request.range)
                .and(Err(Error::Io));
        }

        let generation = old_extent.generation.saturating_add(1).max(1);
        let lease_epoch = state
            .server_epoch
            .max(old_extent.lease_epoch.saturating_add(1));
        let new_extent = ExtentRecord {
            state: ExtentLifecycleState::Reserved,
            generation,
            owner: request.owner,
            lease_epoch,
            file_id: request.file_id,
            range: request.range,
            op_id: request.op_id,
            committed: false,
            persisted: false,
            published: false,
            live_lease: true,
            fenced: false,
            direct_mapped: false,
            checksum: 0,
        };
        state.reusable.remove(&extent_id);
        if extent_id == state.next_extent_id {
            state.next_extent_id = state.next_extent_id.checked_add(1).ok_or(Error::NoSpace)?;
        }
        state.extents.insert(extent_id, new_extent.clone());
        let result = LifecycleOperationResult {
            op_id: request.op_id,
            owner: request.owner,
            file_id: request.file_id,
            range: request.range,
            extent_id,
            extent_generation: generation,
            lease_epoch,
            layout_epoch: state.layout_epoch,
            status: LifecycleOperationStatus::Pending,
            checksum: 0,
            error: String::new(),
        };
        state.operations.insert(request.op_id, result.clone());
        self.persist_locked(&state)?;
        let after_reserve_fault = self.arm_failpoint(
            &mut state,
            request.op_id,
            LifecycleFailpoint::AfterReserve,
            request.failpoint.as_ref(),
        )?;
        let mut active_candidate_op_ids: Vec<u64> = state
            .extents
            .values()
            .filter(|extent| extent.state.is_candidate() && extent.op_id != 0)
            .map(|extent| extent.op_id)
            .collect();
        active_candidate_op_ids.sort_unstable();
        drop(state);
        self.emit_transition_with_concurrency_snapshot(
            "reserve",
            &old_extent,
            &new_extent,
            extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            request.failpoint.as_ref(),
            LifecycleTraceConcurrencySnapshot {
                active_candidate_op_ids,
                active_read_lease_ids: Vec::new(),
            },
        )?;
        if let Some(spec) = after_reserve_fault {
            self.execute_fault(spec, request.op_id, request.file_id, request.range)?;
        }
        Ok(result)
    }
}

impl LifecycleStore {
    pub fn prepare(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease) || !old.live_lease {
            return Err(Error::Invalid);
        }
        if matches!(
            old.state,
            ExtentLifecycleState::Prepared
                | ExtentLifecycleState::Writing
                | ExtentLifecycleState::Committed
        ) {
            drop(state);
            self.emit_transition(
                "duplicate_prepare",
                &old,
                &old,
                lease.extent_id,
                "duplicate_request",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
            )?;
            return Ok(operation);
        }
        if old.state != ExtentLifecycleState::Reserved {
            return Err(Error::Invalid);
        }

        let base_extent_id = state
            .layouts
            .get(&(lease.file_id, lease.range))
            .map(|layout| layout.extent_id);
        let base = match base_extent_id {
            Some(extent_id) => self
                .backend
                .read(extent_id, 0, 0, lease.range.length as usize),
            None => vec![0u8; lease.range.length as usize],
        };
        if base.len() != lease.range.length as usize
            || self.backend.write(lease.extent_id, 0, 0, &base) != base.len()
        {
            return Err(Error::Io);
        }

        let mut new = old.clone();
        new.state = ExtentLifecycleState::Prepared;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked(&state)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterPrepare,
            failpoint.as_ref(),
        )?;
        let result = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::Io)?;
        drop(state);
        self.emit_transition(
            "prepare",
            &old,
            &new,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        Ok(result)
    }

    pub fn direct_grant(
        &self,
        lease: LifecycleLease,
        region_id: FabricRegionId,
    ) -> Result<LifecycleDirectGrant, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) || operation.status.is_terminal() {
            return Err(Error::Invalid);
        }
        let extent = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&extent, lease)
            || !extent.live_lease
            || extent.state != ExtentLifecycleState::Prepared
            || extent.fenced
        {
            return Err(Error::Invalid);
        }
        let mapping = self
            .backend
            .direct_mapping(lease.extent_id, 0)
            .ok_or(Error::NotSupported)?;
        if mapping.length < u64::from(lease.range.length)
            || self.backend.map_alignment() == 0
            || !mapping.offset.is_multiple_of(self.backend.map_alignment())
            || !mapping.length.is_multiple_of(self.backend.map_alignment())
            || mapping
                .offset
                .checked_add(mapping.length)
                .filter(|end| *end <= self.backend.device_size())
                .is_none()
        {
            return Err(Error::Io);
        }
        let mut granted = extent.clone();
        granted.direct_mapped = true;
        state.extents.insert(lease.extent_id, granted.clone());
        self.persist_locked(&state)?;
        self.remember_direct_grant(lease, mapping)?;
        drop(state);
        self.emit_transition(
            "grant_direct",
            &extent,
            &granted,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            None,
        )?;
        Ok(LifecycleDirectGrant {
            lease,
            region_id,
            mapping_offset: mapping.offset,
            mapping_length: mapping.length,
            data_length: lease.range.length,
        })
    }

    /// Seal a client-mapped candidate after the trusted client has dropped its
    /// exact mapping. The server rereads the complete prepared candidate and
    /// records a software fence before allowing persistence or commit.
    pub fn store_direct(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        expected_full_checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        if dirty_length == 0
            || dirty_offset
                .checked_add(dirty_length)
                .filter(|end| *end <= lease.range.length)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease) {
            return Err(Error::Invalid);
        }
        let granted_mapping = self.direct_grant_mapping(lease)?.ok_or(Error::Invalid)?;
        let mapping = self
            .backend
            .direct_mapping(lease.extent_id, 0)
            .ok_or(Error::Io)?;
        if mapping != granted_mapping
            || mapping.length < u64::from(lease.range.length)
            || self.backend.map_alignment() == 0
            || !mapping.offset.is_multiple_of(self.backend.map_alignment())
            || !mapping.length.is_multiple_of(self.backend.map_alignment())
            || mapping
                .offset
                .checked_add(mapping.length)
                .filter(|end| *end <= self.backend.device_size())
                .is_none()
        {
            return Err(Error::Io);
        }
        let trace_layout_epoch = state.layout_epoch;
        if old.state == ExtentLifecycleState::Writing && old.fenced && !old.live_lease {
            self.emit_transition_with_physical_range(
                "store_direct_begin",
                &old,
                &old,
                lease.extent_id,
                "candidate_checksum",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
                mapping,
                trace_layout_epoch,
            )?;
            let actual = self.candidate_checksum(lease)?;
            if old.checksum != expected_full_checksum || actual != expected_full_checksum {
                let (quarantined, result) = self.quarantine_checksum_mismatch(
                    &mut state,
                    lease,
                    &old,
                    "direct_checksum_mismatch_after_seal",
                )?;
                self.forget_direct_grant(lease)?;
                drop(state);
                self.emit_transition(
                    "store_direct_rejected",
                    &old,
                    &quarantined,
                    lease.extent_id,
                    "checksum_after_seal",
                    LifecycleOperationStatus::Eio,
                    &result.error,
                    failpoint.as_ref(),
                )?;
                return Ok(result);
            }
            drop(state);
            self.emit_transition(
                "duplicate_store_direct",
                &old,
                &old,
                lease.extent_id,
                "duplicate_request",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
            )?;
            self.emit_transition_with_physical_range(
                "store_direct_success",
                &old,
                &old,
                lease.extent_id,
                "candidate_checksum",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
                mapping,
                trace_layout_epoch,
            )?;
            return Ok(operation);
        }
        if old.state != ExtentLifecycleState::Prepared || !old.live_lease || old.fenced {
            return Err(Error::Invalid);
        }

        self.emit_transition_with_physical_range(
            "store_direct_begin",
            &old,
            &old,
            lease.extent_id,
            "candidate_checksum",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
            mapping,
            trace_layout_epoch,
        )?;
        let actual = self.candidate_checksum(lease)?;
        if actual != expected_full_checksum {
            let (quarantined, result) = self.quarantine_checksum_mismatch(
                &mut state,
                lease,
                &old,
                "direct_checksum_mismatch_at_seal",
            )?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "store_direct_rejected",
                &old,
                &quarantined,
                lease.extent_id,
                "checksum_at_seal",
                LifecycleOperationStatus::Eio,
                &result.error,
                failpoint.as_ref(),
            )?;
            return Ok(result);
        }

        let mut new = old.clone();
        new.state = ExtentLifecycleState::Writing;
        new.live_lease = false;
        new.fenced = true;
        new.checksum = actual;
        state.extents.insert(lease.extent_id, new.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.checksum = actual;
        let result = result.clone();
        self.persist_locked(&state)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterStoreBeforeCommit,
            failpoint.as_ref(),
        )?;
        drop(state);
        self.emit_transition(
            "store_direct",
            &old,
            &new,
            lease.extent_id,
            "trusted_unmap",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        self.emit_transition_with_physical_range(
            "store_direct_success",
            &old,
            &new,
            lease.extent_id,
            "candidate_checksum",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
            mapping,
            trace_layout_epoch,
        )?;
        Ok(result)
    }

    pub fn store_blob(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        data: &[u8],
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        if data.is_empty()
            || (dirty_offset as usize)
                .checked_add(data.len())
                .filter(|end| *end <= lease.range.length as usize)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease) || !old.live_lease {
            return Err(Error::Invalid);
        }
        if old.state == ExtentLifecycleState::Writing {
            let existing = self
                .backend
                .read(lease.extent_id, 0, dirty_offset as usize, data.len());
            if existing != data {
                return Err(Error::Invalid);
            }
            drop(state);
            self.emit_transition(
                "duplicate_store",
                &old,
                &old,
                lease.extent_id,
                "duplicate_request",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
            )?;
            return Ok(operation);
        }
        if old.state != ExtentLifecycleState::Prepared {
            return Err(Error::Invalid);
        }
        // A client may have received a direct grant and then failed to open
        // its local mapping. Blob fallback consumes that grant on the same
        // unpublished candidate.
        self.forget_direct_grant(lease)?;
        let written = self
            .backend
            .write(lease.extent_id, 0, dirty_offset as usize, data);
        if written != data.len() {
            return Err(Error::Io);
        }
        let full = self
            .backend
            .read(lease.extent_id, 0, 0, lease.range.length as usize);
        if full.len() != lease.range.length as usize {
            return Err(Error::Io);
        }
        let checksum = fabric_checksum(&full);
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Writing;
        new.checksum = checksum;
        state.extents.insert(lease.extent_id, new.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.checksum = checksum;
        let result = result.clone();
        self.persist_locked(&state)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterStoreBeforeCommit,
            failpoint.as_ref(),
        )?;
        drop(state);
        self.emit_transition(
            "store",
            &old,
            &new,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        Ok(result)
    }

    pub fn persist(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease)
            || (!old.live_lease
                && old.state != ExtentLifecycleState::Committed
                && !(old.state == ExtentLifecycleState::Writing && old.fenced))
            || !matches!(
                old.state,
                ExtentLifecycleState::Writing | ExtentLifecycleState::Committed
            )
        {
            return Err(Error::Invalid);
        }
        if old.persisted {
            return Ok(operation);
        }
        let persist_fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::PersistEio,
            failpoint.as_ref(),
        )?;
        if let Some(spec) = persist_fault {
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Quarantined;
            new.live_lease = false;
            new.published = false;
            new.fenced = false;
            state.extents.insert(lease.extent_id, new.clone());
            let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
            result.status = LifecycleOperationStatus::Eio;
            result.error = "persist_eio".to_owned();
            let result = result.clone();
            self.persist_locked(&state)?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "persist_failure",
                &old,
                &new,
                lease.extent_id,
                spec.point.as_str(),
                LifecycleOperationStatus::Eio,
                "persist_eio",
                Some(&spec),
            )?;
            let _ = self.execute_fault(spec, lease.op_id, lease.file_id, lease.range);
            return Ok(result);
        }
        if self
            .backend
            .persist_range(lease.extent_id, 0, 0, lease.range.length as usize)
            .is_err()
        {
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Quarantined;
            new.live_lease = false;
            new.published = false;
            new.fenced = false;
            state.extents.insert(lease.extent_id, new.clone());
            let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
            result.status = LifecycleOperationStatus::Eio;
            result.error = "backend_persist_eio".to_owned();
            let result = result.clone();
            self.persist_locked(&state)?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "persist_failure",
                &old,
                &new,
                lease.extent_id,
                "range_provider",
                LifecycleOperationStatus::Eio,
                "backend_persist_eio",
                failpoint.as_ref(),
            )?;
            return Ok(result);
        }
        let mut new = old.clone();
        new.persisted = true;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked(&state)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterPersistBeforeCommit,
            failpoint.as_ref(),
        )?;
        let result = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::Io)?;
        drop(state);
        self.emit_transition(
            "persist",
            &old,
            &new,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        Ok(result)
    }
}

impl LifecycleStore {
    pub fn commit(
        &self,
        lease: LifecycleLease,
        expected_checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease)
            || (!old.live_lease
                && old.state != ExtentLifecycleState::Committed
                && !(old.state == ExtentLifecycleState::Writing && old.fenced))
        {
            return Err(Error::Invalid);
        }
        if old.state == ExtentLifecycleState::Committed {
            if old.checksum != expected_checksum {
                return Err(Error::Invalid);
            }
            let actual = self.candidate_checksum(lease)?;
            if actual != old.checksum {
                let (quarantined, result) = self.quarantine_checksum_mismatch(
                    &mut state,
                    lease,
                    &old,
                    "checksum_mismatch_at_commit",
                )?;
                self.forget_direct_grant(lease)?;
                drop(state);
                self.emit_transition(
                    "commit_rejected",
                    &old,
                    &quarantined,
                    lease.extent_id,
                    "checksum_at_commit",
                    LifecycleOperationStatus::Eio,
                    &result.error,
                    failpoint.as_ref(),
                )?;
                return Ok(result);
            }
            return Ok(operation);
        }
        if old.state != ExtentLifecycleState::Writing || old.checksum != expected_checksum {
            return Err(Error::Invalid);
        }
        let actual = self.candidate_checksum(lease)?;
        if actual != old.checksum {
            let (quarantined, result) = self.quarantine_checksum_mismatch(
                &mut state,
                lease,
                &old,
                "checksum_mismatch_at_commit",
            )?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "commit_rejected",
                &old,
                &quarantined,
                lease.extent_id,
                "checksum_at_commit",
                LifecycleOperationStatus::Eio,
                &result.error,
                failpoint.as_ref(),
            )?;
            return Ok(result);
        }
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Committed;
        new.committed = true;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked(&state)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterCommitBeforePublish,
            failpoint.as_ref(),
        )?;
        let result = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::Io)?;
        drop(state);
        self.emit_transition(
            "commit",
            &old,
            &new,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        Ok(result)
    }

    pub fn publish(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&lease.op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::operation_matches_lease(&operation, lease) {
            return Err(Error::Invalid);
        }
        if operation.status == LifecycleOperationStatus::Success {
            let extent = state
                .extents
                .get(&operation.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            drop(state);
            self.emit_transition(
                "duplicate_publish",
                &extent,
                &extent,
                operation.extent_id,
                "lost_response",
                LifecycleOperationStatus::Success,
                "",
                failpoint.as_ref(),
            )?;
            return Ok(operation);
        }
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        // A restart removes the live writable lease but retains the committed
        // operation binding. Publication replay therefore validates stable
        // identity without requiring `live_lease`.
        if !Self::candidate_matches(&old, lease)
            || old.state != ExtentLifecycleState::Committed
            || !old.committed
        {
            return Err(Error::Invalid);
        }
        if !old.persisted {
            let mut rejected = old.clone();
            rejected.state = ExtentLifecycleState::Quarantined;
            rejected.live_lease = false;
            rejected.fenced = false;
            state.extents.insert(lease.extent_id, rejected.clone());
            let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
            result.status = LifecycleOperationStatus::Eio;
            result.error = "publish_without_persist".to_owned();
            let result = result.clone();
            self.persist_locked(&state)?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "publish_rejected",
                &old,
                &rejected,
                lease.extent_id,
                "publish_without_persist",
                LifecycleOperationStatus::Eio,
                "not_persisted",
                failpoint.as_ref(),
            )?;
            return Ok(result);
        }

        let actual = self.candidate_checksum(lease)?;
        if actual != old.checksum {
            let (quarantined, result) = self.quarantine_checksum_mismatch(
                &mut state,
                lease,
                &old,
                "checksum_mismatch_at_publish",
            )?;
            self.forget_direct_grant(lease)?;
            drop(state);
            self.emit_transition(
                "publish_rejected",
                &old,
                &quarantined,
                lease.extent_id,
                "checksum_at_publish",
                LifecycleOperationStatus::Eio,
                &result.error,
                failpoint.as_ref(),
            )?;
            return Ok(result);
        }

        let previous_layout = state.layouts.get(&(lease.file_id, lease.range)).cloned();
        let retired = previous_layout
            .as_ref()
            .filter(|layout| layout.extent_id != lease.extent_id)
            .and_then(|layout| {
                state
                    .extents
                    .get(&layout.extent_id)
                    .cloned()
                    .map(|old_extent| (layout.extent_id, old_extent))
            });
        if let Some((retired_id, retired_old)) = &retired {
            if retired_old.state != ExtentLifecycleState::Published {
                return Err(Error::Io);
            }
            let mut retired_new = retired_old.clone();
            retired_new.state = ExtentLifecycleState::Retired;
            retired_new.published = false;
            retired_new.live_lease = false;
            retired_new.owner = 0;
            retired_new.fenced = false;
            state.extents.insert(*retired_id, retired_new);
        }

        state.layout_epoch = state.layout_epoch.saturating_add(1);
        let publish_epoch = state.layout_epoch;
        let mut published = old.clone();
        published.state = ExtentLifecycleState::Published;
        published.published = true;
        published.live_lease = false;
        published.owner = 0;
        // Blob mode never mapped this extent; lifecycle-direct required the
        // trusted client to unmap before seal. This bit is therefore a
        // software fence in both cases, not a hardware revoke claim.
        published.fenced = true;
        state.extents.insert(lease.extent_id, published.clone());
        state.layouts.insert(
            (lease.file_id, lease.range),
            LayoutRecord {
                extent_id: lease.extent_id,
                generation: lease.extent_generation,
                layout_epoch: publish_epoch,
            },
        );
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Success;
        result.layout_epoch = publish_epoch;
        result.error.clear();
        let result = result.clone();
        self.persist_locked(&state)?;
        self.forget_direct_grant(lease)?;
        let fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::AfterPublishBeforeReply,
            failpoint.as_ref(),
        )?;
        drop(state);

        if let Some((retired_id, retired_old)) = retired {
            let mut retired_new = retired_old.clone();
            retired_new.state = ExtentLifecycleState::Retired;
            retired_new.published = false;
            retired_new.live_lease = false;
            retired_new.owner = 0;
            retired_new.fenced = false;
            self.emit_transition(
                "retire",
                &retired_old,
                &retired_new,
                retired_id,
                "",
                LifecycleOperationStatus::Success,
                "",
                failpoint.as_ref(),
            )?;
        }
        self.emit_transition(
            "publish",
            &old,
            &published,
            lease.extent_id,
            "",
            LifecycleOperationStatus::Success,
            "",
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        Ok(result)
    }

    pub fn status(&self, op_id: u64) -> Result<LifecycleOperationResult, Error> {
        let state = self.lock_state()?;
        let result = state
            .operations
            .get(&op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        let extent = state.extents.get(&result.extent_id).cloned();
        drop(state);
        if let Some(extent) = extent {
            self.emit_transition(
                "status",
                &extent,
                &extent,
                result.extent_id,
                "lost_response",
                result.status,
                &result.error,
                None,
            )?;
        } else {
            self.emit_anchor(
                result.op_id,
                result.file_id,
                result.range,
                "status",
                "lost_response",
                result.status,
                &result.error,
                None,
            )?;
        }
        Ok(result)
    }

    pub fn read(&self, file_id: u64, range: LogicalRange) -> Result<LifecycleReadResult, Error> {
        range.validate()?;
        let state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let layout = state
            .layouts
            .get(&(file_id, range))
            .cloned()
            .ok_or(Error::NotFound)?;
        let extent = state
            .extents
            .get(&layout.extent_id)
            .cloned()
            .ok_or(Error::Io)?;
        if extent.state != ExtentLifecycleState::Published
            || !extent.committed
            || !extent.persisted
            || !extent.published
            || extent.generation != layout.generation
        {
            return Err(Error::Io);
        }
        let data = self
            .backend
            .read(layout.extent_id, 0, 0, range.length as usize);
        if data.len() != range.length as usize || fabric_checksum(&data) != extent.checksum {
            return Err(Error::Io);
        }
        let result = LifecycleReadResult {
            file_id,
            range,
            extent_id: layout.extent_id,
            extent_generation: layout.generation,
            layout_epoch: layout.layout_epoch,
            checksum: extent.checksum,
            data,
        };
        drop(state);
        self.emit_transition(
            "read",
            &extent,
            &extent,
            layout.extent_id,
            "",
            LifecycleOperationStatus::Success,
            "",
            None,
        )?;
        Ok(result)
    }

    /// Grant a read-only mapping of the current immutable published
    /// generation. The durable `direct_mapped` bit is set before the grant is
    /// returned, so a server restart or lost release remains fail-closed for
    /// physical reuse.
    pub fn acquire_read(
        &self,
        owner: u64,
        file_id: u64,
        range: LogicalRange,
        region_id: FabricRegionId,
    ) -> Result<LifecycleReadGrant, Error> {
        if owner == 0 {
            return Err(Error::Invalid);
        }
        range.validate()?;
        let mut state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let layout = state
            .layouts
            .get(&(file_id, range))
            .cloned()
            .ok_or(Error::NotFound)?;
        let old = state
            .extents
            .get(&layout.extent_id)
            .cloned()
            .ok_or(Error::Io)?;
        if old.state != ExtentLifecycleState::Published
            || !old.committed
            || !old.persisted
            || !old.published
            || old.generation != layout.generation
        {
            return Err(Error::Io);
        }
        let mapping = self
            .backend
            .direct_mapping(layout.extent_id, 0)
            .ok_or(Error::NotSupported)?;
        if mapping.length < u64::from(range.length)
            || self.backend.map_alignment() == 0
            || !mapping.offset.is_multiple_of(self.backend.map_alignment())
            || !mapping.length.is_multiple_of(self.backend.map_alignment())
            || mapping
                .offset
                .checked_add(mapping.length)
                .filter(|end| *end <= self.backend.device_size())
                .is_none()
        {
            return Err(Error::Io);
        }
        let read_lease_id = self
            .next_read_lease_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1).filter(|next| *next != 0)
            })
            .map_err(|_| Error::NoSpace)?;
        if read_lease_id == 0 {
            return Err(Error::NoSpace);
        }
        let lease = LifecycleReadLease {
            read_lease_id,
            owner,
            server_epoch: state.server_epoch,
            file_id,
            range,
            extent_id: layout.extent_id,
            extent_generation: layout.generation,
            layout_epoch: layout.layout_epoch,
        };
        let mut new = old.clone();
        new.direct_mapped = true;
        state.extents.insert(layout.extent_id, new.clone());
        self.persist_locked(&state)?;
        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        registry.active.insert(read_lease_id, lease);
        let active_read_lease_ids = registry.active.keys().copied().collect();
        drop(registry);
        drop(state);
        self.emit_read_transition(
            "grant_direct_read",
            &old,
            &new,
            lease,
            "read_only",
            LifecycleTraceConcurrencySnapshot {
                active_candidate_op_ids: Vec::new(),
                active_read_lease_ids,
            },
        )?;
        Ok(LifecycleReadGrant {
            lease,
            region_id,
            mapping_offset: mapping.offset,
            mapping_length: mapping.length,
            data_length: range.length,
            checksum: old.checksum,
        })
    }

    pub fn validate_read(
        &self,
        lease: LifecycleReadLease,
    ) -> Result<LifecycleReadValidation, Error> {
        if lease.read_lease_id == 0 || lease.owner == 0 {
            return Err(Error::Invalid);
        }
        let state = self.lock_state()?;
        let registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        let status = if lease.server_epoch != state.server_epoch {
            LifecycleReadLeaseStatus::Stale
        } else if registry.active.get(&lease.read_lease_id) == Some(&lease) {
            match state.extents.get(&lease.extent_id) {
                Some(extent)
                    if extent.generation == lease.extent_generation
                        && extent.file_id == lease.file_id
                        && extent.range == lease.range
                        && extent.direct_mapped =>
                {
                    match extent.state {
                        ExtentLifecycleState::Published => LifecycleReadLeaseStatus::Active,
                        ExtentLifecycleState::Retired | ExtentLifecycleState::Quarantined => {
                            LifecycleReadLeaseStatus::Retired
                        }
                        _ => LifecycleReadLeaseStatus::Stale,
                    }
                }
                _ => LifecycleReadLeaseStatus::Stale,
            }
        } else if registry
            .released
            .get(&lease.read_lease_id)
            .map(|released| released.0)
            == Some(lease)
        {
            LifecycleReadLeaseStatus::Released
        } else {
            LifecycleReadLeaseStatus::Stale
        };
        Ok(LifecycleReadValidation { lease, status })
    }

    /// Release is idempotent, but it intentionally does not clear the durable
    /// direct-mapping bit. A cooperative unmap acknowledgement is not a
    /// hardware revoke and therefore cannot authorize physical range reuse.
    pub fn release_read(
        &self,
        lease: LifecycleReadLease,
        completed: bool,
    ) -> Result<LifecycleReadRelease, Error> {
        if lease.read_lease_id == 0 || lease.owner == 0 {
            return Err(Error::Invalid);
        }
        let state = self.lock_state()?;
        if lease.server_epoch != state.server_epoch {
            return Err(Error::Invalid);
        }
        let extent = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::Invalid)?;
        if extent.generation != lease.extent_generation
            || extent.file_id != lease.file_id
            || extent.range != lease.range
            || !extent.direct_mapped
        {
            return Err(Error::Invalid);
        }
        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        let first_release = match registry.active.get(&lease.read_lease_id) {
            Some(active) if *active == lease => {
                registry.active.remove(&lease.read_lease_id);
                if registry.released.len() >= MAX_READ_RELEASE_TOMBSTONES {
                    if let Some(oldest) = registry.released.keys().next().copied() {
                        registry.released.remove(&oldest);
                    }
                }
                registry
                    .released
                    .insert(lease.read_lease_id, (lease, completed));
                true
            }
            Some(_) => return Err(Error::Invalid),
            None if registry.released.get(&lease.read_lease_id) == Some(&(lease, completed)) => {
                false
            }
            None => return Err(Error::Invalid),
        };
        drop(registry);
        drop(state);
        self.emit_read_transition(
            if first_release {
                "release_direct_read"
            } else {
                "replay_release_direct_read"
            },
            &extent,
            &extent,
            lease,
            "unmap_ack_not_revoke",
            LifecycleTraceConcurrencySnapshot::default(),
        )?;
        Ok(LifecycleReadRelease {
            lease,
            first_release,
            completed,
            data_length: lease.range.length,
        })
    }
}

impl LifecycleStore {
    /// Execute the no-mmap Blob workflow. The granular methods remain public
    /// so lost-response and crash schedules can replay one named transition.
    pub fn write_blob(
        &self,
        request: LifecycleReserveRequest,
        data: &[u8],
    ) -> Result<LifecycleOperationResult, Error> {
        if data.len() != request.range.length as usize {
            return Err(Error::Invalid);
        }
        let failpoint = request.failpoint.clone();
        let mut result = self.reserve(request)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        let lease = result.lease().ok_or(Error::Io)?;
        result = self.prepare(lease, failpoint.clone())?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.store_blob(lease, 0, data, failpoint.clone())?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.persist(lease, failpoint.clone())?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.commit(lease, result.checksum, failpoint.clone())?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        self.publish(lease, failpoint)
    }

    pub fn abort(
        &self,
        lease: LifecycleLease,
        error: &str,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let old = state
            .extents
            .get(&lease.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !Self::candidate_matches(&old, lease) || !old.state.is_candidate() {
            return Err(Error::Invalid);
        }
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Quarantined;
        new.live_lease = false;
        new.published = false;
        new.fenced = false;
        state.extents.insert(lease.extent_id, new.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Eio;
        result.error = error.to_owned();
        let result = result.clone();
        self.persist_locked(&state)?;
        self.forget_direct_grant(lease)?;
        drop(state);
        self.emit_transition(
            "abort",
            &old,
            &new,
            lease.extent_id,
            "abort",
            LifecycleOperationStatus::Eio,
            error,
            None,
        )?;
        Ok(result)
    }

    pub fn owner_died(&self, owner: u64) -> Result<usize, Error> {
        if owner == 0 {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let ids: Vec<u64> = state
            .extents
            .iter()
            .filter_map(|(id, extent)| {
                (extent.owner == owner && extent.state.is_candidate()).then_some(*id)
            })
            .collect();
        let mut events = Vec::new();
        for extent_id in &ids {
            let old = state.extents.get(extent_id).cloned().ok_or(Error::Io)?;
            let mut new = old.clone();
            let (event, status, error) = if old.state == ExtentLifecycleState::Committed {
                // A disconnect can be the missing commit response. Preserve
                // the durable operation binding and make its writable lease
                // inactive; a reconnect with the same stable identity can
                // query status and finish persist/publish.
                new.live_lease = false;
                (
                    "client_death_preserve_committed",
                    LifecycleOperationStatus::Pending,
                    "committed_lease_released",
                )
            } else {
                new.state = ExtentLifecycleState::Quarantined;
                new.live_lease = false;
                new.published = false;
                new.fenced = false;
                if let Some(result) = state.operations.get_mut(&old.op_id) {
                    result.status = LifecycleOperationStatus::Eio;
                    result.error = "owner_died".to_owned();
                }
                ("client_death", LifecycleOperationStatus::Eio, "owner_died")
            };
            state.extents.insert(*extent_id, new.clone());
            events.push((*extent_id, old, new, event, status, error));
        }
        self.persist_locked(&state)?;
        let mut read_leases = self.read_leases.lock().map_err(|_| Error::Io)?;
        let read_lease_ids: Vec<u64> = read_leases
            .active
            .iter()
            .filter_map(|(id, lease)| (lease.owner == owner).then_some(*id))
            .collect();
        for read_lease_id in &read_lease_ids {
            // Do not move these to `released`: disconnect leaves the physical
            // mapping uncertain. The durable direct-mapped bit already keeps
            // the extent out of reuse after this registry entry is forgotten.
            read_leases.active.remove(read_lease_id);
        }
        read_leases
            .released
            .retain(|_, (lease, _)| lease.owner != owner);
        drop(read_leases);
        self.forget_owner_direct_grants(owner)?;
        drop(state);
        for (extent_id, old, new, event, status, error) in events {
            self.emit_transition(
                event,
                &old,
                &new,
                extent_id,
                "client_death",
                status,
                error,
                None,
            )?;
        }
        Ok(ids.len().saturating_add(read_lease_ids.len()))
    }

    fn begin_destructive_transition(&self, file_id: u64) -> Result<(), Error> {
        if file_id == 0 {
            return Err(Error::Invalid);
        }
        let mut files = self.destructive_files.lock().map_err(|_| Error::Io)?;
        if !files.insert(file_id) {
            return Err(Error::Errno(libc::EAGAIN));
        }
        Ok(())
    }

    fn finish_destructive_transition(&self, file_id: u64) -> Result<(), Error> {
        let mut files = self.destructive_files.lock().map_err(|_| Error::Io)?;
        if !files.remove(&file_id) {
            return Err(Error::Io);
        }
        Ok(())
    }

    fn quarantine_file_candidates(&self, file_id: u64, reason: &str) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let candidate_ids: Vec<u64> = state
            .extents
            .iter()
            .filter_map(|(extent_id, extent)| {
                (extent.file_id == file_id && extent.state.is_candidate()).then_some(*extent_id)
            })
            .collect();
        let mut events = Vec::new();
        for extent_id in candidate_ids {
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Quarantined;
            new.live_lease = false;
            new.published = false;
            new.fenced = false;
            state.extents.insert(extent_id, new.clone());
            if let Some(result) = state.operations.get_mut(&old.op_id) {
                result.status = LifecycleOperationStatus::Stale;
                result.error = reason.to_owned();
            }
            events.push((extent_id, old, new));
        }
        if !events.is_empty() {
            self.persist_locked(&state)?;
        }
        drop(state);
        for (extent_id, old, new) in events {
            self.emit_transition(
                "destructive_quarantine",
                &old,
                &new,
                extent_id,
                reason,
                LifecycleOperationStatus::Stale,
                reason,
                None,
            )?;
        }
        Ok(())
    }

    fn retire_layouts_at_or_after(&self, file_id: u64, start: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let layout_keys: Vec<(u64, LogicalRange)> = state
            .layouts
            .keys()
            .filter(|(id, range)| *id == file_id && range.start >= start)
            .copied()
            .collect();
        let mut events = Vec::new();
        for key in layout_keys {
            let layout = state.layouts.remove(&key).ok_or(Error::Io)?;
            let old = state
                .extents
                .get(&layout.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Retired;
            new.published = false;
            new.live_lease = false;
            new.owner = 0;
            new.fenced = false;
            state.extents.insert(layout.extent_id, new.clone());
            events.push((layout.extent_id, old, new));
        }
        if !events.is_empty() {
            state.layout_epoch = state.layout_epoch.saturating_add(1);
            self.persist_locked(&state)?;
        }
        drop(state);
        for (extent_id, old, new) in events {
            self.emit_transition(
                "truncate_retire",
                &old,
                &new,
                extent_id,
                "truncate",
                LifecycleOperationStatus::Stale,
                "layout_destroyed",
                None,
            )?;
        }
        Ok(())
    }

    fn truncate_file_inner(&self, file_id: u64, new_size: u64) -> Result<(), Error> {
        self.quarantine_file_candidates(file_id, "truncate_in_progress")?;
        let block_size = BLOCK_SIZE as u64;
        let tail_offset = new_size % block_size;
        if tail_offset != 0 {
            let range_start = new_size - tail_offset;
            let range = LogicalRange::new(range_start, BLOCK_SIZE as u32)?;
            let generation = self.range_generation(file_id, range)?;
            if generation != 0 {
                let mut data = self.read(file_id, range)?.data;
                if data[tail_offset as usize..].iter().any(|byte| *byte != 0) {
                    data[tail_offset as usize..].fill(0);
                    let operation_id = self.grant_operation_ids(LIFECYCLE_RECOVERY_OWNER, 1)?.first;
                    let result = self.write_blob(
                        LifecycleReserveRequest {
                            op_id: operation_id,
                            owner: LIFECYCLE_RECOVERY_OWNER,
                            file_id,
                            range,
                            precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                            failpoint: None,
                        },
                        &data,
                    )?;
                    if result.status != LifecycleOperationStatus::Success {
                        return Err(Error::Io);
                    }
                }
            }
        }
        let first_removed_range = if tail_offset == 0 {
            new_size
        } else {
            new_size
                .checked_add(block_size - tail_offset)
                .ok_or(Error::Invalid)?
        };
        self.retire_layouts_at_or_after(file_id, first_removed_range)?;
        self.emit_anchor(
            0,
            file_id,
            LogicalRange {
                start: new_size,
                length: 1,
            },
            "truncate_file",
            "metadata_reconcile",
            LifecycleOperationStatus::Success,
            "",
            None,
        )
    }

    pub fn truncate_file(&self, file_id: u64, new_size: u64) -> Result<(), Error> {
        self.begin_destructive_transition(file_id)?;
        let result = self.truncate_file_inner(file_id, new_size);
        let finish = self.finish_destructive_transition(file_id);
        match (result, finish) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    pub fn metadata_lsn(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.metadata_lsn)
            .unwrap_or(0)
    }

    pub fn advance_metadata_lsn(&self, lsn: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        if lsn <= state.metadata_lsn {
            return Ok(());
        }
        state.metadata_lsn = lsn;
        self.persist_locked(&state)
    }

    pub fn reconcile_namespace(
        &self,
        entries: &[LifecycleNamespaceEntry],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        let mut authoritative = BTreeMap::<u64, &LifecycleNamespaceEntry>::new();
        for entry in entries {
            if entry.file_id == 0 {
                return Err(Error::Invalid);
            }
            authoritative
                .entry(entry.file_id)
                .and_modify(|current| {
                    if entry.name < current.name {
                        *current = entry;
                    }
                })
                .or_insert(entry);
        }
        let lifecycle_files: Vec<(u64, bool)> = {
            let state = self.lock_state()?;
            state
                .files
                .iter()
                .map(|(file_id, file)| (*file_id, file.exists))
                .collect()
        };
        for (file_id, exists) in lifecycle_files {
            match authoritative.get(&file_id) {
                Some(entry) => {
                    {
                        let mut state = self.lock_state()?;
                        let file = state.files.get_mut(&file_id).ok_or(Error::Io)?;
                        if !file.exists || file.name != entry.name {
                            file.exists = true;
                            file.name = entry.name.clone();
                            state.namespace_epoch = state.namespace_epoch.saturating_add(1);
                            self.persist_locked(&state)?;
                        }
                    }
                    self.truncate_file(file_id, entry.size)?;
                }
                None if exists => self.unlink_file(file_id)?,
                None => {}
            }
        }
        self.advance_metadata_lsn(metadata_lsn)
    }

    pub fn rename_file(&self, file_id: u64, new_name: impl Into<String>) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
        if !file.exists {
            return Err(Error::NotFound);
        }
        file.name = new_name.into();
        state.namespace_epoch = state.namespace_epoch.saturating_add(1);
        self.persist_locked(&state)?;
        drop(state);
        self.emit_anchor(
            0,
            file_id,
            LogicalRange {
                start: 0,
                length: 1,
            },
            "rename",
            "rename",
            LifecycleOperationStatus::Success,
            "stable_file_id_preserved",
            None,
        )
    }

    pub fn truncate_range(&self, file_id: u64, range: LogicalRange) -> Result<(), Error> {
        range.validate()?;
        let mut state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let mut events = Vec::new();
        if let Some(layout) = state.layouts.remove(&(file_id, range)) {
            let old = state
                .extents
                .get(&layout.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Retired;
            new.published = false;
            new.live_lease = false;
            new.owner = 0;
            new.fenced = false;
            state.extents.insert(layout.extent_id, new.clone());
            events.push(("truncate_retire", layout.extent_id, old, new));
        }
        let candidates: Vec<u64> = state
            .extents
            .iter()
            .filter_map(|(id, extent)| {
                (extent.file_id == file_id
                    && extent.state.is_candidate()
                    && extent.range.overlaps(range))
                .then_some(*id)
            })
            .collect();
        for extent_id in candidates {
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Quarantined;
            new.live_lease = false;
            new.published = false;
            new.fenced = false;
            state.extents.insert(extent_id, new.clone());
            if let Some(result) = state.operations.get_mut(&old.op_id) {
                result.status = LifecycleOperationStatus::Stale;
                result.error = "layout_destroyed".to_owned();
            }
            events.push(("truncate_quarantine", extent_id, old, new));
        }
        state.layout_epoch = state.layout_epoch.saturating_add(1);
        self.persist_locked(&state)?;
        drop(state);
        for (event, extent_id, old, new) in events {
            self.emit_transition(
                event,
                &old,
                &new,
                extent_id,
                "truncate",
                LifecycleOperationStatus::Stale,
                "layout_destroyed",
                None,
            )?;
        }
        self.emit_anchor(
            0,
            file_id,
            range,
            "truncate",
            "truncate",
            LifecycleOperationStatus::Success,
            "",
            None,
        )
    }

    pub fn unlink_file(&self, file_id: u64) -> Result<(), Error> {
        self.begin_destructive_transition(file_id)?;
        let result = self.unlink_file_inner(file_id);
        let finish = self.finish_destructive_transition(file_id);
        match (result, finish) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    fn unlink_file_inner(&self, file_id: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
        if !file.exists {
            return Ok(());
        }
        file.exists = false;
        let layout_keys: Vec<(u64, LogicalRange)> = state
            .layouts
            .keys()
            .filter(|(id, _)| *id == file_id)
            .copied()
            .collect();
        let mut events = Vec::new();
        for key in layout_keys {
            let layout = state.layouts.remove(&key).ok_or(Error::Io)?;
            let old = state
                .extents
                .get(&layout.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Retired;
            new.published = false;
            new.live_lease = false;
            new.owner = 0;
            new.fenced = false;
            state.extents.insert(layout.extent_id, new.clone());
            events.push(("unlink_retire", layout.extent_id, old, new));
        }
        let candidates: Vec<u64> = state
            .extents
            .iter()
            .filter_map(|(id, extent)| {
                (extent.file_id == file_id && extent.state.is_candidate()).then_some(*id)
            })
            .collect();
        for extent_id in candidates {
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            let mut new = old.clone();
            new.state = ExtentLifecycleState::Quarantined;
            new.live_lease = false;
            new.published = false;
            new.fenced = false;
            state.extents.insert(extent_id, new.clone());
            if let Some(result) = state.operations.get_mut(&old.op_id) {
                result.status = LifecycleOperationStatus::Stale;
                result.error = "file_unlinked".to_owned();
            }
            events.push(("unlink_quarantine", extent_id, old, new));
        }
        state.layout_epoch = state.layout_epoch.saturating_add(1);
        state.namespace_epoch = state.namespace_epoch.saturating_add(1);
        self.persist_locked(&state)?;
        drop(state);
        for (event, extent_id, old, new) in events {
            self.emit_transition(
                event,
                &old,
                &new,
                extent_id,
                "unlink",
                LifecycleOperationStatus::Stale,
                "file_unlinked",
                None,
            )?;
        }
        self.emit_anchor(
            0,
            file_id,
            LogicalRange {
                start: 0,
                length: 1,
            },
            "unlink",
            "unlink",
            LifecycleOperationStatus::Success,
            "",
            None,
        )
    }
}

impl LifecycleStore {
    /// Complete the server-copy no-mapping fence. This proves that all payload
    /// stores were server-side Blob copies and no client mapping exists; it is
    /// not a hardware mapping-revocation primitive. Any prior direct read or
    /// write mapping remains fail-closed until a real fence implementation is
    /// supplied.
    pub fn fence(
        &self,
        extent_id: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let old = state
            .extents
            .get(&extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if !matches!(
            old.state,
            ExtentLifecycleState::Retired | ExtentLifecycleState::Quarantined
        ) {
            return Err(Error::Invalid);
        }
        let fault = self.arm_failpoint(
            &mut state,
            old.op_id,
            LifecycleFailpoint::RevokeInFlight,
            failpoint.as_ref(),
        )?;
        if let Some(spec) = fault {
            drop(state);
            return self.execute_fault(spec, old.op_id, old.file_id, old.range);
        }
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Quarantined;
        new.live_lease = false;
        new.owner = 0;
        new.published = false;
        new.fenced = true;
        if new.direct_mapped {
            return Err(Error::NotSupported);
        }
        state.extents.insert(extent_id, new.clone());
        self.persist_locked(&state)?;
        drop(state);
        self.emit_transition(
            "fence",
            &old,
            &new,
            extent_id,
            "revoke_fence",
            LifecycleOperationStatus::Success,
            "no_mmap_server_fence",
            failpoint.as_ref(),
        )
    }

    pub fn reclaim(&self, extent_id: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let old = state
            .extents
            .get(&extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if old.state != ExtentLifecycleState::Quarantined
            || !old.fenced
            || old.live_lease
            || old.owner != 0
        {
            return Err(Error::Invalid);
        }
        self.backend.release_checked(extent_id)?;
        let new = ExtentRecord::free(old.generation, old.lease_epoch);
        state.extents.insert(extent_id, new.clone());
        state.reusable.insert(extent_id);
        self.persist_locked(&state)?;
        drop(state);
        self.emit_transition(
            "reclaim",
            &old,
            &new,
            extent_id,
            "reclaim",
            LifecycleOperationStatus::Success,
            "",
            None,
        )
    }

    pub fn retired_or_quarantined_extents(&self) -> Result<Vec<u64>, Error> {
        let state = self.lock_state()?;
        Ok(state
            .extents
            .iter()
            .filter_map(|(id, extent)| {
                matches!(
                    extent.state,
                    ExtentLifecycleState::Retired | ExtentLifecycleState::Quarantined
                )
                .then_some(*id)
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use crate::backend::CXL_EXTENT_PAGE_SIZE;
    use crate::backend::{CxlDaxBackend, CxlPoolGeometry, MmapFileBackend};
    #[cfg(target_os = "linux")]
    use crate::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use crate::range_persist::{
        MappedPersistRegion, RangePersistError, RangePersistProvider, RangePersistPurpose,
        RangePersistReceipt, RangePersistRequest,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    struct FailPayloadPersistProvider;

    impl RangePersistProvider for FailPayloadPersistProvider {
        fn kind(&self) -> &'static str {
            "fail-payload"
        }

        fn persist(
            &self,
            request: &RangePersistRequest,
            _mapping: MappedPersistRegion,
        ) -> Result<RangePersistReceipt, RangePersistError> {
            if request.purpose == RangePersistPurpose::Payload {
                return Err(RangePersistError {
                    class: "injected-provider-failure",
                    raw_errno: Some(libc::EIO),
                    message: "payload persistence failed".to_owned(),
                });
            }
            Ok(RangePersistReceipt {
                request_id: request.request_id,
                device_identity: request.device_identity,
                requested_offset: request.offset,
                requested_length: request.length,
                effective_offset: request.offset,
                effective_length: request.length,
                purpose: request.purpose,
                mechanism: "test-provider".to_owned(),
                raw_errno: 0,
                provider_evidence: serde_json::json!({}),
            })
        }
    }

    struct Fixture {
        root: PathBuf,
    }

    impl Fixture {
        fn new(name: &str) -> Self {
            let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!(
                "badfs-lifecycle-{name}-{}-{sequence}",
                std::process::id()
            ));
            std::fs::create_dir_all(&root).unwrap();
            Self { root }
        }

        fn open(&self, run_id: &str) -> LifecycleStore {
            let backend = Arc::new(MmapFileBackend::new(self.root.join("blocks")).unwrap());
            LifecycleStore::open(
                backend,
                self.root.join("state.bin"),
                self.root.join("trace.jsonl"),
                run_id,
                false,
            )
            .unwrap()
        }

        fn open_direct(&self, run_id: &str) -> (LifecycleStore, PathBuf) {
            self.open_direct_bounded(run_id, 8)
        }

        fn open_direct_bounded(
            &self,
            run_id: &str,
            max_extents: usize,
        ) -> (LifecycleStore, PathBuf) {
            let pool = self.root.join("lifecycle-v2.pool");
            let geometry = CxlPoolGeometry::new(1, max_extents).unwrap();
            let backend = Arc::new(
                CxlDaxBackend::open(
                    pool.to_str().unwrap(),
                    geometry.required_bytes as u64,
                    1,
                    max_extents,
                )
                .unwrap(),
            );
            let store = LifecycleStore::open_bounded(
                backend,
                self.root.join("direct-state.bin"),
                self.root.join("direct-trace.jsonl"),
                run_id,
                false,
                max_extents,
            )
            .unwrap();
            (store, pool)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn request(
        store: &LifecycleStore,
        op_id: u64,
        owner: u64,
        range: LogicalRange,
    ) -> LifecycleReserveRequest {
        LifecycleReserveRequest {
            op_id,
            owner,
            file_id: 1,
            range,
            precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
            failpoint: None,
        }
    }

    fn publish_value(
        store: &LifecycleStore,
        op_id: u64,
        owner: u64,
        range: LogicalRange,
        value: &[u8],
    ) -> LifecycleOperationResult {
        store
            .write_blob(request(store, op_id, owner, range), value)
            .unwrap()
    }

    fn read_lifecycle_trace(path: &Path) -> Vec<LifecycleTraceEvent> {
        BufReader::new(File::open(path).unwrap())
            .lines()
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .collect()
    }

    #[test]
    fn lifecycle_trace_reader_identity_defaults_preserve_old_sequence() {
        let fixture = Fixture::new("trace-reader-identity-compat");
        let trace_path = fixture.root.join("trace.jsonl");
        let store = fixture.open("trace-reader-identity-compat");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 7, range, b"data");
        drop(store);

        let first_line = std::fs::read_to_string(&trace_path)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_owned();
        let mut old_json: serde_json::Value = serde_json::from_str(&first_line).unwrap();
        let object = old_json.as_object_mut().unwrap();
        object.remove("request_owner");
        object.remove("read_lease_id");
        object.remove("active_candidate_op_ids");
        object.remove("active_read_lease_ids");
        object.remove("mapping_offset");
        object.remove("mapping_length");
        object.insert("seq".to_owned(), 41.into());
        object.insert("monotonic_ns".to_owned(), 41.into());
        assert!(old_json.get("request_owner").is_none());
        assert!(old_json.get("read_lease_id").is_none());
        let old_event: LifecycleTraceEvent = serde_json::from_value(old_json.clone()).unwrap();
        assert_eq!(old_event.request_owner, 0);
        assert_eq!(old_event.read_lease_id, 0);
        assert!(old_event.active_candidate_op_ids.is_empty());
        assert!(old_event.active_read_lease_ids.is_empty());
        assert_eq!(old_event.mapping_offset, 0);
        assert_eq!(old_event.mapping_length, 0);
        std::fs::write(
            &trace_path,
            format!("{}\n", serde_json::to_string(&old_json).unwrap()),
        )
        .unwrap();

        let trace = LifecycleTrace::open(&trace_path, "new-run".to_owned()).unwrap();
        trace.emit(old_event).unwrap();
        drop(trace);

        let events = read_lifecycle_trace(&trace_path);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, 41);
        assert_eq!(events[1].seq, 42);
        assert_eq!(events[1].monotonic_ns, 42);
        assert_eq!(events[1].request_owner, 0);
        assert_eq!(events[1].read_lease_id, 0);
        assert!(events[1].active_candidate_op_ids.is_empty());
        assert!(events[1].active_read_lease_ids.is_empty());
        assert_eq!(events[1].mapping_offset, 0);
        assert_eq!(events[1].mapping_length, 0);
    }

    #[test]
    fn lifecycle_trace_records_direct_store_physical_range() {
        let fixture = Fixture::new("trace-direct-store-physical-range");
        let trace_path = fixture.root.join("trace.jsonl");
        let trace =
            LifecycleTrace::open_with_stdout(&trace_path, "direct-range-run".to_owned(), true)
                .unwrap();
        let event = |name: &str| LifecycleTraceEvent {
            schema_version: "badfs.lifecycle.v1".to_owned(),
            run_id: String::new(),
            seq: 0,
            monotonic_ns: 0,
            actor: "client-7".to_owned(),
            host: String::new(),
            pid: std::process::id(),
            op_id: 9,
            file_id: 1,
            logical_range: "0:4096".to_owned(),
            layout_epoch: 2,
            extent_id: 3,
            extent_generation: 4,
            owner: 7,
            request_owner: 0,
            read_lease_id: 0,
            active_candidate_op_ids: Vec::new(),
            active_read_lease_ids: Vec::new(),
            lease_id: "extent-3-4".to_owned(),
            lease_epoch: 5,
            state_from: "Prepared".to_owned(),
            state_to: "Writing".to_owned(),
            wal_lsn: 0,
            snapshot_lsn: 0,
            fault_point: String::new(),
            fault_seed: 0,
            fault_trigger_limit: 0,
            result: "pending".to_owned(),
            error: String::new(),
            checksum: "0000000000000000".to_owned(),
            persist_state: "not_persisted".to_owned(),
            committed: false,
            published: false,
            fenced: false,
            mapping_offset: 0x4000,
            mapping_length: 0x1000,
            event: name.to_owned(),
        };
        trace.emit(event("store_direct_begin")).unwrap();
        trace.emit(event("store_direct_success")).unwrap();
        drop(trace);

        let events = read_lifecycle_trace(&trace_path);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event, "store_direct_begin");
        assert_eq!(events[1].event, "store_direct_success");
        assert!(events
            .iter()
            .all(|event| event.mapping_offset == 0x4000 && event.mapping_length == 0x1000));
    }

    #[test]
    fn lifecycle_trace_records_candidate_overlap_from_locked_state() {
        let fixture = Fixture::new("trace-candidate-overlap");
        let trace_path = fixture.root.join("trace.jsonl");
        let store = fixture.open("trace-candidate-overlap");
        let first_range = LogicalRange::new(0, 4).unwrap();
        let second_range = LogicalRange::new(4, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();

        store
            .reserve(request(&store, 101, 11, first_range))
            .unwrap();
        store
            .reserve(request(&store, 202, 22, second_range))
            .unwrap();
        assert_eq!(
            store
                .write_blob(request(&store, 101, 11, first_range), b"aaaa")
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        let third_range = LogicalRange::new(8, 4).unwrap();
        store
            .reserve(request(&store, 303, 33, third_range))
            .unwrap();
        drop(store);

        let events = read_lifecycle_trace(&trace_path);
        let first = events
            .iter()
            .find(|event| event.event == "reserve" && event.op_id == 101)
            .unwrap();
        let second = events
            .iter()
            .find(|event| event.event == "reserve" && event.op_id == 202)
            .unwrap();
        let third = events
            .iter()
            .find(|event| event.event == "reserve" && event.op_id == 303)
            .unwrap();
        assert_eq!(first.active_candidate_op_ids, vec![101]);
        assert_eq!(second.active_candidate_op_ids, vec![101, 202]);
        assert_eq!(third.active_candidate_op_ids, vec![202, 303]);
        assert!(events
            .iter()
            .all(|event| event.active_read_lease_ids.is_empty()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_read_trace_reader_identity_distinguishes_overlapping_readers() {
        let fixture = Fixture::new("trace-reader-identity");
        let (store, _pool) = fixture.open_direct("trace-reader-identity");
        let trace_path = fixture.root.join("direct-trace.jsonl");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xface);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"data");

        let first = store.acquire_read(101, 1, range, region).unwrap().lease;
        let second = store.acquire_read(202, 1, range, region).unwrap().lease;
        assert_ne!(first.read_lease_id, second.read_lease_id);
        assert!(store.release_read(first, true).unwrap().first_release);
        assert!(!store.release_read(first, true).unwrap().first_release);
        assert!(store.release_read(second, true).unwrap().first_release);
        let third = store.acquire_read(303, 1, range, region).unwrap().lease;
        assert!(store.release_read(third, true).unwrap().first_release);
        drop(store);

        let events = read_lifecycle_trace(&trace_path);
        let grants: Vec<&LifecycleTraceEvent> = events
            .iter()
            .filter(|event| event.event == "grant_direct_read")
            .collect();
        let releases: Vec<&LifecycleTraceEvent> = events
            .iter()
            .filter(|event| event.event == "release_direct_read")
            .collect();
        let replays: Vec<&LifecycleTraceEvent> = events
            .iter()
            .filter(|event| event.event == "replay_release_direct_read")
            .collect();
        assert_eq!(grants.len(), 3);
        assert_eq!(releases.len(), 3);
        assert_eq!(replays.len(), 1);

        for lease in IntoIterator::into_iter([first, second, third]) {
            let grant = grants
                .iter()
                .copied()
                .find(|event| event.read_lease_id == lease.read_lease_id)
                .unwrap();
            assert_eq!(grant.request_owner, lease.owner);
            assert_eq!(grant.owner, 0);
            let release = releases
                .iter()
                .copied()
                .find(|event| event.read_lease_id == lease.read_lease_id)
                .unwrap();
            assert_eq!(release.request_owner, lease.owner);
            assert_eq!(release.read_lease_id, grant.read_lease_id);
            assert!(grant.seq < release.seq);
        }

        let first_grant = grants
            .iter()
            .copied()
            .find(|event| event.read_lease_id == first.read_lease_id)
            .unwrap();
        let second_grant = grants
            .iter()
            .copied()
            .find(|event| event.read_lease_id == second.read_lease_id)
            .unwrap();
        let first_release = releases
            .iter()
            .copied()
            .find(|event| event.read_lease_id == first.read_lease_id)
            .unwrap();
        let third_grant = grants
            .iter()
            .copied()
            .find(|event| event.read_lease_id == third.read_lease_id)
            .unwrap();
        assert_eq!(first_grant.active_read_lease_ids, vec![first.read_lease_id]);
        assert_eq!(
            second_grant.active_read_lease_ids,
            vec![first.read_lease_id, second.read_lease_id]
        );
        assert_eq!(third_grant.active_read_lease_ids, vec![third.read_lease_id]);
        assert!(releases
            .iter()
            .all(|event| event.active_read_lease_ids.is_empty()));
        assert!(first_grant.seq < second_grant.seq);
        assert!(second_grant.seq < first_release.seq);
        assert_eq!(replays[0].request_owner, first.owner);
        assert_eq!(replays[0].read_lease_id, first.read_lease_id);
        assert!(events.iter().all(|event| event.monotonic_ns == event.seq));
        assert!(events
            .iter()
            .filter(|event| {
                !matches!(
                    event.event.as_str(),
                    "grant_direct_read" | "release_direct_read" | "replay_release_direct_read"
                )
            })
            .all(|event| event.request_owner == 0 && event.read_lease_id == 0));
        assert!(events
            .iter()
            .filter(|event| event.event != "reserve")
            .all(|event| event.active_candidate_op_ids.is_empty()));
    }

    #[cfg(target_os = "linux")]
    fn mapped_write_and_checksum(
        path: &Path,
        grant: LifecycleDirectGrant,
        dirty_offset: u32,
        data: &[u8],
    ) -> u64 {
        let mapping = FabricRegionMapping::open(
            path,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping
            .write(grant.mapping_offset + u64::from(dirty_offset), data)
            .unwrap();
        let full = mapping
            .read(grant.mapping_offset, grant.data_length as usize)
            .unwrap();
        let checksum = fabric_checksum(&full);
        drop(mapping);
        checksum
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_candidate_maps_only_its_v2_extent_and_is_invisible_until_publish() {
        let fixture = Fixture::new("direct-candidate");
        let (store, pool) = fixture.open_direct("direct-candidate");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        assert!(matches!(
            store.store_direct(lease, 0, 4, fabric_checksum(b"old!"), None),
            Err(Error::Invalid)
        ));
        let grant = store
            .direct_grant(lease, FabricRegionId::from_u128(0x1234))
            .unwrap();
        assert_eq!(grant.lease, lease);
        assert_eq!(grant.data_length, 4);
        assert_eq!(grant.mapping_length, CXL_EXTENT_PAGE_SIZE as u64);
        assert!(grant.mapping_offset > 0);
        assert!(grant.mapping_length < std::fs::metadata(&pool).unwrap().len());

        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        assert_eq!(
            mapping
                .read(grant.mapping_offset, grant.data_length as usize)
                .unwrap(),
            b"old!"
        );
        assert!(mapping.read(grant.mapping_offset - 1, 1).is_err());
        assert!(mapping
            .write(grant.mapping_offset + grant.mapping_length, b"x")
            .is_err());
        mapping.write(grant.mapping_offset, b"new!").unwrap();
        let full = mapping.read(grant.mapping_offset, 4).unwrap();
        let checksum = fabric_checksum(&full);
        drop(mapping);

        assert_eq!(store.read(1, range).unwrap().data, b"old!");
        store.store_direct(lease, 0, 4, checksum, None).unwrap();
        store.persist(lease, None).unwrap();
        store.commit(lease, checksum, None).unwrap();
        assert_eq!(store.read(1, range).unwrap().data, b"old!");
        assert_eq!(
            store.publish(lease, None).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.read(1, range).unwrap().data, b"new!");

        let events = read_lifecycle_trace(&fixture.root.join("direct-trace.jsonl"));
        let begin = events
            .iter()
            .find(|event| event.op_id == lease.op_id && event.event == "store_direct_begin")
            .unwrap();
        let success = events
            .iter()
            .find(|event| event.op_id == lease.op_id && event.event == "store_direct_success")
            .unwrap();
        assert_eq!(begin.mapping_offset, grant.mapping_offset);
        assert_eq!(begin.mapping_length, grant.mapping_length);
        assert_eq!(success.mapping_offset, grant.mapping_offset);
        assert_eq!(success.mapping_length, grant.mapping_length);
        assert!(begin.seq < success.seq);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_read_lease_preserves_cow_generation_and_blocks_software_reuse() {
        let fixture = Fixture::new("direct-read-cow");
        let (store, pool) = fixture.open_direct("direct-read-cow");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xfeed);
        store.ensure_file(1, "/file").unwrap();
        let first = publish_value(&store, 1, 11, range, b"old!");

        let old = store.acquire_read(101, 1, range, region).unwrap();
        assert_eq!(old.lease.extent_id, first.extent_id);
        assert_eq!(
            store.validate_read(old.lease).unwrap().status,
            LifecycleReadLeaseStatus::Active
        );
        let old_mapping = FabricRegionMapping::open(
            &pool,
            old.mapping_offset,
            old.mapping_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        assert_eq!(
            old_mapping
                .read(old.mapping_offset, old.data_length as usize)
                .unwrap(),
            b"old!"
        );
        let write_error = old_mapping.write(old.mapping_offset, b"bad!").unwrap_err();
        assert_eq!(write_error.kind(), std::io::ErrorKind::PermissionDenied);

        let second = publish_value(&store, 2, 22, range, b"new!");
        assert_ne!(second.extent_id, first.extent_id);
        assert_eq!(
            store.validate_read(old.lease).unwrap().status,
            LifecycleReadLeaseStatus::Retired
        );
        assert_eq!(
            old_mapping
                .read(old.mapping_offset, old.data_length as usize)
                .unwrap(),
            b"old!"
        );

        let new = store.acquire_read(202, 1, range, region).unwrap();
        assert_eq!(new.lease.extent_id, second.extent_id);
        let new_mapping = FabricRegionMapping::open(
            &pool,
            new.mapping_offset,
            new.mapping_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        assert_eq!(
            new_mapping
                .read(new.mapping_offset, new.data_length as usize)
                .unwrap(),
            b"new!"
        );

        old_mapping.unmap().unwrap();
        let released = store.release_read(old.lease, true).unwrap();
        assert!(released.first_release);
        assert!(released.completed);
        assert!(!store.release_read(old.lease, true).unwrap().first_release);
        assert_eq!(
            store.validate_read(old.lease).unwrap().status,
            LifecycleReadLeaseStatus::Released
        );
        new_mapping.unmap().unwrap();
        store.release_read(new.lease, true).unwrap();

        assert!(matches!(
            store.fence(first.extent_id, None),
            Err(Error::NotSupported)
        ));
        let audit = store.audit().unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_read_restart_invalidates_lease_without_clearing_reuse_guard() {
        let fixture = Fixture::new("direct-read-restart");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xbeef);
        let (store, _pool) = fixture.open_direct("direct-read-before-restart");
        store.ensure_file(1, "/file").unwrap();
        let first = publish_value(&store, 1, 11, range, b"old!");
        let lease = store.acquire_read(101, 1, range, region).unwrap().lease;
        drop(store);

        let (recovered, _pool) = fixture.open_direct("direct-read-after-restart");
        assert_eq!(
            recovered.validate_read(lease).unwrap().status,
            LifecycleReadLeaseStatus::Stale
        );
        publish_value(&recovered, 2, 22, range, b"new!");
        assert!(matches!(
            recovered.fence(first.extent_id, None),
            Err(Error::NotSupported)
        ));
        assert_eq!(recovered.audit().unwrap().direct_mapped_extents, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_store_rechecks_checksum_at_seal_commit_and_publish() {
        let fixture = Fixture::new("direct-checksums");
        let (store, pool) = fixture.open_direct("direct-checksums");
        let region = FabricRegionId::from_u128(0x5678);
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let seal = store.reserve(request(&store, 2, 22, range)).unwrap();
        let seal_lease = seal.lease().unwrap();
        store.prepare(seal_lease, None).unwrap();
        let seal_grant = store.direct_grant(seal_lease, region).unwrap();
        mapped_write_and_checksum(&pool, seal_grant, 0, b"one!");
        let rejected = store
            .store_direct(seal_lease, 0, 4, fabric_checksum(b"wrong"), None)
            .unwrap();
        assert_eq!(rejected.status, LifecycleOperationStatus::Eio);
        assert_eq!(rejected.error, "direct_checksum_mismatch_at_seal");

        let commit = store.reserve(request(&store, 3, 33, range)).unwrap();
        let commit_lease = commit.lease().unwrap();
        store.prepare(commit_lease, None).unwrap();
        let commit_grant = store.direct_grant(commit_lease, region).unwrap();
        let commit_checksum = mapped_write_and_checksum(&pool, commit_grant, 0, b"two!");
        store
            .store_direct(commit_lease, 0, 4, commit_checksum, None)
            .unwrap();
        mapped_write_and_checksum(&pool, commit_grant, 0, b"evil");
        store.persist(commit_lease, None).unwrap();
        let rejected = store.commit(commit_lease, commit_checksum, None).unwrap();
        assert_eq!(rejected.status, LifecycleOperationStatus::Eio);
        assert_eq!(rejected.error, "checksum_mismatch_at_commit");

        let publish = store.reserve(request(&store, 4, 44, range)).unwrap();
        let publish_lease = publish.lease().unwrap();
        store.prepare(publish_lease, None).unwrap();
        let publish_grant = store.direct_grant(publish_lease, region).unwrap();
        let publish_checksum = mapped_write_and_checksum(&pool, publish_grant, 0, b"tri3");
        store
            .store_direct(publish_lease, 0, 4, publish_checksum, None)
            .unwrap();
        store.persist(publish_lease, None).unwrap();
        store.commit(publish_lease, publish_checksum, None).unwrap();
        mapped_write_and_checksum(&pool, publish_grant, 0, b"oops");
        let rejected = store.publish(publish_lease, None).unwrap();
        assert_eq!(rejected.status, LifecycleOperationStatus::Eio);
        assert_eq!(rejected.error, "checksum_mismatch_at_publish");
        assert_eq!(store.read(1, range).unwrap().data, b"old!");
        assert_eq!(store.audit().unwrap().quarantined_extents, 3);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_mapped_retired_extent_requires_hardware_revoke_before_reuse() {
        let fixture = Fixture::new("direct-revoke-gate");
        let (store, pool) = fixture.open_direct("direct-revoke-gate");
        let region = FabricRegionId::from_u128(0x7777);
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();

        let first = store.reserve(request(&store, 1, 11, range)).unwrap();
        let first_lease = first.lease().unwrap();
        store.prepare(first_lease, None).unwrap();
        let first_grant = store.direct_grant(first_lease, region).unwrap();
        let stale_mapping = FabricRegionMapping::open(
            &pool,
            first_grant.mapping_offset,
            first_grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        stale_mapping
            .write(first_grant.mapping_offset, b"old!")
            .unwrap();
        let full = stale_mapping
            .read(first_grant.mapping_offset, first_grant.data_length as usize)
            .unwrap();
        let first_checksum = fabric_checksum(&full);
        // Deliberately keep `stale_mapping` alive across seal, publish, retire,
        // and attempted reuse. The server cannot revoke this mapping in
        // software, so direct-mapped physical ranges must not enter reusable.
        store
            .store_direct(first_lease, 0, 4, first_checksum, None)
            .unwrap();
        store.persist(first_lease, None).unwrap();
        store.commit(first_lease, first_checksum, None).unwrap();
        store.publish(first_lease, None).unwrap();
        assert_eq!(store.read(1, range).unwrap().data, b"old!");

        let replacement = publish_value(&store, 2, 22, range, b"new!");
        assert_ne!(replacement.extent_id, first_lease.extent_id);
        assert_eq!(store.read(1, range).unwrap().data, b"new!");
        assert!(store
            .retired_or_quarantined_extents()
            .unwrap()
            .contains(&first_lease.extent_id));
        assert!(matches!(
            store.fence(first_lease.extent_id, None),
            Err(Error::NotSupported)
        ));
        assert!(matches!(
            store.reclaim(first_lease.extent_id),
            Err(Error::Invalid)
        ));
        assert_eq!(store.audit().unwrap().reusable_extents, 0);

        stale_mapping
            .write(first_grant.mapping_offset, b"evil")
            .unwrap();
        assert_eq!(store.read(1, range).unwrap().data, b"new!");
    }

    #[test]
    fn direct_mapping_failure_falls_back_to_lifecycle_blob_not_legacy_in_place() {
        let fixture = Fixture::new("direct-fallback");
        let store = fixture.open("direct-fallback");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        assert!(matches!(
            store.direct_grant(lease, FabricRegionId::from_u128(0x9abc)),
            Err(Error::NotSupported)
        ));
        let stored = store.store_blob(lease, 0, b"blob", None).unwrap();
        store.persist(lease, None).unwrap();
        store.commit(lease, stored.checksum, None).unwrap();
        store.publish(lease, None).unwrap();
        assert_eq!(store.read(1, range).unwrap().data, b"blob");
    }

    #[test]
    fn disconnect_with_live_direct_mapping_quarantines_without_reuse() {
        let fixture = Fixture::new("direct-disconnect");
        let (store, _pool) = fixture.open_direct("direct-disconnect");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        store
            .direct_grant(lease, FabricRegionId::from_u128(0xdef0))
            .unwrap();
        assert_eq!(store.owner_died(11).unwrap(), 1);
        assert_eq!(
            store.status(1).unwrap().status,
            LifecycleOperationStatus::Eio
        );
        let next = store.reserve(request(&store, 2, 22, range)).unwrap();
        assert_ne!(next.extent_id, lease.extent_id);
        assert_eq!(store.audit().unwrap().quarantined_extents, 1);
    }

    #[test]
    fn bounded_direct_store_refuses_allocation_after_quarantine_capacity() {
        let fixture = Fixture::new("direct-capacity");
        let (store, _pool) = fixture.open_direct_bounded("direct-capacity", 2);
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();

        for (op_id, owner) in [(1, 11), (2, 22)] {
            let reserved = store.reserve(request(&store, op_id, owner, range)).unwrap();
            let lease = reserved.lease().unwrap();
            store.prepare(lease, None).unwrap();
            store
                .direct_grant(lease, FabricRegionId::from_u128(0xcafe))
                .unwrap();
            assert_eq!(store.owner_died(owner).unwrap(), 1);
        }

        assert!(matches!(
            store.reserve(request(&store, 3, 33, range)),
            Err(Error::NoSpace)
        ));
        assert_eq!(store.audit().unwrap().quarantined_extents, 2);
    }

    #[test]
    fn blob_candidate_is_invisible_until_publish_and_survives_reopen() {
        let fixture = Fixture::new("happy-reopen");
        let range = LogicalRange::new(0, 4).unwrap();
        let first_extent;
        {
            let store = fixture.open("happy-reopen");
            store.ensure_file(1, "/file").unwrap();
            let first = publish_value(&store, 1, 11, range, b"old!");
            assert_eq!(first.status, LifecycleOperationStatus::Success);
            first_extent = first.extent_id;
            assert_eq!(store.read(1, range).unwrap().data, b"old!");

            let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
            let lease = reserved.lease().unwrap();
            store.prepare(lease, None).unwrap();
            store.store_blob(lease, 0, b"new!", None).unwrap();
            store.persist(lease, None).unwrap();
            let checksum = store.status(2).unwrap().checksum;
            store.commit(lease, checksum, None).unwrap();
            assert_eq!(store.read(1, range).unwrap().data, b"old!");
            assert_eq!(
                store.publish(lease, None).unwrap().status,
                LifecycleOperationStatus::Success
            );
            assert_eq!(store.read(1, range).unwrap().data, b"new!");
        }

        let store = fixture.open("happy-reopen");
        assert_eq!(
            store.status(2).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.read(1, range).unwrap().data, b"new!");
        assert!(store
            .retired_or_quarantined_extents()
            .unwrap()
            .contains(&first_extent));
        store.fence(first_extent, None).unwrap();
        store.reclaim(first_extent).unwrap();

        let second_range = LogicalRange::new(4096, 4).unwrap();
        let reused = publish_value(&store, 3, 33, second_range, b"more");
        assert_eq!(reused.extent_id, first_extent);
        assert_eq!(reused.extent_generation, 2);
    }

    #[test]
    fn persist_eio_never_publishes_candidate() {
        let fixture = Fixture::new("persist-eio");
        let store = fixture.open("persist-eio");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let mut update = request(&store, 2, 22, range);
        update.failpoint = Some(LifecycleFailpointSpec::eio(
            LifecycleFailpoint::PersistEio,
            7001,
        ));
        let result = store.write_blob(update, b"new!").unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Eio);
        assert_eq!(result.error, "persist_eio");
        assert_eq!(store.read(1, range).unwrap().data, b"old!");
        assert_eq!(store.audit().unwrap().quarantined_extents, 1);
    }

    #[test]
    fn real_range_provider_failure_is_eio_quarantined_and_never_published() {
        let fixture = Fixture::new("provider-persist-eio");
        let pool = fixture.root.join("aligned.pool");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 4, alignment).unwrap();
        let backend = Arc::new(
            CxlDaxBackend::open_aligned(
                pool.to_str().unwrap(),
                geometry.required_bytes as u64,
                1,
                4,
                alignment,
                Arc::new(FailPayloadPersistProvider),
            )
            .unwrap(),
        );
        let store = LifecycleStore::open_bounded(
            backend.clone(),
            fixture.root.join("provider-state.bin"),
            fixture.root.join("provider-trace.jsonl"),
            "provider-persist-eio",
            false,
            4,
        )
        .unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        store.store_blob(lease, 0, b"data", None).unwrap();

        let result = store.persist(lease, None).unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Eio);
        assert_eq!(result.error, "backend_persist_eio");
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
        assert_eq!(store.audit().unwrap().quarantined_extents, 1);
        assert_eq!(store.audit().unwrap().reusable_extents, 0);
        assert!(matches!(
            store.reclaim(lease.extent_id),
            Err(Error::Invalid)
        ));
        assert!(
            !backend.is_failed(),
            "payload failure quarantines one candidate"
        );

        let next = store
            .reserve(request(&store, 2, 22, LogicalRange::new(4096, 4).unwrap()))
            .unwrap();
        assert_ne!(next.extent_id, lease.extent_id);
    }

    #[test]
    fn operation_replay_range_conflict_and_stale_lease_are_rejected() {
        let fixture = Fixture::new("replay-conflict");
        let store = fixture.open("replay-conflict");
        store.ensure_file(1, "/file").unwrap();
        let range = LogicalRange::new(0, 8).unwrap();
        let first_request = request(&store, 1, 11, range);
        let first = store.reserve(first_request.clone()).unwrap();
        assert_eq!(first, store.reserve(first_request).unwrap());

        let overlap = LogicalRange::new(4, 4).unwrap();
        let conflict = store.reserve(request(&store, 2, 22, overlap)).unwrap();
        assert_eq!(conflict.status, LifecycleOperationStatus::Conflict);

        let lease = first.lease().unwrap();
        store.prepare(lease, None).unwrap();
        let mut forged_owner = lease;
        forged_owner.owner = 99;
        assert!(matches!(
            store.store_blob(forged_owner, 0, b"12345678", None),
            Err(Error::Invalid)
        ));
        let mut stale = lease;
        stale.extent_generation = stale.extent_generation.saturating_add(1);
        assert!(matches!(
            store.store_blob(stale, 0, b"12345678", None),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn committed_persisted_operation_can_publish_after_restart() {
        let fixture = Fixture::new("committed-replay");
        let range = LogicalRange::new(0, 4).unwrap();
        let lease;
        {
            let store = fixture.open("committed-replay");
            store.ensure_file(1, "/file").unwrap();
            let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
            lease = reserved.lease().unwrap();
            store.prepare(lease, None).unwrap();
            store.store_blob(lease, 0, b"data", None).unwrap();
            store.persist(lease, None).unwrap();
            let checksum = store.status(1).unwrap().checksum;
            store.commit(lease, checksum, None).unwrap();
        }

        let store = fixture.open("committed-replay");
        assert_eq!(
            store.status(1).unwrap().status,
            LifecycleOperationStatus::Pending
        );
        assert_eq!(
            store.publish(lease, None).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.read(1, range).unwrap().data, b"data");
    }

    #[test]
    fn committed_operation_survives_owner_disconnect_for_status_replay() {
        let fixture = Fixture::new("committed-disconnect");
        let store = fixture.open("committed-disconnect");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        let stored = store.store_blob(lease, 0, b"data", None).unwrap();
        store.persist(lease, None).unwrap();
        store.commit(lease, stored.checksum, None).unwrap();

        assert_eq!(store.owner_died(11).unwrap(), 1);
        let status = store.status(1).unwrap();
        assert_eq!(status.status, LifecycleOperationStatus::Pending);
        assert_eq!(status.extent_generation, lease.extent_generation);
        assert_eq!(
            store.publish(lease, None).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.read(1, range).unwrap().data, b"data");
    }

    #[test]
    fn exact_range_mode_rejects_incompatible_published_overlap() {
        let fixture = Fixture::new("published-overlap");
        let store = fixture.open("published-overlap");
        let published_range = LogicalRange::new(0, 8).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, published_range, b"12345678");

        let overlap = LogicalRange::new(4, 4).unwrap();
        let result = store.reserve(request(&store, 2, 22, overlap)).unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Conflict);
        assert_eq!(result.error, "range_conflict");
        assert_eq!(store.read(1, published_range).unwrap().data, b"12345678");
    }

    #[test]
    fn uncertain_store_is_quarantined_on_restart() {
        let fixture = Fixture::new("uncertain-restart");
        let range = LogicalRange::new(0, 4).unwrap();
        {
            let store = fixture.open("uncertain-restart");
            store.ensure_file(1, "/file").unwrap();
            let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
            let lease = reserved.lease().unwrap();
            store.prepare(lease, None).unwrap();
            store.store_blob(lease, 0, b"data", None).unwrap();
        }
        let store = fixture.open("uncertain-restart");
        assert_eq!(
            store.status(1).unwrap().status,
            LifecycleOperationStatus::Eio
        );
        assert_eq!(store.audit().unwrap().quarantined_extents, 1);
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
    }

    #[test]
    fn truncate_and_unlink_order_candidates_and_published_layout() {
        let fixture = Fixture::new("destructive");
        let store = fixture.open("destructive");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(store.file_info(1).unwrap().name, "/file");
        publish_value(&store, 1, 11, range, b"old!");
        store.rename_file(1, "/renamed").unwrap();
        let renamed = store.file_info(1).unwrap();
        assert!(renamed.exists);
        assert_eq!(renamed.name, "/renamed");
        let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
        store.truncate_range(1, range).unwrap();
        assert_eq!(
            store.status(2).unwrap().status,
            LifecycleOperationStatus::Stale
        );
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
        assert_eq!(
            store
                .prepare(reserved.lease().unwrap(), None)
                .unwrap()
                .status,
            LifecycleOperationStatus::Stale
        );
        store.unlink_file(1).unwrap();
        assert!(!store.file_info(1).unwrap().exists);
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
    }

    #[test]
    fn publish_without_persist_is_a_named_negative_control() {
        let fixture = Fixture::new("publish-mutant");
        let store = fixture.open("publish-mutant");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let reserved = store.reserve(request(&store, 1, 11, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        let stored = store.store_blob(lease, 0, b"data", None).unwrap();
        store.commit(lease, stored.checksum, None).unwrap();
        let result = store.publish(lease, None).unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Eio);
        assert_eq!(result.error, "publish_without_persist");
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
    }

    #[test]
    fn request_scoped_failpoint_fires_once_and_retry_progresses() {
        let fixture = Fixture::new("fault-limit");
        let store = fixture.open("fault-limit");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let mut first = request(&store, 1, 11, range);
        first.failpoint = Some(LifecycleFailpointSpec::eio(
            LifecycleFailpoint::AfterReserve,
            8001,
        ));
        assert!(matches!(
            store.write_blob(first.clone(), b"data"),
            Err(Error::Io)
        ));
        let result = store.write_blob(first, b"data").unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Success);
        assert_eq!(store.read(1, range).unwrap().data, b"data");
    }

    #[test]
    fn durable_operation_id_grants_do_not_overlap() {
        let fixture = Fixture::new("operation-id-grants");
        let store = fixture.open("operation-id-grants");

        let first = store.grant_operation_ids(11, 3).unwrap();
        let second = store.grant_operation_ids(22, 2).unwrap();
        assert_eq!(
            first,
            LifecycleOperationIdGrant {
                owner: 11,
                first: 1,
                count: 3
            }
        );
        assert_eq!(
            second,
            LifecycleOperationIdGrant {
                owner: 22,
                first: 4,
                count: 2
            }
        );
        assert!(matches!(
            store.grant_operation_ids(11, 0),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            store.grant_operation_ids(11, MAX_OPERATION_ID_GRANT + 1),
            Err(Error::Invalid)
        ));

        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(
            store
                .write_blob(request(&store, 100, 11, range), b"data")
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.grant_operation_ids(33, 1).unwrap().first, 101);
        drop(store);

        let reopened = fixture.open("operation-id-grants-reopen");
        assert_eq!(reopened.grant_operation_ids(44, 2).unwrap().first, 102);
    }

    #[test]
    fn range_generation_allows_disjoint_progress_and_rejects_stale_replacement() {
        let fixture = Fixture::new("range-generation");
        let store = fixture.open("range-generation");
        let first_range = LogicalRange::new(0, 4).unwrap();
        let second_range = LogicalRange::new(4096, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();

        let first = LifecycleReserveRequest {
            op_id: 1,
            owner: 11,
            file_id: 1,
            range: first_range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        let second = LifecycleReserveRequest {
            op_id: 2,
            owner: 22,
            file_id: 1,
            range: second_range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        assert_eq!(
            store.write_blob(first, b"one!").unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(
            store.write_blob(second, b"two!").unwrap().status,
            LifecycleOperationStatus::Success
        );

        let stale = store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: 3,
                    owner: 33,
                    file_id: 1,
                    range: first_range,
                    precondition: LifecycleWritePrecondition::RangeGeneration(0),
                    failpoint: None,
                },
                b"bad!",
            )
            .unwrap();
        assert_eq!(stale.status, LifecycleOperationStatus::Stale);
        assert_eq!(stale.error, "range_generation_mismatch");
        assert_eq!(store.read(1, first_range).unwrap().data, b"one!");

        let generation = store.range_generation(1, first_range).unwrap();
        assert_ne!(generation, 0);
        let replacement = store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: 4,
                    owner: 44,
                    file_id: 1,
                    range: first_range,
                    precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                    failpoint: None,
                },
                b"new!",
            )
            .unwrap();
        assert_eq!(replacement.status, LifecycleOperationStatus::Success);
        assert_eq!(store.read(1, first_range).unwrap().data, b"new!");
    }

    #[test]
    fn truncate_file_zeroes_partial_tail_and_retires_suffix_idempotently() {
        let fixture = Fixture::new("truncate-file-size");
        let store = fixture.open("truncate-file-size");
        let first_range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let second_range = LogicalRange::new(BLOCK_SIZE as u64, BLOCK_SIZE as u32).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let first_data = vec![0x5a; BLOCK_SIZE];
        let second_data = vec![0xa5; BLOCK_SIZE];
        assert_eq!(
            store
                .write_blob(request(&store, 10, 11, first_range), &first_data)
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(
            store
                .write_blob(request(&store, 20, 11, second_range), &second_data)
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );

        store.truncate_file(1, 4).unwrap();
        let truncated = store.read(1, first_range).unwrap().data;
        assert_eq!(&truncated[..4], &[0x5a; 4]);
        assert!(truncated[4..].iter().all(|byte| *byte == 0));
        assert!(matches!(store.read(1, second_range), Err(Error::NotFound)));
        let live_after_first = store.audit().unwrap().backend_live_extents;

        store.truncate_file(1, 4).unwrap();
        assert_eq!(
            store.audit().unwrap().backend_live_extents,
            live_after_first,
            "replaying an already-zero tail must not allocate another extent"
        );
    }

    #[test]
    fn unlink_fences_new_reserve_and_normal_ensure_cannot_resurrect_inode() {
        let fixture = Fixture::new("unlink-no-resurrection");
        let store = fixture.open("unlink-no-resurrection");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(
            store
                .write_blob(request(&store, 1, 11, range), b"data")
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        store.unlink_file(1).unwrap();
        assert!(matches!(
            store.ensure_file(1, "/file-again"),
            Err(Error::NotFound)
        ));
        let result = store
            .reserve(LifecycleReserveRequest {
                op_id: 2,
                owner: 22,
                file_id: 1,
                range,
                precondition: LifecycleWritePrecondition::RangeGeneration(0),
                failpoint: None,
            })
            .unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::NotFound);
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
    }

    #[test]
    fn version_one_state_migrates_operation_id_boundary() {
        let fixture = Fixture::new("lifecycle-v1-migration");
        let range = LogicalRange::new(0, 4).unwrap();
        let mut operations = BTreeMap::new();
        operations.insert(
            41,
            LifecycleOperationResult {
                op_id: 41,
                owner: 11,
                file_id: 1,
                range,
                extent_id: 0,
                extent_generation: 0,
                lease_epoch: 0,
                layout_epoch: 1,
                status: LifecycleOperationStatus::NotFound,
                checksum: 0,
                error: "file_not_found".to_owned(),
            },
        );
        let old = LifecycleEnvelopeV1 {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION_V1,
            state: LifecycleDurableStateV1 {
                server_epoch: 1,
                layout_epoch: 1,
                namespace_epoch: 1,
                next_extent_id: 1,
                files: BTreeMap::new(),
                extents: BTreeMap::new(),
                layouts: BTreeMap::new(),
                operations,
                reusable: BTreeSet::new(),
                fault_counters: BTreeMap::new(),
            },
        };
        std::fs::write(
            fixture.root.join("state.bin"),
            bincode::serialize(&old).unwrap(),
        )
        .unwrap();

        let store = fixture.open("lifecycle-v1-migration");
        assert_eq!(store.grant_operation_ids(22, 2).unwrap().first, 42);
        drop(store);
        let persisted = std::fs::read(fixture.root.join("state.bin")).unwrap();
        assert_eq!(
            u16::from_le_bytes([persisted[8], persisted[9]]),
            LIFECYCLE_VERSION
        );
    }
}
