pub mod cxl_serving;
pub mod namespace;
mod rpc;
#[cfg(test)]
mod allocation_test;

use crate::cxl_serving::{
    with_observation_context, CxlServingClient, CxlServingEvidence, DirectCreateOutcome,
    DirectUnlinkOutcome, ServingClient,
};

use legofs_common::backend::LifecyclePublicationDescriptor;
use legofs_common::cred::Cred;
use legofs_common::fabric::{
    fabric_batch_limit, fabric_checksum, CxlBufferRef, FabricCapabilities, FabricDataPath,
    FabricEndpoint, FabricIoDirection, FabricKind, FabricPartition, FabricPathCounters,
    FabricPathStats, FabricRegionId, FabricSession, FABRIC_PROTOCOL_VERSION,
    FABRIC_STAGING_ALIGNMENT,
};
use legofs_common::fabric_mapping::{
    clean_local_range_sets_with_checkpoint, drain_local_persistence_with,
    persist_local_range_sets_with, FabricLocalPersistMechanism, FabricLocalPersistRangeSet,
    FabricMapAccess, FabricMapProtection, FabricRegionMapping, FabricWriteMappingPool,
};
use legofs_common::fs_ops::{
    fixed_request_close_prefix_len, DirectMutationCapacitySignal, FIXED_READ_CONTROL_MAX_ITEMS,
    LIFECYCLE_CLOSE_BATCH_MAX_ITEMS,
};
use legofs_common::lifecycle::{
    lifecycle_data_placement, lifecycle_direct_arena_slot_length_valid,
    lifecycle_direct_semantic_range_length_valid, lifecycle_remote_shard_file_id,
    lifecycle_remote_shard_identity, payload_persist_range_set_digest, HostPersistReceipt,
    LifecycleAudit, LifecycleDirectGrant, LifecycleDirectWriteBatchItem, LifecycleDirtySpan,
    LifecycleDurabilityProfile, LifecycleFailpointSpec, LifecycleFileInfo,
    LifecycleMappingPlacement, LifecycleOperationIdGrant, LifecycleOperationResult,
    LifecycleOperationStatus, LifecyclePhysicalRef, LifecycleReadGrant, LifecycleReadSnapshotEntry,
    LifecycleReadSnapshotGrant, LifecycleReadSnapshotLease, LifecycleReadSnapshotRelease,
    LifecycleReserveRequest, LifecycleWritePrecondition, LogicalRange, PayloadPersistTicket,
    PayloadPersistenceOwner, PayloadPublicationIdentity, LIFECYCLE_DIRECT_ARENA_MAX_SLOTS,
    LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, LIFECYCLE_NO_PAYLOAD_CHECKSUM, LIFECYCLE_READ_BATCH_MAX,
    LIFECYCLE_READ_RELEASE_MAX,
};
use legofs_common::locks::{LockKind, LockScope};
use legofs_common::rpc::*;
use legofs_common::serving_transport::bootstrap::{
    ServingBootstrapRequest, ServingLaneRole, SERVING_FORMAT_GENERATION,
};
use legofs_common::serving_transport::direct_metadata::{
    DirectFileOpenProof, DirectPinnedFileOpenOutcome,
};
use legofs_common::serving_transport::direct_mutation::DirectWriteDisposition;
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use legofs_common::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryCleanAuthorization, RecoveryCleanStop, RecoveryControlIdentity,
    RecoveryControlOp, RecoveryControlResponse, RecoveryLaneRetirement,
};
use legofs_common::txnlog::{TxnLog, TxnOp};
use libc::c_long;
use serde::Serialize;
use tarpc::tokio_serde::formats::Bincode;

use legofs_common::distributor::{ConsistentHashDistributor, Distributor, SimpleHashDistributor};

use legofs_common::data::data::BLOCK_SIZE;
use legofs_common::error::Error;
use legofs_common::error::Error::ForwardToKernel;
use legofs_common::fd_table::fd_table::HashmapFDTable;
use legofs_common::fd_table::fd_wrapper::{FileDescriptorManager, FileDescriptorWrapper};
use legofs_common::file::{
    DirEntries, FileType, OpenDir, OpenFile, OpenFileIdentity, SomethingOpen,
};
use legofs_common::metadata::metadata::Metadata;
use legofs_common::observation::{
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

type Result<U> = std::result::Result<U, legofs_common::error::Error>;
const LEGOFS_IOV_MAX: usize = 1024;
const LIFECYCLE_OPERATION_ID_BATCH: u32 = 4096;
const METADATA_UPDATE_RETRY_LIMIT: usize = 64;
const DIRECT_TRACE_SCHEMA: &str = "legofs.direct-map-trace.v1";
const LIFECYCLE_SMALL_RANGE: usize = 4 * 1024;
const LIFECYCLE_MEDIUM_IO_MAX: usize = 64 * 1024;
const WRITER_HOST_PERSIST_QUEUE_DEPTH: usize = 64;
// Seal a modest immutable window early enough that its cache-block cleans can
// overlap the IO500 write interval. The host-local suffix remains bounded
// independently below; only its final ordering drain is a foreground barrier.
const LIFECYCLE_WRITE_WINDOW_MAX_BYTES: usize = 4 * BLOCK_SIZE;
const LIFECYCLE_WRITE_ARENA_REFILL_MAX_BYTES: usize = 16 * BLOCK_SIZE;
// Bound reserved-through-receipted payload work independently of the 64 small-
// job slots. A 64 MiB budget allowed many expensive clean cohorts to accumulate
// at fsync. Keep at most one 4 MiB window here; the current not-yet-reserved
// write window has its own 4 MiB limit. Credit is not durability evidence.
const WRITER_HOST_PERSIST_BACKPRESSURE_BYTES: u64 = LIFECYCLE_WRITE_WINDOW_MAX_BYTES as u64;
// Bound the retained CLEANED+VOLATILE suffix and its eventual receipt batch.
const WRITER_HOST_PERSIST_COHORT_MAX: usize = WRITER_HOST_PERSIST_QUEUE_DEPTH;
// Bound one non-preemptible-looking CBO loop under functional emulation. The
// worker remains on one ordering agent across yields, and a real machine that
// completes the whole cohort within the time quantum performs no yield.
const WRITER_HOST_PERSIST_CLEAN_YIELD_INTERVAL: Duration = Duration::from_millis(2);
// Bound software work before consulting the OS clock. Reading it for every
// line can be much more expensive than the CBO itself (including clock API
// ordering barriers). This is 1 KiB for the selected 64-byte block provider,
// not the old 64 KiB outer-loop quantum. It is not a wall-time guarantee for
// an individual instruction or provider call.
const WRITER_HOST_PERSIST_CLEAN_CHECKPOINT_BLOCKS: u8 = 16;
// Successful persistence cohorts are a hot path on native CXL RAM.  Keep
// logarithmic timing samples for diagnosis without making stderr forwarding
// part of every fsync/close latency.  Failures are always reported below.
#[derive(Default)]
struct WriterPersistTimingSampler {
    samples: u64,
    boundaries: u8,
}

impl WriterPersistTimingSampler {
    fn sample(&mut self, jobs: usize, bytes: u64) -> bool {
        self.samples = self.samples.saturating_add(1);
        // At most four extra records per ordering agent. Sparse timing samples
        // alone cannot prove that a credit/byte boundary actually occurred.
        let jobs_bit = if jobs == WRITER_HOST_PERSIST_QUEUE_DEPTH {
            1
        } else if jobs > 0 && jobs < WRITER_HOST_PERSIST_QUEUE_DEPTH {
            2
        } else {
            0
        };
        let bytes_bit = if bytes == WRITER_HOST_PERSIST_BACKPRESSURE_BYTES {
            4
        } else if bytes > 0 && bytes < WRITER_HOST_PERSIST_BACKPRESSURE_BYTES {
            8
        } else {
            0
        };
        let observed = jobs_bit | bytes_bit;
        let first_boundary = observed & !self.boundaries != 0;
        self.boundaries |= observed;
        self.samples.is_power_of_two() || first_boundary
    }
}

fn writer_persist_diagnostic(args: std::fmt::Arguments<'_>) {
    // Format before touching stderr: write_fmt can otherwise send each field
    // separately, allowing MPI's multi-rank forwarding to interleave fields.
    // These bounded lines fit PIPE_BUF. Forwarder framing is still external;
    // a missing diagnostic never authorizes persistence or receipt success.
    let line = format!("{args}\n");
    let _ = std::io::stderr().lock().write_all(line.as_bytes());
}

#[inline]
fn writer_clean_checkpoint_due(blocks_since_check: &mut u8) -> bool {
    *blocks_since_check += 1;
    if *blocks_since_check == WRITER_HOST_PERSIST_CLEAN_CHECKPOINT_BLOCKS {
        *blocks_since_check = 0;
        true
    } else {
        false
    }
}

const _: () = assert!(WRITER_HOST_PERSIST_COHORT_MAX <= WRITER_HOST_PERSIST_QUEUE_DEPTH);
const _: () =
    assert!(LIFECYCLE_WRITE_WINDOW_MAX_BYTES as u64 <= WRITER_HOST_PERSIST_BACKPRESSURE_BYTES);
const DEFAULT_LIFECYCLE_READ_CACHE_ENTRIES: usize = 2048;
static RPC_CONTEXT_TEMPLATE: OnceLock<tarpc::context::Context> = OnceLock::new();

fn writer_thread_cpu_ns() -> Option<u64> {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut value) } != 0 {
        return None;
    }
    u64::try_from(value.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(value.tv_nsec).ok()?)
}

#[cfg(all(target_os = "linux", target_arch = "riscv64"))]
fn current_split_persistence_cpu() -> std::io::Result<u32> {
    let mut cpu = 0u32;
    let rc = unsafe {
        libc::syscall(
            libc::SYS_getcpu,
            &mut cpu as *mut u32,
            std::ptr::null_mut::<u32>(),
            std::ptr::null_mut::<libc::c_void>(),
        )
    };
    if rc == 0 {
        Ok(cpu)
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(all(target_os = "linux", target_arch = "riscv64"))]
fn bind_split_persistence_ordering_agent() -> std::io::Result<u32> {
    // A later RISC-V FENCE orders CBOs issued by the same hart. Retaining
    // cleans across scheduler quanta is therefore valid only if this worker
    // cannot migrate between its first clean and the final drain. Use the
    // kernel affinity ABI directly so this remains independent of libc's
    // optional CPU_SET helpers.
    const AFFINITY_WORDS: usize = 16;
    let cpu = current_split_persistence_cpu()?;
    let bit = usize::try_from(cpu)
        .map_err(|_| std::io::Error::other("persistence CPU index overflows usize"))?;
    if bit >= AFFINITY_WORDS * usize::BITS as usize {
        return Err(std::io::Error::other(
            "persistence CPU index exceeds fixed affinity envelope",
        ));
    }
    let mut affinity = [0usize; AFFINITY_WORDS];
    affinity[bit / usize::BITS as usize] = 1usize << (bit % usize::BITS as usize);
    let rc = unsafe {
        libc::syscall(
            libc::SYS_sched_setaffinity,
            0usize,
            std::mem::size_of_val(&affinity),
            affinity.as_ptr(),
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let observed = current_split_persistence_cpu()?;
    if observed != cpu {
        return Err(std::io::Error::other(
            "persistence worker did not enter its bound ordering agent",
        ));
    }
    Ok(cpu)
}

#[cfg(not(all(target_os = "linux", target_arch = "riscv64")))]
fn current_split_persistence_cpu() -> std::io::Result<u32> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "split persistence ordering agents require Linux on RISC-V",
    ))
}

#[cfg(not(all(target_os = "linux", target_arch = "riscv64")))]
fn bind_split_persistence_ordering_agent() -> std::io::Result<u32> {
    current_split_persistence_cpu()
}

tokio::task_local! {
    static APPLICATION_ADMISSION_ACTIVE: Arc<AtomicBool>;
}

#[derive(Debug, Default)]
struct ApplicationAdmissionState {
    active: u64,
    closed: bool,
    exclusive: bool,
    failed: bool,
}

#[derive(Debug, Default)]
struct ApplicationAdmission {
    state: Mutex<ApplicationAdmissionState>,
    changed: tokio::sync::Notify,
}

struct ApplicationAdmissionGuard<'a> {
    admission: &'a ApplicationAdmission,
    active: Arc<AtomicBool>,
}

struct ApplicationExclusiveGuard<'a> {
    admission: &'a ApplicationAdmission,
    active: bool,
}

impl ApplicationAdmission {
    async fn enter(&self) -> Result<ApplicationAdmissionGuard<'_>> {
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().map_err(|_| Error::Io)?;
                if state.failed {
                    return Err(Error::Io);
                }
                if !state.closed {
                    state.active = match state.active.checked_add(1) {
                        Some(active) => active,
                        None => {
                            state.failed = true;
                            state.closed = true;
                            return Err(Error::Io);
                        }
                    };
                    return Ok(ApplicationAdmissionGuard {
                        admission: self,
                        active: Arc::new(AtomicBool::new(true)),
                    });
                }
            }
            changed.await;
        }
    }

    async fn close_excluding(&self, excluded_active: u64) -> Result<ApplicationExclusiveGuard<'_>> {
        let guard = {
            let mut state = self.state.lock().map_err(|_| Error::Io)?;
            if state.failed || state.exclusive || excluded_active > state.active {
                return Err(Error::Io);
            }
            state.closed = true;
            state.exclusive = true;
            ApplicationExclusiveGuard {
                admission: self,
                active: true,
            }
        };
        loop {
            let changed = self.changed.notified();
            let active = self.state.lock().map_err(|_| Error::Io)?.active;
            if active < excluded_active {
                return Err(Error::Io);
            }
            if active == excluded_active {
                return Ok(guard);
            }
            changed.await;
        }
    }
}

impl Drop for ApplicationAdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.active.swap(false, Ordering::AcqRel) {
            return;
        }
        let mut state = self
            .admission
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match state.active.checked_sub(1) {
            Some(active) => state.active = active,
            None => {
                state.failed = true;
                state.closed = true;
            }
        }
        drop(state);
        self.admission.changed.notify_waiters();
    }
}

impl Drop for ApplicationExclusiveGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self
            .admission
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.exclusive {
            state.failed = true;
        }
        state.exclusive = false;
        state.closed = state.failed;
        self.active = false;
        drop(state);
        self.admission.changed.notify_waiters();
    }
}

fn required_nonzero_env_u64(name: &str) -> Result<u64> {
    legofs_common::env_compat::var(name)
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
    mapping: LifecycleWriteMapping,
    facts: DirectDeviceFacts,
    dirty_spans: Vec<LifecycleDirtySpan>,
    zero_initialized: bool,
}

struct DeferredWriterHostPersist {
    mapping: LifecycleWriteMapping,
    grant: LifecycleDirectGrant,
    facts: DirectDeviceFacts,
    ranges: Vec<(u32, u32)>,
}

struct WriterHostPersistJob {
    key: (usize, u64),
    client: ServingClient,
    receipt: HostPersistReceipt,
    material: DeferredWriterHostPersist,
    trace: Option<Arc<DirectMapTrace>>,
    owner: u64,
    map_alignment: u64,
}

struct WriterHostPersistCompletion {
    pending: Vec<((usize, u64), u64, u64)>,
    client: ServingClient,
    receipts: Result<Vec<HostPersistReceipt>>,
}

enum WriterHostPersistMessage {
    Cohort(Vec<WriterHostPersistJob>),
    Flush,
}

#[derive(Default)]
struct PendingWriterHostPersist {
    jobs: usize,
    bytes: u64,
}

#[derive(Default)]
struct WriterHostPersistProgress {
    pending: HashMap<(usize, u64), PendingWriterHostPersist>,
    pending_jobs: usize,
    pending_bytes: u64,
    failed: HashSet<(usize, u64)>,
    pending_sequences: BTreeSet<u64>,
    failed_sequences: BTreeSet<u64>,
    last_issued_sequence: u64,
}

struct WriterHostPersistState {
    persist_mechanism: FabricLocalPersistMechanism,
    progress: Mutex<WriterHostPersistProgress>,
    changed: tokio::sync::Notify,
    jobs_queued: AtomicU64,
    jobs_completed: AtomicU64,
    jobs_failed: AtomicU64,
    local_persist_ns: AtomicU64,
    local_clean_ns: AtomicU64,
    local_drain_ns: AtomicU64,
    receipt_submit_ns: AtomicU64,
    queue_wait_ns: AtomicU64,
    msync_persist_jobs: AtomicU64,
    zicbom_persist_jobs: AtomicU64,
    persist_cohorts: AtomicU64,
    provider_drains: AtomicU64,
    cohort_jobs: AtomicU64,
    max_cohort_jobs: AtomicU64,
    local_persist_ranges: AtomicU64,
    local_persist_bytes: AtomicU64,
    receipt_batches_submitted: AtomicU64,
    receipt_items_submitted: AtomicU64,
    drain_waits: AtomicU64,
    drain_wait_ns: AtomicU64,
    authority_apply_wait_polls: AtomicU64,
    authority_apply_wait_ns: AtomicU64,
    max_pending_jobs: AtomicU64,
    max_pending_bytes: AtomicU64,
}

impl WriterHostPersistState {
    fn new(persist_mechanism: FabricLocalPersistMechanism) -> Self {
        Self {
            persist_mechanism,
            progress: Mutex::new(WriterHostPersistProgress::default()),
            changed: tokio::sync::Notify::new(),
            jobs_queued: AtomicU64::new(0),
            jobs_completed: AtomicU64::new(0),
            jobs_failed: AtomicU64::new(0),
            local_persist_ns: AtomicU64::new(0),
            local_clean_ns: AtomicU64::new(0),
            local_drain_ns: AtomicU64::new(0),
            receipt_submit_ns: AtomicU64::new(0),
            queue_wait_ns: AtomicU64::new(0),
            msync_persist_jobs: AtomicU64::new(0),
            zicbom_persist_jobs: AtomicU64::new(0),
            persist_cohorts: AtomicU64::new(0),
            provider_drains: AtomicU64::new(0),
            cohort_jobs: AtomicU64::new(0),
            max_cohort_jobs: AtomicU64::new(0),
            local_persist_ranges: AtomicU64::new(0),
            local_persist_bytes: AtomicU64::new(0),
            receipt_batches_submitted: AtomicU64::new(0),
            receipt_items_submitted: AtomicU64::new(0),
            drain_waits: AtomicU64::new(0),
            drain_wait_ns: AtomicU64::new(0),
            authority_apply_wait_polls: AtomicU64::new(0),
            authority_apply_wait_ns: AtomicU64::new(0),
            max_pending_jobs: AtomicU64::new(0),
            max_pending_bytes: AtomicU64::new(0),
        }
    }
}

impl WriterHostPersistState {
    fn begin_batch(&self, entries: &[((usize, u64), u64)]) -> Result<Vec<u64>> {
        if entries.is_empty() || entries.len() > WRITER_HOST_PERSIST_QUEUE_DEPTH {
            return Err(Error::Invalid);
        }
        let batch_jobs = entries.len();
        let batch_bytes = entries.iter().try_fold(0u64, |total, (_, bytes)| {
            if *bytes == 0 {
                return Err(Error::Invalid);
            }
            total.checked_add(*bytes).ok_or(Error::Invalid)
        })?;
        if batch_bytes > WRITER_HOST_PERSIST_BACKPRESSURE_BYTES {
            return Err(Error::Invalid);
        }

        let mut progress = self.progress.lock().map_err(|_| Error::Io)?;
        let pending_jobs = progress
            .pending_jobs
            .checked_add(batch_jobs)
            .ok_or(Error::Io)?;
        let pending_bytes = progress
            .pending_bytes
            .checked_add(batch_bytes)
            .ok_or(Error::Io)?;
        if pending_jobs > WRITER_HOST_PERSIST_QUEUE_DEPTH
            || pending_bytes > WRITER_HOST_PERSIST_BACKPRESSURE_BYTES
        {
            return Err(Error::NoSpace);
        }

        let first_sequence = progress
            .last_issued_sequence
            .checked_add(1)
            .ok_or(Error::Io)?;
        let last_sequence = progress
            .last_issued_sequence
            .checked_add(u64::try_from(batch_jobs).map_err(|_| Error::Io)?)
            .ok_or(Error::Io)?;
        let sequences = (first_sequence..=last_sequence).collect::<Vec<_>>();
        if sequences
            .iter()
            .any(|sequence| progress.pending_sequences.contains(sequence))
        {
            return Err(Error::Io);
        }

        let mut additions = HashMap::<(usize, u64), PendingWriterHostPersist>::new();
        for &(key, bytes) in entries {
            let addition = additions.entry(key).or_default();
            addition.jobs = addition.jobs.checked_add(1).ok_or(Error::Io)?;
            addition.bytes = addition.bytes.checked_add(bytes).ok_or(Error::Io)?;
        }
        let mut updated_keys = Vec::with_capacity(additions.len());
        for (key, addition) in additions {
            let current = progress.pending.get(&key);
            updated_keys.push((
                key,
                PendingWriterHostPersist {
                    jobs: current
                        .map(|pending| pending.jobs)
                        .unwrap_or_default()
                        .checked_add(addition.jobs)
                        .ok_or(Error::Io)?,
                    bytes: current
                        .map(|pending| pending.bytes)
                        .unwrap_or_default()
                        .checked_add(addition.bytes)
                        .ok_or(Error::Io)?,
                },
            ));
        }

        progress.pending_sequences.extend(sequences.iter().copied());
        for (key, pending) in updated_keys {
            progress.pending.insert(key, pending);
        }
        progress.pending_jobs = pending_jobs;
        progress.pending_bytes = pending_bytes;
        progress.last_issued_sequence = last_sequence;
        self.max_pending_jobs
            .fetch_max(pending_jobs as u64, Ordering::Relaxed);
        self.max_pending_bytes
            .fetch_max(pending_bytes, Ordering::Relaxed);
        self.jobs_queued
            .fetch_add(batch_jobs as u64, Ordering::Relaxed);
        Ok(sequences)
    }

    fn begin(&self, key: (usize, u64), bytes: u64) -> Result<u64> {
        self.begin_batch(&[(key, bytes)])?
            .into_iter()
            .next()
            .ok_or(Error::Io)
    }

    fn begin_receipt_batch(
        &self,
        entries: &[((usize, u64), PayloadPersistTicket, u64)],
    ) -> Result<Vec<HostPersistReceipt>> {
        for (_, ticket, provider_generation) in entries {
            ticket.validate()?;
            if *provider_generation == 0 {
                return Err(Error::Invalid);
            }
        }
        let accounting = entries
            .iter()
            .map(|(key, ticket, _)| (*key, ticket.range_bytes))
            .collect::<Vec<_>>();
        let sequences = self.begin_batch(&accounting)?;
        let receipts = entries
            .iter()
            .zip(sequences.iter().copied())
            .map(|((_, ticket, provider_generation), sequence)| {
                HostPersistReceipt::new(*ticket, *provider_generation, sequence)
            })
            .collect::<Result<Vec<_>>>();
        if receipts.is_err() {
            for ((key, bytes), sequence) in accounting.into_iter().zip(sequences) {
                self.finish(key, bytes, sequence, false);
            }
        }
        receipts
    }

    fn finish(&self, key: (usize, u64), bytes: u64, sequence: u64, success: bool) {
        let reported_success = success;
        let mut progress = self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let accounted = if let Some(pending) = progress.pending.get_mut(&key) {
            if pending.jobs == 0 || bytes == 0 || pending.bytes < bytes {
                false
            } else {
                pending.jobs -= 1;
                pending.bytes -= bytes;
                true
            }
        } else {
            false
        };
        if accounted {
            progress.pending_jobs -= 1;
            progress.pending_bytes -= bytes;
            if progress
                .pending
                .get(&key)
                .is_some_and(|pending| pending.jobs == 0)
            {
                progress.pending.remove(&key);
            }
        }
        // A malformed completion must not consume the sequence: keeping it
        // pending makes every captured cut that includes it fail closed, and
        // still allows the correctly accounted terminal completion to retire
        // the bookkeeping entry.
        let sequence_accounted = accounted && progress.pending_sequences.remove(&sequence);
        let success = success && accounted && sequence_accounted;
        if success {
            self.jobs_completed.fetch_add(1, Ordering::Relaxed);
        } else {
            progress.failed.insert(key);
            progress.failed_sequences.insert(sequence);
            self.jobs_failed.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "LEGOFS_WRITER_PERSIST_FAILURE stage=completion_accounting server={} file={} sequence={} bytes={} reported_success={} key_accounted={} sequence_accounted={} pending_jobs={} pending_bytes={}",
                key.0,
                key.1,
                sequence,
                bytes,
                reported_success,
                accounted,
                sequence_accounted,
                progress.pending_jobs,
                progress.pending_bytes,
            );
        }
        drop(progress);
        self.changed.notify_waiters();
    }

    fn capture_completion_cut(&self) -> Result<u64> {
        Ok(self
            .progress
            .lock()
            .map_err(|_| Error::Io)?
            .last_issued_sequence)
    }

    fn completion_cut_outstanding(&self, cut: u64) -> Result<bool> {
        let progress = self.progress.lock().map_err(|_| Error::Io)?;
        if let Some(sequence) = progress.failed_sequences.range(..=cut).next() {
            eprintln!(
                "LEGOFS_WRITER_PERSIST_FAILURE stage=drain_observed cut={} failed_sequence={} pending_jobs={} pending_bytes={}",
                cut,
                sequence,
                progress.pending_jobs,
                progress.pending_bytes,
            );
            return Err(Error::Io);
        }
        Ok(match progress.pending_sequences.first() {
            Some(sequence) => *sequence <= cut,
            None => false,
        })
    }

    async fn wait_through(&self, cut: u64) -> Result<()> {
        let mut diagnostic_intervals = 0u64;
        loop {
            let changed = self.changed.notified();
            let status = {
                let progress = self.progress.lock().map_err(|_| Error::Io)?;
                if let Some(sequence) = progress.failed_sequences.range(..=cut).next() {
                    eprintln!(
                        "LEGOFS_WRITER_PERSIST_FAILURE stage=drain_observed cut={} failed_sequence={} pending_jobs={} pending_bytes={}",
                        cut,
                        sequence,
                        progress.pending_jobs,
                        progress.pending_bytes,
                    );
                    Some(Err(Error::Io))
                } else if match progress.pending_sequences.first() {
                    Some(sequence) => *sequence > cut,
                    None => true,
                } {
                    Some(Ok(()))
                } else {
                    None
                }
            };
            if let Some(status) = status {
                return status;
            }
            tokio::select! {
                _ = changed => {}
                _ = tokio::time::sleep(Duration::from_secs(2)) => {
                    diagnostic_intervals = diagnostic_intervals.saturating_add(1);
                    if diagnostic_intervals.is_power_of_two() {
                        let progress = self.progress.lock().map_err(|_| Error::Io)?;
                        eprintln!(
                            "LEGOFS_WRITER_PERSIST_PENDING occurrence={} cut={} oldest_sequence={} last_issued_sequence={} pending_jobs={} pending_bytes={} jobs_completed={} jobs_failed={}",
                            diagnostic_intervals,
                            cut,
                            progress.pending_sequences.first().copied().unwrap_or(0),
                            progress.last_issued_sequence,
                            progress.pending_jobs,
                            progress.pending_bytes,
                            self.jobs_completed.load(Ordering::Acquire),
                            self.jobs_failed.load(Ordering::Acquire),
                        );
                    }
                }
            }
        }
    }

    fn pending_jobs(&self) -> Result<usize> {
        let progress = self.progress.lock().map_err(|_| Error::Io)?;
        Ok(progress.pending_jobs)
    }

    fn persistence_budget_exhausted(&self) -> Result<bool> {
        let progress = self.progress.lock().map_err(|_| Error::Io)?;
        Ok(progress.pending_jobs >= WRITER_HOST_PERSIST_QUEUE_DEPTH
            || progress.pending_bytes >= WRITER_HOST_PERSIST_BACKPRESSURE_BYTES)
    }
}

struct WriterHostPersistence {
    sender: std::sync::mpsc::SyncSender<WriterHostPersistMessage>,
    state: Arc<WriterHostPersistState>,
}

impl WriterHostPersistJob {
    fn wait_direct_write_disposition(&self) -> std::io::Result<DirectWriteDisposition> {
        loop {
            match self.client.direct_write_disposition(&self.receipt) {
                Ok(Some(disposition)) => return Ok(disposition),
                Ok(None) => std::thread::yield_now(),
                Err(error) => {
                    return Err(std::io::Error::other(format!(
                        "direct write disposition failed: {error:?}"
                    )))
                }
            }
        }
    }

    fn can_persist_with(&self, other: &Self) -> bool {
        let left = self.receipt.ticket;
        let right = other.receipt.ticket;
        self.key.0 == other.key.0
            && self.receipt.provider_generation == other.receipt.provider_generation
            && left.authority_id == right.authority_id
            && left.region_id == right.region_id
            && left.writer_domain_id == right.writer_domain_id
            && left.writer_session_generation == right.writer_session_generation
    }

    fn trace_event(&self, event: &str, result: &std::io::Result<()>) -> Result<()> {
        let Some(trace) = &self.trace else {
            return Ok(());
        };
        let (rc, raw_errno) = match result {
            Ok(()) => (0, None),
            Err(error) => (-1, error.raw_os_error()),
        };
        trace.append(
            event,
            self.owner,
            self.material.grant.lease.op_id,
            None,
            self.material.grant.lease.extent_id,
            self.material.grant.lease.extent_generation,
            self.material.grant.mapping_offset,
            self.material.grant.mapping_length,
            "read_write",
            self.map_alignment,
            Some(self.material.facts.major),
            Some(self.material.facts.minor),
            Some(self.material.facts.file_type),
            rc,
            raw_errno,
        )
    }

    fn record_cohort(jobs: &[Self], state: &WriterHostPersistState) -> (u64, u64) {
        let cohort_jobs = jobs.len() as u64;
        state.persist_cohorts.fetch_add(1, Ordering::Relaxed);
        state.cohort_jobs.fetch_add(cohort_jobs, Ordering::Relaxed);
        state
            .max_cohort_jobs
            .fetch_max(cohort_jobs, Ordering::Relaxed);
        let range_count = jobs
            .iter()
            .map(|job| job.material.ranges.len() as u64)
            .sum::<u64>();
        let range_bytes = jobs
            .iter()
            .flat_map(|job| job.material.ranges.iter())
            .map(|(_, length)| u64::from(*length))
            .sum::<u64>();
        state
            .local_persist_ranges
            .fetch_add(range_count, Ordering::Relaxed);
        state
            .local_persist_bytes
            .fetch_add(range_bytes, Ordering::Relaxed);
        (range_count, range_bytes)
    }

    fn validate_jobs(jobs: &[Self], mechanism: FabricLocalPersistMechanism) -> std::io::Result<()> {
        if jobs.is_empty()
            || (mechanism != FabricLocalPersistMechanism::Msync
                && !jobs
                    .iter()
                    .all(|job| job.material.facts.file_type == "character-device"))
        {
            return Err(std::io::Error::from_raw_os_error(libc::ENODEV));
        }
        jobs.iter().try_for_each(|job| {
            job.material
                .mapping
                .validate_writer_sealed_ranges(job.material.grant, &job.material.ranges)
        })
    }

    /// Issue only the range-selective writebacks for one immutable cohort.
    /// Mappings remain retained and no durability receipt is constructed
    /// until a later host-local drain closes every such clean.
    fn clean_batch(jobs: &[Self], state: &WriterHostPersistState) -> std::io::Result<()> {
        let (range_count, range_bytes) = Self::record_cohort(jobs, state);
        let persist_started = Instant::now();
        state
            .zicbom_persist_jobs
            .fetch_add(jobs.len() as u64, Ordering::Relaxed);
        let cpu_started = writer_thread_cpu_ns();
        let mut blocks = 0u64;
        let mut yields = 0u64;
        let mut checkpoints = 0u64;
        let mut max_quantum_ns = 0u128;
        let mut max_checkpoint_ns = 0u128;
        let cleaned = Self::validate_jobs(jobs, state.persist_mechanism).and_then(|_| {
            let mut clean_ns = 0u64;
            for job in jobs {
                let stats = job.material.mapping.with_writer_clean_mapping(
                    job.material.grant,
                    |mapping| {
                        let range_sets = [FabricLocalPersistRangeSet {
                            mapping,
                            ranges: &job.material.ranges,
                        }];
                        // Use the OS clock API: firmware frequency metadata
                        // does not establish userspace CSR access permission.
                        let mut previous = Instant::now();
                        let mut last_yield = previous;
                        let mut blocks_since_check = 0;
                        let result = clean_local_range_sets_with_checkpoint(
                            &range_sets,
                            state.persist_mechanism,
                            || {
                                blocks += 1;
                                if !writer_clean_checkpoint_due(&mut blocks_since_check) {
                                    return;
                                }
                                checkpoints += 1;
                                let now = Instant::now();
                                max_quantum_ns =
                                    max_quantum_ns.max(now.duration_since(previous).as_nanos());
                                let elapsed = now.duration_since(last_yield);
                                max_checkpoint_ns = max_checkpoint_ns.max(elapsed.as_nanos());
                                if elapsed >= WRITER_HOST_PERSIST_CLEAN_YIELD_INTERVAL {
                                    std::thread::yield_now();
                                    yields += 1;
                                    previous = Instant::now();
                                    last_yield = previous;
                                } else {
                                    previous = now;
                                }
                            },
                        );
                        // Observe a short final tail too. The metric includes
                        // the OS clock/provider completion cost; do not label
                        // it as a measured individual CBO latency.
                        if blocks_since_check != 0 {
                            let now = Instant::now();
                            checkpoints += 1;
                            max_quantum_ns =
                                max_quantum_ns.max(now.duration_since(previous).as_nanos());
                            max_checkpoint_ns =
                                max_checkpoint_ns.max(now.duration_since(last_yield).as_nanos());
                        }
                        result
                    },
                )?;
                clean_ns = clean_ns
                    .checked_add(stats.clean_ns)
                    .ok_or_else(|| std::io::Error::other("clean timing overflow"))?;
            }
            Ok(clean_ns)
        });
        let cpu_ns = writer_thread_cpu_ns()
            .zip(cpu_started)
            .map(|(end, start)| end.saturating_sub(start));
        writer_persist_diagnostic(format_args!("LEGOFS_WRITER_CLEAN_TIMING jobs={} bytes={} blocks={} yields={} wall_ns={} thread_cpu_ns={:?} checkpoint_quantum_blocks={} checkpoints={} max_quantum_ns={} max_checkpoint_ns={} clock=monotonic success={} owner={} first_sequence={}",
            jobs.len(), range_bytes, blocks, yields, persist_started.elapsed().as_nanos(), cpu_ns,
            WRITER_HOST_PERSIST_CLEAN_CHECKPOINT_BLOCKS, checkpoints,
            max_quantum_ns, max_checkpoint_ns, cleaned.is_ok(), jobs[0].owner, jobs[0].receipt.completion_sequence));
        if let Ok(clean_ns) = &cleaned {
            state.local_clean_ns.fetch_add(*clean_ns, Ordering::Relaxed);
        }
        if let Err(error) = &cleaned {
            let first = jobs.first().expect("writer persistence batch is non-empty");
            eprintln!(
                "LEGOFS_WRITER_PERSIST_FAILURE stage=local_clean server={} file={} sequence={} op={} extent={} extent_generation={} jobs={} ranges={} bytes={} mechanism={} errno={:?} error={}",
                first.key.0,
                first.key.1,
                first.receipt.completion_sequence,
                first.receipt.ticket.op_id,
                first.receipt.ticket.extent_id,
                first.receipt.ticket.extent_generation,
                jobs.len(),
                range_count,
                range_bytes,
                state.persist_mechanism.kind(),
                error.raw_os_error(),
                error,
            );
        }
        state.local_persist_ns.fetch_add(
            persist_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        cleaned.map(|_| ())
    }

    /// The compatibility provider has no split clean/drain primitive, so it
    /// remains deferred until the explicit flush boundary.
    fn persist_msync_batch(jobs: &[Self], state: &WriterHostPersistState) -> std::io::Result<()> {
        let (range_count, range_bytes) = Self::record_cohort(jobs, state);
        let persist_started = Instant::now();
        state
            .msync_persist_jobs
            .fetch_add(jobs.len() as u64, Ordering::Relaxed);
        let persisted = Self::validate_jobs(jobs, state.persist_mechanism).and_then(|_| {
            let range_sets = jobs
                .iter()
                .map(|job| FabricLocalPersistRangeSet {
                    mapping: job.material.mapping.mapping(),
                    ranges: &job.material.ranges,
                })
                .collect::<Vec<_>>();
            persist_local_range_sets_with(&range_sets, state.persist_mechanism)
        });
        if let Ok(stats) = &persisted {
            state
                .local_clean_ns
                .fetch_add(stats.clean_ns, Ordering::Relaxed);
            state
                .local_drain_ns
                .fetch_add(stats.drain_ns, Ordering::Relaxed);
            state
                .provider_drains
                .fetch_add(stats.drain_count, Ordering::Relaxed);
        }
        if let Err(error) = &persisted {
            let first = jobs.first().expect("writer persistence batch is non-empty");
            eprintln!(
                "LEGOFS_WRITER_PERSIST_FAILURE stage=local_persist server={} file={} sequence={} op={} extent={} extent_generation={} jobs={} ranges={} bytes={} mechanism={} errno={:?} error={}",
                first.key.0,
                first.key.1,
                first.receipt.completion_sequence,
                first.receipt.ticket.op_id,
                first.receipt.ticket.extent_id,
                first.receipt.ticket.extent_generation,
                jobs.len(),
                range_count,
                range_bytes,
                state.persist_mechanism.kind(),
                error.raw_os_error(),
                error,
            );
        }
        state.local_persist_ns.fetch_add(
            persist_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        persisted.map(|_| ())
    }

    fn finish_batch(
        jobs: Vec<Self>,
        persisted: &std::io::Result<()>,
        receipts_required: bool,
    ) -> WriterHostPersistCompletion {
        let client = jobs[0].client.clone();
        let pending = jobs
            .iter()
            .map(|job| {
                (
                    job.key,
                    job.receipt.ticket.range_bytes,
                    job.receipt.completion_sequence,
                )
            })
            .collect::<Vec<_>>();

        // Do not issue authority A from this blocking persistence worker.
        // The async completion worker below submits durability evidence only
        // and acknowledges this thread after the receipt CQE is consumed;
        // semantic demand advances A independently.
        let mut complete = persisted.is_ok();
        let mut receipts = Vec::with_capacity(jobs.len());
        for job in jobs {
            let trace_event = if receipts_required {
                "writer_host_persisted"
            } else {
                "authority_host_persisted"
            };
            if let Err(error) = job.trace_event(trace_event, persisted) {
                eprintln!(
                    "LEGOFS_WRITER_PERSIST_FAILURE stage=persist_trace server={} file={} sequence={} op={} extent={} error={:?}",
                    job.key.0,
                    job.key.1,
                    job.receipt.completion_sequence,
                    job.receipt.ticket.op_id,
                    job.receipt.ticket.extent_id,
                    error,
                );
                complete = false;
            }
            let grant = job.material.grant;
            let facts = job.material.facts;
            let trace = job.trace.clone();
            let owner = job.owner;
            let map_alignment = job.map_alignment;
            let released = job.material.mapping.release_writer_persisted(grant);
            let traced_release = trace.map_or(Ok(()), |trace| {
                let (rc, raw_errno) = match &released {
                    Ok(()) => (0, None),
                    Err(error) => (-1, error.raw_os_error()),
                };
                trace.append(
                    "drop",
                    owner,
                    grant.lease.op_id,
                    None,
                    grant.lease.extent_id,
                    grant.lease.extent_generation,
                    grant.mapping_offset,
                    grant.mapping_length,
                    "read_write",
                    map_alignment,
                    Some(facts.major),
                    Some(facts.minor),
                    Some(facts.file_type),
                    rc,
                    raw_errno,
                )
            });
            if let Err(error) = &released {
                eprintln!(
                    "LEGOFS_WRITER_PERSIST_FAILURE stage=release server={} file={} sequence={} op={} extent={} extent_generation={} errno={:?} error={}",
                    job.key.0,
                    job.key.1,
                    job.receipt.completion_sequence,
                    job.receipt.ticket.op_id,
                    job.receipt.ticket.extent_id,
                    job.receipt.ticket.extent_generation,
                    error.raw_os_error(),
                    error,
                );
            }
            if let Err(error) = &traced_release {
                eprintln!(
                    "LEGOFS_WRITER_PERSIST_FAILURE stage=release_trace server={} file={} sequence={} op={} extent={} error={:?}",
                    job.key.0,
                    job.key.1,
                    job.receipt.completion_sequence,
                    job.receipt.ticket.op_id,
                    job.receipt.ticket.extent_id,
                    error,
                );
            }
            if traced_release.is_err() || released.is_err() {
                complete = false;
            }
            if receipts_required {
                receipts.push(job.receipt);
            }
        }
        WriterHostPersistCompletion {
            pending,
            client,
            receipts: if complete {
                Ok(receipts)
            } else {
                Err(Error::Io)
            },
        }
    }
}

impl WriterHostPersistence {
    fn fail_unqueued_jobs(&self, jobs: Vec<WriterHostPersistJob>) {
        for job in jobs {
            let key = job.key;
            let bytes = job.receipt.ticket.range_bytes;
            let sequence = job.receipt.completion_sequence;
            let grant = job.material.grant;
            let _ = job.material.mapping.release_writer_persisted(grant);
            self.state.finish(key, bytes, sequence, false);
        }
    }

    fn configured_mechanism() -> Result<FabricLocalPersistMechanism> {
        match legofs_common::env_compat::var("LEGOFS_WRITER_PERSIST_PROVIDER")
            .unwrap_or_else(|_| "msync".to_owned())
            .trim()
            .to_ascii_lowercase()
            .replace('_', "-")
            .as_str()
        {
            "msync" => Ok(FabricLocalPersistMechanism::Msync),
            "riscv-zicbom-dax" => {
                FabricLocalPersistMechanism::riscv_zicbom_dax().map_err(|error| {
                    log::error!("legofs: riscv-zicbom-dax provider unavailable: {error}");
                    Error::NotSupported
                })
            }
            _ => Err(Error::Invalid),
        }
    }

    fn start_with(persist_mechanism: FabricLocalPersistMechanism) -> Arc<Self> {
        let state = Arc::new(WriterHostPersistState::new(persist_mechanism));
        let (sender, receiver) = std::sync::mpsc::sync_channel::<WriterHostPersistMessage>(
            WRITER_HOST_PERSIST_QUEUE_DEPTH,
        );
        let (completed_sender, mut completed_receiver) = tokio::sync::mpsc::channel::<
            WriterHostPersistCompletion,
        >(WRITER_HOST_PERSIST_QUEUE_DEPTH);
        // One host-local ordering agent cleans SEALED+VOLATILE mappings while
        // application work continues. The mappings remain immutable and
        // retained; neither a clean nor an unrelated earlier fence publishes
        // a receipt. Explicit Flush closes admission, acquires every relevant
        // lane handoff, performs one final drain on this same ordering agent,
        // and only then lets the async worker submit durability receipts.
        let (receipt_ack_sender, receipt_ack_receiver) = std::sync::mpsc::sync_channel::<()>(1);
        let persist_state = Arc::clone(&state);
        std::thread::Builder::new()
            .name("legofs-writer-persist".to_owned())
            .spawn(move || {
                let ordering_agent = match persist_state.persist_mechanism {
                    FabricLocalPersistMechanism::Msync => None,
                    FabricLocalPersistMechanism::RiscvZicbomDax { .. } => {
                        match bind_split_persistence_ordering_agent() {
                            Ok(cpu) => {
                                eprintln!(
                                    "LEGOFS_WRITER_PERSIST_ORDERING_AGENT cpu={cpu} mode=split-clean-drain"
                                );
                                Some(cpu)
                            }
                            Err(error) => {
                                eprintln!(
                                    "LEGOFS_WRITER_PERSIST_FAILURE stage=ordering_agent error={error}"
                                );
                                None
                            }
                        }
                    }
                };
                let mut retained = BTreeMap::<usize, Vec<WriterHostPersistJob>>::new();
                let mut timing_sampler = WriterPersistTimingSampler::default();
                loop {
                    let (flush, disconnected) = match receiver.recv() {
                        Ok(WriterHostPersistMessage::Cohort(jobs)) => {
                            let server_id = jobs[0].key.0;
                            retained.entry(server_id).or_default().extend(jobs);
                            (false, false)
                        }
                        Ok(WriterHostPersistMessage::Flush) => (true, false),
                        Err(_) => (true, true),
                    };
                    if !flush {
                        continue;
                    }

                    let mut batches = std::mem::take(&mut retained);
                    if !batches.is_empty() {
                        let flush_started = Instant::now();
                        let first = &batches.values().next().unwrap()[0];
                        let flush_owner = first.owner;
                        let flush_jobs = batches.values().map(Vec::len).sum::<usize>();
                        let flush_bytes = batches.values().flatten().map(|job| job.receipt.ticket.range_bytes).sum::<u64>();
                        let log_timing = timing_sampler.sample(flush_jobs, flush_bytes);
                        if log_timing {
                            writer_persist_diagnostic(format_args!("LEGOFS_WRITER_FLUSH_BEGIN owner={} jobs={} bytes={} clean_failed=false",
                                flush_owner, flush_jobs, flush_bytes));
                        }
                        let mut skipped = BTreeMap::<usize, Vec<WriterHostPersistJob>>::new();
                        let mut disposition_error = None;
                        for (server_id, jobs) in batches.iter_mut() {
                            let mut required = Vec::with_capacity(jobs.len());
                            for job in std::mem::take(jobs) {
                                match job.wait_direct_write_disposition() {
                                    Ok(DirectWriteDisposition::WriterProofRequired) => {
                                        required.push(job)
                                    }
                                    Ok(DirectWriteDisposition::ProofNotRequired) => {
                                        skipped.entry(*server_id).or_default().push(job)
                                    }
                                    Err(error) => {
                                        disposition_error = Some(error);
                                        required.push(job);
                                    }
                                }
                            }
                            *jobs = required;
                        }
                        let mut handoff_ns = 0;
                        let mut drain_wall_ns = 0;
                        let mut handoff_clients = Vec::new();
                        let mut handoffs = Vec::new();
                        let mut persisted: std::io::Result<()> = disposition_error
                            .map_or(Ok(()), Err);

                        if persisted.is_ok()
                            && matches!(
                                persist_state.persist_mechanism,
                                FabricLocalPersistMechanism::RiscvZicbomDax { .. }
                            )
                        {
                            if ordering_agent.is_none() {
                                persisted = Err(std::io::Error::other(
                                    "split persistence ordering agent unavailable",
                                ));
                            } else {
                                for jobs in batches.values().filter(|jobs| !jobs.is_empty()) {
                                    if let Err(error) =
                                        WriterHostPersistJob::clean_batch(jobs, &persist_state)
                                    {
                                        persisted = Err(error);
                                        break;
                                    }
                                }
                            }
                        }

                        match persist_state.persist_mechanism {
                            FabricLocalPersistMechanism::Msync => {}
                            FabricLocalPersistMechanism::RiscvZicbomDax { .. } => {
                                let handoff_started = Instant::now();
                                handoff_clients.extend(
                                    batches
                                        .values()
                                        .filter_map(|jobs| jobs.first().map(|job| job.client.clone())),
                                );
                                for client in &handoff_clients {
                                    match client.begin_persistence_handoff() {
                                        Ok(handoff) => handoffs.push(handoff),
                                        Err(error) => {
                                            persisted = Err(std::io::Error::other(format!(
                                                "CXL persistence handoff failed: {error:?}"
                                            )));
                                            break;
                                        }
                                    }
                                }
                                handoff_ns = handoff_started.elapsed().as_nanos();
                                if persisted.is_ok() {
                                    let current_agent = current_split_persistence_cpu();
                                    if current_agent.as_ref().ok() != ordering_agent.as_ref() {
                                        persisted = Err(std::io::Error::other(format!(
                                            "split persistence ordering agent changed: bound={ordering_agent:?} current={current_agent:?}"
                                        )));
                                    } else {
                                        let drain_started = Instant::now();
                                        let drained = drain_local_persistence_with(
                                            persist_state.persist_mechanism,
                                        );
                                        drain_wall_ns = drain_started.elapsed().as_nanos();
                                        persist_state.local_persist_ns.fetch_add(
                                            drain_wall_ns.min(u64::MAX as u128)
                                                as u64,
                                            Ordering::Relaxed,
                                        );
                                        if let Ok(stats) = &drained {
                                            persist_state
                                                .local_drain_ns
                                                .fetch_add(stats.drain_ns, Ordering::Relaxed);
                                            persist_state
                                                .provider_drains
                                                .fetch_add(stats.drain_count, Ordering::Relaxed);
                                        }
                                        persisted = drained.map(|_| ());
                                    }
                                }
                            }
                        }

                        // Keep the original transport/provider error before
                        // failed finish_batch completions collapse it to Io.
                        if let Err(error) = &persisted {
                            writer_persist_diagnostic(format_args!(
                                "LEGOFS_WRITER_COHORT_ERROR owner={} jobs={} bytes={} handoff_ns={} drain_ns={} errno={:?} error={}",
                                flush_owner, flush_jobs, flush_bytes, handoff_ns, drain_wall_ns,
                                error.raw_os_error(), error));
                        }
                        let finish_started = Instant::now();
                        let mut completions = Vec::with_capacity(batches.len());
                        for jobs in batches.values_mut() {
                            if jobs.is_empty() {
                                continue;
                            }
                            let batch_result = if persisted.is_err() {
                                Err(std::io::Error::other("host persistence cohort failed"))
                            } else if persist_state.persist_mechanism
                                == FabricLocalPersistMechanism::Msync
                            {
                                WriterHostPersistJob::persist_msync_batch(jobs, &persist_state)
                            } else {
                                Ok(())
                            };
                            let jobs = std::mem::take(jobs);
                            completions.push(WriterHostPersistJob::finish_batch(
                                jobs,
                                &batch_result,
                                true,
                            ));
                            if batch_result.is_err() {
                                persisted = batch_result;
                            }
                        }
                        for jobs in skipped.into_values() {
                            completions.push(WriterHostPersistJob::finish_batch(
                                jobs,
                                &Ok(()),
                                false,
                            ));
                        }

                        // Mapping cleanup is inside finish_batch and therefore
                        // precedes release of each endpoint. A failed release
                        // invalidates the whole receipt batch; timeout is not
                        // used to manufacture successful completion.
                        let finish_ns = finish_started.elapsed().as_nanos();
                        let release_started = Instant::now();
                        let mut release_ok = true;
                        for handoff in handoffs.into_iter().rev() {
                            if handoff.release().is_err() {
                                release_ok = false;
                            }
                        }
                        if !release_ok {
                            for completion in &mut completions {
                                completion.receipts = Err(Error::Io);
                            }
                        }
                        if log_timing || persisted.is_err() || !release_ok {
                            writer_persist_diagnostic(format_args!("LEGOFS_WRITER_FLUSH_TIMING owner={} jobs={} bytes={} handoff_ns={} drain_ns={} finish_ns={} release_ns={} total_ns={} success={}",
                                flush_owner, flush_jobs, flush_bytes, handoff_ns, drain_wall_ns, finish_ns,
                                release_started.elapsed().as_nanos(), flush_started.elapsed().as_nanos(), persisted.is_ok() && release_ok));
                        }

                        for completion in completions {
                            let failed = completion.pending.clone();
                            if completed_sender.blocking_send(completion).is_err() {
                                for (key, bytes, sequence) in failed {
                                    persist_state.finish(key, bytes, sequence, false);
                                }
                                return;
                            }
                            if receipt_ack_receiver.recv().is_err() {
                                return;
                            }
                        }
                    }
                    if disconnected {
                        return;
                    }
                }
            })
            .expect("start writer-host persistence worker");

        let receipt_state = Arc::clone(&state);
        tokio::spawn(async move {
            while let Some(completion) = completed_receiver.recv().await {
                let WriterHostPersistCompletion {
                    pending,
                    client,
                    receipts,
                } = completion;
                let started = Instant::now();
                let success = match receipts {
                    Ok(receipts) => {
                        // Record local-D evidence independently of semantic
                        // publication. V is already reachable through the CXL
                        // overlay; read/conflict/fsync/sync/teardown barriers
                        // advance A on demand. Making every physical cohort
                        // force A would incorrectly couple persistence batch
                        // size to namespace publication and recreate periodic
                        // foreground authority stalls. Receipt-before-A is
                        // safe:
                        // until an authority publishes the matching durable
                        // dependency it is only an unreachable durable orphan.
                        let mut receipts_accepted = true;
                        let mut command_receipts = Vec::new();
                        for receipt in receipts {
                            match receipt.ticket.publication_identity {
                                PayloadPublicationIdentity::DirectMutation { .. }
                                | PayloadPublicationIdentity::DirectWriteRing { .. } => {
                                    match client.publish_direct_write_proof(receipt) {
                                        Ok(true) => {
                                            receipt_state
                                                .receipt_items_submitted
                                                .fetch_add(1, Ordering::Relaxed);
                                        }
                                        Ok(false) => command_receipts.push(receipt),
                                        Err(error) => {
                                            eprintln!(
                                                "LEGOFS_WRITER_PERSIST_FAILURE stage=direct-proof-publication authority={} file={} sequence={} op={} extent={} extent_generation={} error={}",
                                                receipt.ticket.authority_id,
                                                receipt.ticket.file_id,
                                                receipt.completion_sequence,
                                                receipt.ticket.op_id,
                                                receipt.ticket.extent_id,
                                                receipt.ticket.extent_generation,
                                                error,
                                            );
                                            receipts_accepted = false;
                                            break;
                                        }
                                    }
                                }
                                PayloadPublicationIdentity::LayoutEpoch(_) => {
                                    command_receipts.push(receipt);
                                }
                            }
                        }
                        for receipt_batch in command_receipts
                            .chunks(legofs_common::lifecycle::HOST_PERSIST_RECEIPT_BATCH_MAX)
                        {
                            if !receipts_accepted {
                                break;
                            }
                            receipt_state
                                .receipt_batches_submitted
                                .fetch_add(1, Ordering::Relaxed);
                            receipt_state
                                .receipt_items_submitted
                                .fetch_add(receipt_batch.len() as u64, Ordering::Relaxed);
                            match client
                                .lifecycle_payload_persist_receipts(
                                    tarpc::context::current(),
                                    receipt_batch.to_vec(),
                                )
                                .await
                            {
                                Ok(Ok(())) => {}
                                Ok(Err(error)) => {
                                    let first = receipt_batch[0];
                                    eprintln!(
                                        "LEGOFS_WRITER_PERSIST_FAILURE stage=receipt_rejected authority={} file={} sequence={} op={} extent={} extent_generation={} batch_items={} error={:?}",
                                        first.ticket.authority_id,
                                        first.ticket.file_id,
                                        first.completion_sequence,
                                        first.ticket.op_id,
                                        first.ticket.extent_id,
                                        first.ticket.extent_generation,
                                        receipt_batch.len(),
                                        error,
                                    );
                                    receipts_accepted = false;
                                    break;
                                }
                                Err(error) => {
                                    let first = receipt_batch[0];
                                    eprintln!(
                                        "LEGOFS_WRITER_PERSIST_FAILURE stage=receipt_transport authority={} file={} sequence={} op={} extent={} extent_generation={} batch_items={} error={}",
                                        first.ticket.authority_id,
                                        first.ticket.file_id,
                                        first.completion_sequence,
                                        first.ticket.op_id,
                                        first.ticket.extent_id,
                                        first.ticket.extent_generation,
                                        receipt_batch.len(),
                                        error,
                                    );
                                    receipts_accepted = false;
                                    break;
                                }
                            }
                        }
                        receipts_accepted
                    }
                    Err(error) => {
                        if let Some(((server_id, file_id), _, sequence)) = pending.first() {
                            eprintln!(
                                "LEGOFS_WRITER_PERSIST_FAILURE stage=local_completion server={} file={} sequence={} error={:?}",
                                server_id,
                                file_id,
                                sequence,
                                error,
                            );
                        }
                        false
                    }
                };
                receipt_state.receipt_submit_ns.fetch_add(
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    Ordering::Relaxed,
                );
                if !success {
                    if let Some(((server_id, file_id), _, _)) = pending.first() {
                        log::warn!(
                            "legofs: writer-host persistence receipt failed server={} file={}",
                            server_id,
                            file_id
                        );
                    }
                }
                for (key, bytes, sequence) in pending {
                    receipt_state.finish(key, bytes, sequence, success);
                }
                if receipt_ack_sender.send(()).is_err() {
                    break;
                }
            }
        });
        Arc::new(Self { sender, state })
    }

    fn start() -> Arc<Self> {
        Self::start_with(FabricLocalPersistMechanism::Msync)
    }

    async fn enqueue_batch(&self, jobs: Vec<WriterHostPersistJob>) -> Result<bool> {
        if jobs.is_empty()
            || jobs.len() > WRITER_HOST_PERSIST_COHORT_MAX
            || !jobs.iter().all(|job| jobs[0].can_persist_with(job))
        {
            self.fail_unqueued_jobs(jobs);
            return Err(Error::Invalid);
        }
        let mut message = WriterHostPersistMessage::Cohort(jobs);
        let queue_started = Instant::now();
        loop {
            match self.sender.try_send(message) {
                Ok(()) => {
                    self.state.queue_wait_ns.fetch_add(
                        queue_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        Ordering::Relaxed,
                    );
                    return self.state.persistence_budget_exhausted();
                }
                Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                    message = returned;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(returned)) => {
                    if let WriterHostPersistMessage::Cohort(jobs) = returned {
                        self.fail_unqueued_jobs(jobs);
                    }
                    return Err(Error::Io);
                }
            }
        }
    }

    async fn enqueue(&self, job: WriterHostPersistJob) -> Result<bool> {
        self.enqueue_batch(vec![job]).await
    }

    async fn request_flush(&self) -> Result<()> {
        let mut message = WriterHostPersistMessage::Flush;
        loop {
            match self.sender.try_send(message) {
                Ok(()) => return Ok(()),
                Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                    message = returned;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                    return Err(Error::Io);
                }
            }
        }
    }

    async fn wait_all(&self) -> Result<()> {
        let cut = self.state.capture_completion_cut()?;
        if cut == 0 || !self.state.completion_cut_outstanding(cut)? {
            return Ok(());
        }
        self.state.drain_waits.fetch_add(1, Ordering::Relaxed);
        let wait_started = Instant::now();
        self.request_flush().await?;
        let result = self.state.wait_through(cut).await;
        self.state.drain_wait_ns.fetch_add(
            wait_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        result
    }
}

#[derive(Clone)]
struct LifecycleFinalClose {
    owner: u64,
    ofd_id: u64,
    path: String,
}

const LIFECYCLE_WRITE_SEGMENT_CACHE_ENTRIES: usize = 64;

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
struct LifecycleWriteSegmentKey {
    region_id: FabricRegionId,
    // Segment IDs are authority-local even when authorities share a region.
    mapping_offset: u64,
    segment_id: u64,
    segment_generation: u64,
}

#[derive(Default)]
struct LifecycleWriteSegmentCells {
    writable: BTreeSet<u32>,
    sealed_for_persistence: BTreeSet<u32>,
}

struct CachedLifecycleWriteSegment {
    key: LifecycleWriteSegmentKey,
    mapping_offset: u64,
    mapping_length: u64,
    mapping: FabricRegionMapping,
    facts: DirectDeviceFacts,
    cells: Mutex<LifecycleWriteSegmentCells>,
}

impl CachedLifecycleWriteSegment {
    fn activate(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        };
        if self.key.region_id != grant.region_id
            || self.key.mapping_offset != grant.mapping_offset
            || self.key.segment_id != reference.segment_id
            || self.key.segment_generation != reference.segment_generation
            || self.mapping_offset != grant.mapping_offset
            || self.mapping_length != grant.mapping_length
        {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let mut cells = self
            .cells
            .lock()
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?;
        if cells.writable.contains(&reference.cell_index)
            || cells.sealed_for_persistence.contains(&reference.cell_index)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EBUSY));
        }
        // device-DAX exposes the provider's mmap alignment as its protection
        // granule (2 MiB on the QEMU/BI platform). CXL does not promise that a
        // 4 KiB subpage can be independently mprotect(2)'d. Segments are
        // owner-exclusive, while LifecycleWriteMapping below enforces the
        // exact 4 KiB software view. Change hardware protection only on the
        // inactive -> active transition.
        if cells.writable.is_empty() {
            self.mapping.protect_range(
                self.mapping_offset,
                self.mapping_length as usize,
                FabricMapProtection::ReadWrite,
            )?;
        }
        cells.writable.insert(reference.cell_index);
        Ok(())
    }

    fn deactivate(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        };
        let mut cells = self
            .cells
            .lock()
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?;
        if !cells.writable.remove(&reference.cell_index) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        if cells.writable.is_empty() && cells.sealed_for_persistence.is_empty() {
            if let Err(error) = self.mapping.protect_range(
                self.mapping_offset,
                self.mapping_length as usize,
                FabricMapProtection::None,
            ) {
                cells.writable.insert(reference.cell_index);
                return Err(error);
            }
        } else {
            std::sync::atomic::fence(Ordering::SeqCst);
        }
        Ok(())
    }

    fn seal_for_persistence(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        };
        let mut cells = self
            .cells
            .lock()
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?;
        if !cells.writable.remove(&reference.cell_index)
            || !cells.sealed_for_persistence.insert(reference.cell_index)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        // Device-DAX protection is segment-granular on this platform. The
        // trusted client admission set, not a private per-cell PTE, excludes
        // further writes. If no peer cell is writable, make the whole segment
        // read-only while the persistence worker retains it.
        if cells.writable.is_empty() {
            if let Err(error) = self.mapping.protect_range(
                self.mapping_offset,
                self.mapping_length as usize,
                FabricMapProtection::ReadOnly,
            ) {
                cells.sealed_for_persistence.remove(&reference.cell_index);
                cells.writable.insert(reference.cell_index);
                return Err(error);
            }
        } else {
            std::sync::atomic::fence(Ordering::Release);
        }
        Ok(())
    }

    fn validate_sealed(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        self.with_sealed_access(grant, |_| Ok(()))
    }

    fn with_sealed_access<T>(
        &self,
        grant: LifecycleDirectGrant,
        operation: impl FnOnce(&FabricRegionMapping) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        };
        let cells = self
            .cells
            .lock()
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?;
        if self.key.region_id != grant.region_id
            || self.key.mapping_offset != grant.mapping_offset
            || self.key.segment_id != reference.segment_id
            || self.key.segment_generation != reference.segment_generation
            || self.mapping_offset != grant.mapping_offset
            || self.mapping_length != grant.mapping_length
            || !cells.sealed_for_persistence.contains(&reference.cell_index)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EACCES));
        }
        // mprotect changes to another cell affect this same device-DAX
        // segment. Keep that protection stable for the entire CBO loop;
        // checking membership and dropping the lock before clean is a TOCTOU
        // bug even though the sealed cell's software ownership never changes.
        // The lock is per segment and per job (one 4 KiB cell), never held
        // while awaiting handoff, a durability fence, or a receipt CQE.
        operation(&self.mapping)
    }

    fn release_persisted(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        };
        let mut cells = self
            .cells
            .lock()
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?;
        if !cells.sealed_for_persistence.remove(&reference.cell_index) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        if cells.writable.is_empty() && cells.sealed_for_persistence.is_empty() {
            self.mapping.protect_range(
                self.mapping_offset,
                self.mapping_length as usize,
                FabricMapProtection::None,
            )?;
        }
        Ok(())
    }
}

enum LifecycleWriteMapping {
    Dynamic(FabricRegionMapping),
    Packed(Arc<CachedLifecycleWriteSegment>),
}

impl LifecycleWriteMapping {
    fn mapping(&self) -> &FabricRegionMapping {
        match self {
            Self::Dynamic(mapping) => mapping,
            Self::Packed(segment) => &segment.mapping,
        }
    }

    fn with_writer_clean_mapping<T>(
        &self,
        grant: LifecycleDirectGrant,
        operation: impl FnOnce(&FabricRegionMapping) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        match self {
            Self::Dynamic(mapping) => operation(mapping),
            Self::Packed(segment) => segment.with_sealed_access(grant, operation),
        }
    }

    fn validate_grant_range(
        &self,
        grant: LifecycleDirectGrant,
        absolute_offset: u64,
        length: usize,
    ) -> std::io::Result<()> {
        Self::validate_grant_bounds(grant, absolute_offset, length)?;
        if let Self::Packed(segment) = self {
            let LifecyclePhysicalRef::SmallCell(reference) = grant.physical else {
                return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
            };
            if segment.key.region_id != grant.region_id
                || segment.key.mapping_offset != grant.mapping_offset
                || segment.key.segment_id != reference.segment_id
                || segment.key.segment_generation != reference.segment_generation
                || !segment
                    .cells
                    .lock()
                    .map_err(|_| std::io::Error::from_raw_os_error(libc::EIO))?
                    .writable
                    .contains(&reference.cell_index)
            {
                return Err(std::io::Error::from_raw_os_error(libc::EACCES));
            }
        }
        Ok(())
    }

    fn validate_grant_bounds(
        grant: LifecycleDirectGrant,
        absolute_offset: u64,
        length: usize,
    ) -> std::io::Result<()> {
        let start = grant
            .mapping_offset
            .checked_add(u64::from(grant.data_offset))
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        let end = start
            .checked_add(u64::from(grant.data_length))
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        let requested_end = absolute_offset
            .checked_add(length as u64)
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        if absolute_offset < start || requested_end > end {
            return Err(std::io::Error::from_raw_os_error(libc::EACCES));
        }
        Ok(())
    }

    fn write(
        &self,
        grant: LifecycleDirectGrant,
        absolute_offset: u64,
        data: &[u8],
    ) -> std::io::Result<()> {
        self.validate_grant_range(grant, absolute_offset, data.len())?;
        self.mapping().write(absolute_offset, data)
    }

    fn zero(
        &self,
        grant: LifecycleDirectGrant,
        absolute_offset: u64,
        length: usize,
    ) -> std::io::Result<()> {
        self.validate_grant_range(grant, absolute_offset, length)?;
        self.mapping().zero(absolute_offset, length)
    }

    fn persist_local_ranges(
        &self,
        grant: LifecycleDirectGrant,
        ranges: &[(u32, u32)],
    ) -> std::io::Result<()> {
        for &(offset, length) in ranges {
            let absolute = grant
                .mapping_offset
                .checked_add(u64::from(offset))
                .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
            self.validate_grant_range(grant, absolute, length as usize)?;
        }
        self.mapping().persist_local_ranges(ranges)
    }

    fn seal_for_writer_host_persistence(&self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        match self {
            Self::Dynamic(mapping) => mapping.protect_range(
                grant.mapping_offset,
                grant.mapping_length as usize,
                FabricMapProtection::ReadOnly,
            ),
            Self::Packed(segment) => segment.seal_for_persistence(grant),
        }
    }

    fn validate_writer_sealed_ranges(
        &self,
        grant: LifecycleDirectGrant,
        ranges: &[(u32, u32)],
    ) -> std::io::Result<()> {
        if ranges.is_empty() {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        for &(offset, length) in ranges {
            let absolute = grant
                .mapping_offset
                .checked_add(u64::from(offset))
                .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
            Self::validate_grant_bounds(grant, absolute, length as usize)?;
        }
        match self {
            Self::Dynamic(mapping) => {
                if !matches!(grant.physical, LifecyclePhysicalRef::LegacyWindow { .. }) {
                    return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
                }
                mapping.validate_envelope(
                    grant.mapping_offset,
                    grant.mapping_length,
                    FabricMapAccess::ReadWrite,
                )
            }
            Self::Packed(segment) => {
                segment.validate_sealed(grant)?;
                segment.mapping.validate_envelope(
                    grant.mapping_offset,
                    grant.mapping_length,
                    FabricMapAccess::ReadWrite,
                )
            }
        }
    }

    fn release_writer_persisted(self, grant: LifecycleDirectGrant) -> std::io::Result<()> {
        match self {
            Self::Dynamic(mapping) => mapping.unmap(),
            Self::Packed(segment) => segment.release_persisted(grant),
        }
    }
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
    /// Server-issued snapshots require a release command. A direct-open
    /// snapshot is protected by the lane OFD epoch and retires locally.
    authority_managed: bool,
}

#[derive(Clone)]
struct PreparedLifecycleReadSnapshotClose {
    grant: LifecycleReadSnapshotGrant,
    mapped_ranges: Vec<LogicalRange>,
    completed: bool,
}

#[derive(Clone)]
struct DeferredLifecycleReadClose {
    ofd_id: u64,
    file_id: u64,
    prepared: PreparedLifecycleReadSnapshotClose,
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
            stdout: legofs_common::env_compat::var("LEGOFS_CXL_DIRECT_TRACE_STDOUT").as_deref() == Ok("1"),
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
                    write_stdout_record(b"LEGOFS_DIRECT_MAP_TRACE_JSON ", &encoded)?;
                }
                Ok(())
            }
            Err(_) if !self.strict => {
                log::warn!("legofs: direct mapping trace write failed");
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

pub struct LegofsConfig {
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
    pub lifecycle_packed_small_segments: bool,
    /// Provider-gated ordering between coherent writer seal, V publication,
    /// and the authority's later D cut. The client must honor the same profile
    /// as the authority; otherwise NO_WRITEBACK silently becomes one global
    /// persistence fence per close.
    pub lifecycle_durability_profile: LifecycleDurabilityProfile,
    pub payload_persistence_owner: PayloadPersistenceOwner,
    /// Batch clean read-only lifecycle closes by authority. This is a
    /// measurement selector, not an alternate transport: both settings use
    /// the CXL serving lane.
    pub lifecycle_close_batching: bool,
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
        match legofs_common::env_compat::var("LEGOFS_SERVING_TRANSPORT") {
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
        match legofs_common::env_compat::var("LEGOFS_POSIX_DATA_PATH") {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => {
                if env_bool("LEGOFS_LIFECYCLE_DEFAULT_CUTOVER", false) {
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

impl LegofsConfig {
    fn new() -> Result<Self> {
        reject_retired_trusted_direct_final_from_env()?;
        let server_address = legofs_common::env_compat::var("LEGOFS_SERVERS")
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
            legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_string());
        let fsync_on_close = env_bool("LEGOFS_FSYNC_ON_CLOSE", false);
        let track_open_set = env_bool("LEGOFS_TRACK_OPEN_SET", true);
        let fabric_region_id = env_region_id("LEGOFS_FABRIC_REGION_ID");
        let fabric_device = legofs_common::env_compat::var("LEGOFS_FABRIC_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let fabric_mmap_enabled = !env_bool("LEGOFS_DISABLE_FABRIC_MMAP", false);
        let staged_io = env_bool("LEGOFS_FABRIC_STAGED_IO", false) && fabric_mmap_enabled;
        let batched_io = staged_io && env_bool("LEGOFS_FABRIC_BATCHED_IO", false);
        let lifecycle_direct_required = env_bool_checked("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", false)?;
        let lifecycle_regular_file_model =
            env_bool_checked("LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL", false)?;
        if lifecycle_direct_required && !fabric_mmap_enabled {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_final = (env_bool("LEGOFS_LIFECYCLE_DIRECT_FINAL", false)
            || lifecycle_direct_required)
            && fabric_mmap_enabled;
        let lifecycle_direct_read_required =
            env_bool_checked("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED", false)?;
        let lifecycle_coherent_read_cache =
            env_bool_checked("LEGOFS_LIFECYCLE_COHERENT_READ_CACHE", false)?;
        let lifecycle_coherent_publication = lifecycle_coherent_read_cache
            || env_bool_checked("LEGOFS_LIFECYCLE_COHERENT_PUBLICATION", false)?;
        let lifecycle_packed_small_segments =
            env_bool_checked("LEGOFS_LIFECYCLE_PACKED_SMALL_SEGMENTS", false)?;
        let lifecycle_durability_profile = match legofs_common::env_compat::var("LEGOFS_LIFECYCLE_DURABILITY_PROFILE")
            .unwrap_or_else(|_| "d_before_v".to_owned())
            .trim()
            .to_ascii_lowercase()
            .replace('-', "_")
            .as_str()
        {
            "d_before_v" => LifecycleDurabilityProfile::DBeforeV,
            "coherent_seal_no_writeback" => LifecycleDurabilityProfile::CoherentSealNoWriteback,
            "coherent_seal_needs_writeback" => {
                LifecycleDurabilityProfile::CoherentSealNeedsWriteback
            }
            _ => return Err(Error::Invalid),
        };
        let payload_persistence_owner = legofs_common::env_compat::var("LEGOFS_PAYLOAD_PERSISTENCE_OWNER")
            .ok()
            .map(|value| PayloadPersistenceOwner::parse(&value))
            .transpose()?
            .unwrap_or_else(|| PayloadPersistenceOwner::default_for(lifecycle_durability_profile));
        payload_persistence_owner.validate_for(lifecycle_durability_profile)?;
        let lifecycle_close_batching = env_bool_checked("LEGOFS_LIFECYCLE_CLOSE_BATCH", true)?;
        if (lifecycle_direct_read_required || lifecycle_coherent_publication)
            && !fabric_mmap_enabled
        {
            return Err(Error::NotSupported);
        }
        let lifecycle_direct_read = (env_bool("LEGOFS_LIFECYCLE_DIRECT_READ", false)
            || lifecycle_direct_read_required
            || lifecycle_coherent_publication)
            && fabric_mmap_enabled;
        if lifecycle_durability_profile != LifecycleDurabilityProfile::DBeforeV
            && (!lifecycle_direct_final
                || !lifecycle_direct_read
                || !lifecycle_coherent_publication)
        {
            return Err(Error::NotSupported);
        }
        let lifecycle_device = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_DEVICE")
            .ok()
            .map(|path| path.trim().to_owned())
            .filter(|path| !path.is_empty());
        let lifecycle_devices_value = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_DEVICES")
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
        let lifecycle_read_cache_entries = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_READ_CACHE_ENTRIES")
            .ok()
            .map(|value| value.parse::<usize>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(DEFAULT_LIFECYCLE_READ_CACHE_ENTRIES);
        if lifecycle_coherent_read_cache && lifecycle_read_cache_entries == 0 {
            return Err(Error::Invalid);
        }
        let lifecycle_write_arena_slots = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_WRITE_ARENA_SLOTS")
            .ok()
            .map(|value| value.parse::<u32>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(0);
        if lifecycle_write_arena_slots > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS
            || (lifecycle_write_arena_slots != 0
                && (!lifecycle_direct_final || lifecycle_devices.iter().any(Option::is_none)))
            || (lifecycle_packed_small_segments
                && (lifecycle_write_arena_slots == 0
                    || !lifecycle_direct_final
                    || !lifecycle_direct_read
                    || !lifecycle_coherent_publication))
        {
            return Err(Error::Invalid);
        }
        let cxl_map_alignment = legofs_common::env_compat::var("LEGOFS_CXL_MAP_ALIGNMENT")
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
        let cxl_direct_trace_path = legofs_common::env_compat::var("LEGOFS_CXL_DIRECT_TRACE")
            .ok()
            .map(PathBuf::from);
        let posix_data_path = PosixDataPath::from_env()?;
        let serving_transport = ServingTransport::from_env()?;
        if lifecycle_regular_file_model && serving_transport != ServingTransport::Cxl {
            return Err(Error::Invalid);
        }
        let lifecycle_region_size = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_REGION_SIZE")
            .ok()
            .map(|value| value.parse::<u64>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(0);
        let serving_max_clients = legofs_common::env_compat::var("LEGOFS_SERVING_MAX_CLIENTS")
            .ok()
            .map(|value| value.parse::<u32>().map_err(|_| Error::Invalid))
            .transpose()?
            .unwrap_or(64);
        let client_endpoint_id = legofs_common::env_compat::var("LEGOFS_CLIENT_ENDPOINT_ID")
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
        Ok(LegofsConfig {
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
            lifecycle_packed_small_segments,
            lifecycle_durability_profile,
            payload_persistence_owner,
            lifecycle_close_batching,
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
            if self.lifecycle_packed_small_segments && lifecycle_device.is_some() {
                capabilities = capabilities | FabricCapabilities::PACKED_SMALL_SEGMENTS;
            }
            if self.lifecycle_durability_profile
                == LifecycleDurabilityProfile::CoherentSealNoWriteback
                && lifecycle_device.is_some()
            {
                capabilities = capabilities
                    | match self.payload_persistence_owner {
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
    match legofs_common::env_compat::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

fn env_bool_checked(name: &str, default: bool) -> Result<bool> {
    match legofs_common::env_compat::var(name) {
        Ok(value) => match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(Error::Invalid),
        },
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
    }
}

fn lifecycle_regular_file_model_enabled() -> bool {
    env_bool("LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL", false)
}

fn required_direct_file_type_allowed(
    is_character_device: bool,
    is_regular_file: bool,
    required: bool,
    regular_file_model: bool,
) -> bool {
    !required || is_character_device || (regular_file_model && is_regular_file)
}

/// Report whether preload initialization is operating under a strict lifecycle
/// direct contract. Invalid required-mode values are errors: silently treating
/// them as optional could route a claimed direct run to the host filesystem.
pub fn strict_lifecycle_direct_requested_from_env() -> Result<bool> {
    Ok(env_bool_checked("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", false)?
        || env_bool_checked("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED", false)?)
}

const RETIRED_TRUSTED_DIRECT_FINAL_TOKEN: &str = "LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED";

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
    let parsed = match legofs_common::env_compat::var("LEGOFS_TRUSTED_DIRECT_FINAL") {
        Ok(value) => parse_retired_trusted_direct_final(Some(&value)),
        Err(std::env::VarError::NotPresent) => parse_retired_trusted_direct_final(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::Invalid),
    };
    if let Err(error) = parsed {
        let message = format!(
            "{RETIRED_TRUSTED_DIRECT_FINAL_TOKEN}: LEGOFS_TRUSTED_DIRECT_FINAL is retired; use LEGOFS_LIFECYCLE_DIRECT_REQUIRED and LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED"
        );
        eprintln!("{message}");
        log::error!("{message}");
        return Err(error);
    }
    Ok(())
}

fn env_region_id(name: &str) -> Option<FabricRegionId> {
    let value = legofs_common::env_compat::var(name).ok()?;
    match value.parse() {
        Ok(region) => Some(region),
        Err(error) => {
            log::warn!("legofs: ignoring invalid {}: {}", name, error);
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
                        "legofs: {} disabled because LEGOFS_FABRIC_REGION_ID {} does not match locally derived region {} for {}",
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
                "legofs: {} disabled because region identity could not be derived from {}: {}",
                label,
                path,
                error
            );
            None
        }
    }
}

/// Process-facing POSIX operations handled by one LegoFS client. Operation
/// counts include failed LegoFS attempts; byte counts include successful I/O.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize)]
pub struct PosixPathStats {
    pub open_ops: u64,
    pub realpath_ops: u64,
    pub read_ops: u64,
    pub read_ns: u64,
    pub read_bytes: u64,
    pub read_size_le_4k_ops: u64,
    pub read_size_4k_to_64k_ops: u64,
    pub read_size_64k_to_1m_ops: u64,
    pub read_size_gt_1m_ops: u64,
    pub read_max_bytes: u64,
    pub write_ops: u64,
    pub write_ns: u64,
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
    pub direct_ro_open_attempts: u64,
    pub direct_ro_open_hits: u64,
    pub direct_ro_open_fallbacks: u64,
    pub direct_ro_layout_roots_loaded: u64,
    pub direct_ro_layout_entries_loaded: u64,
    pub direct_ro_open_commands_elided: u64,
    pub direct_ro_close_commands_elided: u64,
    pub direct_ro_epoch_acquires: u64,
    pub direct_ro_epoch_releases: u64,
    pub direct_read_cache_hits: u64,
    pub direct_read_cache_misses: u64,
    pub direct_read_cache_cold_bypasses: u64,
    pub direct_read_cache_invalidations: u64,
    pub direct_read_descriptor_loads: u64,
    pub direct_read_data_maps: u64,
    pub direct_write_region_mmap_calls: u64,
    pub direct_write_region_view_calls: u64,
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
    pub writer_host_persist_jobs_queued: u64,
    pub writer_host_persist_jobs_completed: u64,
    pub writer_host_persist_jobs_failed: u64,
    pub writer_host_local_persist_ns: u64,
    pub writer_host_local_clean_ns: u64,
    pub writer_host_local_drain_ns: u64,
    pub writer_host_receipt_submit_ns: u64,
    pub writer_host_queue_wait_ns: u64,
    pub writer_host_msync_persist_jobs: u64,
    pub writer_host_zicbom_persist_jobs: u64,
    pub writer_host_persist_cohorts: u64,
    pub writer_host_provider_drains: u64,
    pub writer_host_cohort_jobs: u64,
    pub writer_host_max_cohort_jobs: u64,
    pub writer_host_local_persist_ranges: u64,
    pub writer_host_local_persist_bytes: u64,
    pub writer_host_receipt_batches_submitted: u64,
    pub writer_host_receipt_items_submitted: u64,
    pub writer_host_pipeline_drain_waits: u64,
    pub writer_host_pipeline_drain_wait_ns: u64,
    pub writer_host_max_pending_jobs: u64,
    pub writer_host_max_pending_bytes: u64,
    pub writer_host_authority_apply_wait_polls: u64,
    pub writer_host_authority_apply_wait_ns: u64,
    pub small_segment_cache_hits: u64,
    pub small_segment_dynamic_mmap_calls: u64,
    pub small_segment_dynamic_mmap_ns: u64,
    pub small_segment_mapped_owner_segments: u64,
    pub small_segment_protection_calls: u64,
    pub small_segment_protection_ns: u64,
}

/// Exhaustive disposition totals for syscalls observed by one LegoFS client.
///
/// A syscall belongs to exactly one bucket.  In particular,
/// `forbidden_legofs_forward` means that the syscall named a LegoFS-owned path
/// or descriptor but the implementation attempted to return it to the host
/// kernel.  The public dispatcher converts that attempt to `ENOTSUP`.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize)]
pub struct SyscallDispositionTotals {
    pub handled: u64,
    pub rejected: u64,
    pub non_legofs_forward: u64,
    pub forbidden_legofs_forward: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SyscallDispositionStats {
    pub number: c_long,
    pub name: String,
    pub handled: u64,
    pub rejected: u64,
    pub non_legofs_forward: u64,
    pub forbidden_legofs_forward: u64,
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
    NonLegofsForward,
    ForbiddenLegofsForward,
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
            SyscallDisposition::NonLegofsForward => entry.non_legofs_forward += 1,
            SyscallDisposition::ForbiddenLegofsForward => entry.forbidden_legofs_forward += 1,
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
                totals.non_legofs_forward += values.non_legofs_forward;
                totals.forbidden_legofs_forward += values.forbidden_legofs_forward;
                SyscallDispositionStats {
                    number,
                    name: LegofsClient::syscall_name(number),
                    handled: values.handled,
                    rejected: values.rejected,
                    non_legofs_forward: values.non_legofs_forward,
                    forbidden_legofs_forward: values.forbidden_legofs_forward,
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
    read_ns: AtomicU64,
    read_bytes: AtomicU64,
    read_size_le_4k_ops: AtomicU64,
    read_size_4k_to_64k_ops: AtomicU64,
    read_size_64k_to_1m_ops: AtomicU64,
    read_size_gt_1m_ops: AtomicU64,
    read_max_bytes: AtomicU64,
    write_ops: AtomicU64,
    write_ns: AtomicU64,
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
    direct_ro_open_attempts: AtomicU64,
    direct_ro_open_hits: AtomicU64,
    direct_ro_open_fallbacks: AtomicU64,
    direct_ro_layout_roots_loaded: AtomicU64,
    direct_ro_layout_entries_loaded: AtomicU64,
    direct_ro_open_commands_elided: AtomicU64,
    direct_ro_close_commands_elided: AtomicU64,
    direct_ro_epoch_acquires: AtomicU64,
    direct_ro_epoch_releases: AtomicU64,
    direct_read_cache_hits: AtomicU64,
    direct_read_cache_misses: AtomicU64,
    direct_read_cache_cold_bypasses: AtomicU64,
    direct_read_cache_invalidations: AtomicU64,
    direct_read_descriptor_loads: AtomicU64,
    direct_read_data_maps: AtomicU64,
    direct_write_region_mmap_calls: AtomicU64,
    direct_write_region_view_calls: AtomicU64,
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
    small_segment_cache_hits: AtomicU64,
    small_segment_dynamic_mmap_calls: AtomicU64,
    small_segment_dynamic_mmap_ns: AtomicU64,
    small_segment_mapped_owner_segments: AtomicU64,
    small_segment_protection_calls: AtomicU64,
    small_segment_protection_ns: AtomicU64,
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

    fn record_read(&self, result: &Result<c_long>, started: Instant) {
        Self::add(&self.read_ops, 1);
        Self::add(
            &self.read_ns,
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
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

    fn record_write(&self, result: &Result<c_long>, started: Instant) {
        Self::add(&self.write_ops, 1);
        Self::add(
            &self.write_ns,
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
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

    fn record_direct_ro_open_attempt(&self) {
        Self::add(&self.direct_ro_open_attempts, 1);
    }

    fn record_direct_ro_open_hit(&self, entries: usize) {
        Self::add(&self.direct_ro_open_hits, 1);
        Self::add(&self.direct_ro_layout_roots_loaded, 1);
        Self::add(&self.direct_ro_layout_entries_loaded, entries as u64);
        Self::add(&self.direct_ro_open_commands_elided, 1);
        Self::add(&self.direct_ro_epoch_acquires, 1);
    }

    fn record_direct_ro_open_fallback(&self) {
        Self::add(&self.direct_ro_open_fallbacks, 1);
    }

    fn record_direct_ro_close_elided(&self) {
        Self::add(&self.direct_ro_close_commands_elided, 1);
    }

    fn record_direct_ro_epoch_release(&self) {
        Self::add(&self.direct_ro_epoch_releases, 1);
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

    fn record_small_segment_cache_hit(&self) {
        Self::add(&self.small_segment_cache_hits, 1);
    }

    fn record_small_segment_dynamic_mmap(&self, started: Instant) {
        Self::record_rpc(
            &self.small_segment_dynamic_mmap_calls,
            &self.small_segment_dynamic_mmap_ns,
            started,
        );
    }

    fn record_small_segment_mapped_owner_segment(&self) {
        Self::add(&self.small_segment_mapped_owner_segments, 1);
    }

    fn record_small_segment_protection(&self, started: Instant) {
        Self::record_rpc(
            &self.small_segment_protection_calls,
            &self.small_segment_protection_ns,
            started,
        );
    }

    fn snapshot(&self) -> PosixPathStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PosixPathStats {
            open_ops: load(&self.open_ops),
            realpath_ops: load(&self.realpath_ops),
            read_ops: load(&self.read_ops),
            read_ns: load(&self.read_ns),
            read_bytes: load(&self.read_bytes),
            read_size_le_4k_ops: load(&self.read_size_le_4k_ops),
            read_size_4k_to_64k_ops: load(&self.read_size_4k_to_64k_ops),
            read_size_64k_to_1m_ops: load(&self.read_size_64k_to_1m_ops),
            read_size_gt_1m_ops: load(&self.read_size_gt_1m_ops),
            read_max_bytes: load(&self.read_max_bytes),
            write_ops: load(&self.write_ops),
            write_ns: load(&self.write_ns),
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
            direct_ro_open_attempts: load(&self.direct_ro_open_attempts),
            direct_ro_open_hits: load(&self.direct_ro_open_hits),
            direct_ro_open_fallbacks: load(&self.direct_ro_open_fallbacks),
            direct_ro_layout_roots_loaded: load(&self.direct_ro_layout_roots_loaded),
            direct_ro_layout_entries_loaded: load(&self.direct_ro_layout_entries_loaded),
            direct_ro_open_commands_elided: load(&self.direct_ro_open_commands_elided),
            direct_ro_close_commands_elided: load(&self.direct_ro_close_commands_elided),
            direct_ro_epoch_acquires: load(&self.direct_ro_epoch_acquires),
            direct_ro_epoch_releases: load(&self.direct_ro_epoch_releases),
            direct_read_cache_hits: load(&self.direct_read_cache_hits),
            direct_read_cache_misses: load(&self.direct_read_cache_misses),
            direct_read_cache_cold_bypasses: load(&self.direct_read_cache_cold_bypasses),
            direct_read_cache_invalidations: load(&self.direct_read_cache_invalidations),
            direct_read_descriptor_loads: load(&self.direct_read_descriptor_loads),
            direct_read_data_maps: load(&self.direct_read_data_maps),
            direct_write_region_mmap_calls: load(&self.direct_write_region_mmap_calls),
            direct_write_region_view_calls: load(&self.direct_write_region_view_calls),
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
            writer_host_persist_jobs_queued: 0,
            writer_host_persist_jobs_completed: 0,
            writer_host_persist_jobs_failed: 0,
            writer_host_local_persist_ns: 0,
            writer_host_local_clean_ns: 0,
            writer_host_local_drain_ns: 0,
            writer_host_receipt_submit_ns: 0,
            writer_host_queue_wait_ns: 0,
            writer_host_msync_persist_jobs: 0,
            writer_host_zicbom_persist_jobs: 0,
            writer_host_persist_cohorts: 0,
            writer_host_provider_drains: 0,
            writer_host_cohort_jobs: 0,
            writer_host_max_cohort_jobs: 0,
            writer_host_local_persist_ranges: 0,
            writer_host_local_persist_bytes: 0,
            writer_host_receipt_batches_submitted: 0,
            writer_host_receipt_items_submitted: 0,
            writer_host_pipeline_drain_waits: 0,
            writer_host_pipeline_drain_wait_ns: 0,
            writer_host_max_pending_jobs: 0,
            writer_host_max_pending_bytes: 0,
            writer_host_authority_apply_wait_polls: 0,
            writer_host_authority_apply_wait_ns: 0,
            small_segment_cache_hits: load(&self.small_segment_cache_hits),
            small_segment_dynamic_mmap_calls: load(&self.small_segment_dynamic_mmap_calls),
            small_segment_dynamic_mmap_ns: load(&self.small_segment_dynamic_mmap_ns),
            small_segment_mapped_owner_segments: load(&self.small_segment_mapped_owner_segments),
            small_segment_protection_calls: load(&self.small_segment_protection_calls),
            small_segment_protection_ns: load(&self.small_segment_protection_ns),
        }
    }
}

pub struct LegofsClient {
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
    lifecycle_write_region_cache: Mutex<
        HashMap<(FabricRegionId, u64, u64), (FabricWriteMappingPool, DirectDeviceFacts, String)>,
    >,
    lifecycle_write_segment_cache:
        Mutex<HashMap<LifecycleWriteSegmentKey, Arc<CachedLifecycleWriteSegment>>>,
    /// Lazily materialized non-home data identities. Payload never crosses
    /// this control path; the set only suppresses repeated idempotent ensure
    /// RPCs within one client process.
    lifecycle_data_shards: tokio::sync::Mutex<HashSet<(usize, u64)>>,
    lifecycle_direct_read_devices: Vec<Option<String>>,
    lifecycle_direct_read_regions: Vec<Option<Arc<CachedLifecycleDataRegion>>>,
    lifecycle_direct_read_required: bool,
    lifecycle_coherent_read_cache: bool,
    lifecycle_durability_profile: LifecycleDurabilityProfile,
    payload_persistence_owner: PayloadPersistenceOwner,
    writer_host_persistence: Option<Arc<WriterHostPersistence>>,
    lifecycle_read_cache_entries: usize,
    lifecycle_publication_mappings: Vec<Mutex<Option<Arc<CachedPublicationMapping>>>>,
    lifecycle_read_cache: Mutex<LifecycleReadCache>,
    lifecycle_read_snapshots: Mutex<HashMap<(usize, u64), CachedLifecycleReadSnapshot>>,
    lifecycle_read_snapshot_bypass: Mutex<HashSet<(usize, u64)>>,
    lifecycle_read_snapshot_gate: tokio::sync::Mutex<()>,
    lifecycle_close_batching: bool,
    /// Clean, lock-free read closes waiting for one bounded CXL batch. Items
    /// are grouped by authority and removed only after a replay-safe reply.
    deferred_lifecycle_read_closes:
        tokio::sync::Mutex<HashMap<usize, VecDeque<DeferredLifecycleReadClose>>>,
    cxl_map_alignment: u64,
    cxl_direct_trace: Option<Arc<DirectMapTrace>>,
    fabric_counters: FabricPathCounters,
    posix_counters: PosixPathCounters,
    syscall_counters: SyscallDispositionCounters,
    application_admission: ApplicationAdmission,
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
/// the host pid with a random per-process nonce so two legofs clients on the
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
        .find_map(|name| legofs_common::env_compat::var(name).ok()?.parse().ok())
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

fn unlinkat_removes_directory(flags: c_int) -> Result<bool> {
    if flags & !libc::AT_REMOVEDIR != 0 {
        return Err(Error::Invalid);
    }
    Ok(flags & libc::AT_REMOVEDIR != 0)
}

fn syscall_observation_result(result: &Result<c_long>) -> ObservationResult {
    match result {
        Ok(_) => ObservationResult::Success,
        Err(Error::ForwardToKernel) => ObservationResult::Retry,
        Err(_) => ObservationResult::Error,
    }
}

impl LegofsClient {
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
        let file_type = metadata.file_type();
        if !required_direct_file_type_allowed(
            file_type.is_char_device(),
            file_type.is_file(),
            require_character_device,
            lifecycle_regular_file_model_enabled(),
        ) {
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
        let config = LegofsConfig::new()?;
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
                    return Err(error);
                }
                Err(_) => {
                    log::warn!("legofs: direct mapping trace initialization failed");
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
        // ctor relies on this: a misconfigured LEGOFS_SERVERS environment must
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
                        LegofsServiceClient::new(tarpc::client::Config::default(), transport)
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
                            "legofs: CXL bootstrap failed for {}: {}",
                            server_address,
                            error
                        );
                        Error::Io
                    })?;
                    clients.push(ServingClient::Cxl(Arc::new(
                        client.with_observer(observer.clone()),
                    )));
                    sessions.push(session);
                }
                (clients, sessions)
            }
        };
        if validate_posix_data_path_sessions(config.posix_data_path, &fabric_sessions).is_err() {
            log::warn!(
                "legofs: lifecycle POSIX data path selected but the server lacks lifecycle Blob or namespace-recovery support"
            );
            return Err(Error::NotSupported);
        }
        if validate_lifecycle_direct_partitions(&fabric_sessions).is_err() {
            log::warn!(
                "legofs: lifecycle direct server partitions are missing, invalid, or overlapping"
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
                "legofs: required lifecycle direct capability was not negotiated; declining intercept"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_direct_read_required
            && lifecycle_direct_read_devices.iter().any(Option::is_none)
        {
            log::warn!(
                "legofs: required lifecycle direct-read capability was not negotiated; declining intercept"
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
                "legofs: coherent lifecycle read cache was requested but publication capability was not negotiated"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_packed_small_segments
            && fabric_sessions.iter().any(|session| {
                !session
                    .capabilities
                    .contains(FabricCapabilities::PACKED_SMALL_SEGMENTS)
            })
        {
            log::warn!(
                "legofs: packed small segments were requested but layout-v7 capability was not negotiated"
            );
            return Err(Error::NotSupported);
        }
        if config.lifecycle_durability_profile
            == LifecycleDurabilityProfile::CoherentSealNoWriteback
        {
            let required = match config.payload_persistence_owner {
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
                PayloadPersistenceOwner::WriterBeforeVisibility => {
                    return Err(Error::NotSupported);
                }
            };
            if fabric_sessions
                .iter()
                .any(|session| !session.capabilities.contains(required))
            {
                log::warn!(
                    "legofs: requested payload persistence owner was not negotiated by every authority"
                );
                return Err(Error::NotSupported);
            }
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
                            "legofs: required lifecycle read region pre-map failed for server {}: {:?}",
                            server_id,
                            error
                        );
                        return Err(error);
                    }
                    Err(error) => {
                        log::warn!(
                            "legofs: optional lifecycle read region pre-map failed for server {}: {:?}",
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
        let writer_host_persistence = if matches!(
            config.payload_persistence_owner,
            PayloadPersistenceOwner::WriterReceipt | PayloadPersistenceOwner::PlacementRouted
        ) && result.iter().all(ServingClient::fused_open_enabled)
        {
            Some(WriterHostPersistence::start_with(
                WriterHostPersistence::configured_mechanism()?,
            ))
        } else {
            None
        };

        let distributor: Box<dyn Distributor> = match legofs_common::env_compat::var("LEGOFS_DISTRIBUTOR")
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
            legofs_common::env_compat::var("LEGOFS_TXN_LOG")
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
                                owner,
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

        let client = LegofsClient {
            clients: result,
            fabric_sessions,
            fabric_staging_mappings,
            lifecycle_direct_devices,
            lifecycle_direct_required: config.lifecycle_direct_required,
            lifecycle_write_arena_slots: config.lifecycle_write_arena_slots,
            lifecycle_write_arenas,
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
            lifecycle_write_region_cache: Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices,
            lifecycle_direct_read_regions,
            lifecycle_direct_read_required: config.lifecycle_direct_read_required,
            lifecycle_coherent_read_cache: config.lifecycle_coherent_read_cache,
            lifecycle_durability_profile: config.lifecycle_durability_profile,
            payload_persistence_owner: config.payload_persistence_owner,
            writer_host_persistence,
            lifecycle_read_cache_entries: config.lifecycle_read_cache_entries,
            lifecycle_publication_mappings,
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            lifecycle_close_batching: config.lifecycle_close_batching,
            deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
            cxl_map_alignment: config.cxl_map_alignment,
            cxl_direct_trace,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            application_admission: ApplicationAdmission::default(),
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
        owner: u64,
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
                            .remove_metadata(cx, cred.clone(), owner, path.clone())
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
        let mut stats = self.posix_counters.snapshot();
        if let Some(worker) = &self.writer_host_persistence {
            stats.writer_host_persist_jobs_queued =
                worker.state.jobs_queued.load(Ordering::Relaxed);
            stats.writer_host_persist_jobs_completed =
                worker.state.jobs_completed.load(Ordering::Relaxed);
            stats.writer_host_persist_jobs_failed =
                worker.state.jobs_failed.load(Ordering::Relaxed);
            stats.writer_host_local_persist_ns =
                worker.state.local_persist_ns.load(Ordering::Relaxed);
            stats.writer_host_local_clean_ns = worker.state.local_clean_ns.load(Ordering::Relaxed);
            stats.writer_host_local_drain_ns = worker.state.local_drain_ns.load(Ordering::Relaxed);
            stats.writer_host_receipt_submit_ns =
                worker.state.receipt_submit_ns.load(Ordering::Relaxed);
            stats.writer_host_queue_wait_ns = worker.state.queue_wait_ns.load(Ordering::Relaxed);
            stats.writer_host_msync_persist_jobs =
                worker.state.msync_persist_jobs.load(Ordering::Relaxed);
            stats.writer_host_zicbom_persist_jobs =
                worker.state.zicbom_persist_jobs.load(Ordering::Relaxed);
            stats.writer_host_persist_cohorts =
                worker.state.persist_cohorts.load(Ordering::Relaxed);
            stats.writer_host_provider_drains =
                worker.state.provider_drains.load(Ordering::Relaxed);
            stats.writer_host_cohort_jobs = worker.state.cohort_jobs.load(Ordering::Relaxed);
            stats.writer_host_max_cohort_jobs =
                worker.state.max_cohort_jobs.load(Ordering::Relaxed);
            stats.writer_host_local_persist_ranges =
                worker.state.local_persist_ranges.load(Ordering::Relaxed);
            stats.writer_host_local_persist_bytes =
                worker.state.local_persist_bytes.load(Ordering::Relaxed);
            stats.writer_host_receipt_batches_submitted = worker
                .state
                .receipt_batches_submitted
                .load(Ordering::Relaxed);
            stats.writer_host_receipt_items_submitted =
                worker.state.receipt_items_submitted.load(Ordering::Relaxed);
            stats.writer_host_pipeline_drain_waits =
                worker.state.drain_waits.load(Ordering::Relaxed);
            stats.writer_host_pipeline_drain_wait_ns =
                worker.state.drain_wait_ns.load(Ordering::Relaxed);
            stats.writer_host_max_pending_jobs =
                worker.state.max_pending_jobs.load(Ordering::Relaxed);
            stats.writer_host_max_pending_bytes =
                worker.state.max_pending_bytes.load(Ordering::Relaxed);
            stats.writer_host_authority_apply_wait_polls = worker
                .state
                .authority_apply_wait_polls
                .load(Ordering::Relaxed);
            stats.writer_host_authority_apply_wait_ns =
                worker.state.authority_apply_wait_ns.load(Ordering::Relaxed);
        }
        stats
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
    /// run declares `LEGOFS_SERVING_TRANSPORT=cxl`.
    pub fn cxl_serving_evidence(
        &self,
    ) -> std::result::Result<
        Vec<CxlServingEvidence>,
        legofs_common::serving_transport::lane::ServingTransportError,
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
        let config = LegofsConfig::new()?;
        if config.serving_transport != ServingTransport::Cxl {
            return Err(Error::NotSupported);
        }
        let cluster_generation = legofs_common::env_compat::var("LEGOFS_CLUSTER_GENERATION")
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
                    "legofs: recovery-control CXL bootstrap failed for {}: {}",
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
                        "legofs: recovery-control clean retirement failed for {}: {}",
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
                        "legofs: recovery-control CXL checkpoint failed for {}: {}",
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
                schema_version: "legofs.recovery-control.inspection.v1",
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
        let config = LegofsConfig::new()?;
        if config.serving_transport != ServingTransport::Cxl {
            return Err(Error::NotSupported);
        }
        let cluster_generation = required_nonzero_env_u64("LEGOFS_CLUSTER_GENERATION")?;
        let target_generation = required_nonzero_env_u64("LEGOFS_CLEAN_RESTART_TARGET_GENERATION")?;
        let nonce_base = required_nonzero_env_u64("LEGOFS_CLEAN_RESTART_NONCE")?;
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
                schema_version: "legofs.clean-restart-control.v1",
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

    /// Read only the atomic audit header required by a filesystem completion
    /// fence. Full extent-state pagination is reserved for quiescent
    /// diagnostics because another client may publish between pages.
    async fn lifecycle_sync_audits(&self) -> Result<Vec<LifecycleAudit>> {
        let mut audits = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            audits.push(
                client
                    .lifecycle_audit_summary(self.context())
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
    ) -> Result<(LifecycleWriteMapping, DirectDeviceFacts)> {
        let op_id = grant.lease.op_id;
        let packed_key = match grant.physical {
            LifecyclePhysicalRef::SmallCell(reference) => Some(LifecycleWriteSegmentKey {
                region_id: grant.region_id,
                mapping_offset: grant.mapping_offset,
                segment_id: reference.segment_id,
                segment_generation: reference.segment_generation,
            }),
            LifecyclePhysicalRef::LegacyWindow { .. } => None,
        };
        let retained_key = if packed_key.is_none() {
            let end = grant
                .mapping_offset
                .checked_add(grant.mapping_length)
                .ok_or(Error::Invalid)?;
            let partition = self
                .fabric_sessions
                .iter()
                .find_map(|session| {
                    let p = session.server_partition?;
                    let partition_end = p.offset.checked_add(p.length)?;
                    (session.selected_region == Some(grant.region_id)
                        && p.region_id == grant.region_id
                        && p.owner == session.server_owner
                        && partition_end <= session.region_size
                        && grant.mapping_offset >= p.offset
                        && end <= partition_end)
                        .then_some(p)
                })
                .ok_or(Error::Invalid)?;
            Some((grant.region_id, partition.offset, partition.length))
        } else {
            None
        };
        if let Some(key) = packed_key {
            if let Some(segment) = self
                .lifecycle_write_segment_cache
                .lock()
                .map_err(|_| Error::Io)?
                .get(&key)
                .cloned()
            {
                self.posix_counters.record_small_segment_cache_hit();
                let protect_started = Instant::now();
                let activated = segment.activate(grant);
                self.posix_counters
                    .record_small_segment_protection(protect_started);
                self.trace_direct_map_event(
                    "protect_cell",
                    op_id,
                    grant,
                    Some(segment.facts),
                    &activated,
                )?;
                activated.map_err(|error| {
                    log::warn!(
                        "legofs: packed write-cell activation failed segment={} cell={} errno={:?}: {}",
                        key.segment_id,
                        match grant.physical {
                            LifecyclePhysicalRef::SmallCell(reference) => reference.cell_index,
                            LifecyclePhysicalRef::LegacyWindow { .. } => 0,
                        },
                        error.raw_os_error(),
                        error,
                    );
                    Error::Io
                })?;
                self.trace_direct_map_event("view", op_id, grant, Some(segment.facts), &Ok(()))?;
                return Ok((
                    LifecycleWriteMapping::Packed(segment.clone()),
                    segment.facts,
                ));
            }
        }
        if let Some(key) = retained_key {
            let cache = self
                .lifecycle_write_region_cache
                .lock()
                .map_err(|_| Error::Io)?;
            if let Some((pool, facts, source_path)) = cache.get(&key) {
                if source_path != path {
                    return Err(Error::Io);
                }
                let view = pool
                    .acquire(grant.mapping_offset, grant.mapping_length)
                    .map_err(|_| Error::Io)?;
                self.posix_counters
                    .direct_write_region_view_calls
                    .fetch_add(1, Ordering::Relaxed);
                self.trace_direct_map_event("view", op_id, grant, Some(*facts), &Ok(()))?;
                return Ok((LifecycleWriteMapping::Dynamic(view), *facts));
            }
        }
        let packed_mmap_started = packed_key.map(|_| Instant::now());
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
        if !required_direct_file_type_allowed(
            metadata.file_type().is_char_device(),
            metadata.file_type().is_file(),
            self.lifecycle_direct_required,
            lifecycle_regular_file_model_enabled(),
        ) {
            self.trace_direct_map_event(
                "mmap",
                op_id,
                grant,
                Some(facts),
                &Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
            )?;
            return Err(Error::Io);
        }
        if let Some(key) = retained_key {
            let mut cache = self
                .lifecycle_write_region_cache
                .lock()
                .map_err(|_| Error::Io)?;
            if !cache.contains_key(&key) {
                let pool = FabricWriteMappingPool::open_file_aligned(
                    &file,
                    key.1,
                    key.2,
                    self.cxl_map_alignment,
                )
                .map_err(|_| Error::Io)?;
                cache.insert(key, (pool, facts, path.to_owned()));
                self.posix_counters
                    .direct_write_region_mmap_calls
                    .fetch_add(1, Ordering::Relaxed);
            }
            let (pool, facts, source_path) = cache.get(&key).ok_or(Error::Io)?;
            if source_path != path {
                return Err(Error::Io);
            }
            let view = pool
                .acquire(grant.mapping_offset, grant.mapping_length)
                .map_err(|_| Error::Io)?;
            self.posix_counters
                .direct_write_region_view_calls
                .fetch_add(1, Ordering::Relaxed);
            self.trace_direct_map_event("view", op_id, grant, Some(*facts), &Ok(()))?;
            return Ok((LifecycleWriteMapping::Dynamic(view), *facts));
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
        if let Some(started) = packed_mmap_started {
            self.posix_counters
                .record_small_segment_dynamic_mmap(started);
        }
        self.trace_direct_map_event("mmap", op_id, grant, Some(facts), &Ok(()))?;
        let Some(key) = packed_key else {
            return Ok((LifecycleWriteMapping::Dynamic(mapping), facts));
        };
        let protect_started = Instant::now();
        let protected = mapping.protect_range(
            grant.mapping_offset,
            grant.mapping_length as usize,
            FabricMapProtection::None,
        );
        self.posix_counters
            .record_small_segment_protection(protect_started);
        self.trace_direct_map_event("protect_segment", op_id, grant, Some(facts), &protected)?;
        protected.map_err(|error| {
            log::warn!(
                "legofs: packed write-segment protection failed segment={} errno={:?}: {}",
                key.segment_id,
                error.raw_os_error(),
                error,
            );
            Error::Io
        })?;
        let candidate = Arc::new(CachedLifecycleWriteSegment {
            key,
            mapping_offset: grant.mapping_offset,
            mapping_length: grant.mapping_length,
            mapping,
            facts,
            cells: Mutex::new(LifecycleWriteSegmentCells::default()),
        });
        let (segment, installed) = {
            let mut cache = self
                .lifecycle_write_segment_cache
                .lock()
                .map_err(|_| Error::Io)?;
            if let Some(existing) = cache.get(&key).cloned() {
                (existing, false)
            } else {
                if cache.len() >= LIFECYCLE_WRITE_SEGMENT_CACHE_ENTRIES {
                    let victim = cache
                        .iter()
                        .filter(|(_, segment)| {
                            Arc::strong_count(segment) == 1
                                && segment
                                    .cells
                                    .lock()
                                    .map(|cells| {
                                        cells.writable.is_empty()
                                            && cells.sealed_for_persistence.is_empty()
                                    })
                                    .unwrap_or(false)
                        })
                        .min_by_key(|(key, _)| (key.segment_id, key.segment_generation))
                        .map(|(key, _)| *key)
                        .ok_or(Error::NoSpace)?;
                    cache.remove(&victim);
                }
                cache.insert(key, candidate.clone());
                (candidate, true)
            }
        };
        if installed {
            self.posix_counters
                .record_small_segment_mapped_owner_segment();
        }
        let protect_started = Instant::now();
        let activated = segment.activate(grant);
        self.posix_counters
            .record_small_segment_protection(protect_started);
        self.trace_direct_map_event("protect_cell", op_id, grant, Some(facts), &activated)?;
        activated.map_err(|error| {
            log::warn!(
                "legofs: packed write-cell activation failed segment={} cell={} errno={:?}: {}",
                key.segment_id,
                match grant.physical {
                    LifecyclePhysicalRef::SmallCell(reference) => reference.cell_index,
                    LifecyclePhysicalRef::LegacyWindow { .. } => 0,
                },
                error.raw_os_error(),
                error,
            );
            Error::Io
        })?;
        Ok((LifecycleWriteMapping::Packed(segment), facts))
    }

    fn drop_lifecycle_direct_mapping(
        &self,
        mapping: LifecycleWriteMapping,
        grant: LifecycleDirectGrant,
        facts: DirectDeviceFacts,
    ) -> Result<()> {
        let op_id = grant.lease.op_id;
        let result = match mapping {
            LifecycleWriteMapping::Dynamic(mapping) => mapping.unmap(),
            LifecycleWriteMapping::Packed(segment) => segment.deactivate(grant),
        };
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
        if !required_direct_file_type_allowed(
            metadata.file_type().is_char_device(),
            metadata.file_type().is_file(),
            self.lifecycle_direct_read_required,
            lifecycle_regular_file_model_enabled(),
        ) {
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
            .checked_add(legofs_common::backend::CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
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
                .checked_add(u64::from(grant.data_offset))
                .ok_or(Error::Invalid)?
                .checked_add(read_offset as u64)
                .ok_or(Error::Invalid)?;
            mapping
                .read_into(absolute_offset, output)
                .map_err(|_| Error::Io)
        } else {
            mapping
                .read(
                    grant.mapping_offset + u64::from(grant.data_offset),
                    grant.data_length as usize,
                )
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
                            || (LifecycleMappingPlacement {
                                mapping_offset: grant.mapping_offset,
                                mapping_length: grant.mapping_length,
                                data_offset: grant.data_offset,
                                data_length: grant.data_length,
                                physical: grant.physical,
                            })
                            .validate(self.cxl_map_alignment, session.region_size)
                            .is_err()
                        {
                            return Err(Error::Io);
                        }
                        match self.open_lifecycle_direct_mapping(path, grant) {
                            Ok((mapping, facts)) => {
                                let write_offset = grant
                                    .mapping_offset
                                    .checked_add(u64::from(grant.data_offset))
                                    .ok_or(Error::Invalid)?
                                    .checked_add(u64::from(dirty_offset))
                                    .ok_or(Error::Invalid)?;
                                mapping
                                    .write(grant, write_offset, data)
                                    .map_err(|_| Error::Io)?;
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
                        == legofs_common::lifecycle::LifecycleOperationStatus::Success =>
                {
                    Ok(status)
                }
                _ => Err(error),
            },
            Err(_) => match client.lifecycle_status(self.context(), op_id).await {
                Ok(Ok(status))
                    if status.status
                        == legofs_common::lifecycle::LifecycleOperationStatus::Success =>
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
        let placement = LifecycleMappingPlacement {
            mapping_offset: grant.mapping_offset,
            mapping_length: grant.mapping_length,
            data_offset: grant.data_offset,
            data_length: grant.data_length,
            physical: grant.physical,
        };
        let invalid = !lifecycle_direct_arena_slot_length_valid(slot_length)
            || grant.lease.owner != self.owner
            || Some(grant.region_id) != session.selected_region
            || grant.data_length != slot_length
            || grant.lease.range.length != slot_length
            || placement
                .validate(self.cxl_map_alignment, session.region_size)
                .is_err();
        if invalid {
            log::warn!(
                "legofs: invalid arena grant server={} slot={} owner={}/{} region_match={} data_length={} lease_length={} offset={} mapping_length={} alignment={} region_size={}",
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

    fn lifecycle_read_placement_valid(
        &self,
        session: &FabricSession,
        grant: LifecycleReadGrant,
    ) -> bool {
        LifecycleMappingPlacement {
            mapping_offset: grant.mapping_offset,
            mapping_length: grant.mapping_length,
            data_offset: grant.data_offset,
            data_length: grant.data_length,
            physical: grant.physical,
        }
        .validate(self.cxl_map_alignment, session.region_size)
        .is_ok()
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
                        "legofs: direct arena transport failure server={} slot_length={}: {}",
                        server_id,
                        slot_length,
                        error
                    );
                    Error::Io
                })?
                .map_err(|error| {
                    log::warn!(
                        "legofs: direct arena refill failure server={} slot_length={}: {:?}",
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
                    .checked_add(u64::from(pending.grant.data_offset))
                    .ok_or(Error::Invalid)?
                    .checked_add(u64::from(dirty_offset))
                    .ok_or(Error::Invalid)?;
                pending
                    .mapping
                    .write(pending.grant, write_offset, data)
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
            let window_full = pending_count >= WRITER_HOST_PERSIST_COHORT_MAX
                || pending_count >= LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize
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
                .checked_add(u64::from(grant.data_offset))
                .ok_or(Error::Invalid)?
                .checked_add(u64::from(dirty_offset))
                .ok_or(Error::Invalid)?;
            if needs_zero_base
                && mapping
                    .zero(
                        grant,
                        grant.mapping_offset + u64::from(grant.data_offset),
                        range.length as usize,
                    )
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
            let initialized = mapping.write(grant, write_offset, data);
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

    /// Seal the exact IO500 small-file shape into the command-free mutation
    /// overlay. Eligibility is intentionally narrow: one home authority, one
    /// 4 KiB logical range, and one merged dirty span. Every other shape keeps
    /// the existing lifecycle command path unchanged.
    async fn try_direct_finalize_small_file(
        &self,
        server_id: usize,
        file_id: u64,
        ofd_id: u64,
        final_size: usize,
    ) -> Result<bool> {
        if final_size == 0 || final_size > LIFECYCLE_DIRECT_ARENA_SLOT_BYTES as usize {
            return Ok(false);
        }
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        if !client.direct_first_version_eligible(file_id, self.owner, ofd_id) {
            return Ok(false);
        }

        // Full writer ownership is an explicit profile. Placement routing
        // seals and unmaps packed cells here; FileAuthority later closes the
        // exact packed dependency, while legacy windows still use receipts.
        let writer_receipt =
            self.payload_persistence_owner == PayloadPersistenceOwner::WriterReceipt;
        let writer_persisted =
            self.payload_persistence_owner == PayloadPersistenceOwner::WriterBeforeVisibility;
        let (range, pending) = {
            let mut windows = self.lifecycle_write_windows.lock().await;
            let mut keys = windows
                .keys()
                .filter(|(candidate_server, candidate_file, _)| {
                    *candidate_server == server_id && *candidate_file == file_id
                })
                .copied();
            let Some(key) = keys.next() else {
                return Ok(false);
            };
            if keys.next().is_some()
                || key.2.start != 0
                || key.2.length != LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
            {
                return Ok(false);
            }
            let candidate = windows.get(&key).ok_or(Error::Io)?;
            let [dirty_span] = candidate.dirty_spans.as_slice() else {
                return Ok(false);
            };
            if dirty_span
                .offset
                .checked_add(dirty_span.length)
                .filter(|end| dirty_span.length != 0 && *end <= key.2.length)
                .is_none()
            {
                return Err(Error::Invalid);
            }
            let persist_ranges = Self::lifecycle_local_persist_ranges(
                key.2.length,
                &candidate.dirty_spans,
                candidate.zero_initialized,
            )?
            .into_iter()
            .map(|(offset, length)| {
                candidate
                    .grant
                    .data_offset
                    .checked_add(offset)
                    .map(|offset| (offset, length))
                    .ok_or(Error::Invalid)
            })
            .collect::<Result<Vec<_>>>()?;
            if writer_persisted {
                candidate
                    .mapping
                    .persist_local_ranges(candidate.grant, &persist_ranges)
                    .map_err(|_| Error::Io)?;
                self.trace_direct_map_event(
                    "persisted",
                    candidate.grant.lease.op_id,
                    candidate.grant,
                    Some(candidate.facts),
                    &Ok(()),
                )?;
            } else if writer_receipt {
                candidate
                    .mapping
                    .seal_for_writer_host_persistence(candidate.grant)
                    .map_err(|error| {
                        eprintln!("LEGOFS_SMALL_CLOSE_FAILURE stage=seal-mapping file={} ofd={} op={} error={}",
                            file_id, ofd_id, candidate.grant.lease.op_id, error);
                        Error::Io
                    })?;
            } else {
                // The provider contract makes these stores coherent across
                // initiators after seal ordering; it does not make them
                // durable. Holding the window lock rejects concurrent writers
                // while this release orders every payload store before the
                // mapping is revoked and the FileVersion reaches V.
                std::sync::atomic::fence(Ordering::Release);
            }
            let pending = windows.remove(&key).ok_or(Error::Io)?;
            (key.2, pending)
        };

        let dirty_span = *pending.dirty_spans.first().ok_or(Error::Io)?;
        let grant = pending.grant;
        let zero_initialized = pending.zero_initialized;
        let facts = pending.facts;
        let persist_ranges = Self::lifecycle_local_persist_ranges(
            range.length,
            &pending.dirty_spans,
            zero_initialized,
        )?
        .into_iter()
        .map(|(offset, length)| {
            grant
                .data_offset
                .checked_add(offset)
                .map(|offset| (offset, length))
                .ok_or(Error::Invalid)
        })
        .collect::<Result<Vec<_>>>()?;
        let mut writer_material = if writer_receipt {
            Some(DeferredWriterHostPersist {
                mapping: pending.mapping,
                grant,
                facts,
                ranges: persist_ranges,
            })
        } else {
            self.drop_lifecycle_direct_mapping(pending.mapping, grant, facts)?;
            None
        };
        if !writer_persisted {
            self.trace_direct_map_event(
                "coherent_sealed",
                grant.lease.op_id,
                grant,
                Some(facts),
                &Ok(()),
            )?;
        }
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0);
        let publication_identity = match client.direct_finalize_small_file(
            file_id,
            self.owner,
            ofd_id,
            grant,
            range,
            dirty_span,
            final_size,
            now,
            now,
            zero_initialized,
            writer_persisted,
        ) {
            Ok(Some(identity)) => identity,
            rejected => {
                eprintln!(
                    "LEGOFS_SMALL_CLOSE_FAILURE stage=publish file={} ofd={} op={} outcome={:?}",
                    file_id, ofd_id, grant.lease.op_id, rejected
                );
                if let Some(material) = writer_material.take() {
                    let _ = material.mapping.release_writer_persisted(material.grant);
                }
                return Err(Error::Io);
            }
        };
        if let Some(material) = writer_material {
            let (range_set_digest, range_bytes) =
                payload_persist_range_set_digest(material.grant.mapping_length, &material.ranges)?;
            let worker = self.writer_host_persistence.as_ref().ok_or(Error::Io)?;
            let key = (server_id, file_id);
            let session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
            let ticket = PayloadPersistTicket {
                authority_id: u32::try_from(server_id).map_err(|_| Error::Invalid)?,
                region_id: material.grant.region_id,
                allocation_generation: material.grant.lease.lease_epoch,
                writer_domain_id: self.owner,
                writer_session_generation: client.cxl_session_generation().ok_or(Error::Invalid)?,
                file_id,
                publication_identity,
                op_id: material.grant.lease.op_id,
                extent_id: material.grant.lease.extent_id,
                extent_generation: material.grant.lease.extent_generation,
                mapping_offset: material.grant.mapping_offset,
                mapping_length: material.grant.mapping_length,
                data_offset: material.grant.data_offset,
                data_length: material.grant.data_length,
                range_count: u32::try_from(material.ranges.len()).map_err(|_| Error::Invalid)?,
                range_bytes,
                range_set_digest,
            };
            let receipt = match self
                .reserve_writer_host_receipt_batch(&[(key, ticket, session.lease_epoch)])
                .await
            {
                Ok(mut receipts) => receipts.pop().ok_or(Error::Io)?,
                Err(error) => {
                    eprintln!("LEGOFS_SMALL_CLOSE_FAILURE stage=reserve-receipt file={} ofd={} op={} error={:?}",
                        file_id, ofd_id, grant.lease.op_id, error);
                    let _ = material.mapping.release_writer_persisted(material.grant);
                    return Err(error);
                }
            };
            let cohort_full = worker
                .enqueue(WriterHostPersistJob {
                    key,
                    client: client.clone(),
                    receipt,
                    material,
                    trace: self.cxl_direct_trace.clone(),
                    owner: self.owner,
                    map_alignment: self.cxl_map_alignment,
                })
                .await
                .inspect_err(|error| {
                    eprintln!(
                        "LEGOFS_SMALL_CLOSE_FAILURE stage=enqueue file={} ofd={} op={} error={:?}",
                        file_id, ofd_id, grant.lease.op_id, error
                    );
                })?;
            if cohort_full {
                self.drain_writer_host_persistence().await.inspect_err(|error| {
                    eprintln!("LEGOFS_SMALL_CLOSE_FAILURE stage=drain-full-cohort file={} ofd={} op={} error={:?}",
                        file_id, ofd_id, grant.lease.op_id, error);
                })?;
            }
        }
        Ok(true)
    }

    async fn flush_lifecycle_write_window_inner(
        &self,
        server_id: usize,
        file_id: u64,
        requested_size: Option<usize>,
        final_close: Option<&LifecycleFinalClose>,
    ) -> Result<(bool, bool)> {
        let defer_payload = self.lifecycle_durability_profile
            == LifecycleDurabilityProfile::CoherentSealNoWriteback
            && matches!(
                self.payload_persistence_owner,
                PayloadPersistenceOwner::AuthorityBiAcquire
                    | PayloadPersistenceOwner::WriterReceipt
                    | PayloadPersistenceOwner::PlacementRouted
            );
        let (mut pending, direct_write_ofd) = {
            let mut windows = self.lifecycle_write_windows.lock().await;
            let keys = windows
                .keys()
                .filter(|(candidate_server, candidate_file, _)| {
                    *candidate_server == server_id && *candidate_file == file_id
                })
                .copied()
                .collect::<Vec<_>>();
            if keys.is_empty() {
                return Ok((false, false));
            }

            let direct_write_ofd = if self.clients.len() == 1 {
                self.clients[server_id].direct_write_delta_ofd(
                    file_id,
                    self.owner,
                    u64::try_from(keys.len()).map_err(|_| Error::Invalid)?,
                )
            } else {
                None
            };

            // Before a generic submission can publish the first layout,
            // retire the local first-version privilege. Keep the OFD and its
            // terminal reservation until the normal close handoff succeeds.
            // Failure does not restore a privilege whose publication may
            // already have reached the authority.
            self.clients[server_id]
                .begin_authoritative_write(file_id, self.owner)
                .map_err(|_| Error::Io)?;

            // D_BEFORE_V and NEEDS_WRITEBACK persist every candidate here.
            // NO_WRITEBACK publishes an exact dependency for both physical
            // classes; its closure owner is selected from the placement after
            // publication.
            for key in &keys {
                let item = windows.get(key).ok_or(Error::Io)?;
                let writer_persisted = !defer_payload;
                if writer_persisted {
                    let ranges = Self::lifecycle_local_persist_ranges(
                        key.2.length,
                        &item.dirty_spans,
                        item.zero_initialized,
                    )?;
                    let ranges = ranges
                        .into_iter()
                        .map(|(offset, length)| {
                            item.grant
                                .data_offset
                                .checked_add(offset)
                                .map(|offset| (offset, length))
                                .ok_or(Error::Invalid)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if let Err(error) = item.mapping.persist_local_ranges(item.grant, &ranges) {
                        log::warn!(
                            "legofs: direct write-window persist failed server={} file={} range={}:{}: {}",
                            server_id,
                            file_id,
                            key.2.start,
                            key.2.length,
                            error
                        );
                        return Err(Error::Io);
                    }
                } else if self
                    .payload_persistence_owner
                    .uses_writer_receipt_for(item.grant.physical)
                {
                    if let Err(error) = item.mapping.seal_for_writer_host_persistence(item.grant) {
                        log::warn!(
                            "legofs: direct write-window seal failed server={} file={} range={}:{}: {}",
                            server_id,
                            file_id,
                            key.2.start,
                            key.2.length,
                            error
                        );
                        return Err(Error::Io);
                    }
                } else if !self
                    .payload_persistence_owner
                    .uses_authority_persist_for(item.grant.physical)
                {
                    // Every V-before-D payload needs exactly one closure
                    // owner.  Failing here is safer than accidentally
                    // dropping a writable mapping without either retaining
                    // it for a writer receipt or publishing an authority
                    // dependency.
                    return Err(Error::Invalid);
                }
            }
            if defer_payload {
                // The validated provider contract makes the stores coherent
                // after seal ordering. Writer-owned ranges have already been
                // made read-only and stay mapped for their receipt worker;
                // authority-owned ranges remain WRITABLE in the local cell
                // state until the release fence, then are deactivated below.
                std::sync::atomic::fence(Ordering::Release);
            }

            for key in &keys {
                let item = windows.get(key).ok_or(Error::Io)?;
                let writer_persisted = !defer_payload;
                self.trace_direct_map_event(
                    if writer_persisted {
                        "persisted"
                    } else {
                        "coherent_sealed"
                    },
                    item.grant.lease.op_id,
                    item.grant,
                    Some(item.facts),
                    &Ok(()),
                )?;
            }

            let pending = keys
                .into_iter()
                .filter_map(|key| windows.remove(&key).map(|pending| (key, pending)))
                .collect::<Vec<_>>();
            (pending, direct_write_ofd)
        };
        pending.sort_by_key(|(key, _)| key.2);

        let mut visible_size = requested_size;
        let mut items = Vec::with_capacity(pending.len());
        let mut deferred_materials = Vec::with_capacity(pending.len());
        for ((_, _, range), pending) in pending {
            let writer_persisted = !defer_payload;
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
            if writer_persisted {
                if let Err(error) = self.drop_lifecycle_direct_mapping(
                    pending.mapping,
                    pending.grant,
                    pending.facts,
                ) {
                    log::warn!(
                        "legofs: direct write-window unmap failed server={} file={} range={}:{}",
                        server_id,
                        file_id,
                        range.start,
                        range.length
                    );
                    return Err(error);
                }
                deferred_materials.push(None);
            } else {
                let ranges = Self::lifecycle_local_persist_ranges(
                    range.length,
                    &pending.dirty_spans,
                    pending.zero_initialized,
                )?
                .into_iter()
                .map(|(offset, length)| {
                    pending
                        .grant
                        .data_offset
                        .checked_add(offset)
                        .map(|offset| (offset, length))
                        .ok_or(Error::Invalid)
                })
                .collect::<Result<Vec<_>>>()?;
                if self
                    .payload_persistence_owner
                    .uses_writer_receipt_for(pending.grant.physical)
                {
                    deferred_materials.push(Some(DeferredWriterHostPersist {
                        mapping: pending.mapping,
                        grant: pending.grant,
                        facts: pending.facts,
                        ranges,
                    }));
                } else {
                    // No writable mapping may survive V. Unmapping does not
                    // fabricate persistence: dirty ownership remains in the
                    // coherent endpoint cache until FileAuthority acquires
                    // these exact ranges through BI and closes D.
                    self.drop_lifecycle_direct_mapping(
                        pending.mapping,
                        pending.grant,
                        pending.facts,
                    )?;
                    deferred_materials.push(None);
                }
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
                writer_persisted,
                zero_initialized: pending.zero_initialized,
            });
        }

        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let fabric_session = self.fabric_sessions.get(server_id).ok_or(Error::Invalid)?;
        let direct_write_eligible = direct_write_ofd.is_some()
            && self.payload_persistence_owner == PayloadPersistenceOwner::WriterReceipt
            && items.iter().all(|item| {
                item.dirty_spans.len() == 1
                    && !item.writer_persisted
                    && item.request.precondition == LifecycleWritePrecondition::CurrentRange
            })
            && deferred_materials.iter().all(Option::is_some);
        if direct_write_eligible {
            let ofd_id = direct_write_ofd.ok_or(Error::Io)?;
            let cred = self.cred();
            client.record_direct_write_delta_selection(
                u64::try_from(items.len()).map_err(|_| Error::Invalid)?,
            );
            let mut publications = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                let [dirty_span] = item.dirty_spans.as_slice() else {
                    return Err(Error::Invalid);
                };
                let new_file_size = if index + 1 == items.len() {
                    visible_size
                        .map(u64::try_from)
                        .transpose()
                        .map_err(|_| Error::Invalid)?
                        .unwrap_or(0)
                } else {
                    0
                };
                let identity = client
                    .direct_publish_write_delta(
                        &cred,
                        file_id,
                        self.owner,
                        ofd_id,
                        deferred_materials[index].as_ref().ok_or(Error::Io)?.grant,
                        item.request.range,
                        *dirty_span,
                        new_file_size,
                        item.zero_initialized,
                        false,
                    )
                    .await
                    .inspect_err(|error| {
                        eprintln!(
                            "LEGOFS_DIRECT_WRITE_RING_FAILURE stage=publish file={} ofd={} item={} op={} error={:?}",
                            file_id,
                            ofd_id,
                            index,
                            item.arena_lease.op_id,
                            error,
                        );
                    })
                    .map_err(|_| Error::Io)?
                    .ok_or(Error::Io)?;
                publications.push(identity);
            }
            client
                .wait_direct_mutation_publication_applied(*publications.last().ok_or(Error::Io)?)
                .await
                .inspect_err(|error| {
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_RING_FAILURE stage=apply file={} ofd={} publications={} error={:?}",
                        file_id,
                        ofd_id,
                        publications.len(),
                        error,
                    );
                })
                .map_err(|_| Error::Io)?;

            let key = (server_id, file_id);
            let mut reservations = Vec::with_capacity(items.len());
            for (index, material) in deferred_materials.iter().enumerate() {
                let material = material.as_ref().ok_or(Error::Io)?;
                let (range_set_digest, range_bytes) = payload_persist_range_set_digest(
                    material.grant.mapping_length,
                    &material.ranges,
                )?;
                let ticket = PayloadPersistTicket {
                    authority_id: u32::try_from(server_id).map_err(|_| Error::Invalid)?,
                    region_id: material.grant.region_id,
                    allocation_generation: material.grant.lease.lease_epoch,
                    writer_domain_id: self.owner,
                    writer_session_generation: client
                        .cxl_session_generation()
                        .ok_or(Error::Invalid)?,
                    file_id,
                    publication_identity: publications[index],
                    op_id: material.grant.lease.op_id,
                    extent_id: material.grant.lease.extent_id,
                    extent_generation: material.grant.lease.extent_generation,
                    mapping_offset: material.grant.mapping_offset,
                    mapping_length: material.grant.mapping_length,
                    data_offset: material.grant.data_offset,
                    data_length: material.grant.data_length,
                    range_count: u32::try_from(material.ranges.len())
                        .map_err(|_| Error::Invalid)?,
                    range_bytes,
                    range_set_digest,
                };
                ticket.validate()?;
                reservations.push((key, ticket, fabric_session.lease_epoch));
            }
            let receipts = self
                .reserve_writer_host_receipt_batch(&reservations)
                .await?;
            let jobs = deferred_materials
                .into_iter()
                .zip(receipts)
                .map(|(material, receipt)| {
                    Ok(WriterHostPersistJob {
                        key,
                        client: client.clone(),
                        receipt,
                        material: material.ok_or(Error::Io)?,
                        trace: self.cxl_direct_trace.clone(),
                        owner: self.owner,
                        map_alignment: self.cxl_map_alignment,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let worker = self.writer_host_persistence.as_ref().ok_or(Error::Io)?;
            let cohort_full = worker.enqueue_batch(jobs).await?;
            if cohort_full {
                self.drain_writer_host_persistence().await?;
            }
            return Ok((true, false));
        }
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
                    "legofs: one direct write-window item exceeds serving request capacity server={} file={}",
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
        let fuse_final_close = final_close.is_some_and(|close| {
            chunk_count == 1
                && client.lifecycle_commit_direct_write_arena_batch_and_close_fits(
                    &cred,
                    close.owner,
                    close.ofd_id,
                    &close.path,
                    file_id,
                    visible_size,
                    &items,
                )
        });
        let mut close_completed = false;
        for (index, range) in chunk_ranges.into_iter().enumerate() {
            let chunk_start = range.start;
            let chunk = &items[range.clone()];
            let publish_size = if index + 1 == chunk_count {
                visible_size
            } else {
                None
            };
            let mut last_error = Error::Io;
            let mut completed_results = None;
            for _ in 0..2 {
                let started = Instant::now();
                let fuse_this_close = fuse_final_close && index + 1 == chunk_count;
                let result = match (fuse_this_close, final_close) {
                    (true, Some(close)) => {
                        client
                            .lifecycle_commit_direct_write_arena_batch_and_close(
                                self.context(),
                                cred.clone(),
                                close.owner,
                                close.ofd_id,
                                close.path.clone(),
                                file_id,
                                publish_size,
                                chunk.to_vec(),
                            )
                            .await
                    }
                    _ => {
                        client
                            .lifecycle_commit_direct_write_arena_batch(
                                self.context(),
                                cred.clone(),
                                file_id,
                                publish_size,
                                chunk.to_vec(),
                            )
                            .await
                    }
                };
                self.posix_counters
                    .record_lifecycle_write_arena_commit_rpc(started);
                match result {
                    Ok(Ok(results))
                        if results.len() == chunk.len()
                            && results.iter().all(|result| {
                                result.status == LifecycleOperationStatus::Success
                            }) =>
                    {
                        completed_results = Some(results);
                        close_completed = fuse_this_close;
                        break;
                    }
                    Ok(Ok(_)) => last_error = Error::Io,
                    Ok(Err(error)) => last_error = error,
                    Err(_) => last_error = Error::Io,
                }
            }
            let Some(results) = completed_results else {
                log::warn!(
                    "legofs: direct write-window commit failed server={} file={} items={}: {:?}",
                    server_id,
                    file_id,
                    chunk.len(),
                    last_error
                );
                return Err(last_error);
            };
            let key = (server_id, file_id);
            let mut cohort = Vec::new();
            for (local_index, result) in results.into_iter().enumerate() {
                let material_index = chunk_start.checked_add(local_index).ok_or(Error::Invalid)?;
                let Some(material) = deferred_materials
                    .get(material_index)
                    .ok_or(Error::Invalid)?
                    .as_ref()
                else {
                    continue;
                };
                if !result.writer_receipt_for(&chunk[local_index].request, material.grant.lease)? {
                    // The exact successful COW/replay reply carries real
                    // payload persistence evidence. Release the sealed mapping
                    // without inventing a receipt for a nonexistent dependency.
                    let material = deferred_materials
                        .get_mut(material_index)
                        .ok_or(Error::Invalid)?
                        .take()
                        .ok_or(Error::Io)?;
                    self.trace_direct_map_event(
                        "authority_payload_persisted",
                        result.op_id,
                        material.grant,
                        Some(material.facts),
                        &Ok(()),
                    )?;
                    let released = material.mapping.release_writer_persisted(material.grant);
                    self.trace_direct_map_event(
                        "drop",
                        result.op_id,
                        material.grant,
                        Some(material.facts),
                        &released,
                    )?;
                    released.map_err(|_| Error::Io)?;
                    continue;
                }
                let (range_set_digest, range_bytes) = payload_persist_range_set_digest(
                    material.grant.mapping_length,
                    &material.ranges,
                )?;
                let ticket = PayloadPersistTicket {
                    authority_id: u32::try_from(server_id).map_err(|_| Error::Invalid)?,
                    region_id: material.grant.region_id,
                    allocation_generation: material.grant.lease.lease_epoch,
                    writer_domain_id: self.owner,
                    writer_session_generation: client
                        .cxl_session_generation()
                        .ok_or(Error::Invalid)?,
                    file_id,
                    publication_identity:
                        legofs_common::lifecycle::PayloadPublicationIdentity::LayoutEpoch(
                            result.layout_epoch,
                        ),
                    op_id: result.op_id,
                    extent_id: result.extent_id,
                    extent_generation: result.extent_generation,
                    mapping_offset: material.grant.mapping_offset,
                    mapping_length: material.grant.mapping_length,
                    data_offset: material.grant.data_offset,
                    data_length: material.grant.data_length,
                    range_count: u32::try_from(material.ranges.len())
                        .map_err(|_| Error::Invalid)?,
                    range_bytes,
                    range_set_digest,
                };
                ticket.validate()?;
                let material = deferred_materials
                    .get_mut(material_index)
                    .ok_or(Error::Invalid)?
                    .take()
                    .ok_or(Error::Io)?;
                cohort.push((ticket, material));
            }
            if !cohort.is_empty() {
                let worker = self.writer_host_persistence.as_ref().ok_or(Error::Io)?;
                let reservations = cohort
                    .iter()
                    .map(|(ticket, _)| (key, *ticket, fabric_session.lease_epoch))
                    .collect::<Vec<_>>();
                let receipts = match self.reserve_writer_host_receipt_batch(&reservations).await {
                    Ok(receipts) => receipts,
                    Err(error) => {
                        for (_, material) in cohort {
                            let _ = material.mapping.release_writer_persisted(material.grant);
                        }
                        return Err(error);
                    }
                };
                let jobs = cohort
                    .into_iter()
                    .zip(receipts)
                    .map(|((_, material), receipt)| WriterHostPersistJob {
                        key,
                        client: client.clone(),
                        receipt,
                        material,
                        trace: self.cxl_direct_trace.clone(),
                        owner: self.owner,
                        map_alignment: self.cxl_map_alignment,
                    })
                    .collect::<Vec<_>>();
                let cohort_full = worker.enqueue_batch(jobs).await?;
                if cohort_full {
                    self.drain_writer_host_persistence().await?;
                }
            }
        }
        Ok((true, close_completed))
    }

    async fn flush_lifecycle_write_window(
        &self,
        server_id: usize,
        file_id: u64,
        requested_size: Option<usize>,
    ) -> Result<bool> {
        self.flush_lifecycle_write_window_inner(server_id, file_id, requested_size, None)
            .await
            .map(|(flushed, _)| flushed)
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
            // The home metadata commit waits for the participants' durable
            // payload dependencies. Writer-receipt publication only queues
            // those jobs; it does not start their explicit Flush. Complete
            // the receipts before occupying a serving lane with that commit.
            self.drain_writer_host_persistence().await?;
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
        if let Err(error) = mapping.write(
            grant,
            grant.mapping_offset + u64::from(grant.data_offset),
            payload,
        ) {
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
        if let Some(worker) = &self.writer_host_persistence {
            let persisted = match self.application_admission.close_excluding(0).await {
                Ok(exclusive) => {
                    let persisted = worker.wait_all().await;
                    drop(exclusive);
                    persisted
                }
                Err(error) => Err(error),
            };
            if persisted.is_err() {
                graceful = false;
            }
        }
        if self
            .flush_all_deferred_lifecycle_read_closes()
            .await
            .is_err()
        {
            graceful = false;
        }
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
                        "legofs: owner release rejected server={} owner={} error={:?}",
                        server_id,
                        owner,
                        error
                    ),
                    Err(error) => log::warn!(
                        "legofs: owner release transport failure server={} owner={} error={:?}",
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

    fn deferred_close_wire_item(close: &DeferredLifecycleReadClose) -> LifecycleCloseBatchItem {
        LifecycleCloseBatchItem {
            ofd_id: close.ofd_id,
            file_id: close.file_id,
            read_snapshot: LifecycleReadSnapshotClose {
                lease: close.prepared.grant.lease,
                mapped_ranges: close.prepared.mapped_ranges.clone(),
                completed: close.prepared.completed,
            },
        }
    }

    async fn enqueue_deferred_lifecycle_read_close(
        &self,
        server_id: usize,
        close: DeferredLifecycleReadClose,
    ) -> Result<()> {
        let should_flush = {
            let mut queues = self.deferred_lifecycle_read_closes.lock().await;
            let queue = queues.entry(server_id).or_default();
            queue.push_back(close);
            queue.len() >= LIFECYCLE_CLOSE_BATCH_MAX_ITEMS
        };
        if should_flush {
            self.flush_deferred_lifecycle_read_closes(server_id, false)
                .await?;
        }
        Ok(())
    }

    /// Flush complete fixed-cell batches, or all remaining entries at a
    /// graceful boundary. Removed entries are restored in original order on
    /// any transport, semantic or validation failure, making full replay the
    /// only retry protocol needed after a lost response.
    async fn flush_deferred_lifecycle_read_closes(
        &self,
        server_id: usize,
        force: bool,
    ) -> Result<()> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        loop {
            let batch = {
                let mut queues = self.deferred_lifecycle_read_closes.lock().await;
                let Some(queue) = queues.get_mut(&server_id) else {
                    return Ok(());
                };
                if queue.is_empty() || (!force && queue.len() < LIFECYCLE_CLOSE_BATCH_MAX_ITEMS) {
                    return Ok(());
                }
                let candidates = queue
                    .iter()
                    .take(LIFECYCLE_CLOSE_BATCH_MAX_ITEMS)
                    .map(Self::deferred_close_wire_item)
                    .collect::<Vec<_>>();
                let prefix = fixed_request_close_prefix_len(&self.cred(), self.owner, &candidates);
                if prefix == 0 {
                    return Err(Error::Invalid);
                }
                (0..prefix)
                    .filter_map(|_| queue.pop_front())
                    .collect::<Vec<_>>()
            };
            let wire_items = batch
                .iter()
                .map(Self::deferred_close_wire_item)
                .collect::<Vec<_>>();
            let started = Instant::now();
            let response = client
                .close_lifecycle_paths(self.context(), self.cred(), self.owner, wire_items)
                .await;
            self.posix_counters
                .record_direct_read_release_rpc(started, batch.len());
            self.posix_counters
                .record_direct_read_snapshot_release(started);
            let results = match response {
                Ok(Ok(results)) if results.len() == batch.len() => results,
                Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
                    let mut queues = self.deferred_lifecycle_read_closes.lock().await;
                    let queue = queues.entry(server_id).or_default();
                    for close in batch.into_iter().rev() {
                        queue.push_front(close);
                    }
                    return Err(Error::Io);
                }
            };
            let valid = batch.iter().zip(&results).all(|(close, result)| {
                result
                    .read_snapshot_release
                    .as_ref()
                    .is_some_and(|released| {
                        Self::validate_lifecycle_read_snapshot_release_replayable(
                            &close.prepared.grant,
                            &close.prepared.mapped_ranges,
                            close.prepared.completed,
                            released,
                        )
                        .is_ok()
                    })
            });
            if !valid {
                let mut queues = self.deferred_lifecycle_read_closes.lock().await;
                let queue = queues.entry(server_id).or_default();
                for close in batch.into_iter().rev() {
                    queue.push_front(close);
                }
                return Err(Error::Io);
            }
        }
    }

    async fn flush_all_deferred_lifecycle_read_closes(&self) -> Result<()> {
        let server_ids = {
            let queues = self.deferred_lifecycle_read_closes.lock().await;
            queues
                .iter()
                .filter_map(|(server_id, queue)| (!queue.is_empty()).then_some(*server_id))
                .collect::<Vec<_>>()
        };
        for server_id in server_ids {
            self.flush_deferred_lifecycle_read_closes(server_id, true)
                .await?;
        }
        Ok(())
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

    /// Resolve an absolute process-visible LegoFS path without consulting the
    /// host namespace. `realpath(3)` is a libc operation, not one syscall, so
    /// the preload layer calls this directly for paths owned by LegoFS.
    pub async fn canonicalize_legofs_path(&self, external_path: &str) -> Result<String> {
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

    fn fd_is_legofs(&self, fd: c_long) -> bool {
        // Do not clone/drop OFD references in syscall admission. The final
        // drop can itself enter the allocator during a concurrent close.
        self.fd_table.contains(fd)
    }

    fn raw_path_is_legofs_at(&self, dirfd: c_long, path: c_long) -> bool {
        if path == 0 {
            return false;
        }
        let Ok(path) = (unsafe { CStr::from_ptr(path as *const c_char).to_str() }) else {
            return false;
        };
        if path.starts_with('/') {
            self.get_inner_path(path).is_some()
        } else {
            dirfd != libc::AT_FDCWD as c_long && self.fd_is_legofs(dirfd)
        }
    }

    fn raw_path_is_legofs(&self, path: c_long) -> bool {
        self.raw_path_is_legofs_at(libc::AT_FDCWD as c_long, path)
    }

    /// Allocation-free admission for the lifecycle syscall interceptor.
    ///
    /// Run this before entering Tokio, observation, or application admission:
    /// libc may issue memory syscalls while holding its allocator lock. Keep
    /// owned-but-unsupported operations admitted so they fail closed, and keep
    /// global sync admitted even though it has no path or descriptor.
    /// This is an ownership snapshot; dispatch still validates the operation.
    ///
    /// # Safety
    /// Pathname arguments must be null or point to valid NUL-terminated strings
    /// for the corresponding syscall throughout this call.
    pub unsafe fn should_dispatch_syscall(&self, number: c_long, args: [c_long; 6]) -> bool {
        self.syscall_targets_legofs(
            number, args[0], args[1], args[2], args[3], args[4], args[5],
        )
    }

    /// Determine ownership before dispatch.  The decision must happen while a
    /// descriptor still exists (notably for close) and before an unsupported
    /// operation can be returned to the host kernel.
    #[allow(clippy::too_many_arguments)]
    fn syscall_targets_legofs(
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
        // LegoFS in its process-visible durability contract, so forwarding it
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
            return self.raw_path_is_legofs(a0);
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
            return self.raw_path_is_legofs_at(a0, a1);
        }

        if num == libc::SYS_newfstatat as c_long {
            if a1 != 0 {
                let empty = unsafe { CStr::from_ptr(a1 as *const c_char).to_bytes().is_empty() };
                if empty && (a3 as c_int & libc::AT_EMPTY_PATH) != 0 {
                    return self.fd_is_legofs(a0);
                }
            }
            return self.raw_path_is_legofs_at(a0, a1);
        }

        if Self::is_syscall(num, Self::legacy_sys_link())
            || Self::is_syscall(num, Self::legacy_sys_rename())
        {
            return self.raw_path_is_legofs(a0) || self.raw_path_is_legofs(a1);
        }
        if Self::is_syscall(num, Self::legacy_sys_symlink()) {
            return self.raw_path_is_legofs(a1);
        }
        if num == libc::SYS_linkat as c_long
            || Self::is_syscall(num, Self::sys_renameat())
            || num == libc::SYS_renameat2 as c_long
        {
            return self.raw_path_is_legofs_at(a0, a1) || self.raw_path_is_legofs_at(a2, a3);
        }
        if num == libc::SYS_symlinkat as c_long {
            return self.raw_path_is_legofs_at(a1, a2);
        }

        // All implemented descriptor operations, plus descriptor operations
        // that workloads commonly issue but LegoFS intentionally does not yet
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
            return self.fd_is_legofs(a0);
        }
        if num == libc::SYS_dup3 as c_long {
            return self.fd_is_legofs(a0) || self.fd_is_legofs(a1);
        }
        if num == libc::SYS_sendfile as c_long || num == libc::SYS_tee as c_long {
            return self.fd_is_legofs(a0) || self.fd_is_legofs(a1);
        }
        if num == libc::SYS_splice as c_long || num == libc::SYS_copy_file_range as c_long {
            return self.fd_is_legofs(a0) || self.fd_is_legofs(a2);
        }
        if num == libc::SYS_mmap as c_long && (a3 as c_int & libc::MAP_ANONYMOUS) == 0 {
            return self.fd_is_legofs(a4);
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
                return self.raw_path_is_legofs(a0);
            }
        }
        if num == libc::SYS_mknodat as c_long {
            return self.raw_path_is_legofs_at(a0, a1);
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

    /// Syscalls whose LegoFS capability is deliberately absent in the current
    /// product profile.  Keep this list separate from ownership detection:
    /// an owned operation in this table is an explicit POSIX capability
    /// rejection, while an owned operation that accidentally falls through
    /// remains a `forbidden_legofs_forward` bug.
    fn explicitly_unsupported_legofs_syscall(num: c_long) -> bool {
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
        let application_admission = self.application_admission.enter().await?;
        let scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::ClientSemantics,
                stage: StageId::NamespaceResolution,
                kind: ObservationKind::Parent,
            },
        );
        let legofs_target = self.syscall_targets_legofs(num, a0, a1, a2, a3, a4, a5);
        let result = APPLICATION_ADMISSION_ACTIVE
            .scope(
                application_admission.active.clone(),
                with_observation_context(context, self.syscall_inner(num, a0, a1, a2, a3, a4, a5)),
            )
            .await;
        drop(application_admission);
        let disposition = match (legofs_target, &result) {
            (true, Ok(_)) => SyscallDisposition::Handled,
            (true, Err(Error::ForwardToKernel)) => SyscallDisposition::ForbiddenLegofsForward,
            (true, Err(_)) => SyscallDisposition::Rejected,
            (false, Err(Error::ForwardToKernel)) => SyscallDisposition::NonLegofsForward,
            (false, Ok(_)) => SyscallDisposition::Handled,
            (false, Err(_)) => SyscallDisposition::Rejected,
        };
        self.syscall_counters.record(num, disposition);
        let result = if disposition == SyscallDisposition::ForbiddenLegofsForward {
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
            let flags = a2 as c_int;
            let path = self.convert_cstr_to_path_at(a0 as _, a1 as _)?;
            return if unlinkat_removes_directory(flags)? {
                self.rmdir_at(&path).await
            } else {
                self.unlink_at(&path).await
            };
        }
        if Self::is_syscall(num, Self::legacy_sys_rmdir()) {
            return self.rmdir_at(self.convert_cstr_to_path(a0 as _)?).await;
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
            if !self.fd_is_legofs(a0) {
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
            if !self.fd_is_legofs(a0) {
                return Err(Error::ForwardToKernel);
            }
            // An ioctl that is not defined by a regular filesystem is still
            // owned by that filesystem.  Letting it escape would hand a
            // synthetic LegoFS descriptor to the guest kernel; regular files
            // conventionally reject such commands with ENOTTY instead.
            return Err(Error::Errno(libc::ENOTTY));
        }
        if Self::explicitly_unsupported_legofs_syscall(num)
            && self.syscall_targets_legofs(num, a0, a1, a2, a3, a4, _a5)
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

    /// Direct open deliberately avoids authority OpenSet state. The first
    /// operation requiring server ownership materializes the exact LIVE CXL
    /// pin by FileId; no path lookup is permitted because rename/unlink may
    /// already have detached the name. The operation is idempotent for one
    /// (owner, OFD) identity.
    async fn materialize_direct_ofd_pin_if_needed(&self, fd: c_long) -> Result<()> {
        if !self.track_open_set {
            return Ok(());
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (needs_pin, direct_pin, path, identity) = file.access_ref(|open| {
            (
                (open.has_direct_ofd_pin() || open.has_direct_read_epoch())
                    && !open.has_authority_lock_state(),
                open.direct_ofd_pin(),
                open.path().to_owned(),
                open.identity(),
            )
        });
        if !needs_pin {
            return Ok(());
        }
        let identity = identity.ok_or(Error::Io)?;
        if let Some(pin) = direct_pin {
            self.clients[identity.server_id]
                .materialize_direct_ofd_pin(pin)
                .await
                .map_err(|_| Error::Io)??;
            let taken = file.access_mut(|open| open.take_direct_ofd_pin());
            if taken != Some(pin) {
                return Err(Error::Io);
            }
            if self.clients[identity.server_id]
                .release_direct_ofd_pin(pin)
                .is_err()
            {
                let _ = file.access_mut(|open| open.install_direct_ofd_pin(pin));
                return Err(Error::Io);
            }
            file.access_mut(|open| open.mark_authority_lock_state());
            return Ok(());
        }

        // Transitional compatibility for opens carrying the retired long
        // direct-read epoch instead of the FileId-bound OFD pin.
        self.clients[identity.server_id]
            .open_path(
                self.context(),
                self.cred(),
                self.owner,
                identity.ofd_id,
                path,
                Some(identity.file_id),
            )
            .await
            .map_err(|_| Error::Io)??;
        file.access_mut(|open| open.mark_authority_lock_state());
        Ok(())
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
            self.materialize_direct_ofd_pin_if_needed(fd).await?;
            let identity = identity.ok_or(Error::Io)?;
            file.access_mut(|open| open.mark_authority_lock_state());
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
            // The descriptor is owned by LegoFS. Unknown fcntl commands are a
            // filesystem capability rejection and must never escape with the
            // synthetic descriptor to the guest kernel.
            _ => return Err(Error::NotSupported),
        }
        let (path, identity) = file.access_ref(|open| (open.path().to_owned(), open.identity()));
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            self.materialize_direct_ofd_pin_if_needed(fd).await?;
        }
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
                    file.access_mut(|open| open.mark_authority_lock_state());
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
        self.drain_writer_host_persistence().await?;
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
        self.drain_writer_host_persistence().await?;
        let host = self.distributor.locate_data(path);
        if self.posix_data_path == PosixDataPath::Lifecycle {
            // Truncate needs inode/EOF identity, not an already assigned data
            // layout: an earlier hole-only extension may leave range_length=0.
            let metadata = self
                .read_lifecycle_metadata_rpc(host, path.to_owned())
                .await?
                .ok_or(Error::NotFound)?
                .metadata;
            if metadata.is_dir() {
                return Err(Error::IsDir);
            }
            let (home, file_id) = Self::metadata_identity(host, &metadata)?;
            if self.clients.len() > 1
                && metadata.size > BLOCK_SIZE
                && new_size as usize != metadata.size
            {
                // Shrinking a striped file needs a home-published data epoch
                // before peer generations can be reclaimed. Fail before any
                // server mutation until that transaction is implemented;
                // silently truncating only the home shard would expose stale
                // peer data after a later extension.
                return Err(Error::Errno(libc::EOPNOTSUPP));
            }
            // EOF publication ends first-version ownership even when the file
            // has no data layout yet. Match by inode so aliases cannot retain
            // a stale direct-publication privilege.
            self.clients[home]
                .begin_authoritative_write(file_id, self.owner)
                .map_err(|_| Error::Io)?;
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
        self.drain_writer_host_persistence().await?;
        if self.posix_data_path == PosixDataPath::Lifecycle && self.track_open_set {
            self.materialize_direct_ofd_pin_if_needed(fd).await?;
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
                .begin_authoritative_write(identity.file_id, self.owner)
                .map_err(|_| Error::Io)?;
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
            self.materialize_direct_ofd_pin_if_needed(fd).await?;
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
            self.materialize_direct_ofd_pin_if_needed(fd).await?;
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
                if self.writer_host_persistence.is_some() {
                    // `wait_file` hands the quiescent endpoint to the local-D
                    // worker. Its async completion submits the exact receipt
                    // on the same SPSC lane. The following metadata read is a
                    // demand barrier that materializes the relevant A prefix;
                    // physical cohort completion itself never forces A.
                    self.drain_writer_host_persistence().await?;
                }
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
                self.clients[identity.server_id]
                    .lifecycle_wait_durable(self.context(), Some(identity.file_id))
                    .await
                    .map_err(|_| Error::Io)??;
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

    /// Flush every local write window, then capture and wait each authority's
    /// continuous visible prefix. This remains a no-op under D-before-V and
    /// is the explicit dependency-closure boundary under coherent V-before-D.
    async fn sync_filesystem(&self) -> Result<c_long> {
        self.posix_counters.record_sync();
        if self.posix_data_path != PosixDataPath::Lifecycle {
            return Err(Error::NotSupported);
        }
        self.flush_all_lifecycle_write_windows().await?;
        self.drain_writer_host_persistence().await?;
        let durable = futures::future::join_all(
            self.clients
                .iter()
                .map(|client| client.lifecycle_wait_durable(self.context(), None)),
        )
        .await;
        for result in durable {
            result.map_err(|_| Error::Io)??;
        }
        let audits = self.lifecycle_sync_audits().await?;
        if audits
            .iter()
            .any(|audit| audit.pending_operations != audit.pending_arena_slots)
        {
            return Err(Error::Io);
        }
        Ok(0)
    }

    /// A partial budget must progress even if the new cohort does not fit.
    /// Drain through Client admission: a bare worker Flush could overtake a
    /// peer's reserved-but-not-enqueued cohort, or race active direct accesses.
    async fn reserve_writer_host_receipt_batch(
        &self,
        entries: &[((usize, u64), PayloadPersistTicket, u64)],
    ) -> Result<Vec<HostPersistReceipt>> {
        if entries.is_empty() || entries.len() > WRITER_HOST_PERSIST_COHORT_MAX {
            return Err(Error::Invalid);
        }
        let worker = self.writer_host_persistence.as_ref().ok_or(Error::Io)?;
        let queue_started = Instant::now();
        loop {
            match worker.state.begin_receipt_batch(entries) {
                Ok(receipts) => {
                    worker.state.queue_wait_ns.fetch_add(
                        queue_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        Ordering::Relaxed,
                    );
                    return Ok(receipts);
                }
                Err(Error::NoSpace) => {
                    writer_persist_diagnostic(format_args!("LEGOFS_WRITER_PERSIST_ADMISSION_DRAIN owner={} jobs={} requested_bytes={} budget_bytes={}",
                        self.owner, entries.len(), entries.iter().map(|(_, ticket, _)| ticket.range_bytes).sum::<u64>(),
                        WRITER_HOST_PERSIST_BACKPRESSURE_BYTES));
                    self.drain_writer_host_persistence().await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// An OFD waiter owns no payload work. Exclude a blocked waiter from the
    /// process drain count, or a position-lock holder draining persistence can
    /// wait forever for its own lock waiter. Preserve the exact future and
    /// rejoin application admission before returning the acquired guard.
    async fn wait_for_ofd<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T> {
        futures::pin_mut!(future);
        if let std::task::Poll::Ready(value) = futures::poll!(&mut future) {
            return Ok(value);
        }
        let active = match APPLICATION_ADMISSION_ACTIVE.try_with(Arc::clone) {
            Ok(active) => active,
            Err(_) => return Ok(future.await),
        };
        {
            let mut state = self
                .application_admission
                .state
                .lock()
                .map_err(|_| Error::Io)?;
            if !active.load(Ordering::Acquire) || state.active == 0 {
                return Err(Error::Io);
            }
            state.active -= 1;
            active.store(false, Ordering::Release);
        }
        self.application_admission.changed.notify_waiters();
        let value = future.await;
        let resumed = self.application_admission.enter().await?;
        // Transfer the one active reference back to the outer syscall guard;
        // cancellation before this transfer leaves that guard inactive.
        active.store(true, Ordering::Release);
        resumed.active.store(false, Ordering::Release);
        Ok(value)
    }

    /// Stop new process-local CXL operations and wait for existing peers to
    /// leave before the persistence worker requests a generation-bound lane
    /// handoff. The calling syscall itself is excluded from the peer count.
    async fn drain_writer_host_persistence(&self) -> Result<()> {
        if let Some(worker) = &self.writer_host_persistence {
            let excluded_active = if APPLICATION_ADMISSION_ACTIVE
                .try_with(|active| active.load(Ordering::Acquire))
                .unwrap_or(false)
            {
                1
            } else {
                0
            };
            let exclusive = self
                .application_admission
                .close_excluding(excluded_active)
                .await?;
            let result = worker.wait_all().await;
            drop(exclusive);
            result?;
        }
        Ok(())
    }

    async fn mkdir(&self, path: &str, mode: mode_t) -> Result<c_long> {
        self.mknod(path, mode | libc::S_IFDIR).await?;
        Ok(0)
    }
    async fn lseek(&self, fd: c_long, offset: i64, whence: u64) -> Result<c_long> {
        let fd = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        let lifetime = fd.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let _position = self.wait_for_ofd(lifetime.position()).await?;
        let base = match whence as _ {
            libc::SEEK_SET => 0,
            libc::SEEK_CUR => fd.access_ref(|file| file.offset()),
            libc::SEEK_END => {
                let size = self.metadata_open(&fd).await?.size;
                size.max(fd.access_ref(|file| file.dirty_size()).unwrap_or(0))
            }
            _ => return Err(Error::Invalid),
        };
        let target = base as i128 + i128::from(offset);
        if target < 0 {
            return Err(Error::Invalid);
        }
        if target > c_long::MAX as i128 || target > usize::MAX as i128 {
            return Err(Error::Errno(libc::EOVERFLOW));
        }
        fd.access_mut(|file| file.set_offset(target as usize));
        Ok(target as c_long)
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
        self.wait_for_ofd(fd_wrapper.lifetime().close()).await??;
        let (
            is_file,
            dirty_size,
            metadata_host_id,
            file_path,
            identity,
            authority_lock_state,
            mut direct_read_epoch,
            mut direct_ofd_pin,
        ) = fd_wrapper.access_mut(|file| {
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
                file.has_authority_lock_state(),
                file.take_direct_read_epoch(),
                file.take_direct_ofd_pin(),
            )
        });
        let close_started = Instant::now();
        let mut close_error = None;
        let lifecycle_fd_identity = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_fd_identity_enabled();

        // A command-free direct RO open owns a FileId-specific CXL pin rather
        // than a lane-wide reader epoch. Local mappings disappear before the
        // last alias publishes LIVE -> RELEASED; close itself allocates no
        // request id and submits no SQE.
        if is_file && direct_ofd_pin.is_some() && dirty_size.is_none() && !authority_lock_state {
            match identity {
                Some(identity) => {
                    if let Err(error) = self
                        .release_cached_reads_for_logical_file(identity.server_id, identity.file_id)
                        .await
                    {
                        close_error.get_or_insert(error);
                    }
                    let pin = direct_ofd_pin.take().ok_or(Error::Io)?;
                    match self.clients[identity.server_id].release_direct_ofd_pin(pin) {
                        Ok(()) => self.posix_counters.record_direct_ro_epoch_release(),
                        Err(_) => {
                            close_error.get_or_insert(Error::Io);
                        }
                    }
                }
                None => {
                    close_error.get_or_insert(Error::Io);
                }
            }
            self.posix_counters.record_direct_ro_close_elided();
            return match close_error {
                Some(error) => Err(error),
                None => Ok(0),
            };
        }

        // A command-free direct RO open never installed an authority OpenSet
        // pin. On its last OFD alias, local mappings and the synthetic
        // snapshot must disappear before the lane epoch becomes inactive.
        // No SQE is needed unless a later advisory-lock operation explicitly
        // materialized authority state.
        if is_file && direct_read_epoch.is_some() && !authority_lock_state {
            if dirty_size.is_some() {
                close_error = Some(Error::Io);
            }
            match identity {
                Some(identity) => {
                    if let Err(error) = self
                        .release_cached_reads_for_logical_file(identity.server_id, identity.file_id)
                        .await
                    {
                        close_error.get_or_insert(error);
                    }
                    let token = direct_read_epoch.take().ok_or(Error::Io)?;
                    match self.clients[identity.server_id].release_direct_read_epoch(token) {
                        Ok(()) => self.posix_counters.record_direct_ro_epoch_release(),
                        Err(_) => {
                            close_error.get_or_insert(Error::Io);
                        }
                    }
                }
                None => {
                    close_error.get_or_insert(Error::Io);
                }
            }
            self.posix_counters.record_direct_ro_close_elided();
            return match close_error {
                Some(error) => Err(error),
                None => Ok(0),
            };
        }

        // A direct-created OFD already owns a provisional authority pin. Its
        // eligible last close publishes either a WriterRelease (empty file) or
        // a sealed 4 KiB FileVersion directly in CXL shared memory. No SQE or
        // request_id is allocated on either success path.
        if is_file
            && lifecycle_fd_identity
            && self.track_open_set
            && direct_read_epoch.is_none()
            && direct_ofd_pin.is_none()
            && !authority_lock_state
        {
            if let Some(identity) = identity.filter(|identity| {
                self.clients[identity.server_id].has_direct_mutation_ofd(
                    identity.file_id,
                    self.owner,
                    identity.ofd_id,
                )
            }) {
                if dirty_size.is_none() && identity.visible_size == 0 {
                    return match self.clients[identity.server_id].direct_release_empty_file(
                        identity.file_id,
                        self.owner,
                        identity.ofd_id,
                    ) {
                        Ok(true) => Ok(0),
                        Ok(false) => Err(Error::Io),
                        Err(_) => Err(Error::Io),
                    };
                }
                if let Some(final_size) = dirty_size {
                    if self
                        .try_direct_finalize_small_file(
                            identity.server_id,
                            identity.file_id,
                            identity.ofd_id,
                            final_size,
                        )
                        .await
                        .inspect_err(|error| {
                            eprintln!("LEGOFS_CLOSE_FAILURE stage=direct-small-file fd={} path={:?} identity={:?} dirty_size={:?} owner={} elapsed_ns={} error={:?}",
                                fd, file_path, identity, dirty_size, self.owner, close_started.elapsed().as_nanos(), error);
                        })?
                    {
                        return Ok(0);
                    }
                }
            }
        }
        let fused_single_authority_candidate = is_file
            && lifecycle_fd_identity
            && self.track_open_set
            && self.lifecycle_coherent_read_cache
            && direct_read_epoch.is_none()
            && direct_ofd_pin.is_none()
            && !authority_lock_state
            && self.clients.len() == 1
            && identity.is_some_and(|identity| {
                identity.server_id == 0 && self.clients[0].fused_open_enabled()
            });
        let fused_write_close_candidate = is_file
            && lifecycle_fd_identity
            && self.track_open_set
            && direct_read_epoch.is_none()
            && direct_ofd_pin.is_none()
            && !authority_lock_state
            && self.clients.len() == 1
            && identity.is_some_and(|identity| {
                identity.server_id == 0 && self.clients[0].fused_open_enabled()
            });
        let mut fused_single_authority_close = false;
        let mut fused_write_close = false;
        if is_file {
            let mut prepared_snapshot_close = None;
            let mut snapshot_prepare_failed = false;
            if fused_single_authority_candidate {
                if let Some(identity) = identity {
                    let (prepared, local_error) = self
                        .prepare_single_authority_read_close(identity.server_id, identity.file_id)
                        .await;
                    prepared_snapshot_close = prepared;
                    fused_single_authority_close = prepared_snapshot_close.is_some();
                    if let Some(error) = local_error {
                        snapshot_prepare_failed = true;
                        close_error.get_or_insert(error);
                    }
                }
            }
            let can_fuse_write_close = fused_write_close_candidate
                && prepared_snapshot_close.is_none()
                && !snapshot_prepare_failed;
            let window_flushed = if lifecycle_fd_identity {
                match identity {
                    Some(identity) => {
                        let flush = if can_fuse_write_close {
                            let final_close = LifecycleFinalClose {
                                owner: self.owner,
                                ofd_id: identity.ofd_id,
                                path: file_path.clone(),
                            };
                            self.flush_lifecycle_write_window_inner(
                                identity.server_id,
                                identity.file_id,
                                dirty_size,
                                Some(&final_close),
                            )
                            .await
                        } else {
                            self.flush_lifecycle_logical_file(
                                identity.server_id,
                                identity.file_id,
                                dirty_size,
                            )
                            .await
                            .map(|flushed| (flushed, false))
                        };
                        match flush {
                            Ok((flushed, close_completed)) => {
                                fused_write_close = close_completed;
                                flushed
                            }
                            Err(error) => {
                                close_error = Some(error);
                                false
                            }
                        }
                    }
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
            if self.track_open_set {
                let cred = self.cred();
                let owner = self.owner;
                if lifecycle_fd_identity {
                    if let Some(identity) = identity {
                        if fused_write_close {
                            // The authority released this OFD only after the
                            // final data/FileVersion publication succeeded.
                        } else if fused_single_authority_close {
                            let batchable = self.lifecycle_close_batching
                                && dirty_size.is_none()
                                && !authority_lock_state
                                && close_error.is_none()
                                && prepared_snapshot_close
                                    .as_ref()
                                    .is_some_and(|prepared| prepared.completed);
                            if batchable {
                                let prepared = prepared_snapshot_close.take().ok_or(Error::Io)?;
                                if let Err(error) = self
                                    .enqueue_deferred_lifecycle_read_close(
                                        identity.server_id,
                                        DeferredLifecycleReadClose {
                                            ofd_id: identity.ofd_id,
                                            file_id: identity.file_id,
                                            prepared,
                                        },
                                    )
                                    .await
                                {
                                    close_error.get_or_insert(error);
                                }
                            } else {
                                let snapshot_started =
                                    prepared_snapshot_close.as_ref().map(|_| Instant::now());
                                let read_snapshot =
                                    prepared_snapshot_close.as_ref().map(|prepared| {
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
            if let Some(token) = direct_read_epoch.take() {
                match identity {
                    Some(identity) => {
                        match self.clients[identity.server_id].release_direct_read_epoch(token) {
                            Ok(()) => self.posix_counters.record_direct_ro_epoch_release(),
                            Err(_) => {
                                close_error.get_or_insert(Error::Io);
                            }
                        }
                    }
                    None => {
                        close_error.get_or_insert(Error::Io);
                    }
                }
            }
            if let Some(pin) = direct_ofd_pin.take() {
                match identity {
                    Some(identity) => {
                        match self.clients[identity.server_id].release_direct_ofd_pin(pin) {
                            Ok(()) => self.posix_counters.record_direct_ro_epoch_release(),
                            Err(_) => {
                                close_error.get_or_insert(Error::Io);
                            }
                        }
                    }
                    None => {
                        close_error.get_or_insert(Error::Io);
                    }
                }
            }
        }
        match close_error {
            Some(error) => {
                eprintln!("LEGOFS_CLOSE_FAILURE stage=generic fd={} path={:?} identity={:?} dirty_size={:?} owner={} elapsed_ns={} error={:?}",
                    fd, file_path, identity, dirty_size, self.owner, close_started.elapsed().as_nanos(), error);
                Err(error)
            }
            None => Ok(0),
        }
    }

    async fn open_at(&self, path: &str, flags: c_int, mode: mode_t) -> Result<c_long> {
        self.posix_counters.record_open();
        let mut path = path.to_owned();
        let mut symlink_count = 0usize;
        // O_RDWR descriptors are readable too.  IO500 commonly opens an
        // existing file O_RDWR before reading it; limiting the piggyback to
        // O_RDONLY forces the first read to issue a redundant snapshot RPC
        // after the fused metadata/OFD command has already completed.
        let acquire_read_snapshot = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_coherent_read_cache
            && (flags & libc::O_ACCMODE) != libc::O_WRONLY;
        let provisional_ofd_id = if self.posix_data_path == PosixDataPath::Lifecycle {
            Some(self.allocate_ofd_id()?)
        } else {
            None
        };
        let create_metadata = if flags & libc::O_CREAT != 0 {
            let time = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .expect("failed to get time")
                .as_secs() as i64;
            let mut metadata =
                Metadata::new_file(mode & 0o7777, self.cred.uid, self.cred.gid, time);
            metadata.mode = (mode & 0o7777) | libc::S_IFREG;
            Some((metadata, flags & libc::O_EXCL != 0))
        } else {
            None
        };
        let mut direct_create_fell_back = false;
        let mut exhausted_direct_mutation = None;
        if self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_coherent_read_cache
            && self.track_open_set
            && flags & (libc::O_DIRECTORY | libc::O_PATH) == 0
        {
            if let Some((metadata, _)) = &create_metadata {
                let server_id = self.distributor.locate_data(&path);
                let ofd_id = provisional_ofd_id.ok_or(Error::Io)?;
                match self.clients[server_id].direct_create(&path, metadata, self.owner, ofd_id) {
                    Ok(DirectCreateOutcome::Created(created)) => {
                        if created.file.home_authority != server_id as u32
                            || created.file.local_ino != created.metadata.ino
                        {
                            eprintln!(
                                "LEGOFS_DIRECT_CREATE_FAILED stage=identity-check path={:?} server={} file={:?} metadata_ino={}",
                                path, server_id, created.file, created.metadata.ino,
                            );
                            return Err(Error::Io);
                        }
                        let identity = OpenFileIdentity {
                            server_id,
                            file_id: created.file.local_ino,
                            ofd_id,
                            visible_size: 0,
                            range_length: 0,
                        };
                        return Ok(self.fd_table.add(SomethingOpen::OpenFile(
                            OpenFile::new_with_identity(&path, flags, Some(identity)),
                        )));
                    }
                    Ok(
                        DirectCreateOutcome::Existing
                        | DirectCreateOutcome::Fallback
                        | DirectCreateOutcome::MembershipChanging
                        | DirectCreateOutcome::LeaseRevoked,
                    )
                    | Err(crate::cxl_serving::ServingCallError::Unsupported) => {
                        direct_create_fell_back = true;
                    }
                    Ok(
                        DirectCreateOutcome::LeaseCapacityExhausted(signal)
                        | DirectCreateOutcome::RecordCapacityExhausted(signal),
                    ) => {
                        direct_create_fell_back = true;
                        exhausted_direct_mutation = Some(signal);
                    }
                    Err(error) => {
                        eprintln!(
                            "LEGOFS_DIRECT_CREATE_FAILED stage=open-at path={:?} server={} ofd={} error={}",
                            path, server_id, ofd_id, error,
                        );
                        return Err(Error::Io);
                    }
                }
            }
        }
        if direct_create_fell_back {
            // A clean single-participant handoff revokes the old producer
            // before an authority command can publish against that parent.
            // Flush this process's sealed payload cohort before issuing the
            // first slow command: otherwise the authority can wait for a
            // receipt that is still queued behind this blocked syscall. A
            // successful direct create never reaches this boundary.
            if let Err(error) = self.drain_writer_host_persistence().await {
                eprintln!(
                    "LEGOFS_OPEN_AT_FAILED stage=pre-authority-writer-drain path={:?} error={:?}",
                    path, error,
                );
                return Err(error);
            }
        }
        // Existing O_RDWR descriptors use the same command-free metadata
        // proof as O_RDONLY. Their first mutation performs the FileId-bound
        // LIVE-pin handoff to OpenSet before the data operation is issued.
        let access_mode = flags & libc::O_ACCMODE;
        let direct_open_candidate = self.posix_data_path == PosixDataPath::Lifecycle
            && self.lifecycle_coherent_read_cache
            && matches!(access_mode, libc::O_RDONLY | libc::O_RDWR)
            && flags
                & (libc::O_CREAT
                    | libc::O_TRUNC
                    | libc::O_APPEND
                    | libc::O_DIRECTORY
                    | libc::O_PATH)
                == 0;
        if direct_open_candidate {
            self.posix_counters.record_direct_ro_open_attempt();
            let server_id = self.distributor.locate_data(&path);
            let ofd_id = provisional_ofd_id.ok_or(Error::Io)?;
            let direct = self.clients[server_id]
                .direct_open_ro(path.clone(), self.owner, ofd_id)
                .await
                .unwrap_or(DirectPinnedFileOpenOutcome::Fallback);
            match direct {
                DirectPinnedFileOpenOutcome::Hit(view)
                    if view.proof.file_id.home_authority == server_id as u32
                        && view.proof.file_id.local_ino == view.proof.metadata.ino
                        && view.proof.metadata.get_file_type() == FileType::Regular
                        && view.proof.metadata.nlink != 0 =>
                {
                    let requested_access = libc::R_OK as u32
                        | if access_mode == libc::O_RDWR {
                            libc::W_OK as u32
                        } else {
                            0
                        };
                    if !self.cred.check_access(
                        view.proof.metadata.mode,
                        view.proof.metadata.uid,
                        view.proof.metadata.gid,
                        requested_access,
                    ) {
                        let _ = self.clients[server_id].abort_direct_ofd_pin(view.pin);
                        return Err(Error::PermissionDenied);
                    }
                    if self
                        .install_direct_open_snapshot(server_id, ofd_id, &view.proof)
                        .await
                        .is_ok()
                    {
                        let layout_entries = view.proof.entries.len();
                        let identity = OpenFileIdentity {
                            server_id,
                            file_id: view.proof.file_id.local_ino,
                            ofd_id,
                            visible_size: view.proof.metadata.size,
                            range_length: view.proof.range_length,
                        };
                        let mut open = SomethingOpen::OpenFile(OpenFile::new_with_identity(
                            &path,
                            flags,
                            Some(identity),
                        ));
                        let live_pin = match self.clients[server_id].commit_direct_ofd_pin(view.pin)
                        {
                            Ok(pin) => pin,
                            Err(_) => {
                                let _ = self
                                    .release_cached_reads_for_logical_file(
                                        identity.server_id,
                                        identity.file_id,
                                    )
                                    .await;
                                return Err(Error::Io);
                            }
                        };
                        if let Err(pin) = open.install_direct_ofd_pin(live_pin) {
                            let _ = self
                                .release_cached_reads_for_logical_file(
                                    identity.server_id,
                                    identity.file_id,
                                )
                                .await;
                            let _ = self.clients[identity.server_id].release_direct_ofd_pin(pin);
                            return Err(Error::Io);
                        }
                        self.posix_counters
                            .record_direct_ro_open_hit(layout_entries);
                        return Ok(self.fd_table.add(open));
                    }
                    let _ = self.clients[server_id].abort_direct_ofd_pin(view.pin);
                    self.posix_counters.record_direct_ro_open_fallback();
                }
                DirectPinnedFileOpenOutcome::Hit(view) => {
                    let _ = self.clients[server_id].abort_direct_ofd_pin(view.pin);
                    self.posix_counters.record_direct_ro_open_fallback();
                }
                DirectPinnedFileOpenOutcome::NotFound => return Err(Error::NotFound),
                DirectPinnedFileOpenOutcome::Fallback => {
                    self.posix_counters.record_direct_ro_open_fallback();
                }
            }
        }
        let result: Option<(Metadata, u32, bool)> = loop {
            let server_id = self.distributor.locate_data(&path);
            let client = &self.clients[server_id];
            let view = if self.posix_data_path == PosixDataPath::Lifecycle {
                self.read_lifecycle_open_metadata_rpc(
                    server_id,
                    path.clone(),
                    provisional_ofd_id.ok_or(Error::Io)?,
                    acquire_read_snapshot,
                    self.track_open_set && flags & libc::O_DIRECTORY == 0,
                    create_metadata.clone(),
                    exhausted_direct_mutation,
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
        return match result {
            None => {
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
                        for (authority, result) in results.into_iter().enumerate() {
                            let blob = result.map_err(|error| {
                                eprintln!(
                                    "LEGOFS_READ_DIRECTORY_FAILED path={:?} authority={} error={:?}",
                                    path, authority, error
                                );
                                Error::Io
                            })?;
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
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        self.metadata_open(&file).await
    }

    async fn metadata_open(
        &self,
        file: &legofs_common::fd_table::fd_wrapper::RwLockRefCellFileDescriptorWrapper,
    ) -> Result<Metadata> {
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
        buf: *mut legofs_common::metadata::metadata::LinuxStatx,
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
        self.fd_table.dup2(oldfd.into(), newfd.into())?;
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
        let started = Instant::now();
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let _position = self.wait_for_ofd(lifetime.position()).await?;
        self.read_open(&file, buf, count, started).await
    }

    // The caller holds this OFD's admission and position guards for the whole
    // operation, including every element when invoked by vectored I/O.
    async fn read_open(
        &self,
        file: &legofs_common::fd_table::fd_wrapper::RwLockRefCellFileDescriptorWrapper,
        buf: *mut u8,
        count: usize,
        started: Instant,
    ) -> Result<c_long> {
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
            self.posix_counters.record_read(&result, started);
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
        let started = Instant::now();
        if offset < 0 {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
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
            self.posix_counters.record_read(&result, started);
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
        let started = Instant::now();
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let _position = self.wait_for_ofd(lifetime.position()).await?;
        self.write_open(&file, buf, count, started).await
    }

    // The caller holds this OFD's admission and position guards for the whole
    // operation, including every element when invoked by vectored I/O.
    async fn write_open(
        &self,
        file: &legofs_common::fd_table::fd_wrapper::RwLockRefCellFileDescriptorWrapper,
        buf: *const u8,
        count: usize,
        started: Instant,
    ) -> Result<c_long> {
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
        // A direct-opened writable OFD remains represented by its exact LIVE
        // shared pin. The write-ring authority validates that capability for
        // every publication, so materializing OpenSet state here would
        // destroy the fast-path identity before the first write.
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
                    self.resolve_lifecycle_write_range_length(
                        identity.server_id,
                        identity.file_id,
                        count,
                    )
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
            self.posix_counters.record_write(&result, started);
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
        let started = Instant::now();
        if offset < 0 {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let (path, writable, identity) =
            file.access_ref(|file| (file.path().to_owned(), file.is_writable(), file.identity()));
        if !writable {
            return Err(Error::Errno(libc::EBADF));
        }
        // Keep a direct-opened writable OFD pinned for the reusable write
        // ring. Operations that truly need authority OpenSet state still call
        // materialize_direct_ofd_pin_if_needed at their own boundary.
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
                    self.resolve_lifecycle_write_range_length(
                        identity.server_id,
                        identity.file_id,
                        count,
                    )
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
            self.posix_counters.record_write(&result, started);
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
        if iovcnt > LEGOFS_IOV_MAX {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let _position = self.wait_for_ofd(lifetime.position()).await?;
        if !file.access_ref(|file| file.is_readable()) {
            return Err(Error::Errno(libc::EBADF));
        }
        let mut requested = 0usize;
        for i in 0..iovcnt {
            requested = requested
                .checked_add(unsafe { (*iov.add(i)).iov_len })
                .filter(|length| *length <= isize::MAX as usize)
                .ok_or(Error::Invalid)?;
        }
        let mut total = 0;
        for i in 0..iovcnt {
            let entry = unsafe { *iov.add(i) };
            if entry.iov_len == 0 {
                continue;
            }
            let n = match self
                .read_open(
                    &file,
                    entry.iov_base as *mut u8,
                    entry.iov_len,
                    Instant::now(),
                )
                .await
            {
                Ok(n) => n,
                Err(_) if total != 0 => return Ok(total),
                Err(error) => return Err(error),
            };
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
        if iovcnt > LEGOFS_IOV_MAX {
            return Err(Error::Invalid);
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let lifetime = file.lifetime();
        let _admission = self.wait_for_ofd(lifetime.enter()).await??;
        let _position = self.wait_for_ofd(lifetime.position()).await?;
        if !file.access_ref(|file| file.is_writable()) {
            return Err(Error::Errno(libc::EBADF));
        }
        let mut requested = 0usize;
        for i in 0..iovcnt {
            requested = requested
                .checked_add(unsafe { (*iov.add(i)).iov_len })
                .filter(|length| *length <= isize::MAX as usize)
                .ok_or(Error::Invalid)?;
        }
        let mut total = 0;
        for i in 0..iovcnt {
            let entry = unsafe { *iov.add(i) };
            if entry.iov_len == 0 {
                continue;
            }
            let n = match self
                .write_open(
                    &file,
                    entry.iov_base as *const u8,
                    entry.iov_len,
                    Instant::now(),
                )
                .await
            {
                Ok(n) => n,
                Err(_) if total != 0 => return Ok(total),
                Err(error) => return Err(error),
            };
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
        create: Option<(Metadata, bool)>,
        exhausted_direct_mutation: Option<DirectMutationCapacitySignal>,
    ) -> Result<Option<(LifecycleMetadataView, bool)>> {
        let client = self.clients.get(server_id).ok_or(Error::Invalid)?;
        let started = Instant::now();
        let fused = allow_fused_open && client.fused_open_enabled();
        let opened = if fused {
            match create {
                Some((metadata, exclusive)) => {
                    client
                        .open_or_create_lifecycle_path(
                            self.context(),
                            self.cred(),
                            self.owner,
                            ofd_id,
                            path.clone(),
                            metadata,
                            exclusive,
                            acquire_read_snapshot,
                            exhausted_direct_mutation,
                        )
                        .await
                }
                None => {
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
                }
            }
            .map(|result| result.map(|view| view.map(|view| (view.view, view.open_pinned))))
        } else {
            client
                .read_lifecycle_metadata(self.context(), path.clone(), acquire_read_snapshot)
                .await
                .map(|result| result.map(|view| view.map(|view| (view, false))))
        };
        self.posix_counters
            .record_lifecycle_metadata_lookup_rpc(started);
        let opened = match opened {
            Ok(Ok(opened)) => opened,
            Ok(Err(error)) => {
                eprintln!(
                    "LEGOFS_OPEN_AT_FAILED stage=lifecycle-open-semantic server={} path={:?} ofd={} fused={} error={:?}",
                    server_id, path, ofd_id, fused, error,
                );
                return Err(error);
            }
            Err(error) => {
                eprintln!(
                    "LEGOFS_OPEN_AT_FAILED stage=lifecycle-open-transport server={} path={:?} ofd={} fused={} error={:?}",
                    server_id, path, ofd_id, fused, error,
                );
                return Err(Error::Io);
            }
        };
        let Some((mut view, open_pinned)) = opened else {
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

    async fn resolve_lifecycle_write_range_length(
        &self,
        server_id: usize,
        file_id: u64,
        io_length: usize,
    ) -> Result<u32> {
        let info = self.lifecycle_file_info_rpc(server_id, file_id).await?;
        if !info.exists {
            return Err(Error::Io);
        }
        // Extending an empty file changes EOF without publishing a data
        // layout. The first write still chooses its normal range geometry;
        // EOF alone is not evidence that a range was already assigned.
        let length = if info.range_length == 0 {
            Self::adaptive_lifecycle_range_length(io_length)
        } else {
            info.range_length
        };
        Self::validate_lifecycle_range_length(length)?;
        Ok(length)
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
        let name = format!("\0legofs-data-shard/{home_server}/{home_file_id}");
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
            || !self.lifecycle_read_placement_valid(session, grant)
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
                || !self.lifecycle_read_placement_valid(session, grant)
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
            lease: legofs_common::lifecycle::LifecycleReadLease {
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
            data_offset: entry.data_offset,
            physical: entry.physical,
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
            let placement = LifecycleMappingPlacement {
                mapping_offset: entry.mapping_offset,
                mapping_length: entry.mapping_length,
                data_offset: entry.data_offset,
                data_length: entry.data_length,
                physical: entry.physical,
            };
            if entry.range.length == 0
                || entry
                    .range
                    .start
                    .checked_add(u64::from(entry.range.length))
                    .is_none()
                || entry.data_length != entry.range.length
                || entry.extent_id == 0
                || entry.extent_generation == 0
                || placement
                    .validate(self.cxl_map_alignment, session.region_size)
                    .is_err()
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

    fn validate_lifecycle_read_snapshot_release_replayable(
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
            || released.completed != completed
            || released.range_count as usize != grant.entries.len()
            || released.mapped_range_count as usize != mapped_ranges.len()
            || released.mapped_bytes != mapped_bytes
        {
            return Err(Error::Io);
        }
        Ok(())
    }

    async fn install_direct_open_snapshot(
        &self,
        server_id: usize,
        ofd_id: u64,
        view: &DirectFileOpenProof,
    ) -> Result<()> {
        if self
            .lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .contains_key(&(server_id, view.file_id.local_ino))
        {
            self.release_cached_reads_for_file(server_id, view.file_id.local_ino)
                .await?;
        }
        let region_id = self
            .fabric_sessions
            .get(server_id)
            .and_then(|session| session.selected_region)
            .ok_or(Error::Io)?;
        let grant = LifecycleReadSnapshotGrant {
            lease: LifecycleReadSnapshotLease {
                read_snapshot_id: ofd_id,
                owner: self.owner,
                server_epoch: view.server_epoch,
                file_id: view.file_id.local_ino,
                layout_epoch: view.layout_epoch,
            },
            region_id,
            entries: view.entries.clone(),
        };
        let entries =
            self.validate_lifecycle_read_snapshot_grant(server_id, view.file_id.local_ino, &grant)?;
        self.lifecycle_read_snapshots
            .lock()
            .map_err(|_| Error::Io)?
            .insert(
                (server_id, view.file_id.local_ino),
                CachedLifecycleReadSnapshot {
                    grant,
                    entries,
                    mapped_ranges: BTreeSet::new(),
                    authority_managed: false,
                },
            );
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
                    authority_managed: true,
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
                    authority_managed: true,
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
        if !snapshot.authority_managed {
            return Ok(());
        }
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
                    || !self.lifecycle_read_placement_valid(session, grant)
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
        let started = Instant::now();
        let result = match self.posix_data_path {
            PosixDataPath::Legacy => self.read_at_legacy(path, offset, buf).await,
            PosixDataPath::Lifecycle => self.read_at_lifecycle(path, offset, buf).await,
        };
        self.posix_counters.record_read(&result, started);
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
        let started = Instant::now();
        let result = match self.posix_data_path {
            PosixDataPath::Legacy => self.write_at_legacy(path, offset, buf).await,
            PosixDataPath::Lifecycle => self.write_at_lifecycle(path, offset, buf).await,
        };
        self.posix_counters.record_write(&result, started);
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

impl LegofsClient {
    pub async fn unlink_at(&self, path: &str) -> Result<c_long> {
        self.remove_at(path, false).await
    }

    pub async fn rmdir_at(&self, path: &str) -> Result<c_long> {
        self.remove_at(path, true).await
    }

    async fn remove_at(&self, path: &str, remove_directory: bool) -> Result<c_long> {
        self.posix_counters.record_unlink();
        self.drain_writer_host_persistence().await?;
        let cred = self.cred();
        let txn_id = self
            .txnlog
            .as_ref()
            .and_then(|log| log.begin(TxnOp::UnlinkAll { path: path.into() }).ok());
        let host = self.distributor.locate_data(path);
        let mut exhausted_direct_mutation = None;
        // The first command-free unlink profile is single-authority only.
        // Multi-server data-shard cleanup stays on the existing CXL command
        // path until its participant record is part of the shared ABI.
        if !remove_directory
            && self.posix_data_path == PosixDataPath::Lifecycle
            && self.clients.len() == 1
        {
            match self.clients[host].direct_unlink(path, self.owner) {
                Ok(DirectUnlinkOutcome::Removed) => {
                    if let (Some(log), Some(id)) = (&self.txnlog, txn_id) {
                        let _ = log.commit(id);
                    }
                    return Ok(0);
                }
                Ok(DirectUnlinkOutcome::NotFound) => return Err(Error::NotFound),
                Ok(DirectUnlinkOutcome::RecordCapacityExhausted(signal)) => {
                    exhausted_direct_mutation = Some(signal);
                }
                Ok(
                    DirectUnlinkOutcome::Fallback
                    | DirectUnlinkOutcome::MembershipChanging
                    | DirectUnlinkOutcome::LeaseRevoked,
                )
                | Err(crate::cxl_serving::ServingCallError::Unsupported) => {}
                Err(error) => {
                    eprintln!(
                        "LEGOFS_REMOVE_FAILURE stage=direct-unlink path={:?} error={:?}",
                        path, error
                    );
                    return Err(Error::Io);
                }
            }
        }
        if self.posix_data_path == PosixDataPath::Lifecycle {
            let metadata = match self.clients[host]
                .read_metadata(self.context(), path.to_owned())
                .await
            {
                Ok(Some(metadata)) => metadata,
                Ok(None) => return Err(Error::NotFound),
                Err(error) => {
                    eprintln!(
                        "LEGOFS_REMOVE_FAILURE stage=read-metadata path={:?} error={:?}",
                        path, error
                    );
                    return Err(Error::Io);
                }
            };
            if metadata.is_dir() != remove_directory {
                return Err(if remove_directory {
                    Error::NotDir
                } else {
                    Error::IsDir
                });
            }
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
                    client.remove_metadata(
                        self.context(),
                        cred.clone(),
                        self.owner,
                        path.to_owned(),
                    )
                }))
                .await;
                for result in results {
                    result.map_err(|_| Error::Io)??;
                }
            } else {
                match self.clients[host]
                    .remove_metadata_with_direct_capacity(
                        self.context(),
                        cred.clone(),
                        self.owner,
                        path.into(),
                        exhausted_direct_mutation,
                    )
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        eprintln!(
                            "LEGOFS_REMOVE_FAILURE stage=authority-remove path={:?} error={:?}",
                            path, error
                        );
                        return Err(error);
                    }
                    Err(error) => {
                        eprintln!(
                            "LEGOFS_REMOVE_FAILURE stage=authority-remove-transport path={:?} error={:?}",
                            path, error
                        );
                        return Err(Error::Io);
                    }
                }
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
                .remove_metadata(self.context(), cred.clone(), self.owner, path.into())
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
    #[test]
    fn writer_persist_boundary_evidence_survives_sparse_timing_samples() {
        let mut sampler = super::WriterPersistTimingSampler::default();
        assert!(sampler.sample(1, 4096));
        assert!(sampler.sample(1, 4096));
        // Third cohort is not a logarithmic sample, but first full job credit.
        assert!(sampler.sample(64, 64 * 4096));
        assert!(sampler.sample(1, 4096));
        assert!(!sampler.sample(64, 64 * 4096));
        // Byte-boundary coverage is independent of job-boundary coverage.
        assert!(sampler.sample(4, super::WRITER_HOST_PERSIST_BACKPRESSURE_BYTES));
        assert!(!sampler.sample(4, super::WRITER_HOST_PERSIST_BACKPRESSURE_BYTES));
        // Sampling remains bounded after the first boundary records.
        for occurrence in 8u64..=4096 {
            assert_eq!(sampler.sample(64, 64 * 4096), occurrence.is_power_of_two());
        }
        let mut full_first = super::WriterPersistTimingSampler::default();
        assert!(full_first.sample(64, 64 * 4096));
        assert!(full_first.sample(64, 64 * 4096));
        assert!(full_first.sample(1, 4096));
    }

    use super::*;

    #[tokio::test]
    async fn application_admission_closes_after_peers_and_reopens_after_exclusive_work() {
        let admission = Arc::new(ApplicationAdmission::default());
        let current = admission.enter().await.unwrap();
        let peer = admission.enter().await.unwrap();
        let exclusive_acquired = Arc::new(tokio::sync::Notify::new());
        let release_exclusive = Arc::new(tokio::sync::Notify::new());
        let exclusive_task = {
            let admission = Arc::clone(&admission);
            let exclusive_acquired = Arc::clone(&exclusive_acquired);
            let release_exclusive = Arc::clone(&release_exclusive);
            tokio::spawn(async move {
                let exclusive = admission.close_excluding(1).await.unwrap();
                exclusive_acquired.notify_one();
                release_exclusive.notified().await;
                drop(exclusive);
            })
        };
        loop {
            if admission.state.lock().unwrap().closed {
                break;
            }
            tokio::task::yield_now().await;
        }

        let late_entered = Arc::new(tokio::sync::Notify::new());
        let release_late = Arc::new(tokio::sync::Notify::new());
        let late_task = {
            let admission = Arc::clone(&admission);
            let late_entered = Arc::clone(&late_entered);
            let release_late = Arc::clone(&release_late);
            tokio::spawn(async move {
                let guard = admission.enter().await.unwrap();
                late_entered.notify_one();
                release_late.notified().await;
                drop(guard);
            })
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(20), exclusive_acquired.notified())
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), late_entered.notified())
                .await
                .is_err()
        );

        drop(peer);
        tokio::time::timeout(Duration::from_secs(1), exclusive_acquired.notified())
            .await
            .unwrap();
        assert!(matches!(admission.close_excluding(1).await, Err(Error::Io)));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), late_entered.notified())
                .await
                .is_err()
        );

        release_exclusive.notify_one();
        tokio::time::timeout(Duration::from_secs(1), late_entered.notified())
            .await
            .unwrap();
        release_late.notify_one();
        late_task.await.unwrap();
        exclusive_task.await.unwrap();
        drop(current);
        let state = admission.state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert!(!state.closed);
        assert!(!state.exclusive);
        assert!(!state.failed);
    }

    #[test]
    fn writer_receipt_disposition_requires_explicit_success_evidence() {
        use legofs_common::lifecycle::{LifecycleDirectWriteOutcome, LifecyclePayloadDisposition};
        let mut outcome = LifecycleDirectWriteOutcome {
            operation: LifecycleOperationResult {
                op_id: 1,
                owner: 2,
                file_id: 3,
                range: LogicalRange::new(0, 4096).unwrap(),
                extent_id: 4,
                extent_generation: 1,
                lease_epoch: 1,
                layout_epoch: 2,
                status: LifecycleOperationStatus::Success,
                checksum: 0,
                error: String::new(),
            },
            payload: LifecyclePayloadDisposition::Deferred,
        };
        assert!(outcome.writer_receipt_required().unwrap());
        let source = outcome.operation.lease().unwrap();
        let request = LifecycleReserveRequest {
            op_id: 1,
            owner: 2,
            file_id: 3,
            range: outcome.range,
            precondition: LifecycleWritePrecondition::CurrentRange,
            failpoint: None,
        };
        assert!(outcome.writer_receipt_for(&request, source).unwrap());
        outcome.operation.extent_id += 1;
        assert!(outcome.writer_receipt_for(&request, source).is_err());
        outcome.payload = LifecyclePayloadDisposition::Persisted;
        assert!(!outcome.writer_receipt_required().unwrap());
        assert!(!outcome.writer_receipt_for(&request, source).unwrap());
        outcome.operation.owner += 1;
        assert!(outcome.writer_receipt_for(&request, source).is_err());
        outcome.operation.owner -= 1;
        outcome.payload = LifecyclePayloadDisposition::NotPublished;
        assert!(outcome.writer_receipt_required().is_err());
        outcome.payload = LifecyclePayloadDisposition::Persisted;
        outcome.operation.status = LifecycleOperationStatus::Stale;
        assert!(outcome.writer_receipt_required().is_err());
    }

    #[test]
    fn writer_clean_checkpoint_has_a_fixed_work_bound() {
        let quantum = super::WRITER_HOST_PERSIST_CLEAN_CHECKPOINT_BLOCKS;
        assert_eq!(quantum, 16);
        let mut pending = 0;
        let mut checks = 0;
        for block in 1..=(u64::from(quantum) * 3 + 5) {
            let due = super::writer_clean_checkpoint_due(&mut pending);
            assert_eq!(due, block % u64::from(quantum) == 0);
            checks += u64::from(due);
            assert!(pending < quantum);
            assert_eq!(checks * u64::from(quantum) + u64::from(pending), block);
        }
        assert_eq!(checks, 3);
        assert_eq!(pending, 5);
    }

    #[test]
    fn writer_host_persist_backpressure_is_byte_bounded_and_exactly_accounted() {
        assert_eq!(
            WRITER_HOST_PERSIST_BACKPRESSURE_BYTES,
            4 * BLOCK_SIZE as u64
        );
        let state = WriterHostPersistState::new(FabricLocalPersistMechanism::Msync);
        let key = (0, 17);
        let job_bytes = BLOCK_SIZE as u64;

        let mut sequences = Vec::new();
        let byte_limited_jobs = (WRITER_HOST_PERSIST_BACKPRESSURE_BYTES / job_bytes) as usize;
        for _ in 0..byte_limited_jobs - 1 {
            sequences.push(state.begin(key, job_bytes).unwrap());
            assert!(!state.persistence_budget_exhausted().unwrap());
        }
        sequences.push(state.begin(key, job_bytes).unwrap());
        assert!(state.persistence_budget_exhausted().unwrap());
        assert_eq!(state.pending_jobs().unwrap(), byte_limited_jobs);
        assert_eq!(
            state.max_pending_jobs.load(Ordering::Relaxed),
            byte_limited_jobs as u64,
            "the peak must describe this process, not a global epoch"
        );
        assert_eq!(
            state.max_pending_bytes.load(Ordering::Relaxed),
            WRITER_HOST_PERSIST_BACKPRESSURE_BYTES
        );
        assert_eq!(LIFECYCLE_WRITE_WINDOW_MAX_BYTES, 4 * BLOCK_SIZE);
        assert_eq!(
            LIFECYCLE_WRITE_WINDOW_MAX_BYTES as u64,
            WRITER_HOST_PERSIST_BACKPRESSURE_BYTES
        );

        for sequence in sequences {
            state.finish(key, job_bytes, sequence, true);
        }
        assert_eq!(state.pending_jobs().unwrap(), 0);
        assert!(!state.persistence_budget_exhausted().unwrap());
        assert_eq!(
            state.jobs_completed.load(Ordering::Relaxed),
            byte_limited_jobs as u64
        );
        assert_eq!(state.jobs_failed.load(Ordering::Relaxed), 0);
        assert!(state.progress.lock().unwrap().pending.is_empty());
    }

    #[test]
    fn writer_host_persist_batch_reservation_is_atomic_and_contiguous() {
        let state = WriterHostPersistState::new(FabricLocalPersistMechanism::Msync);
        let first = state
            .begin_batch(&[((0, 17), 4096), ((0, 17), 4096), ((0, 19), 4096)])
            .unwrap();
        assert_eq!(first, vec![1, 2, 3]);
        assert_eq!(state.pending_jobs().unwrap(), 3);
        assert_eq!(state.progress.lock().unwrap().pending.len(), 2);

        let fill = (0..(WRITER_HOST_PERSIST_QUEUE_DEPTH - 3))
            .map(|_| ((0, 23), 4096))
            .collect::<Vec<_>>();
        let fill_sequences = state.begin_batch(&fill).unwrap();
        assert_eq!(fill_sequences.first(), Some(&4));
        assert_eq!(fill_sequences.last(), Some(&64));
        let before = state.progress.lock().unwrap().last_issued_sequence;
        assert!(matches!(
            state.begin_batch(&[((0, 29), BLOCK_SIZE as u64)]),
            Err(Error::NoSpace)
        ));
        let progress = state.progress.lock().unwrap();
        assert_eq!(progress.last_issued_sequence, before);
        assert_eq!(progress.pending_jobs, WRITER_HOST_PERSIST_QUEUE_DEPTH);
        assert!(!progress.pending.contains_key(&(0, 29)));
    }

    #[test]
    fn writer_host_persist_completion_mismatch_fails_closed() {
        let state = WriterHostPersistState::new(FabricLocalPersistMechanism::Msync);
        let key = (1, 23);
        let sequence = state.begin(key, 4096).unwrap();

        state.finish(key, 8192, sequence, true);
        assert_eq!(state.pending_jobs().unwrap(), 1);
        assert_eq!(state.jobs_completed.load(Ordering::Relaxed), 0);
        assert_eq!(state.jobs_failed.load(Ordering::Relaxed), 1);
        assert!(state.progress.lock().unwrap().failed.contains(&key));

        state.finish(key, 4096, sequence, false);
        assert_eq!(state.pending_jobs().unwrap(), 0);
    }

    #[tokio::test]
    async fn writer_partial_budget_flush_waits_for_reserved_peer_to_leave() {
        let admission = Arc::new(ApplicationAdmission::default());
        let current = admission.enter().await.unwrap();
        let peer = admission.enter().await.unwrap();
        let state = Arc::new(WriterHostPersistState::new(
            FabricLocalPersistMechanism::Msync,
        ));
        let key = (0, 37);
        let bytes = 3 * BLOCK_SIZE as u64;
        let sequence = state.begin(key, bytes).unwrap();
        let denied = state.begin(key, WRITER_HOST_PERSIST_BACKPRESSURE_BYTES);
        assert!(matches!(denied, Err(Error::NoSpace)));
        assert_eq!(state.pending_jobs().unwrap(), 1);
        assert_eq!(state.progress.lock().unwrap().pending_bytes, bytes);
        assert_eq!(
            state.progress.lock().unwrap().last_issued_sequence,
            sequence
        );

        let (sender, receiver) = std::sync::mpsc::sync_channel(4);
        let worker = Arc::new(WriterHostPersistence {
            sender,
            state: Arc::clone(&state),
        });
        let task = {
            let admission = Arc::clone(&admission);
            let worker = Arc::clone(&worker);
            tokio::spawn(async move {
                let exclusive = admission.close_excluding(1).await.unwrap();
                let result = worker.wait_all().await;
                drop(exclusive);
                result
            })
        };
        while !admission.state.lock().unwrap().closed {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                receiver.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ),
            "Flush must not overtake a peer's reservation/enqueue interval"
        );
        // The peer has now finished enqueueing before dropping admission.
        drop(peer);
        let message = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Ok(message) = receiver.try_recv() {
                    break message;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(matches!(message, WriterHostPersistMessage::Flush));
        assert!(
            matches!(
                state.begin(key, WRITER_HOST_PERSIST_BACKPRESSURE_BYTES),
                Err(Error::NoSpace)
            ),
            "a flush request is not completion credit"
        );
        state.finish(key, bytes, sequence, true);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let next = state
            .begin(key, WRITER_HOST_PERSIST_BACKPRESSURE_BYTES)
            .unwrap();
        state.finish(key, WRITER_HOST_PERSIST_BACKPRESSURE_BYTES, next, true);
        drop(current);
    }

    #[tokio::test]
    async fn writer_host_persist_wait_through_ignores_jobs_after_captured_cut() {
        let state = WriterHostPersistState::new(FabricLocalPersistMechanism::Msync);
        let key = (0, 29);
        let first = state.begin(key, 4096).unwrap();
        let cut = state.capture_completion_cut().unwrap();
        assert_eq!(cut, first);

        let later = state.begin(key, 4096).unwrap();
        state.finish(key, 4096, first, true);

        tokio::time::timeout(Duration::from_millis(50), state.wait_through(cut))
            .await
            .expect("the captured cut must not wait for later work")
            .unwrap();
        assert_eq!(state.pending_jobs().unwrap(), 1);

        state.finish(key, 4096, later, true);
        assert_eq!(state.pending_jobs().unwrap(), 0);
    }

    #[test]
    fn packed_clean_excludes_concurrent_segment_protection_change() {
        use legofs_common::lifecycle::LifecycleLease;
        use legofs_common::small_segment::SmallCellRef;
        let path = std::env::temp_dir().join(format!(
            "legofs-clean-protection-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(8192).unwrap();
        let region_id = FabricRegionId::from_u128(1);
        let segment = Arc::new(CachedLifecycleWriteSegment {
            key: LifecycleWriteSegmentKey {
                region_id,
                mapping_offset: 0,
                segment_id: 1,
                segment_generation: 1,
            },
            mapping_offset: 0,
            mapping_length: 8192,
            mapping: FabricRegionMapping::open(&path, 0, 8192, FabricMapAccess::ReadWrite).unwrap(),
            facts: DirectDeviceFacts {
                major: 0,
                minor: 0,
                file_type: "regular-file",
            },
            cells: Mutex::new(LifecycleWriteSegmentCells::default()),
        });
        let grant = LifecycleDirectGrant {
            lease: LifecycleLease {
                op_id: 1,
                owner: 1,
                file_id: 1,
                range: LogicalRange {
                    start: 0,
                    length: 4096,
                },
                extent_id: 1,
                extent_generation: 1,
                lease_epoch: 1,
                prepared_layout_epoch: 1,
            },
            region_id,
            mapping_offset: 0,
            mapping_length: 8192,
            data_offset: 0,
            data_length: 4096,
            physical: LifecyclePhysicalRef::SmallCell(SmallCellRef {
                segment_id: 1,
                segment_generation: 1,
                cell_index: 0,
                cell_generation: 1,
            }),
        };
        segment.activate(grant).unwrap();
        segment.mapping.write(0, b"sealed").unwrap();
        segment.seal_for_persistence(grant).unwrap();
        let mut peer = grant;
        peer.data_offset = 4096;
        peer.physical = LifecyclePhysicalRef::SmallCell(SmallCellRef {
            segment_id: 1,
            segment_generation: 1,
            cell_index: 1,
            cell_generation: 1,
        });
        let (entered, cleaning) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let owned = segment.clone();
        let cleaner = std::thread::spawn(move || {
            owned
                .with_sealed_access(grant, |mapping| {
                    entered.send(()).unwrap();
                    released.recv().unwrap();
                    assert_eq!(mapping.read(0, 6).unwrap(), b"sealed");
                    Ok(())
                })
                .unwrap()
        });
        cleaning.recv().unwrap();
        let (changed, observed) = std::sync::mpsc::channel();
        let owned = segment.clone();
        let writer = std::thread::spawn(move || {
            owned.activate(peer).unwrap();
            changed.send(()).unwrap();
        });
        assert!(matches!(
            observed.recv_timeout(Duration::from_millis(30)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        release.send(()).unwrap();
        cleaner.join().unwrap();
        observed.recv_timeout(Duration::from_secs(1)).unwrap();
        writer.join().unwrap();
        segment.deactivate(peer).unwrap();
        segment.release_persisted(grant).unwrap();
        assert!(segment.with_sealed_access(grant, |_| Ok(())).is_err());
        drop(segment);
        drop(file);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn packed_write_segment_cache_isolates_shared_region_partitions() {
        use legofs_common::lifecycle::LifecycleLease;
        use legofs_common::small_segment::SmallCellRef;

        let (mut client, server_tasks, root) = posix_lifecycle_multiserver_client(false).await;
        let segment_length = 2 * 1024 * 1024;
        client.cxl_map_alignment = segment_length;
        let path = root.join("packed-shared-region.pool");
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(4 * segment_length).unwrap();
        let region_id = FabricRegionId::derive_from_local_path(&path).unwrap();
        let mut mappings = Vec::new();
        for authority in 0..4 {
            // Authority-local IDs may coincide within one shared region.
            let grant = LifecycleDirectGrant {
                lease: LifecycleLease {
                    op_id: 1,
                    owner: client.owner,
                    file_id: 1,
                    range: LogicalRange::new(0, 4096).unwrap(),
                    extent_id: 1,
                    extent_generation: 1,
                    lease_epoch: 1,
                    prepared_layout_epoch: 1,
                },
                region_id,
                mapping_offset: authority * segment_length,
                mapping_length: segment_length,
                data_offset: 63 * 4096,
                data_length: 4096,
                physical: LifecyclePhysicalRef::SmallCell(SmallCellRef {
                    segment_id: 1,
                    segment_generation: 1,
                    cell_index: 63,
                    cell_generation: 1,
                }),
            };
            let (mapping, facts) = client
                .open_lifecycle_direct_mapping(path.to_str().unwrap(), grant)
                .unwrap_or_else(|error| {
                    panic!(
                        "partition {} must not alias another partition: {:?}",
                        authority, error
                    )
                });
            let payload = vec![b'a' + authority as u8; 3901];
            let offset = grant.mapping_offset + u64::from(grant.data_offset);
            mapping.write(grant, offset, &payload).unwrap();
            assert_eq!(
                mapping
                    .write(grant, offset - 1, b"x")
                    .unwrap_err()
                    .raw_os_error(),
                Some(libc::EACCES),
                "physical mapping reuse must retain exact cell bounds"
            );
            mappings.push((grant, mapping, facts, payload));
        }
        assert_eq!(client.lifecycle_write_segment_cache.lock().unwrap().len(), 4);
        for (grant, mapping, facts, payload) in mappings {
            let offset = grant.mapping_offset + u64::from(grant.data_offset);
            assert_eq!(
                mapping.mapping().read(offset, payload.len()).unwrap(),
                payload
            );
            assert!(
                matches!(
                    client.open_lifecycle_direct_mapping(path.to_str().unwrap(), grant),
                    Err(Error::Io)
                ),
                "an already writable cell must not be activated twice"
            );
            let mut inconsistent = grant;
            inconsistent.mapping_length /= 2;
            assert!(
                matches!(
                    client.open_lifecycle_direct_mapping(path.to_str().unwrap(), inconsistent),
                    Err(Error::Io)
                ),
                "a cached physical segment must reject a changed mapping envelope"
            );
            assert_eq!(client.lifecycle_write_segment_cache.lock().unwrap().len(), 4);
            let mut peer = grant;
            peer.data_offset += 4096;
            peer.physical = LifecyclePhysicalRef::SmallCell(SmallCellRef {
                segment_id: 1,
                segment_generation: 1,
                cell_index: 64,
                cell_generation: 1,
            });
            let (peer_mapping, peer_facts) = client
                .open_lifecycle_direct_mapping(path.to_str().unwrap(), peer)
                .unwrap();
            match (&mapping, &peer_mapping) {
                (LifecycleWriteMapping::Packed(first), LifecycleWriteMapping::Packed(second)) => {
                    assert!(
                        Arc::ptr_eq(first, second),
                        "peer cells must share their own segment"
                    );
                }
                _ => panic!("packed grants must remain packed mappings"),
            }
            peer_mapping
                .write(
                    peer,
                    peer.mapping_offset + u64::from(peer.data_offset),
                    b"peer",
                )
                .unwrap();
            client
                .drop_lifecycle_direct_mapping(peer_mapping, peer, peer_facts)
                .unwrap();
            client
                .drop_lifecycle_direct_mapping(mapping, grant, facts)
                .unwrap();
        }
        let counters = client.posix_path_stats();
        assert_eq!(counters.small_segment_dynamic_mmap_calls, 4);
        assert_eq!(counters.small_segment_mapped_owner_segments, 4);
        assert_eq!(counters.small_segment_cache_hits, 12);
        client.shutdown().await;
        drop(client);
        for task in server_tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
        drop(file);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn packed_segment_mapping_counters_preserve_calls_and_elapsed_time() {
        let counters = PosixPathCounters::default();
        counters.record_small_segment_cache_hit();
        let mmap_started = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        counters.record_small_segment_dynamic_mmap(mmap_started);
        counters.record_small_segment_mapped_owner_segment();
        let protection_started = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        counters.record_small_segment_protection(protection_started);

        let snapshot = counters.snapshot();
        assert_eq!(snapshot.small_segment_cache_hits, 1);
        assert_eq!(snapshot.small_segment_dynamic_mmap_calls, 1);
        assert!(snapshot.small_segment_dynamic_mmap_ns > 0);
        assert_eq!(snapshot.small_segment_mapped_owner_segments, 1);
        assert_eq!(snapshot.small_segment_protection_calls, 1);
        assert!(snapshot.small_segment_protection_ns > 0);
    }

    #[test]
    fn regular_file_model_only_relaxes_the_required_mapping_file_type() {
        assert!(required_direct_file_type_allowed(true, false, true, false));
        assert!(!required_direct_file_type_allowed(false, true, true, false));
        assert!(required_direct_file_type_allowed(false, true, true, true));
        assert!(!required_direct_file_type_allowed(false, false, true, true));
        assert!(required_direct_file_type_allowed(
            false, false, false, false
        ));
    }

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
    fn unlinkat_flags_select_exact_posix_remove_operation() {
        assert!(!unlinkat_removes_directory(0).unwrap());
        assert!(unlinkat_removes_directory(libc::AT_REMOVEDIR).unwrap());
        assert!(matches!(
            unlinkat_removes_directory(libc::AT_SYMLINK_NOFOLLOW),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            unlinkat_removes_directory(libc::AT_REMOVEDIR | libc::AT_SYMLINK_NOFOLLOW),
            Err(Error::Invalid)
        ));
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
        assert_eq!(LegofsClient::adaptive_lifecycle_range_length(1), 4_096);
        assert_eq!(LegofsClient::adaptive_lifecycle_range_length(4_096), 4_096);
        assert_eq!(LegofsClient::adaptive_lifecycle_range_length(4_097), 4_097);
        assert_eq!(LegofsClient::adaptive_lifecycle_range_length(47_008), 47_008);
        assert_eq!(
            LegofsClient::adaptive_lifecycle_range_length(64 * 1024),
            64 * 1024
        );
        assert_eq!(
            LegofsClient::adaptive_lifecycle_range_length(64 * 1024 + 1),
            BLOCK_SIZE as u32
        );
        assert_eq!(
            LegofsClient::canonical_lifecycle_range(65_535, 65_536).unwrap(),
            (LogicalRange::new(0, 65_536).unwrap(), 65_535)
        );
        assert_eq!(
            LegofsClient::canonical_lifecycle_range(65_536, 65_536).unwrap(),
            (LogicalRange::new(65_536, 65_536).unwrap(), 0)
        );
        assert!(!LegofsClient::initial_write_needs_zero_base(
            true, 65_536, 0, 65_536
        ));
        assert!(LegofsClient::initial_write_needs_zero_base(
            true, 65_536, 0, 4_096
        ));
        assert_eq!(
            LegofsClient::lifecycle_arena_slot_length(4_096).unwrap(),
            4_096
        );
        assert_eq!(
            LegofsClient::lifecycle_arena_slot_length(47_008).unwrap(),
            65_536
        );
        assert!(LegofsClient::initial_write_needs_zero_base(
            true, 65_536, 4_096, 61_440
        ));
        assert!(!LegofsClient::initial_write_needs_zero_base(
            false, 65_536, 0, 4_096
        ));
    }

    #[test]
    fn lifecycle_write_arena_refill_bounds_slots_and_private_bytes() {
        assert_eq!(
            LegofsClient::lifecycle_write_arena_refill_slots(64, 4 * 1024).unwrap(),
            64
        );
        assert_eq!(
            LegofsClient::lifecycle_write_arena_refill_slots(64, 16 * 1024).unwrap(),
            64
        );
        assert_eq!(
            LegofsClient::lifecycle_write_arena_refill_slots(64, BLOCK_SIZE as u32).unwrap(),
            16
        );
        assert_eq!(
            LegofsClient::lifecycle_write_arena_refill_slots(64, (2 * BLOCK_SIZE) as u32).unwrap(),
            8
        );
        assert!(LegofsClient::lifecycle_write_arena_refill_slots(0, 16 * 1024).is_err());
    }

    #[test]
    fn lifecycle_persistence_uses_dirty_bytes_not_reservation_envelope() {
        let full_megabyte = [LifecycleDirtySpan {
            offset: 0,
            length: BLOCK_SIZE as u32,
        }];
        assert_eq!(
            LegofsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &full_megabyte, false,)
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
            LegofsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &sparse, false).unwrap(),
            vec![(4_096, 4_096), (64 * 1024, 8_192)]
        );
        assert_eq!(
            LegofsClient::lifecycle_local_persist_ranges(BLOCK_SIZE as u32, &sparse, true).unwrap(),
            vec![(0, BLOCK_SIZE as u32)]
        );
    }

    #[cfg(target_os = "linux")]
    async fn syscall_contract_client(
        persistence_faults: Option<Arc<legofs_common::persistence::PersistenceFaults>>,
    ) -> (LegofsClient, tokio::task::JoinHandle<()>, std::path::PathBuf) {
        use legofs_server::{BackendKind, LegofsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "legofs-client-posix-contract-{}-{nonce}",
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
            cxl_persist_mode: legofs_server::CxlPersistMode::Msync,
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
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile:
                legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner:
                legofs_common::lifecycle::PayloadPersistenceOwner::WriterBeforeVisibility,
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
            Some(faults) => LegofsServer::new_with_persistence_faults_for_test(&config, faults),
            None => LegofsServer::new(&config),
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
        let rpc = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let client = LegofsClient {
            clients: vec![ServingClient::Legacy(rpc)],
            fabric_sessions: Vec::new(),
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![None],
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 0,
            lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
            lifecycle_write_region_cache: Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: vec![None],
            lifecycle_direct_read_regions: vec![None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: false,
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            writer_host_persistence: None,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            lifecycle_close_batching: false,
            deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            application_admission: ApplicationAdmission::default(),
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
        LegofsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        lifecycle_direct_contract_client_with_max_extents(8).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_client() -> (
        LegofsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        lifecycle_direct_contract_client_with_options(8, true).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients() -> (
        LegofsClient,
        LegofsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        lifecycle_coherent_contract_clients_with_max_extents(8).await
    }

    #[cfg(target_os = "linux")]
    async fn lifecycle_coherent_contract_clients_with_max_extents(
        max_extents: usize,
    ) -> (
        LegofsClient,
        LegofsClient,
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
        Vec<LegofsClient>,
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
        Vec<LegofsClient>,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
    ) {
        assert!(client_count > 0);
        use legofs_common::backend::CxlPoolGeometry;
        use legofs_server::{BackendKind, LegofsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "legofs-client-coherent-multiclient-{}-{nonce}",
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
            cxl_persist_mode: legofs_server::CxlPersistMode::Msync,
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
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile:
                legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner:
                legofs_common::lifecycle::PayloadPersistenceOwner::WriterBeforeVisibility,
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
        let server = LegofsServer::new(&config);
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
        ) -> LegofsClient {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let rpc = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
                    LegofsClient::new_context(),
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
            LegofsClient {
                clients: vec![ServingClient::Legacy(rpc)],
                fabric_sessions: vec![session],
                fabric_staging_mappings: vec![None],
                lifecycle_direct_devices: vec![Some(pool.display().to_string())],
                lifecycle_direct_required: false,
                lifecycle_write_arena_slots: 0,
                lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
                lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
                lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
                lifecycle_write_region_cache: Mutex::new(HashMap::new()),
                lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
                lifecycle_direct_read_devices: vec![Some(pool.display().to_string())],
                lifecycle_direct_read_regions: vec![None],
                lifecycle_direct_read_required: false,
                lifecycle_coherent_read_cache: true,
                lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
                payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
                writer_host_persistence: None,
                lifecycle_read_cache_entries: 8,
                lifecycle_publication_mappings: vec![Mutex::new(None)],
                lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
                lifecycle_read_snapshots: Mutex::new(HashMap::new()),
                lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
                lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
                lifecycle_close_batching: false,
                deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
                cxl_map_alignment: 4096,
                cxl_direct_trace: None,
                fabric_counters: FabricPathCounters::default(),
                posix_counters: PosixPathCounters::default(),
                syscall_counters: SyscallDispositionCounters::default(),
                application_admission: ApplicationAdmission::default(),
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
        LegofsClient,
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
        LegofsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        use legofs_common::backend::CxlPoolGeometry;
        use legofs_server::{BackendKind, LegofsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "legofs-client-lifecycle-direct-{}-{nonce}",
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
            cxl_persist_mode: legofs_server::CxlPersistMode::Msync,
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
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile:
                legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner:
                legofs_common::lifecycle::PayloadPersistenceOwner::WriterBeforeVisibility,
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
        let server = LegofsServer::new(&config).for_connection_for_test();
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
        let rpc = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
                LegofsClient::new_context(),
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
        let client = LegofsClient {
            clients: vec![ServingClient::Legacy(rpc)],
            fabric_sessions: vec![session],
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 0,
            lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
            lifecycle_write_region_cache: Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: vec![Some(pool.display().to_string())],
            lifecycle_direct_read_regions: vec![None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: coherent_read_cache,
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            writer_host_persistence: None,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            lifecycle_close_batching: false,
            deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            application_admission: ApplicationAdmission::default(),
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
        LegofsClient,
        LegofsClient,
        tokio::task::JoinHandle<()>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        use legofs_server::{BackendKind, LegofsServer, ServerConfig};
        use tarpc::server::Channel;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "legofs-client-posix-lifecycle-{}-{nonce}",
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
            cxl_persist_mode: legofs_server::CxlPersistMode::Msync,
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
            lifecycle_packed_small_segments: false,
            lifecycle_small_segment_count: 0,
            lifecycle_durability_profile:
                legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner:
                legofs_common::lifecycle::PayloadPersistenceOwner::WriterBeforeVisibility,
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
        let server = LegofsServer::new(&config);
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

        async fn connect(address: std::net::SocketAddr) -> LegofsClient {
            let stream = tokio::net::TcpStream::connect(address).await.unwrap();
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            let rpc = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
            let owner = make_owner_id();
            let session = rpc
                .connect_fabric(
                    LegofsClient::new_context(),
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
            LegofsClient {
                clients: vec![ServingClient::Legacy(rpc)],
                fabric_sessions: vec![session],
                fabric_staging_mappings: vec![None],
                lifecycle_direct_devices: vec![None],
                lifecycle_direct_required: false,
                lifecycle_write_arena_slots: 0,
                lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
                lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
                lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
                lifecycle_write_region_cache: Mutex::new(HashMap::new()),
                lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
                lifecycle_direct_read_devices: vec![None],
                lifecycle_direct_read_regions: vec![None],
                lifecycle_direct_read_required: false,
                lifecycle_coherent_read_cache: false,
                lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
                payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
                writer_host_persistence: None,
                lifecycle_read_cache_entries: 512,
                lifecycle_publication_mappings: vec![Mutex::new(None)],
                lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
                lifecycle_read_snapshots: Mutex::new(HashMap::new()),
                lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
                lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
                lifecycle_close_batching: false,
                deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
                cxl_map_alignment: 4096,
                cxl_direct_trace: None,
                fabric_counters: FabricPathCounters::default(),
                posix_counters: PosixPathCounters::default(),
                syscall_counters: SyscallDispositionCounters::default(),
                application_admission: ApplicationAdmission::default(),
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
        LegofsClient,
        Vec<tokio::task::JoinHandle<()>>,
        std::path::PathBuf,
    ) {
        use legofs_common::backend::CxlPoolGeometry;
        use legofs_server::{BackendKind, LegofsServer, ServerConfig};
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
                cxl_persist_mode: legofs_server::CxlPersistMode::Msync,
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
                lifecycle_packed_small_segments: false,
                lifecycle_small_segment_count: 0,
                lifecycle_durability_profile:
                    legofs_common::lifecycle::LifecycleDurabilityProfile::DBeforeV,
                payload_persistence_owner:
                    legofs_common::lifecycle::PayloadPersistenceOwner::WriterBeforeVisibility,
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
            "legofs-client-posix-multiserver-{}-{nonce}",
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
            let server = LegofsServer::new(&config(data_dir, &shared_pool, server_id, direct));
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
            let rpc = LegofsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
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
                    LegofsClient::new_context(),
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

        let client = LegofsClient {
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
            lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
            lifecycle_write_region_cache: Mutex::new(HashMap::new()),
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
            lifecycle_durability_profile: LifecycleDurabilityProfile::DBeforeV,
            payload_persistence_owner: PayloadPersistenceOwner::WriterBeforeVisibility,
            writer_host_persistence: None,
            lifecycle_read_cache_entries: 512,
            lifecycle_publication_mappings: vec![Mutex::new(None), Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            lifecycle_close_batching: false,
            deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            application_admission: ApplicationAdmission::default(),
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
    async fn cxl_syscall_create_write_and_last_close_publish_without_per_file_commands() {
        use legofs_common::backend::CxlPoolGeometry;
        use legofs_common::serving_transport::direct_metadata::{
            CxlDirectMetadataReader, CxlDirectMetadataStore,
        };
        use legofs_common::serving_transport::internal::FileId;
        use legofs_common::serving_transport::lane::ClientLane;
        use legofs_server::cxl_serving::CxlServingAuthority;
        use legofs_server::direct_mutation::{DirectMutationCoordinator, DirectMutationService};
        use legofs_server::{LegofsServer, ServerConfig};

        const FORMAT_GENERATION: u32 = 10;
        const SESSION_GENERATION: u64 = 7;
        const LANE_GENERATION: u64 = 9;

        let root = std::env::temp_dir().join(format!(
            "legofs-client-cxl-direct-syscall-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let serving_path = root.join("serving.region");
        let lifecycle_path = root.join("lifecycle.pool");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let serving_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&serving_path)
            .unwrap();
        serving_file.set_len(layout.region_length).unwrap();
        drop(serving_file);

        let owner_mapping = Arc::new(
            FabricRegionMapping::open(
                &serving_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let authority = CxlServingAuthority::initialize_transport_only(
            Arc::clone(&owner_mapping),
            layout,
            FORMAT_GENERATION,
            0,
            1,
            1,
            1,
            2,
        )
        .unwrap();
        authority.publish_genesis_serving().unwrap();

        let max_extents = 128;
        let pool_bytes = CxlPoolGeometry::new_coherent_publication_aligned(1, max_extents, 4096)
            .unwrap()
            .required_bytes as u64;
        let lifecycle_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&lifecycle_path)
            .unwrap();
        lifecycle_file.set_len(pool_bytes).unwrap();
        drop(lifecycle_file);
        let lifecycle_region = FabricRegionId::derive_from_local_path(&lifecycle_path).unwrap();
        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_direct_read = true;
        config.lifecycle_coherent_read_cache = true;
        config.lifecycle_durability_profile = LifecycleDurabilityProfile::CoherentSealNoWriteback;
        config.payload_persistence_owner =
            legofs_common::lifecycle::PayloadPersistenceOwner::WriterReceipt;
        config.lifecycle_device = Some(lifecycle_path.display().to_string());
        config.lifecycle_region_size = pool_bytes;
        config.lifecycle_pool_size = pool_bytes;
        config.lifecycle_max_extents = max_extents;
        config.lifecycle_clean_free_pool = true;
        config.fabric_region_id = Some(lifecycle_region);
        config.fabric_region_size = pool_bytes;
        config.cxl_map_alignment = 4096;
        let server = LegofsServer::new(&config);
        let direct_store = Arc::new(
            CxlDirectMetadataStore::initialize(
                Arc::clone(&owner_mapping),
                layout,
                0,
                FORMAT_GENERATION,
                1,
                FileId {
                    home_authority: 0,
                    home_generation: FORMAT_GENERATION,
                    local_ino: 1,
                },
            )
            .unwrap(),
        );
        server
            .install_direct_metadata_store_for_integration(direct_store)
            .unwrap();
        let coordinator = DirectMutationCoordinator::open(
            Arc::clone(&owner_mapping),
            layout,
            0,
            FORMAT_GENERATION,
        )
        .unwrap();
        let direct_service =
            DirectMutationService::new_command_free(Arc::clone(&coordinator), server.clone());
        authority
            .install_direct_mutation_service(Arc::clone(&direct_service))
            .unwrap();
        let connection = server.for_connection_for_test();
        let owner = make_owner_id().max(1);
        let requested_capabilities = FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
            | FabricCapabilities::LIFECYCLE_DIRECT_READ
            | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION
            | FabricCapabilities::DIRECT_METADATA_READ
            | FabricCapabilities::WRITER_PERSIST_RECEIPT;
        let session = LegofsService::connect_fabric(
            connection.clone(),
            LegofsClient::new_context(),
            FabricEndpoint {
                protocol_version: FABRIC_PROTOCOL_VERSION,
                owner,
                kind: FabricKind::Cxl,
                supported_region_ids: vec![lifecycle_region],
                capabilities: requested_capabilities,
            },
        )
        .await;
        assert!(session.capabilities.contains(requested_capabilities));
        validate_lifecycle_direct_partitions(std::slice::from_ref(&session)).unwrap();

        authority
            .register_lane(
                0,
                ServingLaneRole::CLIENT_FS,
                SESSION_GENERATION,
                LANE_GENERATION,
                connection,
            )
            .unwrap();
        let progress = authority.spawn_progress();

        let client_mapping = Arc::new(
            FabricRegionMapping::open(
                &serving_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let direct_reader = CxlDirectMetadataReader::open(
            Arc::clone(&client_mapping),
            layout,
            0,
            FORMAT_GENERATION,
        )
        .unwrap();
        let client_lane = ClientLane::open(
            client_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            FORMAT_GENERATION,
            layout.layout_digest(),
            SESSION_GENERATION,
            LANE_GENERATION,
        )
        .unwrap();
        let cxl = Arc::new(CxlServingClient::from_lane_with_direct_metadata_for_test(
            client_lane,
            direct_reader,
            64,
        ));
        let mut client = LegofsClient {
            clients: vec![ServingClient::Cxl(Arc::clone(&cxl))],
            fabric_sessions: vec![session],
            fabric_staging_mappings: vec![None],
            lifecycle_direct_devices: vec![Some(lifecycle_path.display().to_string())],
            lifecycle_direct_required: false,
            lifecycle_write_arena_slots: 8,
            lifecycle_write_arenas: vec![tokio::sync::Mutex::new(HashMap::new())],
            lifecycle_write_windows: tokio::sync::Mutex::new(HashMap::new()),
            lifecycle_write_segment_cache: Mutex::new(HashMap::new()),
            lifecycle_write_region_cache: Mutex::new(HashMap::new()),
            lifecycle_data_shards: tokio::sync::Mutex::new(HashSet::new()),
            lifecycle_direct_read_devices: vec![Some(lifecycle_path.display().to_string())],
            lifecycle_direct_read_regions: vec![None],
            lifecycle_direct_read_required: false,
            lifecycle_coherent_read_cache: true,
            lifecycle_durability_profile: LifecycleDurabilityProfile::CoherentSealNoWriteback,
            payload_persistence_owner: PayloadPersistenceOwner::WriterReceipt,
            writer_host_persistence: Some(WriterHostPersistence::start()),
            lifecycle_read_cache_entries: 64,
            lifecycle_publication_mappings: vec![Mutex::new(None)],
            lifecycle_read_cache: Mutex::new(LifecycleReadCache::default()),
            lifecycle_read_snapshots: Mutex::new(HashMap::new()),
            lifecycle_read_snapshot_bypass: Mutex::new(HashSet::new()),
            lifecycle_read_snapshot_gate: tokio::sync::Mutex::new(()),
            lifecycle_close_batching: false,
            deferred_lifecycle_read_closes: tokio::sync::Mutex::new(HashMap::new()),
            cxl_map_alignment: 4096,
            cxl_direct_trace: None,
            fabric_counters: FabricPathCounters::default(),
            posix_counters: PosixPathCounters::default(),
            syscall_counters: SyscallDispositionCounters::default(),
            application_admission: ApplicationAdmission::default(),
            observer: ObserverHandle::off(),
            base_path: "/contract".to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor: Box::new(SimpleHashDistributor::new(1)),
            cred: Cred::root(),
            owner,
            next_ofd_id: AtomicU64::new(1),
            txnlog: None,
            fsync_on_close: false,
            track_open_set: true,
            posix_data_path: PosixDataPath::Lifecycle,
            lifecycle_operation_ids: vec![tokio::sync::Mutex::new(
                LifecycleOperationIdCursor::default(),
            )],
        };

        let fd = client
            .open_at("/alpha", libc::O_CREAT | libc::O_RDWR, 0o640)
            .await
            .unwrap();
        let payload = vec![0x5a; 3901];
        assert_eq!(
            client
                .write_by_fd(fd, payload.as_ptr(), payload.len())
                .await
                .unwrap(),
            payload.len() as c_long
        );
        let before_close = cxl.evidence(0).unwrap();
        let worker = client.writer_host_persistence.as_ref().unwrap();
        client.close(fd).await.unwrap();
        let after_close = cxl.evidence(0).unwrap();
        assert!(after_close.sqe_submitted >= before_close.sqe_submitted);
        assert!(after_close.cqe_consumed >= before_close.cqe_consumed);
        assert_eq!(
            after_close.dispatches_by_opcode.get(
                &legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH_AND_CLOSE
            ),
            None
        );
        assert!(LegofsService::read_dirents(
            server.clone(),
            LegofsClient::new_context(),
            "/".to_owned(),
        )
        .await
        .data
        .is_empty());
        assert!(!coordinator.lane_visible_prefix_applied(0).unwrap());
        let before_readdir = cxl.evidence(0).unwrap();
        let direct_dirents = client.clients[0]
            .read_dirents(LegofsClient::new_context(), "/".to_owned())
            .await
            .unwrap();
        let mut direct_dirents: DirEntries = direct_dirents.data.into();
        assert!(direct_dirents
            .iter()
            .any(|(file_type, name)| file_type == FileType::Regular && name == "alpha"));
        let after_readdir = cxl.evidence(0).unwrap();
        assert_eq!(
            after_readdir.sqe_submitted,
            before_readdir.sqe_submitted + 1
        );
        assert_eq!(
            after_readdir
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::READ_DIRENTS_PAGE),
            Some(&1)
        );
        assert!(
            !coordinator.lane_visible_prefix_applied(0).unwrap(),
            "readdir must merge the CXL overlay instead of materializing it"
        );
        assert!(LegofsService::read_dirents(
            server.clone(),
            LegofsClient::new_context(),
            "/".to_owned(),
        )
        .await
        .data
        .is_empty());
        assert_eq!(worker.state.jobs_completed.load(Ordering::Acquire), 0);
        // A normal close publishes V but does not force D. This compatibility
        // test uses msync, which cannot split writeback from completion, so it
        // remains queued until the explicit drain. Production Zicbom cleans
        // sealed immutable ranges early, but likewise publishes no receipt
        // before its later exclusive handoff and final drain.
        tokio::time::timeout(
            Duration::from_secs(5),
            client.drain_writer_host_persistence(),
        )
        .await
        .expect("writer cohort must make bounded receipt progress")
        .unwrap();
        let after_worker_receipt = cxl.evidence(0).unwrap();
        assert_eq!(after_worker_receipt.persistence_handoff_requests, 0);
        assert_eq!(after_worker_receipt.persistence_handoff_grants, 0);
        assert_eq!(after_worker_receipt.persistence_handoff_releases, 0);
        assert_eq!(
            after_worker_receipt.persistence_handoff.request_generation,
            0
        );
        assert_eq!(after_worker_receipt.persistence_handoff.grant_generation, 0);
        assert_eq!(
            after_worker_receipt.persistence_handoff.release_generation,
            0
        );
        assert_eq!(worker.state.msync_persist_jobs.load(Ordering::Acquire), 1);
        assert_eq!(worker.state.drain_waits.load(Ordering::Acquire), 1);
        assert_eq!(
            after_worker_receipt
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT),
            Some(&1),
            "one receipt SQE is the complete pipeline control path"
        );
        assert!(LegofsService::read_metadata(
            server.clone(),
            LegofsClient::new_context(),
            "/alpha".to_owned(),
        )
        .await
        .is_none());
        assert_eq!(coordinator.pending_durable(0), None);
        let materialized = client.clients[0]
            .read_metadata(LegofsClient::new_context(), "/alpha".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(materialized.size, payload.len());
        assert_eq!(
            coordinator.pending_durable(0),
            None,
            "a direct overlay read must not turn receipt completion into A"
        );
        client.clients[0]
            .lifecycle_wait_durable(LegofsClient::new_context(), Some(materialized.ino))
            .await
            .unwrap()
            .unwrap();
        let authority_materialized = LegofsService::read_metadata(
            server.clone(),
            LegofsClient::new_context(),
            "/alpha".to_owned(),
        )
        .await
        .unwrap();
        assert_eq!(authority_materialized.size, payload.len());
        assert_eq!(coordinator.pending_durable(0), None);
        let audit = client.clients[0]
            .lifecycle_audit(LegofsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            audit.visibility_durability.provider_profile,
            LifecycleDurabilityProfile::CoherentSealNoWriteback
        );
        assert_eq!(audit.writer_persisted_direct_items, 0);
        assert_eq!(audit.coherent_acquire_ops, 0);
        assert_eq!(audit.payload_persist_ops, 0);
        assert_eq!(audit.host_persist_receipts_accepted, 1);
        let worker = client.writer_host_persistence.as_ref().unwrap();
        assert_eq!(worker.state.jobs_queued.load(Ordering::Relaxed), 1);
        assert_eq!(worker.state.jobs_completed.load(Ordering::Relaxed), 1);
        assert_eq!(worker.state.msync_persist_jobs.load(Ordering::Relaxed), 1);
        assert_eq!(
            worker
                .state
                .receipt_batches_submitted
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            worker.state.receipt_items_submitted.load(Ordering::Relaxed),
            1
        );

        let before_empty = cxl.evidence(0).unwrap();
        let empty_fd = client
            .open_at("/empty", libc::O_CREAT | libc::O_RDWR, 0o640)
            .await
            .unwrap();
        client.close(empty_fd).await.unwrap();
        let after_empty = cxl.evidence(0).unwrap();
        assert_eq!(after_empty.sqe_submitted, before_empty.sqe_submitted);
        assert_eq!(after_empty.cqe_consumed, before_empty.cqe_consumed);
        // Production authority progress may already have consumed part of the
        // prefix while the client was completing persistence; this
        // deterministic sweep closes whatever remains.
        direct_service.progress_visible_prefixes().await.unwrap();
        client.clients[0]
            .lifecycle_wait_durable(LegofsClient::new_context(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(coordinator.pending_durable(0), None);

        let before_stat = cxl.evidence(0).unwrap();
        let metadata = client.clients[0]
            .read_metadata(LegofsClient::new_context(), "/alpha".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.size, payload.len());
        let after_stat = cxl.evidence(0).unwrap();
        assert_eq!(after_stat.sqe_submitted, before_stat.sqe_submitted);

        let before_direct_reopen = cxl.evidence(0).unwrap();
        let reopened = client.open_at("/alpha", libc::O_RDWR, 0).await.unwrap();
        let after_direct_reopen = cxl.evidence(0).unwrap();
        assert_eq!(
            after_direct_reopen.sqe_submitted, before_direct_reopen.sqe_submitted,
            "existing O_RDWR open must publish only a CXL OFD pin"
        );
        assert!(client
            .fd_table
            .get(reopened)
            .unwrap()
            .access_ref(|open| open.has_direct_ofd_pin()));
        let ring_before = cxl.evidence(0).unwrap();
        let ring_commit_before = ring_before
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
            .copied()
            .unwrap_or(0);
        let ring_receipt_before = ring_before
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
            .copied()
            .unwrap_or(0);
        let pinned_replacement = vec![0x6d; 1024];
        client
            .write_by_fd(
                reopened,
                pinned_replacement.as_ptr(),
                pinned_replacement.len(),
            )
            .await
            .unwrap();
        client.fsync(reopened).await.unwrap();
        let ring_after = cxl.evidence(0).unwrap();
        assert_eq!(
            ring_after.direct_write_delta_publications,
            ring_before.direct_write_delta_publications + 1,
            "an ordinary existing-file write must publish through the OFD ring"
        );
        assert_eq!(
            ring_after.direct_write_ring_publications,
            ring_before.direct_write_ring_publications + 1
        );
        assert_eq!(
            ring_after.direct_write_proofs_published, ring_before.direct_write_proofs_published,
            "authority-persisted small segments must not fabricate a writer proof"
        );
        assert_eq!(
            ring_after.direct_write_proof_not_required,
            ring_before.direct_write_proof_not_required + 1,
            "the authority disposition must close D for a packed small segment"
        );
        assert_eq!(
            ring_after
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
                .copied()
                .unwrap_or(0),
            ring_commit_before,
            "the OFD write ring must replace the commit SQE"
        );
        assert_eq!(
            ring_after
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
                .copied()
                .unwrap_or(0),
            ring_receipt_before,
            "the OFD proof ring must replace the receipt SQE"
        );
        assert!(client
            .fd_table
            .get(reopened)
            .unwrap()
            .access_ref(|open| open.has_direct_ofd_pin()));

        let writer_ring_before = cxl.evidence(0).unwrap();
        let large_replacement = vec![0x7e; 4096];
        client
            .pwrite_by_fd(
                reopened,
                large_replacement.as_ptr(),
                large_replacement.len(),
                8192,
            )
            .await
            .unwrap();
        client.fsync(reopened).await.unwrap();
        let writer_ring_after = cxl.evidence(0).unwrap();
        assert_eq!(
            writer_ring_after.direct_write_delta_publications,
            writer_ring_before.direct_write_delta_publications + 1
        );
        assert_eq!(
            writer_ring_after.direct_write_ring_publications,
            writer_ring_before.direct_write_ring_publications + 1
        );
        assert_eq!(
            writer_ring_after.direct_write_proof_required,
            writer_ring_before.direct_write_proof_required + 1
        );
        assert_eq!(
            writer_ring_after.direct_write_proofs_published,
            writer_ring_before.direct_write_proofs_published + 1,
            "a writer-owned extent must close D with the exact shared proof cell"
        );
        assert_eq!(
            writer_ring_after.direct_write_ring_proofs_published,
            writer_ring_before.direct_write_ring_proofs_published + 1
        );
        assert_eq!(
            writer_ring_after
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
                .copied()
                .unwrap_or(0),
            ring_commit_before
        );
        assert_eq!(
            writer_ring_after
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
                .copied()
                .unwrap_or(0),
            ring_receipt_before
        );
        client
            .materialize_direct_ofd_pin_if_needed(reopened)
            .await
            .unwrap();
        let after_materialize = cxl.evidence(0).unwrap();
        assert_eq!(
            after_materialize.sqe_submitted,
            writer_ring_after.sqe_submitted + 1
        );
        assert_eq!(
            after_materialize
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::MATERIALIZE_DIRECT_OFD_PIN),
            Some(&1)
        );
        client.close(reopened).await.unwrap();

        let close_via_ring = client.open_at("/alpha", libc::O_RDWR, 0).await.unwrap();
        let close_via_ring_payload = vec![0x4c; 512];
        client
            .pwrite_by_fd(
                close_via_ring,
                close_via_ring_payload.as_ptr(),
                close_via_ring_payload.len(),
                16384,
            )
            .await
            .unwrap();
        client.fsync(close_via_ring).await.unwrap();
        assert!(client
            .fd_table
            .get(close_via_ring)
            .unwrap()
            .access_ref(|open| open.has_direct_ofd_pin()));
        client
            .close(close_via_ring)
            .await
            .expect("a ring write must materialize its OFD before generic close");

        // A shared-file IO500 phase races O_CREAT without O_EXCL from many
        // ranks. Once one lane has published the dentry, a peer must switch
        // from create to the existing-open command. Replaying the directory
        // lease and retrying create forever used to exhaust the bounded retry
        // count and surface a spurious EIO.
        let before_shared_create = cxl.evidence(0).unwrap();
        let open_or_create_before = before_shared_create
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::OPEN_OR_CREATE_LIFECYCLE_PATH)
            .copied()
            .unwrap_or(0);
        let open_before = before_shared_create
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::OPEN_LIFECYCLE_PATH)
            .copied()
            .unwrap_or(0);
        let shared_fd = tokio::time::timeout(
            Duration::from_secs(2),
            client.open_at("/alpha", libc::O_CREAT | libc::O_RDWR, 0o640),
        )
        .await
        .expect("shared O_CREAT must not loop on an existing direct dentry")
        .unwrap();
        let after_shared_create = cxl.evidence(0).unwrap();
        assert_eq!(
            after_shared_create.sqe_submitted,
            before_shared_create.sqe_submitted + 2,
            "the fallback enters open-or-create once, then Existing must issue exactly one CXL open"
        );
        assert_eq!(
            after_shared_create
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::OPEN_OR_CREATE_LIFECYCLE_PATH),
            Some(&(open_or_create_before + 1)),
            "the shared open must add only one open-or-create request"
        );
        assert_eq!(
            after_shared_create
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::OPEN_LIFECYCLE_PATH),
            Some(&(open_before + 1)),
            "Existing must transition to exactly one existing-open request"
        );
        client.close(shared_fd).await.unwrap();

        // A previous fsync has already published this direct-created file's
        // first layout. Its later partial overwrite must obtain authority
        // disposition before deciding whether a writer receipt is required.
        let direct_progress = direct_service.spawn_background();
        let before_pgas_write = cxl.evidence(0).unwrap();
        let msync_before_pgas = worker.state.msync_persist_jobs.load(Ordering::Relaxed);
        let commit_commands_before = before_pgas_write
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
            .copied()
            .unwrap_or(0);
        let receipt_commands_before = before_pgas_write
            .dispatches_by_opcode
            .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
            .copied()
            .unwrap_or(0);
        let overwritten = client
            .open_at("/fsync-overwrite", libc::O_CREAT | libc::O_RDWR, 0o640)
            .await
            .unwrap();
        let initial = vec![0x31; 4096];
        client
            .write_by_fd(overwritten, initial.as_ptr(), initial.len())
            .await
            .unwrap();
        client.fsync(overwritten).await.unwrap();
        let after_first_pgas_write = cxl.evidence(0).unwrap();
        assert_eq!(
            after_first_pgas_write
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
                .copied()
                .unwrap_or(0),
            commit_commands_before,
            "ordinary write publication must not submit a commit SQE"
        );
        assert_eq!(
            after_first_pgas_write
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
                .copied()
                .unwrap_or(0),
            receipt_commands_before,
            "the compact proof cell must replace the receipt SQE"
        );
        assert_eq!(
            after_first_pgas_write.direct_write_delta_publications,
            before_pgas_write.direct_write_delta_publications + 1
        );
        assert_eq!(
            after_first_pgas_write.direct_write_proof_required,
            before_pgas_write.direct_write_proof_required + 1
        );
        assert_eq!(
            after_first_pgas_write.direct_write_proof_not_required,
            before_pgas_write.direct_write_proof_not_required
        );
        assert_eq!(
            after_first_pgas_write.direct_write_proofs_published,
            before_pgas_write.direct_write_proofs_published + 1
        );
        let replacement = vec![0x42; 1489];
        client
            .syscall(
                libc::SYS_pwrite64 as c_long,
                overwritten,
                replacement.as_ptr() as c_long,
                replacement.len() as c_long,
                0,
                0,
                0,
            )
            .await
            .unwrap();
        client.close(overwritten).await.unwrap();
        client.drain_writer_host_persistence().await.unwrap();
        client.clients[0]
            .lifecycle_wait_durable(LegofsClient::new_context(), None)
            .await
            .unwrap()
            .unwrap();
        let after_pgas_overwrite = cxl.evidence(0).unwrap();
        assert_eq!(
            after_pgas_overwrite
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH)
                .copied()
                .unwrap_or(0),
            commit_commands_before
        );
        assert_eq!(
            after_pgas_overwrite
                .dispatches_by_opcode
                .get(&legofs_common::fs_ops::opcode::LIFECYCLE_PAYLOAD_PERSIST_RECEIPT)
                .copied()
                .unwrap_or(0),
            receipt_commands_before
        );
        assert_eq!(
            after_pgas_overwrite.direct_write_delta_publications,
            before_pgas_write.direct_write_delta_publications + 2
        );
        assert_eq!(
            after_pgas_overwrite.direct_write_proof_required,
            before_pgas_write.direct_write_proof_required + 1
        );
        assert_eq!(
            after_pgas_overwrite.direct_write_proof_not_required,
            before_pgas_write.direct_write_proof_not_required + 1
        );
        assert_eq!(
            after_pgas_overwrite.direct_write_proofs_published,
            before_pgas_write.direct_write_proofs_published + 1
        );
        assert_eq!(
            worker.state.msync_persist_jobs.load(Ordering::Relaxed),
            msync_before_pgas + 1,
            "the COW overwrite must use authority persistence without a second client msync"
        );
        let after_overwrite = client.clients[0]
            .lifecycle_audit(LegofsClient::new_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_overwrite.pending_payload_dependencies, 0);
        assert_eq!(
            after_overwrite.host_persist_receipts_accepted,
            after_overwrite.writer_payload_dependencies_completed,
            "a post-fsync partial close must not emit an orphan receipt"
        );
        let read_fd = client
            .open_at("/fsync-overwrite", libc::O_RDONLY, 0)
            .await
            .unwrap();
        let mut restored = vec![0; initial.len()];
        client
            .read_by_fd(read_fd, restored.as_mut_ptr(), restored.len())
            .await
            .unwrap();
        assert_eq!(&restored[..replacement.len()], &replacement);
        assert_eq!(
            &restored[replacement.len()..],
            &initial[replacement.len()..]
        );
        client.close(read_fd).await.unwrap();

        // fsync clears the dirty-size marker. A later read installs a snapshot,
        // so close enters the path-independent batch instead of the immediate
        // write close. Both endpoints must retire the direct-create OFD when
        // that batch is consumed; otherwise capacity rollover waits forever on
        // an OpenSet entry that the authority already closed.
        client.lifecycle_close_batching = true;
        let batch_closed = client
            .open_at("/pgas-batched-close", libc::O_CREAT | libc::O_RDWR, 0o640)
            .await
            .unwrap();
        client
            .write_by_fd(batch_closed, initial.as_ptr(), initial.len())
            .await
            .unwrap();
        client.fsync(batch_closed).await.unwrap();
        let mut batch_read = vec![0; initial.len()];
        client
            .syscall(
                libc::SYS_pread64 as c_long,
                batch_closed,
                batch_read.as_mut_ptr() as c_long,
                batch_read.len() as c_long,
                0,
                0,
                0,
            )
            .await
            .unwrap();
        assert_eq!(batch_read, initial);
        let batch_identity = client
            .fd_table
            .get(batch_closed)
            .unwrap()
            .access_ref(|open| open.identity())
            .unwrap();
        assert!(client.clients[0].has_direct_mutation_ofd(
            batch_identity.file_id,
            client.owner,
            batch_identity.ofd_id,
        ));
        client.close(batch_closed).await.unwrap();
        assert!(client.clients[0].has_direct_mutation_ofd(
            batch_identity.file_id,
            client.owner,
            batch_identity.ofd_id,
        ));
        client
            .flush_all_deferred_lifecycle_read_closes()
            .await
            .unwrap();
        client.lifecycle_close_batching = false;
        assert!(!client.clients[0].has_direct_mutation_ofd(
            batch_identity.file_id,
            client.owner,
            batch_identity.ofd_id,
        ));

        for (path, by_fd) in [
            ("/truncate-initial", true),
            ("/truncate-path-initial", false),
        ] {
            let extended = client
                .open_at(path, libc::O_CREAT | libc::O_RDWR, 0o640)
                .await
                .unwrap();
            if by_fd {
                client.ftruncate(extended, 4096).await.unwrap();
            } else {
                client.truncate(path, 4096).await.unwrap();
            }
            client
                .write_by_fd(extended, replacement.as_ptr(), replacement.len())
                .await
                .unwrap();
            client.close(extended).await.unwrap();
            client.drain_writer_host_persistence().await.unwrap();
            client.clients[0]
                .lifecycle_wait_durable(LegofsClient::new_context(), None)
                .await
                .unwrap()
                .unwrap();
            let after_truncate = client.clients[0]
                .lifecycle_audit(LegofsClient::new_context())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                after_truncate.host_persist_receipts_accepted,
                after_truncate.writer_payload_dependencies_completed,
                "truncate must also end first-version privilege: {}",
                path
            );
            let read_fd = client.open_at(path, libc::O_RDONLY, 0).await.unwrap();
            let mut restored = vec![0x99; 4096];
            client
                .read_by_fd(read_fd, restored.as_mut_ptr(), restored.len())
                .await
                .unwrap();
            assert_eq!(&restored[..replacement.len()], &replacement);
            assert!(restored[replacement.len()..].iter().all(|byte| *byte == 0));
            client.close(read_fd).await.unwrap();
        }

        progress.abort();
        direct_progress.abort();
        drop(client);
        drop(direct_service);
        drop(coordinator);
        drop(server);
        drop(authority);
        drop(owner_mapping);
        std::fs::remove_dir_all(root).unwrap();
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
                .read_metadata(LegofsClient::new_context(), paths[server_id].clone())
                .await
                .unwrap()
                .is_some());
            assert!(client.clients[1 - server_id]
                .read_metadata(LegofsClient::new_context(), paths[server_id].clone())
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
    async fn lifecycle_read_write_open_piggybacks_snapshot_before_first_read() {
        let (client, server_tasks, root) = posix_lifecycle_multiserver_client(true).await;
        let path = (0..10_000)
            .map(|index| format!("/open-rdwr-snapshot-{index}"))
            .find(|path| client.distributor.locate_data(path) == 0)
            .unwrap();
        let payload = b"a readable O_RDWR fd must not need a second snapshot command";
        let writer = client
            .open_at(&path, libc::O_CREAT | libc::O_RDWR, 0o644)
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

        let before = client.posix_path_stats();
        let reader = client.open_at(&path, libc::O_RDWR, 0).await.unwrap();
        let opened = client.posix_path_stats();
        assert_eq!(
            opened.direct_read_snapshot_acquire_rpcs,
            before.direct_read_snapshot_acquire_rpcs + 1
        );

        let mut output = vec![0; payload.len()];
        assert_eq!(
            client
                .read_by_fd(reader, output.as_mut_ptr(), output.len())
                .await
                .unwrap(),
            output.len() as c_long
        );
        assert_eq!(output, payload);
        assert_eq!(
            client.posix_path_stats().direct_read_snapshot_acquire_rpcs,
            opened.direct_read_snapshot_acquire_rpcs
        );
        client.close(reader).await.unwrap();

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
        let range_length = LegofsClient::adaptive_lifecycle_range_length(32 * 1024) as usize;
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
        use legofs_common::lifecycle::{LifecycleFailpoint, LifecycleOperationStatus};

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
            LegofsClient::open_lifecycle_direct_read_region(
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
            .fabric_stats(LegofsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 1);
        assert_eq!(
            server_stats.trusted_direct_read_bytes,
            LIFECYCLE_SMALL_RANGE as u64
        );
        assert_eq!(server_stats.blob_read_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(LegofsClient::new_context())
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
            .lifecycle_audit(LegofsClient::new_context())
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
            .lifecycle_audit(LegofsClient::new_context())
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
            .fabric_stats(LegofsClient::new_context())
            .await
            .unwrap();
        assert_eq!(server_stats.trusted_direct_read_ops, 0);
        assert_eq!(server_stats.blob_read_ops, 0);
        let audit = client.clients[0]
            .lifecycle_audit(LegofsClient::new_context())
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
            .fabric_stats(LegofsClient::new_context())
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
            legofs_common::lifecycle::LifecycleOperationStatus::Success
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
        assert!(posix_stats.write_ns > 0);
        assert_eq!(posix_stats.write_bytes, 11);
        assert_eq!(posix_stats.read_ops, 2);
        assert!(posix_stats.read_ns > 0);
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
    async fn dup_alias_writes_share_one_offset_across_async_payload_operations() {
        let (mut client, second, server_task, data_dir, _trace) = posix_lifecycle_clients().await;
        {
            // Reproduce the lock/drain cycle with the actual syscall admission
            // counter: a blocked OFD waiter must not prevent exclusive drain.
            let lifetime = legofs_common::fd_table::lifetime::OfdLifetime::default();
            let held = lifetime.position().await;
            let token = client.application_admission.enter().await.unwrap();
            let waiting = APPLICATION_ADMISSION_ACTIVE.scope(
                token.active.clone(),
                client.wait_for_ofd(lifetime.position()),
            );
            futures::pin_mut!(waiting);
            assert!(matches!(
                futures::poll!(&mut waiting),
                std::task::Poll::Pending
            ));
            assert_eq!(client.application_admission.state.lock().unwrap().active, 0);
            let drain = client
                .application_admission
                .close_excluding(0)
                .await
                .unwrap();
            drop(held);
            assert!(matches!(
                futures::poll!(&mut waiting),
                std::task::Poll::Pending
            ));
            drop(drain);
            drop(waiting.await.unwrap());
            assert_eq!(client.application_admission.state.lock().unwrap().active, 1);
            drop(token);
            assert_eq!(client.application_admission.state.lock().unwrap().active, 0);
            // Cancellation while excluded cannot decrement the active count twice.
            let held = lifetime.position().await;
            let token = client.application_admission.enter().await.unwrap();
            {
                let waiting = APPLICATION_ADMISSION_ACTIVE.scope(
                    token.active.clone(),
                    client.wait_for_ofd(lifetime.position()),
                );
                futures::pin_mut!(waiting);
                assert!(matches!(
                    futures::poll!(&mut waiting),
                    std::task::Poll::Pending
                ));
            }
            drop(token);
            drop(held);
            assert_eq!(client.application_admission.state.lock().unwrap().active, 0);
            assert!(!client.application_admission.state.lock().unwrap().failed);
        }
        client.track_open_set = true;
        let fd = client
            .open_at("/alias-offset", libc::O_CREAT | libc::O_RDWR, 0o600)
            .await
            .unwrap();
        let alias = client.dup(fd as i32).unwrap();
        let left = vec![0x31; 4096];
        let right = vec![0x72; 4096];
        let (a, b) = tokio::join!(
            client.write_by_fd(fd, left.as_ptr(), left.len()),
            client.write_by_fd(alias, right.as_ptr(), right.len())
        );
        assert_eq!(a.unwrap(), 4096);
        assert_eq!(b.unwrap(), 4096);
        assert_eq!(
            client.lseek(alias, 0, libc::SEEK_CUR as u64).await.unwrap(),
            8192
        );
        client.fsync(alias).await.unwrap();
        client.close(fd).await.unwrap();
        let mut bytes = vec![0; 8192];
        assert_eq!(
            client
                .pread_by_fd(alias, bytes.as_mut_ptr(), bytes.len(), 0)
                .await
                .unwrap(),
            8192
        );
        assert!(
            bytes == [left.as_slice(), right.as_slice()].concat()
                || bytes == [right.as_slice(), left.as_slice()].concat()
        );
        assert_eq!(
            client.lseek(alias, 0, libc::SEEK_CUR as u64).await.unwrap(),
            8192
        );
        client.lseek(alias, 0, libc::SEEK_SET as u64).await.unwrap();
        let extra = client.dup(alias as i32).unwrap();
        let vectors = |bytes: &[u8]| {
            [
                libc::iovec {
                    iov_base: bytes.as_ptr() as *mut libc::c_void,
                    iov_len: bytes.len(),
                },
                libc::iovec {
                    iov_base: bytes.as_ptr() as *mut libc::c_void,
                    iov_len: 17,
                },
            ]
        };
        let a = vectors(&left);
        let b = vectors(&right);
        let (a_result, b_result) = tokio::join!(
            client.writev_by_fd(alias, a.as_ptr(), a.len()),
            client.writev_by_fd(extra, b.as_ptr(), b.len())
        );
        assert_eq!(a_result.unwrap(), 4113);
        assert_eq!(b_result.unwrap(), 4113);
        assert_eq!(
            client.lseek(alias, 0, libc::SEEK_END as u64).await.unwrap(),
            8226
        );
        client.fsync(alias).await.unwrap();
        let mut combined = vec![0; 8226];
        assert_eq!(
            client
                .pread_by_fd(alias, combined.as_mut_ptr(), combined.len(), 0)
                .await
                .unwrap(),
            8226
        );
        let a_group = [left.as_slice(), &left[..17]].concat();
        let b_group = [right.as_slice(), &right[..17]].concat();
        assert!(
            combined == [a_group.as_slice(), b_group.as_slice()].concat()
                || combined == [b_group.as_slice(), a_group.as_slice()].concat()
        );
        second.unlink_at("/alias-offset").await.unwrap();
        assert_eq!(
            client
                .lseek(alias, -1, libc::SEEK_END as u64)
                .await
                .unwrap(),
            8225
        );
        assert!(matches!(
            client.lseek(alias, -8227, libc::SEEK_END as u64).await,
            Err(Error::Invalid)
        ));
        assert_eq!(
            client.lseek(alias, 0, libc::SEEK_CUR as u64).await.unwrap(),
            8225
        );
        assert_eq!(
            client
                .lseek(alias, i64::MAX, libc::SEEK_SET as u64)
                .await
                .unwrap(),
            i64::MAX
        );
        assert!(matches!(
            client.lseek(alias, 1, libc::SEEK_CUR as u64).await,
            Err(Error::Errno(libc::EOVERFLOW))
        ));
        assert_eq!(
            client.lseek(alias, 0, libc::SEEK_CUR as u64).await.unwrap(),
            i64::MAX
        );
        client.lseek(alias, 0, libc::SEEK_SET as u64).await.unwrap();
        let oversized = [
            libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: isize::MAX as usize,
            },
            libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 1,
            },
        ];
        assert!(matches!(
            client.writev_by_fd(alias, oversized.as_ptr(), 2).await,
            Err(Error::Invalid)
        ));
        let mut read_a = [0xcc; 5000];
        let mut read_b = [0xcc; 5000];
        let read_iov = [
            libc::iovec {
                iov_base: read_a.as_mut_ptr() as *mut libc::c_void,
                iov_len: 5000,
            },
            libc::iovec {
                iov_base: read_b.as_mut_ptr() as *mut libc::c_void,
                iov_len: 5000,
            },
        ];
        assert_eq!(
            client
                .readv_by_fd(alias, read_iov.as_ptr(), 2)
                .await
                .unwrap(),
            8226
        );
        assert_eq!(&read_a[..], &combined[..5000]);
        assert_eq!(&read_b[..3226], &combined[5000..]);
        assert!(read_b[3226..].iter().all(|byte| *byte == 0xcc));
        client.close(extra).await.unwrap();
        client.close(alias).await.unwrap();
        drop(client);
        drop(second);
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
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
            LegofsClient::posix_inode(0, unlink_file_id).unwrap()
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
        assert_eq!(sync.forbidden_legofs_forward, 0);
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
    async fn create_contract_file(client: &LegofsClient, path: &std::ffi::CString) {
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
    #[tokio::test]
    async fn lifecycle_syscall_admission_forwards_host_calls_without_allocating() {
        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        let host_path = std::ffi::CString::new("/tmp/host-only").unwrap();
        let calls = [
            (libc::SYS_brk, [0; 6]),
            (libc::SYS_mmap, [0, 4096, 3, (libc::MAP_PRIVATE | libc::MAP_ANONYMOUS) as c_long, -1, 0]),
            (libc::SYS_munmap, [0, 4096, 0, 0, 0, 0]),
            (libc::SYS_mprotect, [0, 4096, 0, 0, 0, 0]),
            (libc::SYS_futex, [0; 6]),
            (libc::SYS_clock_gettime, [0; 6]),
            (libc::SYS_getpid, [0; 6]),
            (libc::SYS_write, [libc::STDERR_FILENO as c_long, 0, 0, 0, 0, 0]),
            (libc::SYS_ioctl, [libc::STDIN_FILENO as c_long, 0, 0, 0, 0, 0]),
            (libc::SYS_openat, [libc::AT_FDCWD as c_long, host_path.as_ptr() as c_long, 0, 0, 0, 0]),
        ];
        for (number, args) in calls {
            let (admitted, allocator_calls) = crate::allocation_test::measure(|| unsafe {
                client.should_dispatch_syscall(number, args)
            });
            assert!(!admitted, "host syscall {} must not enter the runtime", number);
            assert_eq!(allocator_calls, 0, "host syscall {number} entered the allocator");
        }
        assert_eq!(client.application_admission.state.lock().unwrap().active, 0);
        assert!(client.syscall_disposition_summary().syscalls.is_empty());
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap().unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_syscall_admission_keeps_owned_errors_and_global_sync() {
        let (client, server_task, data_dir) = syscall_contract_client(None).await;
        let path = std::ffi::CString::new("/contract/admission").unwrap();
        let host_path = std::ffi::CString::new("/tmp/host-only").unwrap();
        let empty = std::ffi::CString::new("").unwrap();
        let fd = client.syscall(libc::SYS_openat, libc::AT_FDCWD as c_long,
            path.as_ptr() as c_long, (libc::O_CREAT | libc::O_RDWR) as c_long, 0o644, 0, 0)
            .await.unwrap();
        let at = libc::AT_FDCWD as c_long;
        let calls = [
            (libc::SYS_openat, [at, path.as_ptr() as c_long, 0, 0, 0, 0]),
            (libc::SYS_read, [fd, 0, 0, 0, 0, 0]),
            (libc::SYS_write, [fd, 0, 0, 0, 0, 0]),
            (libc::SYS_close, [fd, 0, 0, 0, 0, 0]),
            (libc::SYS_sync, [0; 6]),
            (libc::SYS_syncfs, [fd, 0, 0, 0, 0, 0]),
            (libc::SYS_newfstatat, [fd, empty.as_ptr() as c_long, 0, libc::AT_EMPTY_PATH as c_long, 0, 0]),
            (libc::SYS_fcntl, [fd, libc::F_GETOWN as c_long, 0, 0, 0, 0]),
            (libc::SYS_ioctl, [fd, 0, 0, 0, 0, 0]),
            (libc::SYS_mmap, [0, 4096, 3, libc::MAP_SHARED as c_long, fd, 0]),
            (libc::SYS_mknodat, [at, path.as_ptr() as c_long, 0o600, 0, 0, 0]),
            (libc::SYS_renameat2, [at, host_path.as_ptr() as c_long, at, path.as_ptr() as c_long, 0, 0]),
            (libc::SYS_renameat2, [at, path.as_ptr() as c_long, at, host_path.as_ptr() as c_long, 0, 0]),
        ];
        for (number, args) in calls {
            let (admitted, allocator_calls) = crate::allocation_test::measure(|| unsafe {
                client.should_dispatch_syscall(number, args)
            });
            assert!(admitted, "owned syscall {} must not escape to the kernel", number);
            assert_eq!(allocator_calls, 0, "owned syscall {number} admission entered the allocator");
        }
        // MAP_ANONYMOUS ignores the fd, even when it names a live LegoFS file.
        let (admitted, allocator_calls) = crate::allocation_test::measure(|| unsafe {
            client.should_dispatch_syscall(libc::SYS_mmap,
                [0, 4096, 3, (libc::MAP_PRIVATE | libc::MAP_ANONYMOUS) as c_long, fd, 0])
        });
        assert!(!admitted);
        assert_eq!(allocator_calls, 0);
        client.syscall(libc::SYS_close, fd, 0, 0, 0, 0, 0).await.unwrap();
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap().unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    async fn contract_stat(client: &LegofsClient, path: &std::ffi::CString) -> libc::stat {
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
    async fn legofs_owned_syscalls_are_rejected_without_kernel_forward() {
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
        assert_eq!(summary.totals.forbidden_legofs_forward, 0);
        assert_eq!(summary.totals.rejected, 4);
        assert_eq!(summary.totals.non_legofs_forward, 2);
        let fcntl = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_fcntl as c_long)
            .unwrap();
        assert_eq!(fcntl.rejected, 1);
        assert_eq!(fcntl.forbidden_legofs_forward, 0);
        assert_eq!(fcntl.non_legofs_forward, 1);
        let ioctl = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_ioctl as c_long)
            .unwrap();
        assert_eq!(ioctl.rejected, 1);
        assert_eq!(ioctl.non_legofs_forward, 1);
        assert_eq!(ioctl.forbidden_legofs_forward, 0);
        let mknodat = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_mknodat as c_long)
            .unwrap();
        assert_eq!(mknodat.rejected, 1);
        assert_eq!(mknodat.forbidden_legofs_forward, 0);
        let sync = summary
            .syscalls
            .iter()
            .find(|row| row.number == libc::SYS_sync as c_long)
            .unwrap();
        assert_eq!(sync.name, "sync");
        assert_eq!(sync.rejected, 1);
        assert_eq!(sync.forbidden_legofs_forward, 0);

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
    async fn canonicalize_legofs_path_resolves_components_and_symlinks() {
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
                .canonicalize_legofs_path("/contract/a/./b")
                .await
                .unwrap(),
            "/contract/a/b"
        );
        assert_eq!(
            client
                .canonicalize_legofs_path("/contract/link/..")
                .await
                .unwrap(),
            "/contract/a"
        );
        assert!(matches!(
            client.canonicalize_legofs_path("/contract/missing").await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            client.canonicalize_legofs_path("/outside").await,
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
        use legofs_common::persistence::{PersistenceFaultPoint, PersistenceFaults};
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

    async fn read(client: &LegofsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = Vec::with_capacity(length);
        client.read_at(filename, offset, &mut *vec).await.unwrap();
    }

    async fn write(client: &LegofsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = (0..1).cycle().take(length).collect();
        client.write_at(filename, offset, &mut *vec).await.unwrap();
    }

    /// Integration test: needs a running LegoFS server at LEGOFS_SERVERS.
    /// Run with `cargo test -p legofs-client -- --ignored test_read`.
    #[tokio::test]
    #[ignore]
    async fn test_read() {
        let client = LegofsClient::new().await.unwrap();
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

    /// Integration test: needs a running LegoFS server at LEGOFS_SERVERS.
    /// Run with `cargo test -p legofs-client -- --ignored test_write`.
    #[tokio::test]
    #[ignore]
    async fn test_write() {
        let client = LegofsClient::new().await.unwrap();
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
            LegofsClient::normalize_inner_path("/io500//ior-easy/./file"),
            "/io500/ior-easy/file"
        );
        assert_eq!(
            LegofsClient::normalize_inner_path("/io500/a/../b/"),
            "/io500/b"
        );
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    #[test]
    fn names_legacy_path_syscalls_in_measurement_output() {
        assert_eq!(
            LegofsClient::syscall_name(libc::SYS_fstat as c_long),
            "fstat"
        );
        assert_eq!(
            LegofsClient::syscall_name(libc::SYS_access as c_long),
            "access"
        );
        assert_eq!(
            LegofsClient::syscall_name(libc::SYS_mkdir as c_long),
            "mkdir"
        );
        assert_eq!(
            LegofsClient::syscall_name(libc::SYS_rmdir as c_long),
            "rmdir"
        );
        assert_eq!(
            LegofsClient::syscall_name(libc::SYS_unlink as c_long),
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
        let region = legofs_common::fabric::FabricRegionId::from_u128(17);
        let client_partition = legofs_common::fabric::FabricPartition {
            region_id: region,
            owner: 2,
            offset: 4096,
            length: 4096,
        };
        let server_partition = legofs_common::fabric::FabricPartition {
            region_id: region,
            owner: 3,
            offset: 0,
            length: 4096,
        };
        let session = FabricSession {
            session_id: 11,
            client_owner: 2,
            server_owner: 3,
            protocol_version: legofs_common::fabric::FABRIC_PROTOCOL_VERSION,
            server_epoch: 4,
            kind: FabricKind::Cxl,
            selected_region: Some(region),
            capabilities: legofs_common::fabric::FabricCapabilities::RPC_BLOB
                | legofs_common::fabric::FabricCapabilities::SHARED_REGION
                | legofs_common::fabric::FabricCapabilities::STAGED_IO,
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
                Some(legofs_common::fabric::FabricRegionId::from_u128(18)),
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
        use legofs_common::fabric::{fabric_checksum, CxlBufferRef};
        use std::fs::OpenOptions;

        let nonce = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "legofs-client-staging-{}-{nonce}",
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
        let line = prefixed_trace_line("LEGOFS_DIRECT_MAP_TRACE_JSON", &json).unwrap();
        assert!(line.starts_with("LEGOFS_DIRECT_MAP_TRACE_JSON "));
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
