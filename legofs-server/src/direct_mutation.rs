//! Authority-local lease bookkeeping for command-free mutations.
//!
//! The coordinator grants only the locality fast path: one live lane owns the
//! complete virtual-shard vector of one local parent. Cross-home or contended
//! directories retain the existing CXL SQ/CQ transaction path.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::TryFrom;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use legofs_common::cred::Cred;
use legofs_common::fabric_mapping::FabricRegionMapping;
use legofs_common::fs_ops::DirectMutationCapacitySignal;
use legofs_common::lifecycle::PayloadPublicationIdentity;
use legofs_common::serving_transport::direct_mutation::{
    direct_ofd_token, AuthorityMutationReader, AuthorityVisibleCreate, AuthorityVisibleFileVersion,
    AuthorityVisibleUnlink, AuthorityVisibleWriteDelta, AuthorityVisibleWriterRelease,
    DirectDirectoryCatalog, DirectDirectoryRetireClaim, DirectMutationBody, DirectMutationError,
    DirectMutationGeometry, DirectMutationLease, DirectMutationRecord, DirectWriteDeltaBody,
    DirectWriteDisposition, DirectWriteProofCell,
};
use legofs_common::serving_transport::direct_ofd::DirectOfdCreateDependency;
use legofs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use legofs_common::serving_transport::internal::{DentryKey, FileId};
use legofs_common::serving_transport::layout::ServingRegionLayout;

use crate::LegofsServer;

// An eligible small-file lifetime consumes exactly two immutable records in
// its producer arena: Create followed by FileVersion+WriterRelease (or an
// empty-file WriterRelease).  Derive the inode grant from that physical
// budget instead of imposing an unrelated 64-file cliff on a larger arena.
const DIRECT_MUTATION_RECORDS_PER_FILE: u64 = 2;
const DIRECT_MUTATION_DRAIN_IDLE: std::time::Duration = std::time::Duration::from_millis(5);
const DIRECT_MUTATION_APPLY_BATCH: usize = 32;
const _: () = assert!(
    DIRECT_MUTATION_APPLY_BATCH as u64
        <= legofs_common::serving_transport::direct_mutation::DIRECT_MUTATION_APPLY_CREDIT
);
// Explicit apply/durability boundaries may close a large captured prefix on
// the single-worker QEMU functional model. Bound synchronous cursor updates
// between scheduler handoffs so serving progress can admit an independent
// resource-refill command. The boundary still returns only after its complete
// captured cut reaches the requested A/D state.
const DIRECT_MUTATION_SCHEDULER_RECORD_BUDGET: usize = 16;

// Failure-path-only sampling keeps a deterministic breadcrumb for bounded
// open-or-create retries without flooding the QEMU console or perturbing the
// successful direct-mutation path. Powers of two expose whether a condition
// is transient or persists through the client's retry bound.
static DIRECT_MUTATION_GRANT_FALLBACKS: AtomicU64 = AtomicU64::new(0);
static DIRECT_MUTATION_LIVE_OFD_CONFLICTS: AtomicU64 = AtomicU64::new(0);
static DIRECT_MUTATION_ROLLOVER_RETRIES: AtomicU64 = AtomicU64::new(0);
static DIRECT_MUTATION_CATALOG_RETIRE_WAITS: AtomicU64 = AtomicU64::new(0);
static DIRECT_MUTATION_APPLY_TIMING_SAMPLES: AtomicU64 = AtomicU64::new(0);
static DIRECT_MUTATION_BATCH_TIMING_SAMPLES: AtomicU64 = AtomicU64::new(0);

fn sampled_failure_occurrence(counter: &AtomicU64) -> Option<u64> {
    let occurrence = counter.fetch_add(1, Ordering::Relaxed).saturating_add(1);
    occurrence.is_power_of_two().then_some(occurrence)
}

fn sampled_timing_occurrence(counter: &AtomicU64) -> bool {
    counter
        .fetch_add(1, Ordering::Relaxed)
        .saturating_add(1)
        .is_power_of_two()
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub struct DirectMutationLaneIdentity {
    pub lane_id: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectMutationGrantOutcome {
    Granted(DirectMutationLease),
    /// The exact exhausted lease is making monotonic rollover progress.  The
    /// caller must complete this CQ and resubmit; it must not enter a parent-
    /// wide authoritative mutation barrier.
    Retry,
    /// No locality lease can be issued.  The caller may use the ordinary
    /// authority path and its existing conflict protocol.
    Unavailable,
}

/// Authority-local membership of client lanes that may enter the direct-read
/// QSBR domain.  The transport registers a lane before returning bootstrap
/// success and removes it only after clean retirement has proved the exact
/// session/lane generation quiescent.  Lost clients therefore remain in the
/// set until isolation is proven; timeout never removes a reader.
#[derive(Default)]
pub struct DirectMutationReaderRegistry {
    lanes: Mutex<HashMap<u32, DirectMutationLaneIdentity>>,
}

impl DirectMutationReaderRegistry {
    pub fn register(&self, lane: DirectMutationLaneIdentity) -> Result<(), DirectMutationError> {
        if lane.session_generation == 0 || lane.lane_generation == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let mut lanes = self
            .lanes
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        match lanes.get(&lane.lane_id) {
            Some(current) if *current == lane => Ok(()),
            Some(_) => Err(DirectMutationError::InvalidTransition),
            None => {
                lanes.insert(lane.lane_id, lane);
                Ok(())
            }
        }
    }

    pub fn unregister(
        &self,
        lane: DirectMutationLaneIdentity,
    ) -> Result<bool, DirectMutationError> {
        let mut lanes = self
            .lanes
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if lanes.get(&lane.lane_id) != Some(&lane) {
            return Ok(false);
        }
        lanes.remove(&lane.lane_id);
        Ok(true)
    }

    fn capture(&self) -> Result<Vec<DirectMutationLaneIdentity>, DirectMutationError> {
        let mut lanes = self
            .lanes
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?
            .values()
            .copied()
            .collect::<Vec<_>>();
        lanes.sort_unstable_by_key(|lane| lane.lane_id);
        Ok(lanes)
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct DirectMutationCoordinatorCounters {
    pub lease_attempts: u64,
    pub lease_grants: u64,
    pub locality_fallbacks: u64,
    pub conflict_fallbacks: u64,
    pub records_observed: u64,
    pub records_durable: u64,
}

struct ActiveDirectoryLease {
    lease: DirectMutationLease,
    requester_lane_id: u32,
    reader: AuthorityMutationReader,
    parent_path: String,
    cred: Cred,
    next_apply: u64,
    /// First producer record whose compact persistence proof has not yet been
    /// consumed. Records that cannot own writer persistence are skipped from
    /// their immutable type or the authority's applied disposition.
    next_proof: u64,
    /// WriteDelta records whose authority-side disposition persisted the
    /// materialized payload and therefore created no writer dependency.
    proof_not_required: HashSet<u64>,
    pending_durable: VecDeque<PendingDirectMutationDurability>,
    open_files: HashMap<FileId, AppliedDirectFile>,
    revoked: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct ReadyDirectWriteProof {
    lease: DirectMutationLease,
    sequence: u64,
    body: DirectWriteDeltaBody,
    proof: DirectWriteProofCell,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct PendingDirectMutationDurability {
    sequence: u64,
    file_id: u64,
    owner: u64,
    /// Exact authority-local V sequence assigned when this immutable record
    /// was materialized. D is a continuous prefix, so observing D at or past
    /// this value is sufficient and requires no per-record persistence wait.
    required_durable_sequence: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct AppliedDirectFile {
    dentry: DentryKey,
    path: String,
    owner: u64,
    ofd_id: u64,
    ofd_token: [u8; 32],
    version: u64,
}

#[derive(Debug, Clone)]
pub struct DirectMutationGrantClaim {
    lane: DirectMutationLaneIdentity,
    requester_lane_id: u32,
    parent: FileId,
    parent_path: String,
    cred: Cred,
    gate: legofs_common::serving_transport::gate::ServingGateSnapshot,
    lease_generation: u64,
    directory_incarnation: u64,
    start_sequence: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct PendingDirectoryGrant {
    parent: FileId,
    lane_id: u32,
    lease_generation: u64,
    start_sequence: u64,
}

#[derive(Debug, Default)]
struct DirectoryMembership {
    directory_incarnation: u64,
    active_lanes: HashSet<u32>,
    pending_lanes: HashSet<u32>,
    retirement_in_progress: bool,
    read_barrier_in_progress: bool,
    mutation_barrier_in_progress: bool,
}

struct DirectMutationReadConflictClaim {
    parent: FileId,
    catalog: DirectDirectoryRetireClaim,
    reader_lanes: Vec<DirectMutationLaneIdentity>,
}

pub struct DirectMutationLaneRetireClaim {
    catalog: DirectDirectoryRetireClaim,
    reader_lanes: Vec<DirectMutationLaneIdentity>,
}

pub struct DirectMutationReadBarrier {
    claims: Vec<DirectMutationReadConflictClaim>,
}

pub struct DirectMutationMutationBarrier {
    claims: Vec<DirectMutationReadConflictClaim>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationApplyCreate {
    pub lane_id: u32,
    pub path: String,
    pub cred: Cred,
    pub visible: AuthorityVisibleCreate,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationApplyFileVersion {
    pub lane_id: u32,
    pub lane_generation: u64,
    pub path: String,
    pub cred: Cred,
    pub visible: AuthorityVisibleFileVersion,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationApplyWriterRelease {
    pub lane_id: u32,
    pub path: String,
    pub cred: Cred,
    pub visible: AuthorityVisibleWriterRelease,
    pub owner: u64,
    pub ofd_id: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationApplyUnlink {
    pub lane_id: u32,
    pub path: String,
    pub cred: Cred,
    pub visible: AuthorityVisibleUnlink,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationApplyWriteDelta {
    pub lane_id: u32,
    pub lane_generation: u64,
    pub cred: Cred,
    pub visible: AuthorityVisibleWriteDelta,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectMutationApplyRecord {
    Create(DirectMutationApplyCreate),
    FileVersion(DirectMutationApplyFileVersion),
    WriterRelease(DirectMutationApplyWriterRelease),
    Unlink(DirectMutationApplyUnlink),
    WriteDelta(DirectMutationApplyWriteDelta),
}

impl DirectMutationApplyRecord {
    fn lane_id(&self) -> u32 {
        match self {
            Self::Create(apply) => apply.lane_id,
            Self::FileVersion(apply) => apply.lane_id,
            Self::WriterRelease(apply) => apply.lane_id,
            Self::Unlink(apply) => apply.lane_id,
            Self::WriteDelta(apply) => apply.lane_id,
        }
    }

    fn sequence(&self) -> u64 {
        match self {
            Self::Create(apply) => apply.visible.sequence,
            Self::FileVersion(apply) => apply.visible.sequence,
            Self::WriterRelease(apply) => apply.visible.sequence,
            Self::Unlink(apply) => apply.visible.sequence,
            Self::WriteDelta(apply) => apply.visible.sequence,
        }
    }

    fn file(&self) -> FileId {
        match self {
            Self::Create(apply) => apply.visible.file,
            Self::FileVersion(apply) => apply.visible.body.file,
            Self::WriterRelease(apply) => apply.visible.body.file,
            Self::Unlink(apply) => apply.visible.body.file,
            Self::WriteDelta(apply) => apply.visible.body.file,
        }
    }

    fn owner(&self) -> u64 {
        match self {
            Self::Create(apply) => apply.visible.owner,
            Self::FileVersion(apply) => apply.visible.body.owner,
            Self::WriterRelease(apply) => apply.owner,
            Self::Unlink(apply) => apply.visible.body.owner,
            Self::WriteDelta(apply) => apply.visible.body.owner,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Create(_) => "create",
            Self::FileVersion(_) => "file-version",
            Self::WriterRelease(_) => "writer-release",
            Self::Unlink(_) => "unlink",
            Self::WriteDelta(_) => "write-delta",
        }
    }
}

#[derive(Default)]
struct DirectMutationCoordinatorState {
    by_lane: HashMap<u32, ActiveDirectoryLease>,
    by_parent: HashMap<FileId, DirectoryMembership>,
    pending_by_lane: HashMap<u32, PendingDirectoryGrant>,
    reusable_start_by_lane: HashMap<u32, u64>,
}

pub struct DirectMutationCoordinator {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    authority_id: u32,
    format_generation: u32,
    geometry: DirectMutationGeometry,
    gate: CxlServingGate,
    catalog: DirectDirectoryCatalog,
    reader_registry: Arc<DirectMutationReaderRegistry>,
    next_lease_generation: AtomicU64,
    next_grace_sequence: AtomicU64,
    state: Mutex<DirectMutationCoordinatorState>,
    membership_changed: tokio::sync::Notify,
    lease_attempts: AtomicU64,
    lease_grants: AtomicU64,
    locality_fallbacks: AtomicU64,
    conflict_fallbacks: AtomicU64,
    records_observed: AtomicU64,
    records_durable: AtomicU64,
}

impl DirectMutationCoordinator {
    fn increment_requester_handoff(&self, lane_id: u32) -> Result<(), DirectMutationError> {
        let lane = self
            .layout
            .lane(lane_id)
            .map_err(|_| DirectMutationError::InvalidRange)?;
        loop {
            let current = self
                .mapping
                .load_u64(lane.direct_mutation_handoff_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::InvalidRange)?;
            let next = current
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
            match self
                .mapping
                .compare_exchange_u64(
                    lane.direct_mutation_handoff_offset,
                    current,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .map_err(|_| DirectMutationError::InvalidRange)?
            {
                Ok(_) => return Ok(()),
                Err(_) => continue,
            }
        }
    }

    fn decrement_requester_handoff(&self, lane_id: u32) -> Result<(), DirectMutationError> {
        let lane = self
            .layout
            .lane(lane_id)
            .map_err(|_| DirectMutationError::InvalidRange)?;
        loop {
            let current = self
                .mapping
                .load_u64(lane.direct_mutation_handoff_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::InvalidRange)?;
            let next = current
                .checked_sub(1)
                .ok_or(DirectMutationError::InvalidTransition)?;
            match self
                .mapping
                .compare_exchange_u64(
                    lane.direct_mutation_handoff_offset,
                    current,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .map_err(|_| DirectMutationError::InvalidRange)?
            {
                Ok(_) => return Ok(()),
                Err(_) => continue,
            }
        }
    }

    fn requester_handoff_pending(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let lane = self
            .layout
            .lane(lane_id)
            .map_err(|_| DirectMutationError::InvalidRange)?;
        self.mapping
            .load_u64(lane.direct_mutation_handoff_offset, Ordering::Acquire)
            .map(|count| count != 0)
            .map_err(|_| DirectMutationError::InvalidRange)
    }

    fn unapplied_record<'a>(
        active: &ActiveDirectoryLease,
        lane_id: u32,
        sequence: u64,
        open_file: impl Fn(&FileId) -> Option<&'a AppliedDirectFile>,
    ) -> Result<Option<DirectMutationApplyRecord>, DirectMutationError> {
        let Some(record) = active.reader.visible_record_at(active.lease, sequence)? else {
            return Ok(None);
        };
        let apply = match record.body {
            DirectMutationBody::Create(_) => {
                let visible = active
                    .reader
                    .visible_create_at(active.lease, sequence)?
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if open_file(&visible.file).is_some() {
                    return Err(DirectMutationError::InvalidTransition);
                }
                let name = std::str::from_utf8(&visible.dentry.name)
                    .map_err(|_| DirectMutationError::InvalidBody)?;
                let path = if active.parent_path == "/" {
                    format!("/{name}")
                } else {
                    format!("{}/{name}", active.parent_path.trim_end_matches('/'))
                };
                DirectMutationApplyRecord::Create(DirectMutationApplyCreate {
                    lane_id,
                    path,
                    cred: active.cred.clone(),
                    visible,
                })
            }
            DirectMutationBody::FileVersion(body) => {
                let tracked =
                    open_file(&body.file).ok_or(DirectMutationError::InvalidTransition)?;
                let visible = active
                    .reader
                    .visible_file_version_at(active.lease, sequence, &tracked.dentry)?
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if visible.body.owner != tracked.owner
                    || visible.body.ofd_id != tracked.ofd_id
                    || visible.body.ofd_token != tracked.ofd_token
                    || visible.body.version
                        != tracked
                            .version
                            .checked_add(1)
                            .ok_or(DirectMutationError::Capacity)?
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                DirectMutationApplyRecord::FileVersion(DirectMutationApplyFileVersion {
                    lane_id,
                    lane_generation: active.lease.lane_generation,
                    path: tracked.path.clone(),
                    cred: active.cred.clone(),
                    visible,
                })
            }
            DirectMutationBody::WriterRelease(body) => {
                let tracked =
                    open_file(&body.file).ok_or(DirectMutationError::InvalidTransition)?;
                let visible = active
                    .reader
                    .visible_writer_release_at(
                        active.lease,
                        sequence,
                        &tracked.dentry,
                        body.file,
                        tracked.owner,
                        tracked.ofd_id,
                        tracked.version,
                    )?
                    .ok_or(DirectMutationError::InvalidTransition)?;
                DirectMutationApplyRecord::WriterRelease(DirectMutationApplyWriterRelease {
                    lane_id,
                    path: tracked.path.clone(),
                    cred: active.cred.clone(),
                    visible,
                    owner: tracked.owner,
                    ofd_id: tracked.ofd_id,
                })
            }
            DirectMutationBody::Unlink(_) => {
                let visible = active
                    .reader
                    .visible_unlink_at(active.lease, sequence)?
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if open_file(&visible.body.file).is_some() {
                    return Err(DirectMutationError::InvalidTransition);
                }
                let name = std::str::from_utf8(&visible.dentry.name)
                    .map_err(|_| DirectMutationError::InvalidBody)?;
                let path = if active.parent_path == "/" {
                    format!("/{name}")
                } else {
                    format!("{}/{name}", active.parent_path.trim_end_matches('/'))
                };
                DirectMutationApplyRecord::Unlink(DirectMutationApplyUnlink {
                    lane_id,
                    path,
                    cred: active.cred.clone(),
                    visible,
                })
            }
            DirectMutationBody::WriteDelta(body) => {
                let tracked =
                    open_file(&body.file).ok_or(DirectMutationError::InvalidTransition)?;
                let visible = active
                    .reader
                    .visible_write_delta_at(active.lease, sequence)?
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if visible.body.owner != tracked.owner
                    || visible.body.ofd_id != tracked.ofd_id
                    || visible.body.ofd_token != tracked.ofd_token
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                DirectMutationApplyRecord::WriteDelta(DirectMutationApplyWriteDelta {
                    lane_id,
                    lane_generation: active.lease.lane_generation,
                    cred: active.cred.clone(),
                    visible,
                })
            }
        };
        Ok(Some(apply))
    }

    fn project_applied_record(
        lease: DirectMutationLease,
        open_files: &mut HashMap<FileId, AppliedDirectFile>,
        applied: &DirectMutationApplyRecord,
    ) -> Result<(), DirectMutationError> {
        match applied {
            DirectMutationApplyRecord::Create(create) => {
                let visible = &create.visible;
                if open_files.contains_key(&visible.file) {
                    return Err(DirectMutationError::InvalidTransition);
                }
                let ofd_token =
                    direct_ofd_token(lease, visible.file, visible.owner, visible.ofd_id)?;
                open_files.insert(
                    visible.file,
                    AppliedDirectFile {
                        dentry: visible.dentry.clone(),
                        path: create.path.clone(),
                        owner: visible.owner,
                        ofd_id: visible.ofd_id,
                        ofd_token,
                        version: 1,
                    },
                );
            }
            DirectMutationApplyRecord::FileVersion(version) => {
                let body = version.visible.body;
                let tracked = open_files
                    .get(&body.file)
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if tracked.dentry != version.visible.dentry
                    || tracked.path != version.path
                    || tracked.owner != body.owner
                    || tracked.ofd_id != body.ofd_id
                    || tracked.ofd_token != body.ofd_token
                    || tracked.version.checked_add(1) != Some(body.version)
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                open_files.remove(&body.file);
            }
            DirectMutationApplyRecord::WriterRelease(release) => {
                let body = release.visible.body;
                let tracked = open_files
                    .get(&body.file)
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if tracked.dentry != release.visible.dentry
                    || tracked.path != release.path
                    || tracked.owner != release.owner
                    || tracked.ofd_id != release.ofd_id
                    || tracked.ofd_token != body.ofd_token
                    || tracked.version != body.published_version
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                open_files.remove(&body.file);
            }
            DirectMutationApplyRecord::Unlink(unlink) => {
                if open_files.contains_key(&unlink.visible.body.file)
                    || unlink.visible.dentry.parent != lease.parent
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
            }
            DirectMutationApplyRecord::WriteDelta(write) => {
                let body = write.visible.body;
                let tracked = open_files
                    .get(&body.file)
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if tracked.owner != body.owner
                    || tracked.ofd_id != body.ofd_id
                    || tracked.ofd_token != body.ofd_token
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
            }
        }
        Ok(())
    }

    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
    ) -> Result<Arc<Self>, DirectMutationError> {
        Self::open_with_reader_registry(
            mapping,
            layout,
            authority_id,
            format_generation,
            Arc::new(DirectMutationReaderRegistry::default()),
        )
    }

    pub fn open_with_reader_registry(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
        reader_registry: Arc<DirectMutationReaderRegistry>,
    ) -> Result<Arc<Self>, DirectMutationError> {
        let geometry = DirectMutationGeometry::new(layout)?;
        let gate = CxlServingGate::open(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
        )
        .map_err(|_| DirectMutationError::GateMismatch)?;
        let snapshot = gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        let seed = snapshot
            .publication_generation
            .checked_shl(32)
            .and_then(|value| value.checked_add(1))
            .ok_or(DirectMutationError::Capacity)?;
        Ok(Arc::new(Self {
            catalog: DirectDirectoryCatalog::open(Arc::clone(&mapping), layout)?,
            mapping,
            layout,
            authority_id,
            format_generation,
            geometry,
            gate,
            reader_registry,
            next_lease_generation: AtomicU64::new(seed),
            next_grace_sequence: AtomicU64::new(seed),
            state: Mutex::new(DirectMutationCoordinatorState::default()),
            membership_changed: tokio::sync::Notify::new(),
            lease_attempts: AtomicU64::new(0),
            lease_grants: AtomicU64::new(0),
            locality_fallbacks: AtomicU64::new(0),
            conflict_fallbacks: AtomicU64::new(0),
            records_observed: AtomicU64::new(0),
            records_durable: AtomicU64::new(0),
        }))
    }

    pub fn counters(&self) -> DirectMutationCoordinatorCounters {
        DirectMutationCoordinatorCounters {
            lease_attempts: self.lease_attempts.load(Ordering::Relaxed),
            lease_grants: self.lease_grants.load(Ordering::Relaxed),
            locality_fallbacks: self.locality_fallbacks.load(Ordering::Relaxed),
            conflict_fallbacks: self.conflict_fallbacks.load(Ordering::Relaxed),
            records_observed: self.records_observed.load(Ordering::Relaxed),
            records_durable: self.records_durable.load(Ordering::Relaxed),
        }
    }

    pub const fn authority_id(&self) -> u32 {
        self.authority_id
    }

    pub const fn format_generation(&self) -> u32 {
        self.format_generation
    }

    fn inode_grant_count(&self, lane_id: u32) -> Result<u32, DirectMutationError> {
        let record_capacity = self.geometry.lane(lane_id)?.capacity();
        let file_capacity = record_capacity / DIRECT_MUTATION_RECORDS_PER_FILE;
        u32::try_from(file_capacity)
            .ok()
            .filter(|count| *count != 0)
            .ok_or(DirectMutationError::Capacity)
    }

    pub fn begin_directory_grant(
        &self,
        requester: DirectMutationLaneIdentity,
        parent: FileId,
        parent_path: String,
        cred: Cred,
        allow_existing_participants: bool,
    ) -> Result<Option<DirectMutationGrantClaim>, DirectMutationError> {
        self.lease_attempts.fetch_add(1, Ordering::Relaxed);
        parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        if parent.home_authority != self.authority_id
            || parent_path.is_empty()
            || !parent_path.starts_with('/')
            || requester.lane_id >= self.layout.client_lane_count()
        {
            self.locality_fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let gate = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate.state != ServingGateState::Serving
            || gate.authority_id != self.authority_id
            || gate.format_generation != self.format_generation
            || gate.layout_digest != self.layout.layout_digest()
        {
            return Err(DirectMutationError::GateMismatch);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if state.by_lane.values().any(|active| {
            !active.revoked
                && active.requester_lane_id == requester.lane_id
                && active.lease.session_generation == requester.session_generation
                && active.lease.lane_generation == requester.lane_generation
                && active.lease.parent == parent
        }) {
            self.conflict_fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        // The production locality fast path has exactly one producer per
        // directory.  A second initiator must be ordered by the authority's
        // CXL SQ/CQ path; it must not become another direct producer merely
        // because the platform ISA defines shared-memory atomics.  Admission
        // is checked while holding the coordinator mutex so two concurrent
        // grant requests cannot both observe an empty membership.
        if !allow_existing_participants
            && state.by_parent.get(&parent).is_some_and(|membership| {
                !membership.active_lanes.is_empty() || !membership.pending_lanes.is_empty()
            })
        {
            self.conflict_fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        if state.by_parent.get(&parent).is_some_and(|membership| {
            membership.retirement_in_progress
                || membership.read_barrier_in_progress
                || membership.mutation_barrier_in_progress
        }) {
            // A concurrent authority operation owns a finite membership
            // transition. It is neither invalid state nor failed locality.
            // Reserve no arena/inode while the original SQE awaits that owner.
            return Err(DirectMutationError::MembershipChanging);
        }
        let mutation_lane_id = std::iter::once(requester.lane_id)
            .chain(0..self.geometry.lane_count)
            .find(|lane_id| {
                !state.by_lane.contains_key(lane_id) && !state.pending_by_lane.contains_key(lane_id)
            })
            .ok_or(DirectMutationError::Capacity)?;
        let lane = DirectMutationLaneIdentity {
            lane_id: mutation_lane_id,
            session_generation: requester.session_generation,
            lane_generation: requester.lane_generation,
        };
        let lease_generation = self.next_lease_generation.fetch_add(1, Ordering::Relaxed);
        if lease_generation == 0 || lease_generation == u64::MAX {
            return Err(DirectMutationError::Capacity);
        }
        let start_sequence = state
            .reusable_start_by_lane
            .get(&lane.lane_id)
            .copied()
            .unwrap_or(0);
        let pending = PendingDirectoryGrant {
            parent,
            lane_id: lane.lane_id,
            lease_generation,
            start_sequence,
        };
        let membership = state
            .by_parent
            .entry(parent)
            .or_insert_with(|| DirectoryMembership {
                directory_incarnation: lease_generation,
                ..DirectoryMembership::default()
            });
        if membership.directory_incarnation == 0
            || membership.retirement_in_progress
            || membership.read_barrier_in_progress
            || membership.mutation_barrier_in_progress
            || membership.active_lanes.contains(&lane.lane_id)
            || !membership.pending_lanes.insert(lane.lane_id)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let directory_incarnation = membership.directory_incarnation;
        state.pending_by_lane.insert(lane.lane_id, pending);
        Ok(Some(DirectMutationGrantClaim {
            lane,
            requester_lane_id: requester.lane_id,
            parent,
            parent_path,
            cred,
            gate,
            lease_generation,
            directory_incarnation,
            start_sequence,
        }))
    }

    fn directory_membership_changing(&self, parent: FileId) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        Ok(state.by_parent.get(&parent).is_some_and(|membership| {
            membership.retirement_in_progress
                || membership.read_barrier_in_progress
                || membership.mutation_barrier_in_progress
        }))
    }

    pub fn cancel_directory_grant(
        &self,
        claim: &DirectMutationGrantClaim,
    ) -> Result<(), DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let expected = PendingDirectoryGrant {
            parent: claim.parent,
            lane_id: claim.lane.lane_id,
            lease_generation: claim.lease_generation,
            start_sequence: claim.start_sequence,
        };
        if state.pending_by_lane.get(&claim.lane.lane_id) != Some(&expected) {
            return Err(DirectMutationError::InvalidTransition);
        }
        state.pending_by_lane.remove(&claim.lane.lane_id);
        let membership = state
            .by_parent
            .get_mut(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if membership.directory_incarnation != claim.directory_incarnation
            || !membership.pending_lanes.remove(&claim.lane.lane_id)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        if membership.active_lanes.is_empty() && membership.pending_lanes.is_empty() {
            state.by_parent.remove(&claim.parent);
        }
        self.membership_changed.notify_waiters();
        Ok(())
    }

    pub fn finish_directory_grant(
        &self,
        claim: DirectMutationGrantClaim,
        inode_start: u64,
        inode_count: u32,
    ) -> Result<DirectMutationLease, DirectMutationError> {
        if inode_start == 0 || inode_count == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let gate = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate != claim.gate || gate.state != ServingGateState::Serving {
            return Err(DirectMutationError::GateMismatch);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let expected = PendingDirectoryGrant {
            parent: claim.parent,
            lane_id: claim.lane.lane_id,
            lease_generation: claim.lease_generation,
            start_sequence: claim.start_sequence,
        };
        if state.pending_by_lane.get(&claim.lane.lane_id) != Some(&expected)
            || state.by_lane.contains_key(&claim.lane.lane_id)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let membership = state
            .by_parent
            .get(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if membership.directory_incarnation != claim.directory_incarnation
            || membership.retirement_in_progress
            || membership.read_barrier_in_progress
            || membership.mutation_barrier_in_progress
            || !membership.pending_lanes.contains(&claim.lane.lane_id)
            || membership.active_lanes.contains(&claim.lane.lane_id)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        if state
            .reusable_start_by_lane
            .get(&claim.lane.lane_id)
            .copied()
            .unwrap_or(0)
            != claim.start_sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let geometry = self.geometry.lane(claim.lane.lane_id)?;
        let grace_sequence = self.next_grace_sequence.fetch_add(1, Ordering::Relaxed);
        if grace_sequence == 0 || grace_sequence == u64::MAX {
            return Err(DirectMutationError::Capacity);
        }
        let lease = DirectMutationLease {
            authority_id: self.authority_id,
            format_generation: self.format_generation,
            layout_digest: self.layout.layout_digest(),
            gate_publication_generation: gate.publication_generation,
            serving_incarnation: gate.serving_incarnation,
            session_generation: claim.lane.session_generation,
            lane_generation: claim.lane.lane_generation,
            lane_id: claim.lane.lane_id,
            parent: claim.parent,
            directory_incarnation: claim.directory_incarnation,
            lease_generation: claim.lease_generation,
            shard_mask: u64::MAX,
            region: geometry.lane,
            records: geometry.records,
            markers: geometry.markers,
            metadata: geometry.metadata,
            layouts: geometry.layouts,
            inode_start,
            inode_count,
            inode_home_generation: self.format_generation,
            start_sequence: claim.start_sequence,
        };
        if let Err(error) = self.catalog.publish_lease(lease, grace_sequence) {
            if error == DirectMutationError::MembershipChanging {
                // publish_lease reports this only while scanning the catalog,
                // before initializing or publishing this lane. Another closed
                // directory can occupy the same probe chain. The failed claim
                // has no publishing actor left; retaining it would make every
                // future barrier wait forever for a fixed pending reservation.
                drop(state);
                self.cancel_directory_grant(&claim)?;
                eprintln!("LEGOFS_DIRECT_MUTATION_GRANT_CANCELLED lane={} parent={} lease_generation={} reason=catalog-membership-changing",
                    claim.lane.lane_id, claim.parent.local_ino, claim.lease_generation);
            }
            return Err(error);
        }
        let reader = AuthorityMutationReader::open(
            Arc::clone(&self.mapping),
            self.layout,
            claim.lane.lane_id,
        )?;
        state.pending_by_lane.remove(&claim.lane.lane_id);
        state.reusable_start_by_lane.remove(&claim.lane.lane_id);
        let membership = state
            .by_parent
            .get_mut(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.pending_lanes.remove(&claim.lane.lane_id)
            || !membership.active_lanes.insert(claim.lane.lane_id)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        state.by_lane.insert(
            claim.lane.lane_id,
            ActiveDirectoryLease {
                lease,
                requester_lane_id: claim.requester_lane_id,
                reader,
                parent_path: claim.parent_path,
                cred: claim.cred,
                next_apply: lease.start_sequence,
                next_proof: lease.start_sequence,
                proof_not_required: HashSet::new(),
                pending_durable: VecDeque::new(),
                open_files: HashMap::new(),
                revoked: false,
            },
        );
        self.lease_grants.fetch_add(1, Ordering::Relaxed);
        self.membership_changed.notify_waiters();
        Ok(lease)
    }

    pub fn lease_for_lane(&self, lane_id: u32) -> Option<DirectMutationLease> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.by_lane.get(&lane_id).map(|active| active.lease))
    }

    pub fn lease_for_requester_parent(
        &self,
        requester: DirectMutationLaneIdentity,
        parent: FileId,
    ) -> Option<DirectMutationLease> {
        self.state.lock().ok().and_then(|state| {
            state.by_lane.values().find_map(|active| {
                (!active.revoked
                    && active.requester_lane_id == requester.lane_id
                    && active.lease.session_generation == requester.session_generation
                    && active.lease.lane_generation == requester.lane_generation
                    && active.lease.parent == parent)
                    .then_some(active.lease)
            })
        })
    }

    fn stable_lease_for_requester_parent(
        &self,
        requester: DirectMutationLaneIdentity,
        parent: FileId,
    ) -> Result<Option<DirectMutationLease>, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lease = state.by_lane.values().find_map(|active| {
            let stable = state
                .by_parent
                .get(&active.lease.parent)
                .is_some_and(|membership| {
                    !membership.retirement_in_progress
                        && !membership.read_barrier_in_progress
                        && !membership.mutation_barrier_in_progress
                });
            (!active.revoked
                && stable
                && active.requester_lane_id == requester.lane_id
                && active.lease.session_generation == requester.session_generation
                && active.lease.lane_generation == requester.lane_generation
                && active.lease.parent == parent)
                .then_some(active.lease)
        });
        Ok(lease)
    }

    pub fn next_visible(
        &self,
        lane_id: u32,
    ) -> Result<Option<DirectMutationRecord>, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let record = active.reader.next_visible()?;
        if record.is_some() {
            self.records_observed.fetch_add(1, Ordering::Relaxed);
        }
        Ok(record)
    }

    pub fn active_lane_ids(&self) -> Vec<u32> {
        self.state
            .lock()
            .map(|state| state.by_lane.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Return empty published lanes in deterministic reassignment order.
    /// Prefer the requester's own oldest arena so a bounded per-session
    /// working set cannot consume the authority-wide pool indefinitely.
    /// Final eligibility is revalidated under the lane apply and catalog
    /// retirement claims; this snapshot never authorizes reuse by itself.
    fn idle_reassignment_candidates(
        &self,
        requester: DirectMutationLaneIdentity,
    ) -> Result<Vec<u32>, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let mut candidates = Vec::new();
        for (lane_id, active) in &state.by_lane {
            if active.revoked || !active.open_files.is_empty() {
                continue;
            }
            if self.requester_handoff_pending(active.requester_lane_id)? {
                continue;
            }
            let cursors = active.reader.cursor_snapshot()?;
            // A published catalog lease may still be in its grant CQ: the
            // client has not installed it or had an opportunity to advance
            // V. V=A=D and an empty OFD map are therefore insufficient for
            // reclaiming a virgin generation. Once at least one record has
            // crossed V, the ordinary A/D and empty-runtime proofs below can
            // establish that the generation really became idle.
            if cursors.visible == active.lease.start_sequence {
                continue;
            }
            if !active.pending_durable.is_empty()
                || cursors.visible != cursors.applied
                || cursors.applied != active.next_apply
                || !cursors.is_dependency_closed()
            {
                continue;
            }
            candidates.push((
                active.requester_lane_id != requester.lane_id
                    || active.lease.session_generation != requester.session_generation
                    || active.lease.lane_generation != requester.lane_generation,
                active.lease.lease_generation,
                *lane_id,
            ));
        }
        candidates.sort_unstable();
        Ok(candidates
            .into_iter()
            .map(|(_, _, lane_id)| lane_id)
            .collect())
    }

    /// Lanes that can still accept a client publication. Revoked lanes stay
    /// in `active_lane_ids` until their durable dependency and reuse proofs
    /// close, but their catalog membership is already unpublished and no
    /// conforming writer can advance V. The background drainer must not poll
    /// those immutable prefixes.
    pub(crate) fn publication_lane_ids(&self) -> Vec<u32> {
        self.state
            .lock()
            .map(|state| {
                state
                    .by_lane
                    .iter()
                    .filter_map(|(lane_id, active)| (!active.revoked).then_some(*lane_id))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Catalog-detached lanes retain their immutable A>D suffix until the
    /// authority's real durable prefix closes it. They are unavailable to
    /// writers and to the free-lane allocator, but remain addressable by the
    /// durability observer so physical reuse never depends on a timeout.
    fn revoked_lane_ids(&self) -> Vec<u32> {
        self.state
            .lock()
            .map(|state| {
                state
                    .by_lane
                    .iter()
                    .filter_map(|(lane_id, active)| active.revoked.then_some(*lane_id))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn conflicting_parents(&self, paths: &[&str], file_ids: &[u64]) -> Vec<FileId> {
        let Ok(state) = self.state.lock() else {
            return Vec::new();
        };
        let mut parents = state
            .by_lane
            .values()
            .filter_map(|active| {
                let path_conflict = paths.iter().any(|path| {
                    let normalized = if *path == "/" {
                        "/"
                    } else {
                        path.trim_end_matches('/')
                    };
                    let parent = normalized.rfind('/').map(|split| {
                        if split == 0 {
                            "/"
                        } else {
                            &normalized[..split]
                        }
                    });
                    active.parent_path == normalized
                        || parent.is_some_and(|parent| active.parent_path == parent)
                });
                let inode_end = active
                    .lease
                    .inode_start
                    .checked_add(u64::from(active.lease.inode_count));
                let file_conflict = file_ids.iter().any(|file_id| {
                    inode_end
                        .is_some_and(|end| *file_id >= active.lease.inode_start && *file_id < end)
                        || active
                            .open_files
                            .keys()
                            .any(|file| file.local_ino == *file_id)
                });
                (!active.revoked && (path_conflict || file_conflict)).then_some(active.lease.parent)
            })
            .collect::<Vec<_>>();
        parents.sort_unstable_by_key(|parent| {
            (
                parent.home_authority,
                parent.home_generation,
                parent.local_ino,
            )
        });
        parents.dedup();
        parents
    }

    fn begin_read_conflict(
        &self,
        parent: FileId,
    ) -> Result<Option<DirectMutationReadConflictClaim>, DirectMutationError> {
        self.begin_catalog_conflict(parent, false)
    }

    fn begin_catalog_conflict(
        &self,
        parent: FileId,
        mutation: bool,
    ) -> Result<Option<DirectMutationReadConflictClaim>, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let Some(membership) = state.by_parent.get(&parent) else {
            return Ok(None);
        };
        if membership.retirement_in_progress
            || membership.read_barrier_in_progress
            || membership.mutation_barrier_in_progress
            || !membership.pending_lanes.is_empty()
            || membership.active_lanes.is_empty()
        {
            return Err(DirectMutationError::MembershipChanging);
        }
        let lane_id = *membership
            .active_lanes
            .iter()
            .min()
            .ok_or(DirectMutationError::InvalidTransition)?;
        let lease = state
            .by_lane
            .get(&lane_id)
            .map(|active| active.lease)
            .ok_or(DirectMutationError::InvalidTransition)?;
        // Admission is synchronous and bounded. Keep membership locked until
        // the catalog claim exists, so a rejected collision changes no state.
        // Setting/clearing a provisional flag and notifying on failure wakes
        // our own pre-registered waiter forever while the real owner is odd.
        let catalog = self.catalog.begin_retire_lease(lease)?;
        let membership = state
            .by_parent
            .get_mut(&parent)
            .expect("checked membership");
        if mutation {
            membership.mutation_barrier_in_progress = true;
        } else {
            membership.read_barrier_in_progress = true;
        }
        drop(state);
        Ok(Some(DirectMutationReadConflictClaim {
            parent,
            catalog,
            reader_lanes: self.reader_registry.capture()?,
        }))
    }

    fn read_conflict_tickets_idle(
        &self,
        claim: &DirectMutationReadConflictClaim,
    ) -> Result<bool, DirectMutationError> {
        self.catalog.retire_claim_tickets_idle(&claim.catalog)
    }

    fn finish_read_conflict(
        &self,
        claim: DirectMutationReadConflictClaim,
    ) -> Result<(), DirectMutationError> {
        self.catalog.abort_retire_lease(claim.catalog)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let membership = state
            .by_parent
            .get_mut(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.read_barrier_in_progress
            || membership.retirement_in_progress
            || membership.mutation_barrier_in_progress
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        membership.read_barrier_in_progress = false;
        self.membership_changed.notify_waiters();
        Ok(())
    }

    fn begin_mutation_conflict(
        &self,
        parent: FileId,
    ) -> Result<Option<DirectMutationReadConflictClaim>, DirectMutationError> {
        self.begin_catalog_conflict(parent, true)
    }

    fn mutation_conflict_can_revoke(
        &self,
        claim: &DirectMutationReadConflictClaim,
    ) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let mut blockers = Vec::new();
        for lane_id in claim.catalog.member_lane_ids() {
            let Some(active) = state.by_lane.get(lane_id) else {
                continue;
            };
            let virgin = active.reader.cursor_snapshot()?.visible == active.lease.start_sequence;
            let handoff_pending = self.requester_handoff_pending(active.requester_lane_id)?;
            if active.revoked || !active.open_files.is_empty() || virgin || handoff_pending {
                blockers.push((
                    *lane_id,
                    active.revoked,
                    virgin,
                    handoff_pending,
                    active.open_files.len(),
                    active.next_apply,
                    active.pending_durable.len(),
                ));
            }
        }
        if blockers.is_empty()
            && claim
                .catalog
                .member_lane_ids()
                .iter()
                .all(|lane_id| state.by_lane.contains_key(lane_id))
        {
            return Ok(true);
        }
        if let Some(occurrence) = sampled_failure_occurrence(&DIRECT_MUTATION_LIVE_OFD_CONFLICTS) {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_FALLBACK stage=live-ofd-conflict authority={} parent={} occurrence={} members={:?} blockers={:?}",
                self.authority_id,
                claim.parent.local_ino,
                occurrence,
                claim.catalog.member_lane_ids(),
                blockers,
            );
        }
        Ok(false)
    }

    fn abort_mutation_conflict(
        &self,
        claim: DirectMutationReadConflictClaim,
    ) -> Result<(), DirectMutationError> {
        self.catalog.abort_retire_lease(claim.catalog)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let membership = state
            .by_parent
            .get_mut(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.mutation_barrier_in_progress
            || membership.retirement_in_progress
            || membership.read_barrier_in_progress
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        membership.mutation_barrier_in_progress = false;
        self.membership_changed.notify_waiters();
        Ok(())
    }

    fn finish_mutation_conflict(
        &self,
        claim: DirectMutationReadConflictClaim,
    ) -> Result<(), DirectMutationError> {
        let lane_ids = self.catalog.finish_retire_membership(claim.catalog)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let membership = state
            .by_parent
            .get(&claim.parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.mutation_barrier_in_progress
            || membership.retirement_in_progress
            || membership.read_barrier_in_progress
            || membership.active_lanes.len() != lane_ids.len()
            || lane_ids
                .iter()
                .any(|lane_id| !membership.active_lanes.contains(lane_id))
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        for lane_id in lane_ids {
            let active = state
                .by_lane
                .get_mut(&lane_id)
                .ok_or(DirectMutationError::InvalidTransition)?;
            if active.revoked || !active.open_files.is_empty() {
                return Err(DirectMutationError::InvalidTransition);
            }
            active.revoked = true;
        }
        state.by_parent.remove(&claim.parent);
        self.membership_changed.notify_waiters();
        Ok(())
    }

    pub fn next_unapplied(
        &self,
        lane_id: u32,
    ) -> Result<Option<DirectMutationApplyRecord>, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let gate_before = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        active.lease.validate_runtime(
            gate_before,
            active.lease.lane_id,
            active.lease.session_generation,
            active.lease.lane_generation,
        )?;
        let Some(apply) = Self::unapplied_record(active, lane_id, active.next_apply, |file| {
            active.open_files.get(file)
        })?
        else {
            return Ok(None);
        };
        let gate_after = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate_after != gate_before {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.records_observed.fetch_add(1, Ordering::Relaxed);
        Ok(Some(apply))
    }

    /// Return a validated visible prefix that contains at least one terminal
    /// file record. A prefix containing only still-open creates stays in the
    /// runtime overlay: applying it immediately would recreate the old
    /// per-file authority command in background form and prevent grouping.
    ///
    /// The returned records remain unapplied. The caller must materialize the
    /// complete batch and then call `mark_applied` in original lane order.
    pub fn ready_unapplied_batch(
        &self,
        lane_id: u32,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        self.unapplied_batch(lane_id, true, DIRECT_MUTATION_APPLY_BATCH)
    }

    fn captured_unapplied_batch(
        &self,
        lane_id: u32,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        self.unapplied_batch(lane_id, false, DIRECT_MUTATION_APPLY_BATCH)
    }

    // Cursor-only scheduling hint. The typed resolver still revalidates the
    // entire selected prefix while the caller owns this physical lane.
    fn background_scan_limit(
        &self,
        lane_id: u32,
        remaining: usize,
    ) -> Result<usize, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let visible = active.reader.cursor_snapshot()?.visible;
        let pending = visible
            .checked_sub(active.next_apply)
            .ok_or(DirectMutationError::InvalidTransition)?;
        Ok(pending.min(remaining as u64) as usize)
    }

    fn background_unapplied_batch(
        &self,
        lane_id: u32,
        limit: usize,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        // A scheduling quota must not redefine the create-only readiness
        // threshold. Only a terminal or a full published batch enables it.
        self.unapplied_batch_with_threshold(lane_id, true, limit, DIRECT_MUTATION_APPLY_BATCH)
    }

    fn visible_cut(&self, lane_id: u32) -> Result<u64, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        Ok(active.reader.cursor_snapshot()?.visible)
    }

    fn exact_record_applied(
        &self,
        dependency: DirectOfdCreateDependency,
    ) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&dependency.lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if active.lease.lease_generation != dependency.lease_generation
            || dependency.record_sequence < active.lease.start_sequence
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let cursors = active.reader.cursor_snapshot()?;
        if cursors.visible <= dependency.record_sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(cursors.applied > dependency.record_sequence
            && active.next_apply > dependency.record_sequence)
    }

    fn unapplied_batch(
        &self,
        lane_id: u32,
        require_terminal: bool,
        limit: usize,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        self.unapplied_batch_with_threshold(lane_id, require_terminal, limit, limit)
    }

    fn unapplied_batch_with_threshold(
        &self,
        lane_id: u32,
        require_terminal: bool,
        limit: usize,
        create_only_threshold: usize,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let gate_before = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        active.lease.validate_runtime(
            gate_before,
            active.lease.lane_id,
            active.lease.session_generation,
            active.lease.lane_generation,
        )?;
        let snapshot = active.reader.cursor_snapshot().map_err(|error| {
            eprintln!("LEGOFS_DIRECT_MUTATION_SCAN_FAILED stage=cursor lane={} next_apply={} revoked={} error={}", lane_id, active.next_apply, active.revoked, error);
            error
        })?;
        let mut sequence = active.next_apply;
        // Project only this batch's touched files, with read-through to the
        // authority map. A tombstone in touched prevents resurrecting a
        // terminal file from the base map. Work and memory are O(limit),
        // independent of the number of open files or lane capacity.
        let mut open_files = HashMap::new();
        let mut touched = HashSet::new();
        let mut records = Vec::new();
        let mut has_terminal = false;
        while sequence < snapshot.visible && records.len() < limit {
            let Some(record) = Self::unapplied_record(active, lane_id, sequence, |file| {
                if touched.contains(file) {
                    open_files.get(file)
                } else {
                    active.open_files.get(file)
                }
            }).map_err(|error| {
                if error != DirectMutationError::SnapshotChanging {
                    eprintln!("LEGOFS_DIRECT_MUTATION_SCAN_FAILED stage=record lane={} sequence={} visible={} applied={} durable={} retired={} open_files={} projected={} error={}", lane_id, sequence, snapshot.visible, snapshot.applied, snapshot.durable, snapshot.retired, active.open_files.len(), records.len(), error);
                }
                error
            })?
            else {
                eprintln!("LEGOFS_DIRECT_MUTATION_SCAN_FAILED stage=missing-record lane={} sequence={} captured_visible={}", lane_id, sequence, snapshot.visible);
                return Err(DirectMutationError::InvalidTransition);
            };
            has_terminal |= !matches!(record, DirectMutationApplyRecord::Create(_));
            let file = record.file();
            if touched.insert(file) {
                if let Some(tracked) = active.open_files.get(&file) {
                    open_files.insert(file, tracked.clone());
                }
            }
            Self::project_applied_record(active.lease, &mut open_files, &record).map_err(|error| {
                eprintln!("LEGOFS_DIRECT_MUTATION_SCAN_FAILED stage=projection lane={} sequence={} kind={} error={}", lane_id, sequence, record.kind(), error);
                error
            })?;
            records.push(record);
            sequence = sequence
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
        }
        let gate_after = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate_after != gate_before {
            return Err(DirectMutationError::InvalidTransition);
        }
        // A full create-only batch must progress: its terminal records may
        // lie beyond the bound. A short open suffix can await close/sync.
        if require_terminal
            && !has_terminal
            && snapshot.visible - active.next_apply < create_only_threshold as u64
        {
            return Ok(Vec::new());
        }
        self.records_observed
            .fetch_add(records.len() as u64, Ordering::Relaxed);
        Ok(records)
    }

    pub fn mark_applied(
        &self,
        applied: &DirectMutationApplyRecord,
        required_durable_sequence: u64,
    ) -> Result<(), DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let lane_id = applied.lane_id();
        let sequence = applied.sequence();
        let file = applied.file();
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if sequence != active.next_apply || file.local_ino == 0 || required_durable_sequence == 0 {
            return Err(DirectMutationError::InvalidTransition);
        }
        Self::project_applied_record(active.lease, &mut active.open_files, applied)?;
        active.next_apply = active
            .next_apply
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        active
            .pending_durable
            .push_back(PendingDirectMutationDurability {
                sequence,
                file_id: file.local_ino,
                owner: applied.owner(),
                required_durable_sequence,
            });
        // Publish the authority-owned apply cursor only after every record,
        // marker and after-image read plus the corresponding volatile state
        // transition has completed. This cursor is a coherence handoff to
        // the writer; it is deliberately not a durability acknowledgement.
        active.reader.mark_applied(sequence)?;
        Ok(())
    }

    fn pending_durability(&self, lane_id: u32) -> Option<PendingDirectMutationDurability> {
        self.state.lock().ok().and_then(|state| {
            state
                .by_lane
                .get(&lane_id)
                .and_then(|active| active.pending_durable.front().copied())
        })
    }

    /// Return the next compact writer proof only after both producer P and
    /// authority A cover its record. The cursor skips records that cannot own
    /// a writer-host dependency, preserving one monotonic per-lane scan.
    fn next_ready_write_proof(
        &self,
        lane_id: u32,
    ) -> Result<Option<ReadyDirectWriteProof>, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let persisted = active.reader.persisted_cursor()?;
        while active.next_proof < active.next_apply {
            let sequence = active.next_proof;
            let record = active
                .reader
                .visible_record_at(active.lease, sequence)?
                .ok_or(DirectMutationError::InvalidTransition)?;
            match record.body {
                DirectMutationBody::WriteDelta(body) if !body.writer_persisted => {
                    if active.proof_not_required.remove(&sequence) {
                        active.next_proof = active
                            .next_proof
                            .checked_add(1)
                            .ok_or(DirectMutationError::Capacity)?;
                        continue;
                    }
                    // P is evidence only for a write whose authority outcome
                    // selected writer-host persistence. Namespace records,
                    // writer-before-V writes and authority/COW writes do not
                    // acquire meaning from this producer-owned cursor.
                    if persisted <= sequence {
                        return Ok(None);
                    }
                    let proof = active
                        .reader
                        .write_proof_at(sequence)?
                        .ok_or(DirectMutationError::InvalidTransition)?;
                    return Ok(Some(ReadyDirectWriteProof {
                        lease: active.lease,
                        sequence,
                        body,
                        proof,
                    }));
                }
                _ => {
                    active.next_proof = active
                        .next_proof
                        .checked_add(1)
                        .ok_or(DirectMutationError::Capacity)?;
                }
            }
        }
        Ok(None)
    }

    fn mark_write_proof_not_required(
        &self,
        lane_id: u32,
        sequence: u64,
    ) -> Result<(), DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if sequence < active.next_apply
            || sequence
                >= active
                    .next_apply
                    .saturating_add(DIRECT_MUTATION_APPLY_BATCH as u64)
            || !matches!(
                active
                    .reader
                    .visible_record_at(active.lease, sequence)?
                    .ok_or(DirectMutationError::InvalidTransition)?
                    .body,
                DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                    writer_persisted: false,
                    ..
                })
            )
            || !active.proof_not_required.insert(sequence)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(())
    }

    fn publish_write_disposition(
        &self,
        lane_id: u32,
        sequence: u64,
        writer_proof_required: bool,
    ) -> Result<(), DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if sequence < active.next_apply
            || sequence
                >= active
                    .next_apply
                    .saturating_add(DIRECT_MUTATION_APPLY_BATCH as u64)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        active.reader.publish_write_disposition(
            sequence,
            if writer_proof_required {
                DirectWriteDisposition::WriterProofRequired
            } else {
                DirectWriteDisposition::ProofNotRequired
            },
        )
    }

    fn mark_write_proof_consumed(
        &self,
        lane_id: u32,
        sequence: u64,
    ) -> Result<(), DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if active.next_proof != sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        active.next_proof = sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        Ok(())
    }

    fn pending_durable_target(&self, lane_id: u32) -> Option<u64> {
        self.state.lock().ok().and_then(|state| {
            state
                .by_lane
                .get(&lane_id)
                .and_then(|active| active.pending_durable.back())
                .map(|pending| pending.required_durable_sequence)
        })
    }

    /// Public diagnostics preserve the original `(sequence, file, owner)` shape;
    /// the authority-local V target remains private protocol state.
    pub fn pending_durable(&self, lane_id: u32) -> Option<(u64, u64, u64)> {
        self.pending_durability(lane_id)
            .map(|pending| (pending.sequence, pending.file_id, pending.owner))
    }

    pub fn pending_durable_cut_for_file(&self, file_id: u64) -> Option<(u32, u64)> {
        let state = self.state.lock().ok()?;
        state.by_lane.iter().find_map(|(lane_id, active)| {
            active
                .pending_durable
                .iter()
                .filter_map(|pending| (pending.file_id == file_id).then_some(pending.sequence))
                .max()
                .map(|sequence| (*lane_id, sequence))
        })
    }

    pub fn active_lane_ids_for_requester(&self, requester: DirectMutationLaneIdentity) -> Vec<u32> {
        self.state
            .lock()
            .map(|state| {
                state
                    .by_lane
                    .iter()
                    .filter_map(|(lane_id, active)| {
                        (active.requester_lane_id == requester.lane_id
                            && active.lease.session_generation == requester.session_generation
                            && active.lease.lane_generation == requester.lane_generation)
                            .then_some(*lane_id)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn lane_owner_closed(&self, lane_id: u32, owner: u64) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        Ok(active.open_files.is_empty()
            && active
                .pending_durable
                .iter()
                .all(|pending| pending.owner == owner))
    }

    /// Forget the provisional direct-create pin only after the ordinary CXL
    /// command path has durably published the file payload and closed that
    /// exact OFD.  This is a runtime handoff, not a second namespace update:
    /// the command is ordered after `drain_visible_prefixes`, and the lane,
    /// file, path, owner, OFD and lease-derived token must all still match.
    pub fn complete_generic_close_handoff(
        &self,
        requester: DirectMutationLaneIdentity,
        path: &str,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        self.complete_generic_close_handoff_inner(requester, Some(path), file_id, owner, ofd_id)
    }

    /// Complete the same handoff for a path-independent batched close. The
    /// authority has already closed the exact FileId/OFD pair, so the stable
    /// identity is sufficient and avoids reconstructing a path that was
    /// deliberately omitted from the batch wire format.
    pub fn complete_generic_close_handoff_by_identity(
        &self,
        requester: DirectMutationLaneIdentity,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        self.complete_generic_close_handoff_inner(requester, None, file_id, owner, ofd_id)
    }

    fn complete_generic_close_handoff_inner(
        &self,
        requester: DirectMutationLaneIdentity,
        path: Option<&str>,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let file = FileId {
            home_authority: self.authority_id,
            home_generation: self.format_generation,
            local_ino: file_id,
        };
        let mut candidates = state.by_lane.iter().filter_map(|(lane_id, active)| {
            (active.requester_lane_id == requester.lane_id
                && active.lease.session_generation == requester.session_generation
                && active.lease.lane_generation == requester.lane_generation
                && active
                    .open_files
                    .get(&file)
                    .is_some_and(|tracked| tracked.owner == owner && tracked.ofd_id == ofd_id))
            .then_some(*lane_id)
        });
        let Some(lane_id) = candidates.next() else {
            return Ok(false);
        };
        if candidates.next().is_some() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidTransition)?;
        let Some(tracked) = active.open_files.get(&file) else {
            return Ok(false);
        };
        let expected_token = direct_ofd_token(active.lease, file, owner, ofd_id)?;
        if path.is_some_and(|path| tracked.path != path)
            || tracked.owner != owner
            || tracked.ofd_id != ofd_id
            || tracked.ofd_token != expected_token
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        active.open_files.remove(&file);
        Ok(true)
    }

    pub fn begin_lane_retirement(
        &self,
        lane_id: u32,
    ) -> Result<Option<DirectMutationLaneRetireClaim>, DirectMutationError> {
        let lease = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DirectMutationError::InvalidTransition)?;
            let active = state
                .by_lane
                .get(&lane_id)
                .ok_or(DirectMutationError::InvalidIdentity)?;
            if active.revoked {
                // Logical handoff is already complete. The generation stays
                // addressable only so its immutable P/D suffix can close.
                return Ok(None);
            }
            if !active.open_files.is_empty() {
                return Ok(None);
            }
            if self.requester_handoff_pending(active.requester_lane_id)? {
                eprintln!(
                    "LEGOFS_DIRECT_MUTATION_ROLLOVER_PENDING stage=grant-handoff lane={} requester_lane={}",
                    lane_id, active.requester_lane_id,
                );
                return Ok(None);
            }
            let lease = active.lease;
            let membership = state
                .by_parent
                .get_mut(&lease.parent)
                .ok_or(DirectMutationError::InvalidTransition)?;
            if membership.retirement_in_progress
                || membership.read_barrier_in_progress
                || membership.mutation_barrier_in_progress
                || !membership.pending_lanes.is_empty()
            {
                return Ok(None);
            }
            membership.retirement_in_progress = true;
            lease
        };
        match self.catalog.begin_retire_lease(lease) {
            Ok(catalog) => Ok(Some(DirectMutationLaneRetireClaim {
                catalog,
                reader_lanes: self.reader_registry.capture()?,
            })),
            Err(error) => {
                let mut state = self
                    .state
                    .lock()
                    .map_err(|_| DirectMutationError::InvalidTransition)?;
                let membership = state
                    .by_parent
                    .get_mut(&lease.parent)
                    .ok_or(DirectMutationError::InvalidTransition)?;
                if membership.directory_incarnation != lease.directory_incarnation
                    || !membership.retirement_in_progress
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                membership.retirement_in_progress = false;
                self.membership_changed.notify_waiters();
                if matches!(
                    error,
                    DirectMutationError::MembershipChanging
                        | DirectMutationError::InvalidTransition
                ) {
                    // No catalog claim was acquired: another membership owns
                    // the colliding probe chain, won the primary CAS, or the
                    // bounded scan crossed a concurrent catalog publication.
                    // Drop this local reservation and observe state again. A
                    // caller must not turn this live state into EPROTO.
                    if let Some(occurrence) =
                        sampled_failure_occurrence(&DIRECT_MUTATION_CATALOG_RETIRE_WAITS)
                    {
                        eprintln!("LEGOFS_DIRECT_MUTATION_RETIRE_PENDING lane={} lease_generation={} reason=catalog-state-changing error={:?} occurrence={}",
                            lane_id, lease.lease_generation, error, occurrence);
                    }
                    Ok(None)
                } else {
                    Err(error)
                }
            }
        }
    }

    pub fn retirement_quiescent(
        &self,
        claim: &DirectMutationLaneRetireClaim,
    ) -> Result<bool, DirectMutationError> {
        if !self.catalog.retire_claim_tickets_idle(&claim.catalog)? {
            return Ok(false);
        }
        self.captured_readers_quiescent(&claim.reader_lanes)
    }

    fn mutation_conflict_quiescent(
        &self,
        claim: &DirectMutationReadConflictClaim,
    ) -> Result<bool, DirectMutationError> {
        if !self.catalog.retire_claim_tickets_idle(&claim.catalog)? {
            return Ok(false);
        }
        self.captured_readers_quiescent(&claim.reader_lanes)
    }

    fn captured_readers_quiescent(
        &self,
        reader_lanes: &[DirectMutationLaneIdentity],
    ) -> Result<bool, DirectMutationError> {
        Ok(self.first_captured_active_reader(reader_lanes)?.is_none())
    }

    fn first_captured_active_reader(
        &self,
        reader_lanes: &[DirectMutationLaneIdentity],
    ) -> Result<Option<u32>, DirectMutationError> {
        // A directory reader enters QSBR through its own client lane, then
        // follows catalog references to any producer lane in the authority.
        // The read-side protection domain is therefore the whole authority,
        // not merely the directory's producer membership.  Capture the
        // management-maintained registered set after publishing the odd
        // catalog generation. A later join cannot have observed the old
        // root; a lost pre-close lane remains captured until proven isolated.
        for reader in reader_lanes {
            let lane = self
                .layout
                .lane(reader.lane_id)
                .map_err(|_| DirectMutationError::InvalidRange)?;
            if self
                .mapping
                .load_u64(lane.direct_reader_active_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != 0
            {
                return Ok(Some(reader.lane_id));
            }
        }
        Ok(None)
    }

    pub fn lane_runtime_empty(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        Ok(active.open_files.is_empty())
    }

    pub fn lane_visible_prefix_applied(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let cursors = active.reader.cursor_snapshot()?;
        Ok(cursors.visible == cursors.applied && active.next_apply == cursors.applied)
    }

    pub fn lane_dependency_closed(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        Ok(active.pending_durable.is_empty()
            && active.next_proof == active.next_apply
            && active.proof_not_required.is_empty()
            && active.reader.cursor_snapshot()?.is_dependency_closed())
    }

    pub fn abort_lane_retirement(
        &self,
        lane_id: u32,
        claim: DirectMutationLaneRetireClaim,
    ) -> Result<(), DirectMutationError> {
        self.catalog.abort_retire_lease(claim.catalog)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let parent = state
            .by_lane
            .get(&lane_id)
            .map(|active| active.lease.parent)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let membership = state
            .by_parent
            .get_mut(&parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.retirement_in_progress {
            return Err(DirectMutationError::InvalidTransition);
        }
        membership.retirement_in_progress = false;
        self.membership_changed.notify_waiters();
        Ok(())
    }

    pub fn finish_lane_retirement(
        &self,
        lane_id: u32,
        claim: DirectMutationLaneRetireClaim,
    ) -> Result<u64, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if !active.open_files.is_empty()
            || !active.pending_durable.is_empty()
            || !active.reader.cursor_snapshot()?.is_dependency_closed()
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let parent = active.lease.parent;
        let membership = state
            .by_parent
            .get(&parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.retirement_in_progress || !membership.active_lanes.contains(&lane_id) {
            return Err(DirectMutationError::InvalidTransition);
        }
        let cut = active.reader.retire_dependency_closed_prefix()?;
        self.catalog.finish_retire_lease(claim.catalog)?;
        state.by_lane.remove(&lane_id);
        let membership = state
            .by_parent
            .get_mut(&parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.active_lanes.remove(&lane_id) {
            return Err(DirectMutationError::InvalidTransition);
        }
        membership.retirement_in_progress = false;
        self.membership_changed.notify_waiters();
        if membership.active_lanes.is_empty() && membership.pending_lanes.is_empty() {
            state.by_parent.remove(&parent);
        }
        if state.reusable_start_by_lane.insert(lane_id, cut).is_some() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(cut)
    }

    /// Complete the logical handoff of an applied lane without claiming that
    /// its physical storage is reusable. Catalog close plus the captured
    /// authority-local grace makes the old generation unreachable; keeping
    /// it in `by_lane` as revoked preserves its immutable A>D suffix for the
    /// real durability observer. `finish_revoked_lane` is the only subsequent
    /// transition that can publish a reusable cursor.
    pub fn finish_lane_handoff(
        &self,
        lane_id: u32,
        claim: &DirectMutationLaneRetireClaim,
    ) -> Result<bool, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        let cursors = active.reader.cursor_snapshot()?;
        if active.revoked
            || !active.open_files.is_empty()
            || cursors.visible != cursors.applied
            || cursors.applied != active.next_apply
        {
            return Ok(false);
        }
        // A writer proof can be ordered behind the capacity command on the
        // requester's same SPSC transport lane. Waiting for P here would make
        // that command depend on work which cannot be submitted until its CQ
        // is returned. Catalog detachment needs only the immutable V=A cut and
        // reader grace: the old physical range stays quarantined in `by_lane`
        // until the background reaper consumes P and observes the real D cut.
        let parent = active.lease.parent;
        let membership = state
            .by_parent
            .get(&parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.retirement_in_progress || !membership.active_lanes.contains(&lane_id) {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.catalog.finish_retire_lease(claim.catalog.clone())?;
        state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?
            .revoked = true;
        let membership = state
            .by_parent
            .get_mut(&parent)
            .ok_or(DirectMutationError::InvalidTransition)?;
        if !membership.active_lanes.remove(&lane_id) {
            return Err(DirectMutationError::InvalidTransition);
        }
        membership.retirement_in_progress = false;
        self.membership_changed.notify_waiters();
        if membership.active_lanes.is_empty() && membership.pending_lanes.is_empty() {
            state.by_parent.remove(&parent);
        }
        Ok(true)
    }

    fn finish_revoked_lane(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if !active.revoked {
            return Ok(false);
        }
        if !active.open_files.is_empty()
            || !active.pending_durable.is_empty()
            || !active.reader.cursor_snapshot()?.is_dependency_closed()
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let cut = active.reader.retire_dependency_closed_prefix()?;
        state.by_lane.remove(&lane_id);
        if state.reusable_start_by_lane.insert(lane_id, cut).is_some() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(true)
    }

    fn lane_is_revoked(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        Ok(state
            .by_lane
            .get(&lane_id)
            .is_some_and(|active| active.revoked))
    }

    /// Advance D only after the caller has closed every metadata/lifecycle/
    /// allocator dependency for this exact record.
    pub fn mark_dependency_closed(
        &self,
        lane_id: u32,
        sequence: u64,
    ) -> Result<u64, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if active
            .pending_durable
            .front()
            .map(|pending| pending.sequence)
            != Some(sequence)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let durable = active.reader.mark_durable(sequence)?;
        drop(state);
        let mut state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let active = state
            .by_lane
            .get_mut(&lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if active
            .pending_durable
            .pop_front()
            .map(|pending| pending.sequence)
            != Some(sequence)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.records_durable.fetch_add(1, Ordering::Relaxed);
        Ok(durable)
    }
}

/// One fixed authority-local service owns direct-mutation progress for every
/// client lane. A bounded worker materializes immutable visible prefixes
/// fairly across lanes. Explicit conflict/sync/teardown joins a captured cut;
/// capacity rollover only observes progress and never joins the full lane.
pub struct DirectMutationService {
    coordinator: Arc<DirectMutationCoordinator>,
    server: LegofsServer,
    lease_publication_enabled: bool,
    background_apply_enabled: bool,
    // Multi-participant admission uses per-lane Lamport bakery words. Each
    // initiator writes only its own aligned choosing/ticket words, so the
    // production path requires coherent shared-memory load/store ordering,
    // not a cross-initiator CAS or a private provider callback.
    multi_participant_admission_enabled: bool,
    // Serialize only arena allocation/reclamation. Publication and apply stay
    // per-lane, while a reclaimed physical lane cannot be stolen between the
    // capacity proof and the replacement grant.
    grant_allocation: tokio::sync::Mutex<()>,
    lane_apply: Mutex<HashMap<u32, Arc<tokio::sync::Mutex<()>>>>,
    apply_cohort: tokio::sync::Mutex<()>,
    apply_wakeup: tokio::sync::Notify,
    background_lane_cursor: AtomicU64,
    // Scheduling hint only; never a cached record or reuse authority.
    background_full_lane: AtomicU64,
    rollover_progress_epoch: AtomicU64,
    rollover_progress: tokio::sync::Notify,
    apply_failed: AtomicBool,
    lane_durable: Mutex<HashMap<u32, Arc<tokio::sync::Mutex<()>>>>,
}

impl DirectMutationService {
    /// Construct the production service while the command-free packed
    /// write/last-close slice is incomplete. Keeping the create-only path
    /// dormant is a correctness/performance gate, not a runtime tuning knob.
    pub fn new_disabled(
        coordinator: Arc<DirectMutationCoordinator>,
        server: LegofsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: false,
            background_apply_enabled: false,
            multi_participant_admission_enabled: false,
            grant_allocation: tokio::sync::Mutex::new(()),
            lane_apply: Mutex::new(HashMap::new()),
            apply_cohort: tokio::sync::Mutex::new(()),
            apply_wakeup: tokio::sync::Notify::new(),
            background_lane_cursor: AtomicU64::new(0),
            background_full_lane: AtomicU64::new(u64::MAX),
            rollover_progress_epoch: AtomicU64::new(0),
            rollover_progress: tokio::sync::Notify::new(),
            apply_failed: AtomicBool::new(false),
            lane_durable: Mutex::new(HashMap::new()),
        })
    }

    /// Construct the complete create/write/last-close profile.  Callers must
    /// not select this constructor until their syscall capability gate has
    /// proved that every eligible final close publishes a FileVersion or
    /// WriterRelease without an SQE.
    pub fn new_command_free(
        coordinator: Arc<DirectMutationCoordinator>,
        server: LegofsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: true,
            background_apply_enabled: true,
            multi_participant_admission_enabled: true,
            grant_allocation: tokio::sync::Mutex::new(()),
            lane_apply: Mutex::new(HashMap::new()),
            apply_cohort: tokio::sync::Mutex::new(()),
            apply_wakeup: tokio::sync::Notify::new(),
            background_lane_cursor: AtomicU64::new(0),
            background_full_lane: AtomicU64::new(u64::MAX),
            rollover_progress_epoch: AtomicU64::new(0),
            rollover_progress: tokio::sync::Notify::new(),
            apply_failed: AtomicBool::new(false),
            lane_durable: Mutex::new(HashMap::new()),
        })
    }

    #[cfg(test)]
    pub fn new_create_only_test(
        coordinator: Arc<DirectMutationCoordinator>,
        server: LegofsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: true,
            background_apply_enabled: false,
            multi_participant_admission_enabled: true,
            grant_allocation: tokio::sync::Mutex::new(()),
            lane_apply: Mutex::new(HashMap::new()),
            apply_cohort: tokio::sync::Mutex::new(()),
            apply_wakeup: tokio::sync::Notify::new(),
            background_lane_cursor: AtomicU64::new(0),
            background_full_lane: AtomicU64::new(u64::MAX),
            rollover_progress_epoch: AtomicU64::new(0),
            rollover_progress: tokio::sync::Notify::new(),
            apply_failed: AtomicBool::new(false),
            lane_durable: Mutex::new(HashMap::new()),
        })
    }

    pub fn coordinator(&self) -> &Arc<DirectMutationCoordinator> {
        &self.coordinator
    }

    #[cfg(test)]
    pub(crate) fn accept_grant_handoff_for_test(
        &self,
        requester: DirectMutationLaneIdentity,
    ) -> Result<(), DirectMutationError> {
        self.coordinator
            .decrement_requester_handoff(requester.lane_id)
    }

    pub fn complete_generic_close_handoff(
        &self,
        requester: DirectMutationLaneIdentity,
        path: &str,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        let changed = self
            .coordinator
            .complete_generic_close_handoff(requester, path, file_id, owner, ofd_id)?;
        if changed {
            self.signal_rollover_progress();
        }
        Ok(changed)
    }

    pub fn complete_generic_close_handoff_by_identity(
        &self,
        requester: DirectMutationLaneIdentity,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        let changed = self
            .coordinator
            .complete_generic_close_handoff_by_identity(requester, file_id, owner, ofd_id)?;
        if changed {
            self.signal_rollover_progress();
        }
        Ok(changed)
    }

    pub async fn try_grant_directory(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
    ) -> Option<DirectMutationLease> {
        match self
            .try_grant_directory_inner(lane, cred, path, false, None)
            .await
        {
            Ok(DirectMutationGrantOutcome::Granted(lease)) => Some(lease),
            Ok(DirectMutationGrantOutcome::Retry | DirectMutationGrantOutcome::Unavailable)
            | Err(_) => None,
        }
    }

    pub async fn try_grant_directory_for_open(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
        exhausted: Option<DirectMutationCapacitySignal>,
    ) -> Result<DirectMutationGrantOutcome, DirectMutationError> {
        self.try_grant_directory_inner(lane, cred, path, false, exhausted)
            .await
    }

    async fn try_grant_directory_inner(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
        require_remaining_entry: bool,
        exhausted: Option<DirectMutationCapacitySignal>,
    ) -> Result<DirectMutationGrantOutcome, DirectMutationError> {
        if !self.lease_publication_enabled {
            return Ok(DirectMutationGrantOutcome::Unavailable);
        }
        let Some(inspected) = self
            .server
            .inspect_direct_mutation_directory(
                cred.clone(),
                path,
                self.coordinator.authority_id(),
                self.coordinator.format_generation(),
                require_remaining_entry,
            )
            .await
            .ok()
            .flatten()
        else {
            return Ok(DirectMutationGrantOutcome::Unavailable);
        };
        let (parent, parent_path) = inspected;
        'grant_attempt: loop {
            // The transport lane identifies the requesting SPSC session; direct
            // mutation arenas are a separate lazy, authority-bounded pool. Keep
            // prior parents sealed instead of forcing D merely to reuse the
            // requester's transport-lane number. A temporary membership barrier
            // parks this same request until the installed capability is visible
            // again; it never returns a CQ that asks the client to resubmit.
            let claim = loop {
                if let Some(existing) = self
                    .coordinator
                    .stable_lease_for_requester_parent(lane, parent)?
                {
                    if let Some(exhausted) = exhausted {
                        if existing.lane_id != exhausted.lane_id
                            || existing.lease_generation != exhausted.lease_generation
                        {
                            // The server's requester-and-parent lookup is the current
                            // capability. A capacity signal may name an older local
                            // writer after rollover/reassignment; reissue current
                            // state instead of rejecting or asking the client to poll.
                            self.coordinator.increment_requester_handoff(lane.lane_id)?;
                            return Ok(DirectMutationGrantOutcome::Granted(existing));
                        }
                        match self.complete_capacity_rollover(existing).await {
                            Ok(()) => {}
                            Err(DirectMutationError::InvalidIdentity)
                            | Err(DirectMutationError::InvalidTransition)
                                if !self.apply_failed.load(Ordering::Acquire) =>
                            {
                                // Another grant transaction may have retired this
                                // exact generation after the stable lookup, or a
                                // bounded catalog scan may have crossed another
                                // directory publication. Its replacement, or the
                                // now-free requester slot, is the current state;
                                // re-observe it in this SQE.
                                continue;
                            }
                            Err(error) => return Err(error),
                        }
                        // The exact old generation is now catalog-detached. Its
                        // physical range is either dependency-closed and reusable or
                        // remains sealed pending D while a free range takes over.
                    } else {
                        self.coordinator.increment_requester_handoff(lane.lane_id)?;
                        return Ok(DirectMutationGrantOutcome::Granted(existing));
                    }
                } else if self
                    .coordinator
                    .lease_for_requester_parent(lane, parent)
                    .is_some()
                {
                    self.wait_for_directory_grant_transition(lane, parent)
                        .await?;
                    continue;
                }

                // A new-directory grant and any capacity-driven reclamation form
                // one allocator transaction. Reclamation is a single state scan:
                // it does not infer safety from elapsed time.
                let allocation = self.grant_allocation.lock().await;
                let mut claim_result = self.coordinator.begin_directory_grant(
                    lane,
                    parent,
                    parent_path.clone(),
                    cred.clone(),
                    self.multi_participant_admission_enabled,
                );
                if matches!(claim_result, Err(DirectMutationError::Capacity)) {
                    if let Some(candidate) = self.reclaim_idle_lane_for_grant(lane).await? {
                        eprintln!(
                        "LEGOFS_DIRECT_MUTATION_IDLE_RECLAIM requester_lane={} mutation_lane={} parent={}",
                        lane.lane_id, candidate, parent.local_ino,
                    );
                        claim_result = self.coordinator.begin_directory_grant(
                            lane,
                            parent,
                            parent_path.clone(),
                            cred.clone(),
                            self.multi_participant_admission_enabled,
                        );
                    }
                }
                match claim_result {
                    Ok(Some(claim)) => {
                        drop(allocation);
                        break claim;
                    }
                    Err(DirectMutationError::MembershipChanging) => {
                        drop(allocation);
                        self.wait_for_parent_admission(parent).await?;
                    }
                    Ok(None)
                        if self
                            .coordinator
                            .lease_for_requester_parent(lane, parent)
                            .is_some() =>
                    {
                        drop(allocation);
                        self.wait_for_directory_grant_transition(lane, parent)
                            .await?;
                    }
                    Ok(None) => {
                        if let Some(occurrence) =
                            sampled_failure_occurrence(&DIRECT_MUTATION_GRANT_FALLBACKS)
                        {
                            eprintln!(
                            "LEGOFS_DIRECT_MUTATION_FALLBACK stage=directory-grant-conflict authority={} requester_lane={} parent={} occurrence={}",
                            self.coordinator.authority_id(),
                            lane.lane_id,
                            parent.local_ino,
                            occurrence,
                        );
                        }
                        return Ok(DirectMutationGrantOutcome::Unavailable);
                    }
                    Err(error) => {
                        if let Some(occurrence) =
                            sampled_failure_occurrence(&DIRECT_MUTATION_GRANT_FALLBACKS)
                        {
                            eprintln!(
                            "LEGOFS_DIRECT_MUTATION_FALLBACK stage=directory-grant-error authority={} requester_lane={} parent={} occurrence={} error={:?}",
                            self.coordinator.authority_id(),
                            lane.lane_id,
                            parent.local_ino,
                            occurrence,
                            error,
                        );
                        }
                        return Ok(DirectMutationGrantOutcome::Unavailable);
                    }
                }
            };
            let inode_count = match self.coordinator.inode_grant_count(claim.lane.lane_id) {
                Ok(count) => count,
                Err(error) => {
                    if let Some(occurrence) =
                        sampled_failure_occurrence(&DIRECT_MUTATION_GRANT_FALLBACKS)
                    {
                        eprintln!(
                        "LEGOFS_DIRECT_MUTATION_FALLBACK stage=inode-grant-geometry authority={} requester_lane={} mutation_lane={} parent={} occurrence={} error={:?}",
                        self.coordinator.authority_id(),
                        lane.lane_id,
                        claim.lane.lane_id,
                        parent.local_ino,
                        occurrence,
                        error,
                    );
                    }
                    let _ = self.coordinator.cancel_directory_grant(&claim);
                    return Ok(DirectMutationGrantOutcome::Unavailable);
                }
            };
            let inode_start = match self
                .server
                .reserve_direct_mutation_inode_block(inode_count)
                .await
            {
                Ok(Some(inode_start)) => inode_start,
                Ok(None) => {
                    if let Some(occurrence) =
                        sampled_failure_occurrence(&DIRECT_MUTATION_GRANT_FALLBACKS)
                    {
                        eprintln!(
                        "LEGOFS_DIRECT_MUTATION_FALLBACK stage=inode-reserve-empty authority={} requester_lane={} mutation_lane={} parent={} occurrence={} inode_count={}",
                        self.coordinator.authority_id(),
                        lane.lane_id,
                        claim.lane.lane_id,
                        parent.local_ino,
                        occurrence,
                        inode_count,
                    );
                    }
                    let _ = self.coordinator.cancel_directory_grant(&claim);
                    return Ok(DirectMutationGrantOutcome::Unavailable);
                }
                Err(error) => {
                    if let Some(occurrence) =
                        sampled_failure_occurrence(&DIRECT_MUTATION_GRANT_FALLBACKS)
                    {
                        eprintln!(
                        "LEGOFS_DIRECT_MUTATION_FALLBACK stage=inode-reserve-error authority={} requester_lane={} mutation_lane={} parent={} occurrence={} inode_count={} error={:?}",
                        self.coordinator.authority_id(),
                        lane.lane_id,
                        claim.lane.lane_id,
                        parent.local_ino,
                        occurrence,
                        inode_count,
                        error,
                    );
                    }
                    let _ = self.coordinator.cancel_directory_grant(&claim);
                    return Ok(DirectMutationGrantOutcome::Unavailable);
                }
            };
            // pending_lanes already excludes conflicting barriers. Pin the
            // CQ-to-publication handoff before promoting the claim to active.
            self.coordinator.increment_requester_handoff(lane.lane_id)?;
            let observed_epoch = self.rollover_progress_epoch.load(Ordering::Acquire);
            let grant = self
                .coordinator
                .finish_directory_grant(claim, inode_start, inode_count);
            if grant.is_err() {
                self.coordinator.decrement_requester_handoff(lane.lane_id)?;
            }
            match grant {
                Ok(lease) => {
                    self.signal_rollover_progress();
                    return Ok(DirectMutationGrantOutcome::Granted(lease));
                }
                Err(DirectMutationError::MembershipChanging) => {
                    // The bounded catalog probe crossed another directory's odd
                    // publication. The claim was canceled before publishing any
                    // lane state. Keep this SQE resident and allocate again after
                    // a state-progress observation instead of returning Retry.
                    self.wait_for_protocol_progress(observed_epoch).await?;
                    continue 'grant_attempt;
                }
                Err(error) => {
                    eprintln!(
                        "LEGOFS_DIRECT_MUTATION_GRANT_FAILED stage=publication parent={} error={:?}",
                        parent.local_ino, error
                    );
                    return Err(error);
                }
            }
        }
    }

    async fn progress_capacity_rollover(
        &self,
        exhausted: DirectMutationLease,
    ) -> Result<bool, DirectMutationError> {
        if self.coordinator.lease_for_lane(exhausted.lane_id) != Some(exhausted) {
            return Err(DirectMutationError::InvalidIdentity);
        }
        // Concurrent requests can capture the same exhausted generation. If
        // one has already detached it from the catalog, that exact logical
        // handoff is complete even though the range remains in `by_lane`
        // awaiting P/D. Treat the state idempotently; a second retirement
        // would look for a parent membership which correctly no longer exists.
        if self.coordinator.lane_is_revoked(exhausted.lane_id)? {
            return Ok(true);
        }
        // A busy lane mutex is not an A/D transition. In particular, an idle
        // background scan releases it without advancing rollover_progress.
        // Subscribe to the mutex's own wakeup, then revalidate the generation;
        // parking on the protocol epoch here can lose the only wakeup forever.
        let lock = self.lane_apply_lock(exhausted.lane_id);
        let _lane = lock.lock().await;
        if self.coordinator.lease_for_lane(exhausted.lane_id) != Some(exhausted) {
            return Err(DirectMutationError::InvalidIdentity);
        }
        self.retire_lane_with_apply_lock(exhausted.lane_id)
    }

    fn signal_rollover_progress(&self) {
        self.rollover_progress_epoch.fetch_add(1, Ordering::Release);
        self.rollover_progress.notify_waiters();
    }

    async fn wait_for_parent_admission(&self, parent: FileId) -> Result<(), DirectMutationError> {
        let notified = self.rollover_progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(DirectMutationError::InvalidTransition);
        }
        // New participants have no lease to recheck. Observe the actual parent
        // barrier only after enabling notification, closing the check/park gap.
        if !self.coordinator.directory_membership_changing(parent)? {
            return Ok(());
        }
        self.apply_wakeup.notify_one();
        notified.await;
        Ok(())
    }

    async fn wait_for_protocol_progress(
        &self,
        observed_epoch: u64,
    ) -> Result<(), DirectMutationError> {
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(DirectMutationError::InvalidTransition);
        }
        let notified = self.rollover_progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        self.apply_wakeup.notify_one();
        if self.rollover_progress_epoch.load(Ordering::Acquire) != observed_epoch {
            return Ok(());
        }
        notified.await;
        Ok(())
    }

    /// Park the original SQE while an already-installed requester capability
    /// is hidden behind a directory membership barrier. Every transition that
    /// can stabilize the authority-owned membership advances the progress
    /// epoch, so this waiter never infers progress from elapsed time.
    async fn wait_for_directory_grant_transition(
        &self,
        requester: DirectMutationLaneIdentity,
        parent: FileId,
    ) -> Result<(), DirectMutationError> {
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(DirectMutationError::InvalidTransition);
        }
        let observed_epoch = self.rollover_progress_epoch.load(Ordering::Acquire);
        let notified = self.rollover_progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if self
            .coordinator
            .stable_lease_for_requester_parent(requester, parent)?
            .is_some()
            || self
                .coordinator
                .lease_for_requester_parent(requester, parent)
                .is_none()
            || self.rollover_progress_epoch.load(Ordering::Acquire) != observed_epoch
        {
            return Ok(());
        }
        self.apply_wakeup.notify_one();
        notified.await;
        Ok(())
    }

    /// Keep the original capacity command parked while the authority worker
    /// advances A/D and catalog grace. One state observation follows each
    /// real authority progress notification; neither client resubmission nor
    /// elapsed time drives the transition.
    async fn complete_capacity_rollover(
        &self,
        exhausted: DirectMutationLease,
    ) -> Result<(), DirectMutationError> {
        let started = Instant::now();
        let mut observations = 0u64;
        loop {
            if self.apply_failed.load(Ordering::Acquire) {
                return Err(DirectMutationError::InvalidTransition);
            }
            let observed_epoch = self.rollover_progress_epoch.load(Ordering::Acquire);
            let notified = self.rollover_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if self.progress_capacity_rollover(exhausted).await? {
                if observations != 0 {
                    eprintln!(
                        "LEGOFS_DIRECT_MUTATION_ROLLOVER_WAIT_COMPLETE lane={} observations={} elapsed_ns={}",
                        exhausted.lane_id,
                        observations,
                        started.elapsed().as_nanos(),
                    );
                }
                return Ok(());
            }
            observations = observations.saturating_add(1);
            self.apply_wakeup.notify_one();
            if self.rollover_progress_epoch.load(Ordering::Acquire) != observed_epoch {
                continue;
            }
            notified.await;
        }
    }

    /// Reclaim one already dependency-closed arena for a first grant. An A>D
    /// arena can depend on a receipt queued behind this same SPSC request, so
    /// this path must never park waiting for D or create a progress cycle.
    /// Returning None selects the existing authoritative operation path; it
    /// does not ask the client to resubmit this command.
    async fn reclaim_idle_lane_for_grant(
        &self,
        requester: DirectMutationLaneIdentity,
    ) -> Result<Option<u32>, DirectMutationError> {
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(DirectMutationError::InvalidTransition);
        }
        for candidate in self.coordinator.idle_reassignment_candidates(requester)? {
            // This is an admitted capacity request, not a background probe.
            // The candidate already has real dependency closure. An idle
            // apply scan may release its mutex without changing any cursor;
            // await that release and revalidate retirement under the lock.
            let lock = self.lane_apply_lock(candidate);
            let _lane = lock.lock().await;
            match self.retire_lane_with_apply_lock(candidate) {
                Ok(true) if self.coordinator.lease_for_lane(candidate).is_none() => {
                    return Ok(Some(candidate));
                }
                Ok(_)
                | Err(DirectMutationError::InvalidIdentity)
                | Err(DirectMutationError::MembershipChanging) => continue,
                Err(DirectMutationError::InvalidTransition)
                    if !self.apply_failed.load(Ordering::Acquire) =>
                {
                    // Reclamation is an opportunistic capacity optimization,
                    // not an operation validity proof. A catalog barrier or
                    // another state transition may invalidate the candidate
                    // after the snapshot. Fall back to the authoritative
                    // operation instead of converting normal pool pressure
                    // into EPROTO.
                    if let Some(occurrence) =
                        sampled_failure_occurrence(&DIRECT_MUTATION_ROLLOVER_RETRIES)
                    {
                        eprintln!(
                            "LEGOFS_DIRECT_MUTATION_IDLE_RECLAIM_SKIPPED requester_lane={} mutation_lane={} occurrence={} reason=state-changed",
                            requester.lane_id, candidate, occurrence,
                        );
                    }
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    pub(crate) async fn retire_lane_for_reassignment(
        &self,
        lane_id: u32,
    ) -> Result<bool, DirectMutationError> {
        let lock = self.lane_apply_lock(lane_id);
        let Ok(_lane) = lock.try_lock() else {
            self.apply_wakeup.notify_one();
            return Ok(false);
        };
        self.retire_lane_with_apply_lock(lane_id)
    }

    /// Caller owns this physical lane's apply mutex throughout retirement.
    fn retire_lane_with_apply_lock(&self, lane_id: u32) -> Result<bool, DirectMutationError> {
        let total_started = Instant::now();
        let fail = |stage: &str, error: DirectMutationError| {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_RETIRE_FAILED lane={} stage={} error={:?}",
                lane_id, stage, error,
            );
            error
        };
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(fail(
                "apply-worker-health",
                DirectMutationError::InvalidTransition,
            ));
        }
        if self
            .coordinator
            .lane_is_revoked(lane_id)
            .map_err(|error| fail("logical-handoff", error))?
        {
            return Ok(true);
        }
        // The authority worker owns A progress. Do not force apply, proof
        // submission, or durable completion from the capacity request.
        let apply_started = Instant::now();
        self.apply_wakeup.notify_one();
        if !self
            .coordinator
            .lane_visible_prefix_applied(lane_id)
            .map_err(|error| fail("visible-prefix", error))?
        {
            if let Some(occurrence) = sampled_failure_occurrence(&DIRECT_MUTATION_ROLLOVER_RETRIES)
            {
                eprintln!(
                    "LEGOFS_DIRECT_MUTATION_ROLLOVER_PENDING stage=background-apply lane={} occurrence={} foreground_records=0 total_ns={}",
                    lane_id,
                    occurrence,
                    total_started.elapsed().as_nanos()
                );
            }
            return Ok(false);
        }
        let applied = 0usize;
        let apply_ns = u64::try_from(apply_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        // A live provisional OFD makes reassignment ineligible; it is never
        // converted into timeout proof.
        if !self
            .coordinator
            .lane_runtime_empty(lane_id)
            .map_err(|error| fail("runtime-empty", error))?
        {
            if let Some(occurrence) = sampled_failure_occurrence(&DIRECT_MUTATION_ROLLOVER_RETRIES)
            {
                eprintln!(
                    "LEGOFS_DIRECT_MUTATION_ROLLOVER_PENDING stage=live-ofd lane={} occurrence={} applied={} apply_ns={} total_ns={}",
                    lane_id,
                    occurrence,
                    applied,
                    apply_ns,
                    total_started.elapsed().as_nanos(),
                );
            }
            return Ok(false);
        }

        // Consume an already-completed authority D prefix, but do not make
        // logical handoff wait for it. If D still trails A, request the exact
        // target nonblocking; the old range stays sealed and unavailable for
        // physical reuse while another free range may serve the requester.
        let durable_started = Instant::now();
        // Cursor publication also belongs to the worker. Even observation of
        // a completed D cut must not turn this command into an O(capacity)
        // cursor loop. A fresh range is safe while the old cursor catches up.
        let durable = 0usize;
        let durable_ns = u64::try_from(durable_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let dependency_closed = self
            .coordinator
            .lane_dependency_closed(lane_id)
            .map_err(|error| fail("dependency-closed", error))?;
        if !dependency_closed {
            let target = self
                .coordinator
                .pending_durable_target(lane_id)
                .ok_or_else(|| fail("durable-target", DirectMutationError::InvalidTransition))?;
            self.server
                .request_direct_mutation_target_durable(target)
                .map_err(|_| fail("durable-request", DirectMutationError::InvalidTransition))?;
        }

        let grace_started = Instant::now();
        let Some(claim) = self
            .coordinator
            .begin_lane_retirement(lane_id)
            .map_err(|error| fail("begin-retirement", error))?
        else {
            return Ok(false);
        };

        // Closing the catalog makes new readers/writers fail closed. Readers
        // admitted before the close and shard-ticket holders must each be
        // observed quiescent; elapsed time is deliberately irrelevant.
        if !self
            .coordinator
            .retirement_quiescent(&claim)
            .map_err(|error| fail("reader-grace", error))?
        {
            self.coordinator
                .abort_lane_retirement(lane_id, claim)
                .map_err(|error| fail("abort-reader-grace", error))?;
            self.signal_rollover_progress();
            return Ok(false);
        }

        // A writer may have crossed the close edge after the first drain but
        // before membership became odd. Its publication is valid, so reopen
        // the old membership and let normal progress/last-close consume it.
        if !self
            .coordinator
            .lane_runtime_empty(lane_id)
            .map_err(|error| fail("revalidate-runtime-empty", error))?
            || !self
                .coordinator
                .lane_visible_prefix_applied(lane_id)
                .map_err(|error| fail("revalidate-visible-prefix", error))?
        {
            self.coordinator
                .abort_lane_retirement(lane_id, claim)
                .map_err(|error| fail("abort-revalidate", error))?;
            self.signal_rollover_progress();
            return Ok(false);
        }
        let mode = if self
            .coordinator
            .lane_dependency_closed(lane_id)
            .map_err(|error| fail("revalidate-dependency", error))?
        {
            self.coordinator
                .finish_lane_retirement(lane_id, claim)
                .map_err(|error| fail("finish-retirement", error))?;
            "physical-reuse"
        } else {
            if !self
                .coordinator
                .finish_lane_handoff(lane_id, &claim)
                .map_err(|error| fail("finish-handoff", error))?
            {
                self.coordinator
                    .abort_lane_retirement(lane_id, claim)
                    .map_err(|error| fail("abort-proof-pending", error))?;
                self.signal_rollover_progress();
                return Ok(false);
            }
            "fresh-lane"
        };
        eprintln!(
            "LEGOFS_DIRECT_MUTATION_ROLLOVER_COMPLETE lane={} mode={} applied={} durable={} apply_ns={} durable_ns={} grace_ns={} total_ns={}",
            lane_id,
            mode,
            applied,
            durable,
            apply_ns,
            durable_ns,
            grace_started.elapsed().as_nanos(),
            total_started.elapsed().as_nanos(),
        );
        self.signal_rollover_progress();
        Ok(true)
    }

    fn lane_apply_lock(&self, lane_id: u32) -> Arc<tokio::sync::Mutex<()>> {
        self.lane_apply
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(lane_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn mark_record_applied(
        &self,
        record: &DirectMutationApplyRecord,
    ) -> Result<(), DirectMutationError> {
        let target = self
            .server
            .direct_mutation_visible_target(record.file().local_ino)
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        self.coordinator.mark_applied(record, target)
    }

    pub async fn drain_lane_applied(&self, lane_id: u32) -> Result<usize, DirectMutationError> {
        self.drain_captured_lanes(&[lane_id]).await
    }

    async fn apply_ready_batch(
        &self,
        records: &[DirectMutationApplyRecord],
    ) -> Result<(), DirectMutationError> {
        if records.len() > DIRECT_MUTATION_APPLY_BATCH {
            return Err(DirectMutationError::Capacity);
        }
        let started = Instant::now();
        let create_count = records
            .iter()
            .filter(|r| matches!(r, DirectMutationApplyRecord::Create(_)))
            .count();
        let unlink_count = records
            .iter()
            .filter(|r| matches!(r, DirectMutationApplyRecord::Unlink(_)))
            .count();
        let terminal_count = records.len() - create_count - unlink_count;
        let creates = records
            .iter()
            .filter_map(|record| match record {
                DirectMutationApplyRecord::Create(create) => Some(async move {
                    (
                        create.lane_id,
                        create.visible.sequence,
                        self.server
                            .apply_direct_mutation_create(create.clone())
                            .await,
                    )
                }),
                _ => None,
            })
            .collect::<Vec<_>>();
        for (lane_id, sequence, result) in futures::future::join_all(creates).await {
            if let Err(error) = result {
                log::error!(
                    "LEGOFS_DIRECT_MUTATION_APPLY_FAILED kind=create lane={} sequence={} error={:?}",
                    lane_id,
                    sequence,
                    error
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }

        let create_ns = started.elapsed().as_nanos();
        let terminal_started = Instant::now();
        // Every terminal record is ordered after all creates in this captured
        // prefix. Each wave contains at most one mutation per FileId, so the
        // lifecycle coordinator can group independent files without merging
        // two ordered deltas for the same logical range into one dependency.
        let mut pending_terminals = records
            .iter()
            .filter(|record| {
                !matches!(
                    record,
                    DirectMutationApplyRecord::Create(_) | DirectMutationApplyRecord::Unlink(_)
                )
            })
            .collect::<Vec<_>>();
        while !pending_terminals.is_empty() {
            let mut files = HashSet::new();
            let mut wave = Vec::new();
            let mut remaining = Vec::new();
            for record in pending_terminals {
                if files.insert(record.file()) {
                    wave.push(record);
                } else {
                    remaining.push(record);
                }
            }
            let futures = wave.into_iter().map(|record| async move {
                let is_write_delta = matches!(record, DirectMutationApplyRecord::WriteDelta(_));
                let result = match record {
                    DirectMutationApplyRecord::FileVersion(version) => self
                        .server
                        .apply_direct_mutation_file_version(version.clone())
                        .await
                        .map(|_| false),
                    DirectMutationApplyRecord::WriterRelease(release) => self
                        .server
                        .apply_direct_mutation_writer_release(release.clone())
                        .await
                        .map(|_| false),
                    DirectMutationApplyRecord::WriteDelta(write) => {
                        self.server
                            .apply_direct_mutation_write_delta(write.clone())
                            .await
                    }
                    DirectMutationApplyRecord::Create(_) | DirectMutationApplyRecord::Unlink(_) => {
                        unreachable!()
                    }
                };
                (
                    record.kind(),
                    record.lane_id(),
                    record.sequence(),
                    is_write_delta,
                    result,
                )
            });
            for (kind, lane_id, sequence, is_write_delta, result) in
                futures::future::join_all(futures).await
            {
                match result {
                    Ok(writer_proof_required) if is_write_delta => {
                        self.coordinator.publish_write_disposition(
                            lane_id,
                            sequence,
                            writer_proof_required,
                        )?;
                        if !writer_proof_required {
                            self.coordinator
                                .mark_write_proof_not_required(lane_id, sequence)?;
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        log::error!(
                            "LEGOFS_DIRECT_MUTATION_APPLY_FAILED kind={} lane={} sequence={} error={:?}",
                            kind,
                            lane_id,
                            sequence,
                            error
                        );
                        return Err(DirectMutationError::InvalidTransition);
                    }
                }
            }
            pending_terminals = remaining;
        }

        let terminal_ns = terminal_started.elapsed().as_nanos();
        let unlink_started = Instant::now();
        // Namespace tombstones are ordered after every create and final OFD
        // transition in the captured prefix. Independent removals still
        // enter the existing lifecycle remove group concurrently.
        let unlinks = records
            .iter()
            .filter_map(|record| match record {
                DirectMutationApplyRecord::Unlink(unlink) => Some(async move {
                    (
                        unlink.lane_id,
                        unlink.visible.sequence,
                        self.server
                            .apply_direct_mutation_unlink(unlink.clone())
                            .await,
                    )
                }),
                _ => None,
            })
            .collect::<Vec<_>>();
        for (lane_id, sequence, result) in futures::future::join_all(unlinks).await {
            if let Err(error) = result {
                log::error!(
                    "LEGOFS_DIRECT_MUTATION_APPLY_FAILED kind=unlink lane={} sequence={} error={:?}",
                    lane_id,
                    sequence,
                    error
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }
        let unlink_ns = unlink_started.elapsed().as_nanos();
        let total_ns = started.elapsed().as_nanos();
        if total_ns >= 100_000_000
            || sampled_timing_occurrence(&DIRECT_MUTATION_APPLY_TIMING_SAMPLES)
        {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_APPLY_TIMING records={} creates={} terminals={} unlinks={} max_in_flight={} create_ns={} terminal_ns={} unlink_ns={} total_ns={}",
                records.len(),
                create_count,
                terminal_count,
                unlink_count,
                create_count.max(terminal_count).max(unlink_count),
                create_ns,
                terminal_ns,
                unlink_ns,
                total_ns
            );
        }
        Ok(())
    }

    /// Explicit sync/teardown boundaries join a captured cut in bounded
    /// cohorts. The worker uses progress_background_round instead.
    async fn drain_ready_batches(&self) -> Result<usize, DirectMutationError> {
        self.drain_ready_lane_ids(self.coordinator.publication_lane_ids())
            .await
    }

    async fn drain_ready_lane_ids(&self, lane_ids: Vec<u32>) -> Result<usize, DirectMutationError> {
        self.drain_lane_cuts(&lane_ids, true).await
    }

    async fn apply_and_mark(
        &self,
        records: &[DirectMutationApplyRecord],
        scan_ns: u128,
    ) -> Result<usize, DirectMutationError> {
        if records.is_empty() {
            return Ok(0);
        }
        // Global cohort admission bounds all callers, including simultaneous
        // explicit barriers, rather than only bounding each lane in isolation.
        let queued = Instant::now();
        let _cohort = self.apply_cohort.lock().await;
        let queue_ns = queued.elapsed().as_nanos();
        if self.apply_failed.load(Ordering::Acquire) {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.apply_ready_batch(records).await.map_err(|error| {
            self.mark_apply_failed();
            error
        })?;
        let marked = Instant::now();
        for record in records {
            self.mark_record_applied(record).map_err(|error| {
                self.mark_apply_failed();
                log::error!(
                    "LEGOFS_DIRECT_MUTATION_MARK_FAILED kind={} lane={} sequence={} error={}",
                    record.kind(),
                    record.lane_id(),
                    record.sequence(),
                    error
                );
                error
            })?;
        }
        // A can be advanced by a peer sync or write-ring dependency, not only
        // the background worker. Notify at the transition so a parked capacity
        // request cannot miss the last enabling prefix when that worker is idle.
        self.signal_rollover_progress();
        let mark_ns = marked.elapsed().as_nanos();
        if queue_ns >= 100_000_000
            || sampled_timing_occurrence(&DIRECT_MUTATION_BATCH_TIMING_SAMPLES)
        {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_BATCH_TIMING lane={} first={} records={} scan_ns={} queue_ns={} mark_ns={}",
                records[0].lane_id(),
                records[0].sequence(),
                records.len(),
                scan_ns,
                queue_ns,
                mark_ns
            );
        }
        Ok(records.len())
    }

    async fn drain_captured_lanes(&self, lane_ids: &[u32]) -> Result<usize, DirectMutationError> {
        self.drain_lane_cuts(lane_ids, false).await
    }

    fn consume_write_proofs(
        &self,
        lane_id: u32,
        budget: usize,
    ) -> Result<usize, DirectMutationError> {
        let mut consumed = 0usize;
        while consumed < budget {
            let Some(ready) = self.coordinator.next_ready_write_proof(lane_id)? else {
                break;
            };
            let identity = PayloadPublicationIdentity::DirectMutation {
                lane_id,
                lane_generation: ready.lease.lane_generation,
                record_sequence: ready.sequence,
            };
            self.server
                .record_direct_mutation_write_proof(
                    ready.lease.authority_id,
                    ready.lease.session_generation,
                    ready.body.owner,
                    ready.body.file.local_ino,
                    identity,
                    ready.body.arena_lease.op_id,
                    ready.proof.provider_generation,
                    ready.proof.completion_sequence,
                    ready.proof.evidence_digest,
                )
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_DIRECT_WRITE_PROOF_FAILED lane={} sequence={} file={} op={} error={:?}",
                        lane_id,
                        ready.sequence,
                        ready.body.file.local_ino,
                        ready.body.arena_lease.op_id,
                        error,
                    );
                    DirectMutationError::InvalidTransition
                })?;
            self.coordinator
                .mark_write_proof_consumed(lane_id, ready.sequence)?;
            consumed = consumed.saturating_add(1);
        }
        if consumed != 0 {
            self.signal_rollover_progress();
        }
        Ok(consumed)
    }

    async fn drain_lane_cuts(
        &self,
        lane_ids: &[u32],
        require_terminal: bool,
    ) -> Result<usize, DirectMutationError> {
        let mut lane_ids = lane_ids.to_vec();
        lane_ids.sort_unstable();
        lane_ids.dedup();
        let mut guards = Vec::new();
        let mut leases = Vec::new();
        for lane_id in lane_ids {
            guards.push(self.lane_apply_lock(lane_id).lock_owned().await);
            if let Some(lease) = self.coordinator.lease_for_lane(lane_id) {
                leases.push(lease);
            }
        }
        self.drain_locked_lease_cuts(&leases, require_terminal)
            .await
    }

    /// Caller pins every physical lane with lane_apply through the whole cut.
    async fn drain_locked_lease_cuts(
        &self,
        leases: &[DirectMutationLease],
        require_terminal: bool,
    ) -> Result<usize, DirectMutationError> {
        let mut cuts = Vec::with_capacity(leases.len());
        for lease in leases {
            if self.coordinator.lease_for_lane(lease.lane_id) != Some(*lease) {
                return Err(DirectMutationError::InvalidIdentity);
            }
            cuts.push((*lease, self.coordinator.visible_cut(lease.lane_id)?));
        }
        let mut applied = 0usize;
        let mut snapshot_observations = 0u64;
        loop {
            let scanned = Instant::now();
            let mut records = Vec::new();
            let mut snapshot_changing = false;
            for (lease, cut) in &cuts {
                if records.len() == DIRECT_MUTATION_APPLY_BATCH {
                    break;
                }
                let batch = match self.coordinator.unapplied_batch(
                    lease.lane_id,
                    require_terminal,
                    DIRECT_MUTATION_APPLY_BATCH - records.len(),
                ) {
                    Ok(batch) => batch,
                    Err(DirectMutationError::SnapshotChanging) => {
                        snapshot_changing = true;
                        break;
                    }
                    Err(error) => return Err(error),
                };
                records.extend(
                    batch
                        .into_iter()
                        .take_while(|record| record.sequence() < *cut),
                );
            }
            if snapshot_changing {
                // The client still owns the changing shard word. Discard the
                // whole tentative cohort and observe the same captured cut
                // again after a scheduler handoff; never fail sync or ask the
                // client to resubmit because a stable image is imminent.
                snapshot_observations = snapshot_observations.saturating_add(1);
                tokio::task::yield_now().await;
                continue;
            }
            if records.is_empty() {
                break;
            }
            applied += self
                .apply_and_mark(&records, scanned.elapsed().as_nanos())
                .await?;
            tokio::task::yield_now().await;
        }
        if snapshot_observations != 0 {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_CAPTURE_WAIT_COMPLETE lanes={} observations={}",
                cuts.len(),
                snapshot_observations,
            );
        }
        Ok(applied)
    }

    /// Divide the global decode budget before resolving linked objects.
    /// A minimum pair serves ordinary Create/terminal lifetimes together.
    /// A truncated create-only prefix gets one full-prefix reservation next
    /// round; this preserves progress without changing its readiness rule.
    async fn progress_background_round(&self) -> Result<usize, DirectMutationError> {
        let mut lanes = self.coordinator.publication_lane_ids();
        lanes.sort_unstable();
        if lanes.is_empty() {
            return Ok(0);
        }
        let lane_count = lanes.len();
        let rotation = self.background_lane_cursor.load(Ordering::Relaxed) as usize % lane_count;
        lanes.rotate_left(rotation);
        let mut captured = Vec::new();
        for (index, lane_id) in lanes.into_iter().enumerate() {
            let lock = self.lane_apply_lock(lane_id);
            let Ok(guard) = lock.try_lock_owned() else {
                continue;
            };
            if self.coordinator.lease_for_lane(lane_id).is_none() {
                continue;
            }
            let pending = self
                .coordinator
                .background_scan_limit(lane_id, DIRECT_MUTATION_APPLY_BATCH)?;
            captured.push((lane_id, guard, 0u128, pending, 0usize, index));
        }
        let mut remaining = DIRECT_MUTATION_APPLY_BATCH;
        let full_lane = self.background_full_lane.swap(u64::MAX, Ordering::Relaxed);
        if let Some(entry) = captured
            .iter_mut()
            .find(|entry| u64::from(entry.0) == full_lane)
        {
            entry.4 = entry.3.min(remaining);
            remaining -= entry.4;
        }
        let mut sharing = Vec::new();
        for (index, entry) in captured.iter_mut().enumerate() {
            if remaining == 0 {
                break;
            }
            if entry.3 == 0 || entry.4 != 0 {
                continue;
            }
            entry.4 = entry.3.min(2).min(remaining);
            remaining -= entry.4;
            sharing.push(index);
        }
        while remaining != 0 {
            let before = remaining;
            for index in &sharing {
                let entry = &mut captured[*index];
                if entry.4 < entry.3 {
                    entry.4 += 1;
                    remaining -= 1;
                    if remaining == 0 {
                        break;
                    }
                }
            }
            if remaining == before {
                break;
            }
        }
        let mut records = Vec::new();
        let mut scan_ns = 0u128;
        for (lane_id, _, elapsed, pending, limit, index) in &mut captured {
            if *limit == 0 {
                continue;
            }
            self.background_lane_cursor.store(
                ((rotation + *index + 1) % lane_count) as u64,
                Ordering::Relaxed,
            );
            let scanned = Instant::now();
            match self
                .coordinator
                .background_unapplied_batch(*lane_id, *limit)
            {
                Ok(batch) => {
                    if batch.is_empty() && *limit < *pending {
                        // At most one bounded hint. A reused lane is harmless:
                        // the next round rereads its current identity/cursors.
                        let _ = self.background_full_lane.compare_exchange(
                            u64::MAX,
                            u64::from(*lane_id),
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        );
                    }
                    records.extend(batch);
                }
                Err(DirectMutationError::SnapshotChanging) => {
                    static RETRIES: AtomicU64 = AtomicU64::new(0);
                    let retries = RETRIES.fetch_add(1, Ordering::Relaxed) + 1;
                    if retries.is_power_of_two() {
                        eprintln!("LEGOFS_DIRECT_MUTATION_SNAPSHOT_RETRY lane={} occurrence={} elapsed_ns={}", lane_id, retries, scanned.elapsed().as_nanos());
                    }
                }
                Err(error) => {
                    eprintln!("LEGOFS_DIRECT_MUTATION_WORKER_FAILED stage=scan lane={} elapsed_ns={} error={}", lane_id, scanned.elapsed().as_nanos(), error);
                    return Err(error);
                }
            }
            *elapsed = scanned.elapsed().as_nanos();
            scan_ns += *elapsed;
        }
        let mut progressed = self.apply_and_mark(&records, scan_ns).await?;

        let mut proof_budget = DIRECT_MUTATION_APPLY_BATCH;
        for (lane_id, _, _, _, _, _) in &captured {
            if proof_budget == 0 {
                break;
            }
            let consumed = self.consume_write_proofs(*lane_id, proof_budget)?;
            progressed = progressed.saturating_add(consumed);
            proof_budget -= consumed;
        }

        let mut durable_budget = DIRECT_MUTATION_APPLY_BATCH;
        for (lane_id, _, scan_ns, _, _, _) in &captured {
            if durable_budget == 0 {
                break;
            }
            let durable = self
                .drain_lane_durable_budget(*lane_id, None, durable_budget)
                .await
                .map_err(|error| {
                    eprintln!("LEGOFS_DIRECT_MUTATION_WORKER_FAILED stage=durable lane={} elapsed_ns={} error={}", lane_id, scan_ns, error);
                    error
                })?;
            progressed = progressed.saturating_add(durable);
            durable_budget -= durable;
        }
        Ok(progressed)
    }

    /// Freeze only directory memberships that can affect the requested
    /// read/open, drain the visible prefixes captured after all pre-close
    /// bakery tickets have exited, and keep those memberships closed until
    /// the dispatcher completes the authoritative read. This is a runtime
    /// coherence barrier, not a durability or revocation transition.
    pub async fn begin_read_barrier(
        &self,
        paths: &[&str],
        file_ids: &[u64],
    ) -> Result<DirectMutationReadBarrier, DirectMutationError> {
        let parents = self.coordinator.conflicting_parents(paths, file_ids);
        self.begin_read_barrier_for_parents(parents).await
    }

    /// Resolve an open-or-create path to its full parent identity before
    /// entering the barrier.  Unlike a path-only conflict scan, this also
    /// waits for an in-flight first-participant grant to publish or cancel,
    /// closing the pending-grant/authoritative-create race.
    pub async fn begin_open_or_create_barrier(
        &self,
        cred: Cred,
        path: String,
    ) -> Result<DirectMutationReadBarrier, DirectMutationError> {
        let parent = self
            .server
            .inspect_direct_mutation_directory(
                cred,
                path,
                self.coordinator.authority_id(),
                self.coordinator.format_generation(),
                false,
            )
            .await
            .map_err(|_| DirectMutationError::InvalidTransition)?
            .map(|(parent, _)| parent);
        match parent {
            Some(parent) => self.begin_read_barrier_for_parents(vec![parent]).await,
            None => Ok(DirectMutationReadBarrier { claims: Vec::new() }),
        }
    }

    /// Try to obtain the stronger boundary required before an authoritative
    /// create can add a new base dentry beneath a leased directory.  `None`
    /// means a live direct OFD prevents revocation; the caller may only open
    /// an already-existing file under a read barrier, never create a new one.
    pub async fn begin_open_or_create_mutation_barrier(
        &self,
        cred: Cred,
        path: String,
    ) -> Result<Option<DirectMutationMutationBarrier>, DirectMutationError> {
        let parent = self
            .server
            .inspect_direct_mutation_directory(
                cred,
                path,
                self.coordinator.authority_id(),
                self.coordinator.format_generation(),
                false,
            )
            .await
            .map_err(|_| DirectMutationError::InvalidTransition)?
            .map(|(parent, _)| parent);
        match parent {
            Some(parent) => {
                self.begin_mutation_barrier_for_parents(vec![parent], true)
                    .await
            }
            None => Ok(Some(DirectMutationMutationBarrier { claims: Vec::new() })),
        }
    }

    async fn begin_membership_conflict(
        &self,
        parent: FileId,
        mutation: bool,
    ) -> Result<Option<DirectMutationReadConflictClaim>, DirectMutationError> {
        loop {
            let changed = self.coordinator.membership_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.apply_failed.load(Ordering::Acquire) {
                return Err(DirectMutationError::InvalidTransition);
            }
            let claim = if mutation {
                self.coordinator.begin_mutation_conflict(parent)
            } else {
                self.coordinator.begin_read_conflict(parent)
            };
            match claim {
                Err(DirectMutationError::MembershipChanging) => {
                    changed.await;
                }
                result => return result,
            }
        }
    }

    fn mark_apply_failed(&self) {
        self.apply_failed.store(true, Ordering::Release);
        self.coordinator.membership_changed.notify_waiters();
        self.signal_rollover_progress();
    }

    async fn begin_read_barrier_for_parents(
        &self,
        mut parents: Vec<FileId>,
    ) -> Result<DirectMutationReadBarrier, DirectMutationError> {
        parents.sort_unstable_by_key(|parent| {
            (
                parent.home_authority,
                parent.home_generation,
                parent.local_ino,
            )
        });
        parents.dedup();
        let mut claims = Vec::with_capacity(parents.len());
        for parent in parents {
            let claim = self.begin_membership_conflict(parent, false).await?;
            let Some(claim) = claim else {
                continue;
            };
            let mut ticket_waits = 0u64;
            while !self.coordinator.read_conflict_tickets_idle(&claim)? {
                ticket_waits = ticket_waits.saturating_add(1);
                if ticket_waits == 100_000 {
                    log::warn!(
                        "LEGOFS_DIRECT_MUTATION_STALL stage=mutation_conflict_tickets parent={} members={}",
                        claim.parent.local_ino,
                        claim.catalog.member_lane_ids().len()
                    );
                }
                tokio::task::yield_now().await;
            }
            if let Err(error) = self
                .drain_captured_lanes(claim.catalog.member_lane_ids())
                .await
            {
                // Materialization can have partially changed authoritative
                // state. Keep this membership closed and fail the command;
                // reopening would make an unproven mix visible.
                return Err(error);
            }
            claims.push(claim);
        }
        Ok(DirectMutationReadBarrier { claims })
    }

    pub fn finish_read_barrier(
        &self,
        barrier: DirectMutationReadBarrier,
    ) -> Result<(), DirectMutationError> {
        for claim in barrier.claims.into_iter().rev() {
            self.coordinator.finish_read_conflict(claim)?;
        }
        self.signal_rollover_progress();
        Ok(())
    }

    /// Prepare a fallback namespace mutation only when every captured lane
    /// has no live direct OFD. The membership remains odd across the caller's
    /// authoritative mutation; success retires every old overlay, while a
    /// semantic failure may explicitly reopen the unchanged membership.
    pub async fn begin_clean_mutation_barrier(
        &self,
        paths: &[&str],
        file_ids: &[u64],
    ) -> Result<Option<DirectMutationMutationBarrier>, DirectMutationError> {
        let parents = self.coordinator.conflicting_parents(paths, file_ids);
        self.begin_mutation_barrier_for_parents(parents, true).await
    }

    /// Serialize one authoritative namespace mutation against direct writers
    /// while retaining the existing directory membership. This is the
    /// capacity-safe remove path: a live OFD remains valid and no extra
    /// producer lane is required. The caller must reopen the returned barrier
    /// with `abort_clean_mutation_barrier` after the authority operation.
    pub async fn begin_transient_mutation_barrier(
        &self,
        paths: &[&str],
        file_ids: &[u64],
    ) -> Result<DirectMutationMutationBarrier, DirectMutationError> {
        let parents = self.coordinator.conflicting_parents(paths, file_ids);
        self.begin_mutation_barrier_for_parents(parents, false)
            .await?
            .ok_or(DirectMutationError::InvalidTransition)
    }

    async fn begin_mutation_barrier_for_parents(
        &self,
        mut parents: Vec<FileId>,
        require_revocable: bool,
    ) -> Result<Option<DirectMutationMutationBarrier>, DirectMutationError> {
        parents.sort_unstable_by_key(|parent| {
            (
                parent.home_authority,
                parent.home_generation,
                parent.local_ino,
            )
        });
        parents.dedup();
        let mut claims = Vec::with_capacity(parents.len());
        for parent in parents {
            let claim = self.begin_membership_conflict(parent, true).await?;
            let Some(claim) = claim else {
                continue;
            };
            while !self.coordinator.read_conflict_tickets_idle(&claim)? {
                tokio::task::yield_now().await;
            }
            if let Err(error) = self
                .drain_captured_lanes(claim.catalog.member_lane_ids())
                .await
            {
                return Err(error);
            }
            claims.push(claim);
        }
        if require_revocable {
            let mut can_revoke = true;
            for claim in &claims {
                if !self.coordinator.mutation_conflict_can_revoke(claim)? {
                    can_revoke = false;
                    break;
                }
            }
            if !can_revoke {
                for claim in claims.into_iter().rev() {
                    self.coordinator.abort_mutation_conflict(claim)?;
                }
                return Ok(None);
            }
        }
        Ok(Some(DirectMutationMutationBarrier { claims }))
    }

    pub fn abort_clean_mutation_barrier(
        &self,
        barrier: DirectMutationMutationBarrier,
    ) -> Result<(), DirectMutationError> {
        for claim in barrier.claims.into_iter().rev() {
            self.coordinator.abort_mutation_conflict(claim)?;
        }
        self.signal_rollover_progress();
        Ok(())
    }

    pub async fn finish_clean_mutation_barrier(
        &self,
        barrier: DirectMutationMutationBarrier,
    ) -> Result<(), DirectMutationError> {
        for claim in &barrier.claims {
            let grace_started = Instant::now();
            let mut grace_waits = 0u64;
            while !self.coordinator.mutation_conflict_quiescent(claim)? {
                grace_waits = grace_waits.saturating_add(1);
                if grace_waits.is_power_of_two() {
                    let elapsed_ns = grace_started.elapsed().as_nanos();
                    if elapsed_ns >= 1_000_000_000 {
                        let reader = self
                            .coordinator
                            .first_captured_active_reader(&claim.reader_lanes)?;
                        eprintln!(
                            "LEGOFS_DIRECT_MUTATION_STALL stage=mutation_conflict_grace parent={} members={} reader_lane={:?} retries={} elapsed_ns={}",
                            claim.parent.local_ino, claim.catalog.member_lane_ids().len(),
                            reader, grace_waits, elapsed_ns,
                        );
                    }
                }
                tokio::task::yield_now().await;
            }
            if grace_waits != 0 {
                let elapsed_ns = grace_started.elapsed().as_nanos();
                if elapsed_ns >= 1_000_000_000 {
                    eprintln!(
                        "LEGOFS_DIRECT_MUTATION_WAIT_COMPLETE stage=mutation_conflict_grace parent={} retries={} elapsed_ns={}",
                        claim.parent.local_ino, grace_waits, elapsed_ns,
                    );
                }
            }
        }
        for claim in barrier.claims {
            let lane_ids = claim.catalog.member_lane_ids().to_vec();
            self.coordinator.finish_mutation_conflict(claim)?;
            // A clean mutation can revoke a freshly provisioned lane that
            // never published a record.  Such a lane already has a closed
            // dependency prefix and no OFD, so retaining it until process
            // teardown would leave dead work in every background sweep.
            // Non-empty A>D prefixes remain revoked but resident until an
            // explicit durability boundary closes them.
            for lane_id in lane_ids {
                self.reap_revoked_lane(lane_id).await?;
            }
        }
        self.signal_rollover_progress();
        Ok(())
    }

    /// Complete a successful remove without parking its transport command on
    /// a reader in another lane. If every reader captured before catalog
    /// close is already quiescent, retire the old membership immediately.
    /// Otherwise reopen the unchanged membership; remove does not free or
    /// reuse its direct arena, so an overlapping reader may safely finish and
    /// a later idle-reclaim pass can retire the lane.
    pub async fn finish_or_reopen_remove_mutation_barrier(
        &self,
        barrier: DirectMutationMutationBarrier,
    ) -> Result<bool, DirectMutationError> {
        for claim in &barrier.claims {
            // begin_mutation_barrier_for_parents already drained the old
            // catalog tickets, and the odd generation prevents new ones.
            // Only a captured reader epoch can still require grace here.
            if !self
                .coordinator
                .captured_readers_quiescent(&claim.reader_lanes)?
            {
                self.abort_clean_mutation_barrier(barrier)?;
                return Ok(false);
            }
        }
        for claim in barrier.claims {
            let lane_ids = claim.catalog.member_lane_ids().to_vec();
            self.coordinator.finish_mutation_conflict(claim)?;
            for lane_id in lane_ids {
                self.reap_revoked_lane(lane_id).await?;
            }
        }
        self.signal_rollover_progress();
        Ok(true)
    }

    async fn drain_lane_durable(&self, lane_id: u32) -> Result<usize, DirectMutationError> {
        self.drain_lane_durable_through(lane_id, None).await
    }

    async fn drain_lane_durable_through(
        &self,
        lane_id: u32,
        target_sequence: Option<u64>,
    ) -> Result<usize, DirectMutationError> {
        self.drain_lane_durable_budget(lane_id, target_sequence, usize::MAX)
            .await
    }

    async fn drain_lane_durable_budget(
        &self,
        lane_id: u32,
        target_sequence: Option<u64>,
        budget: usize,
    ) -> Result<usize, DirectMutationError> {
        let lock = self
            .lane_durable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(lane_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _durable = lock.lock().await;
        let mut durable = 0usize;
        while let Some(pending) = self.coordinator.pending_durability(lane_id) {
            if durable == budget {
                break;
            }
            if !self
                .server
                .direct_mutation_target_is_durable(pending.required_durable_sequence)
                .map_err(|_| DirectMutationError::InvalidTransition)?
            {
                break;
            }
            self.coordinator
                .mark_dependency_closed(lane_id, pending.sequence)?;
            durable = durable.saturating_add(1);
            if target_sequence == Some(pending.sequence) {
                break;
            }
            if durable % DIRECT_MUTATION_SCHEDULER_RECORD_BUDGET == 0 {
                self.signal_rollover_progress();
                tokio::task::yield_now().await;
            }
        }
        if durable != 0 {
            self.signal_rollover_progress();
        }
        Ok(durable)
    }

    /// Close an explicit durability boundary without coupling ordinary close
    /// to D. A file sync advances only its dependency-closed lane prefix;
    /// filesystem sync advances every active lane.
    pub async fn close_durable_dependencies(
        &self,
        target_file_id: Option<u64>,
    ) -> Result<usize, DirectMutationError> {
        let mut progressed = self.drain_ready_batches().await?;
        for lane_id in self.coordinator.active_lane_ids() {
            progressed = progressed
                .saturating_add(self.consume_write_proofs(lane_id, DIRECT_MUTATION_APPLY_BATCH)?);
        }
        match target_file_id {
            Some(file_id) => {
                if let Some((lane_id, sequence)) =
                    self.coordinator.pending_durable_cut_for_file(file_id)
                {
                    // Capture and force the exact FileId dependency once.
                    // Advancing the lane cursor below is observation-only;
                    // an unrelated, later V suffix cannot be pulled into this
                    // fsync boundary by a per-record wait.
                    self.server
                        .wait_direct_mutation_durable(file_id)
                        .await
                        .map_err(|_| DirectMutationError::InvalidTransition)?;
                    progressed = progressed.saturating_add(
                        self.drain_lane_durable_through(lane_id, Some(sequence))
                            .await?,
                    );
                }
            }
            None => {
                let lane_ids = self.coordinator.active_lane_ids();
                if lane_ids
                    .iter()
                    .any(|lane_id| self.coordinator.pending_durability(*lane_id).is_some())
                {
                    // `sync` captures one authority prefix. The old loop
                    // called the same blocking coordinator once per direct
                    // record even though D is continuous.
                    self.server
                        .wait_clean_owner_durable_prefix()
                        .await
                        .map_err(|_| DirectMutationError::InvalidTransition)?;
                }
                for lane_id in lane_ids {
                    progressed = progressed.saturating_add(self.drain_lane_durable(lane_id).await?);
                }
                // `sync(2)` closes the captured durability dependency; it is
                // not a session-lifecycle or locality-reassignment boundary.
                // Retiring clean lanes here invalidates every client-side
                // directory writer and makes the next namespace operation
                // pay a catalog close, grace period, and lane join.  Keep the
                // dependency-closed runtime locality live until explicit
                // requester teardown or a real reassignment request selects
                // this lane.
            }
        }
        Ok(progressed)
    }

    /// Graceful process teardown is an explicit durability boundary for the
    /// requester's direct publications. Drain only mutation arenas issued to
    /// this exact SPSC session, verify that every provisional OFD has a
    /// terminal record, then close their continuous D prefixes before the
    /// lifecycle owner is released. Timeout is deliberately absent.
    pub async fn close_requester_dependencies(
        &self,
        requester: DirectMutationLaneIdentity,
        owner: u64,
    ) -> Result<usize, DirectMutationError> {
        let mut lanes = self.coordinator.active_lane_ids_for_requester(requester);
        lanes.sort_unstable();
        let mut guards = Vec::with_capacity(lanes.len());
        for lane_id in &lanes {
            guards.push(self.lane_apply_lock(*lane_id).lock_owned().await);
        }
        // A reaper may have retired a D-and-grace-closed generation before
        // we acquired its lock. Recapture this exact requester under all lane
        // locks; never interpret an arbitrary InvalidIdentity as success.
        // SPSC serving teardown cannot create new requester lanes while this
        // command is active. Fail closed if that assumption is violated.
        let mut current = self.coordinator.active_lane_ids_for_requester(requester);
        current.sort_unstable();
        if current
            .iter()
            .any(|lane| lanes.binary_search(lane).is_err())
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        lanes = current;
        let leases = lanes
            .iter()
            .map(|lane| {
                self.coordinator
                    .lease_for_lane(*lane)
                    .ok_or(DirectMutationError::InvalidIdentity)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut progressed =
            self.drain_locked_lease_cuts(&leases, true)
                .await
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_OWNER_DIRECT_FAILED stage=apply owner={} lanes={:?} error={:?}",
                        owner, lanes, error
                    );
                    error
                })?;
        for lane_id in &lanes {
            progressed = progressed
                .saturating_add(self.consume_write_proofs(*lane_id, DIRECT_MUTATION_APPLY_BATCH)?);
        }
        for lane_id in &lanes {
            if !self
                .coordinator
                .lane_owner_closed(*lane_id, owner)
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_OWNER_DIRECT_FAILED stage=inspect owner={} lane={} error={:?}",
                        owner, lane_id, error
                    );
                    error
                })?
            {
                eprintln!(
                    "LEGOFS_OWNER_DIRECT_FAILED stage=open-owner owner={} lane={}",
                    owner, lane_id
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }
        if lanes
            .iter()
            .any(|lane_id| self.coordinator.pending_durability(*lane_id).is_some())
        {
            // Graceful requester teardown is one clean durability boundary,
            // not one barrier per immutable direct-mutation record.
            self.server
                .wait_clean_owner_durable_prefix()
                .await
                .map_err(|_| DirectMutationError::InvalidTransition)?;
        }
        for lane_id in &lanes {
            progressed = progressed.saturating_add(self.drain_lane_durable(*lane_id).await?);
        }
        for lane_id in lanes {
            let _ = self
                .coordinator
                .finish_revoked_lane(lane_id)
                .map_err(|error| {
                    eprintln!(
                        "LEGOFS_OWNER_DIRECT_FAILED stage=finish owner={} lane={} error={:?}",
                        owner, lane_id, error
                    );
                    error
                })?;
        }
        Ok(progressed)
    }

    /// Apply every prefix that was visible when each lane was examined.  This
    /// is used only by explicit fallback conflict barriers; resource-refill
    /// commands deliberately do not call it.
    pub async fn drain_visible_prefixes(&self) -> Result<usize, DirectMutationError> {
        let mut applied = 0usize;
        for (_, result) in self.apply_active_lanes().await {
            applied = applied.saturating_add(result?);
        }
        Ok(applied)
    }

    async fn progress_lane(&self, lane_id: u32) -> Result<usize, DirectMutationError> {
        let mut applied = self.drain_lane_applied(lane_id).await?;
        applied = applied
            .saturating_add(self.consume_write_proofs(lane_id, DIRECT_MUTATION_APPLY_BATCH)?);
        let durable = self.drain_lane_durable(lane_id).await?;
        Ok(applied.saturating_add(durable))
    }

    async fn progress_active_lanes(&self) -> Vec<(u32, Result<usize, DirectMutationError>)> {
        let lanes = self.coordinator.active_lane_ids();
        futures::future::join_all(
            lanes
                .into_iter()
                .map(|lane_id| async move { (lane_id, self.progress_lane(lane_id).await) }),
        )
        .await
    }

    /// Observe real authority durability for catalog-detached generations and
    /// release only ranges whose D and grace prerequisites are both already
    /// proven. This never initiates a persistence barrier and never treats
    /// elapsed time as evidence.
    async fn reap_revoked_lanes(&self) -> Result<usize, DirectMutationError> {
        let lane_ids = self.coordinator.revoked_lane_ids();
        let mut progressed = 0usize;
        for lane_id in lane_ids {
            progressed = progressed.saturating_add(self.reap_revoked_lane(lane_id).await?);
        }
        Ok(progressed)
    }

    async fn reap_revoked_lane(&self, lane_id: u32) -> Result<usize, DirectMutationError> {
        let lock = self.lane_apply_lock(lane_id);
        let Ok(_lane) = lock.try_lock() else {
            return Ok(0);
        };
        // The id snapshot may predate a completed retirement/reassignment.
        // Revalidate while pinned and never drain a new active generation.
        if !self.coordinator.lane_is_revoked(lane_id)? {
            return Ok(0);
        }
        // A capacity CQ may be what lets the producer publish the final proof
        // for this now-detached generation. Revoked lanes cannot advance V,
        // but they must keep consuming the already-applied proof prefix before
        // D can close and make their physical range reusable.
        let mut progressed = self.consume_write_proofs(lane_id, DIRECT_MUTATION_APPLY_BATCH)?;
        progressed = progressed.saturating_add(
            self.drain_lane_durable_budget(lane_id, None, DIRECT_MUTATION_APPLY_BATCH)
                .await?,
        );
        if self.coordinator.lane_runtime_empty(lane_id)?
            && self.coordinator.lane_dependency_closed(lane_id)?
            && self.coordinator.finish_revoked_lane(lane_id)?
        {
            progressed = progressed.saturating_add(1);
            self.signal_rollover_progress();
        }
        Ok(progressed)
    }

    async fn apply_active_lanes(&self) -> Vec<(u32, Result<usize, DirectMutationError>)> {
        let lanes = self.coordinator.active_lane_ids();
        futures::future::join_all(
            lanes
                .into_iter()
                .map(|lane_id| async move { (lane_id, self.drain_lane_applied(lane_id).await) }),
        )
        .await
    }

    /// Deterministic integration hook joining the currently visible prefixes.
    /// Production also advances A through bounded background worker rounds.
    #[doc(hidden)]
    pub async fn progress_visible_prefixes(&self) -> Result<usize, DirectMutationError> {
        let mut progressed = 0usize;
        for (_, result) in self.progress_active_lanes().await {
            progressed = progressed.saturating_add(result?);
        }
        Ok(progressed)
    }

    /// Establish authority-side inode/OpenSet state before a write-ring
    /// prefix is applied. Unlike background grouping, the independent ring is
    /// itself the terminal consumer of these creates, so a create-only lane
    /// prefix is ready work. The lane lock and captured V cut make this one
    /// exact state transition; callers never poll, time out, or resubmit it.
    pub(crate) async fn progress_write_ring_dependency(
        &self,
        dependency: DirectOfdCreateDependency,
    ) -> Result<usize, DirectMutationError> {
        let _lane = self.lane_apply_lock(dependency.lane_id).lock_owned().await;
        let lease = self
            .coordinator
            .lease_for_lane(dependency.lane_id)
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if lease.lease_generation != dependency.lease_generation {
            return Err(DirectMutationError::InvalidIdentity);
        }
        // Validate that V already contains the exact create before advancing
        // A. The ring publication is release-ordered after create V and pin
        // LIVE, so absence is a protocol error rather than a wait condition.
        if self.coordinator.visible_cut(dependency.lane_id)? <= dependency.record_sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        let progressed = self.drain_locked_lease_cuts(&[lease], false).await?;
        if !self.coordinator.exact_record_applied(dependency)? {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(progressed)
    }

    pub fn spawn_background(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let service = Arc::clone(self);
        tokio::spawn(async move {
            if !service.background_apply_enabled {
                return;
            }
            loop {
                let mut progressed;
                // Preserve each SPSC prefix while submitting independent file
                // lifetimes as one bounded authority cohort. D publication
                // only observes completed cuts; it never forces persistence.
                match service.progress_background_round().await {
                    Ok(count) => {
                        progressed = count != 0;
                    }
                    Err(error) => {
                        service.mark_apply_failed();
                        log::error!(
                            "LEGOFS_DIRECT_MUTATION_DRAIN_FAILED stage=batch-apply error={}",
                            error
                        );
                        return;
                    }
                }
                match service.reap_revoked_lanes().await {
                    Ok(count) => {
                        if count != 0 {
                            progressed = true;
                        }
                    }
                    Err(error) => log::error!(
                        "LEGOFS_DIRECT_MUTATION_DRAIN_FAILED stage=revoked-reap error={}",
                        error
                    ),
                }
                if progressed {
                    tokio::task::yield_now().await;
                } else {
                    tokio::select! {
                        _ = tokio::time::sleep(DIRECT_MUTATION_DRAIN_IDLE) => {},
                        _ = service.apply_wakeup.notified() => {},
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use legofs_common::backend::CxlPoolGeometry;
    use legofs_common::fabric::FabricRegionId;
    use legofs_common::fabric_mapping::FabricMapAccess;
    use legofs_common::lifecycle::{
        LifecycleDirtySpan, LogicalRange, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
    };
    use legofs_common::metadata::metadata::Metadata;
    use legofs_common::rpc::LegofsService;
    use legofs_common::serving_transport::direct_metadata::DirectStatMetadata;
    use legofs_common::serving_transport::direct_mutation::DirectMutationWriter;
    use legofs_common::serving_transport::gate::CxlServingGate;
    use legofs_common::serving_transport::internal::{DentryKey, TxId};
    use legofs_common::serving_transport::layout::DEFAULT_LANE_DEPTH;
    use tarpc::context::Context;

    use super::*;
    use crate::ServerConfig;

    fn publish_empty_file_lifetime(
        writer: &DirectMutationWriter,
        lease: DirectMutationLease,
        file: FileId,
        name: &[u8],
        create_txid: u64,
        release_txid: u64,
        owner: u64,
        ofd_id: u64,
    ) {
        let dentry = DentryKey::new(lease.parent, name).unwrap();
        let create_guard = writer.lock_create(&dentry).unwrap();
        let create = writer
            .prepare_create(
                &create_guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 0,
                    gid: 0,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 30,
                    mtime: 30,
                    ctime: 30,
                },
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: create_txid,
                },
                owner,
                ofd_id,
            )
            .unwrap();
        let create = writer.seal_create(create).unwrap();
        writer
            .publish_create_visible(&create_guard, create)
            .unwrap();
        drop(create_guard);

        let release_guard = writer.lock_create(&dentry).unwrap();
        let release = writer
            .prepare_writer_release(
                &release_guard,
                &dentry,
                file,
                1,
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: release_txid,
                },
                direct_ofd_token(lease, file, owner, ofd_id).unwrap(),
            )
            .unwrap();
        let release = writer.seal_writer_release(release).unwrap();
        writer
            .publish_writer_release_visible(&release_guard, &dentry, release)
            .unwrap();
    }

    fn publish_open_file(
        writer: &DirectMutationWriter,
        lease: DirectMutationLease,
        file: FileId,
        name: &[u8],
        owner: u64,
        ofd_id: u64,
    ) -> u64 {
        publish_open_file_with_txid(writer, lease, file, name, owner, ofd_id, 1)
    }

    fn publish_open_file_with_txid(
        writer: &DirectMutationWriter,
        lease: DirectMutationLease,
        file: FileId,
        name: &[u8],
        owner: u64,
        ofd_id: u64,
        txid: u64,
    ) -> u64 {
        let dentry = DentryKey::new(lease.parent, name).unwrap();
        let guard = writer.lock_create(&dentry).unwrap();
        let prepared = writer
            .prepare_create(
                &guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 0,
                    gid: 0,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 30,
                    mtime: 30,
                    ctime: 30,
                },
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: txid,
                },
                owner,
                ofd_id,
            )
            .unwrap();
        let sealed = writer.seal_create(prepared).unwrap();
        writer.publish_create_visible(&guard, sealed).unwrap() - 1
    }

    #[tokio::test]
    async fn write_ring_dependency_uses_physical_mutation_lane_identity() {
        let root = std::env::temp_dir().join(format!(
            "legofs-write-ring-dependency-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        gate.transition(gate.current().unwrap(), ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            "/second-parent".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 1),
        )
        .await
        .unwrap();
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let first = service
            .try_grant_directory(requester, Cred::root(), "/first".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        assert_eq!(first.lane_id, 0);
        let second = service
            .try_grant_directory(requester, Cred::root(), "/second-parent/file".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        assert_ne!(second.lane_id, requester.lane_id);
        let writer = DirectMutationWriter::open(Arc::clone(&mapping), layout, second).unwrap();
        let created = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: second.inode_start,
        };
        let sequence = publish_open_file(&writer, second, created, b"file", 7, 9);
        let dependency = DirectOfdCreateDependency {
            lane_id: second.lane_id,
            lease_generation: second.lease_generation,
            record_sequence: sequence,
        };

        assert_eq!(
            service
                .progress_write_ring_dependency(dependency)
                .await
                .unwrap(),
            1
        );
        assert!(coordinator.exact_record_applied(dependency).unwrap());
        assert_eq!(
            service
                .server
                .internal_read_namespace("/second-parent/file".to_owned())
                .await
                .unwrap()
                .unwrap()
                .ino,
            created.local_ino
        );
        assert_eq!(
            service
                .progress_write_ring_dependency(DirectOfdCreateDependency {
                    lane_id: requester.lane_id,
                    ..dependency
                })
                .await,
            Err(DirectMutationError::InvalidIdentity)
        );

        drop(writer);
        drop(service);
        drop(coordinator);
        drop(mapping);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rejected_catalog_publication_cancels_only_its_pending_grant() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-cancel-grant-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 256 * 1024 * 1024, 8, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let requester = |lane_id| DirectMutationLaneIdentity {
            lane_id,
            session_generation: 11,
            lane_generation: 13,
        };
        let parent = |local_ino| FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino,
        };
        let capacity = coordinator.geometry.directory_catalog.length
            / legofs_common::serving_transport::direct_mutation::DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        let bucket = |file: FileId| {
            let mut bytes = [0u8; 16];
            bytes[..4].copy_from_slice(&file.home_authority.to_le_bytes());
            bytes[4..8].copy_from_slice(&file.home_generation.to_le_bytes());
            bytes[8..].copy_from_slice(&file.local_ino.to_le_bytes());
            legofs_common::fabric::fabric_checksum(&bytes) % capacity
        };
        let first = parent(1);
        let second = (2..100_000)
            .map(parent)
            .find(|p| bucket(*p) == bucket(first))
            .unwrap();
        let grant = coordinator
            .begin_directory_grant(requester(0), first, "/first".to_owned(), Cred::root(), true)
            .unwrap()
            .unwrap();
        let first_lease = coordinator.finish_directory_grant(grant, 100, 16).unwrap();
        let pending = coordinator
            .begin_directory_grant(
                requester(1),
                second,
                "/second".to_owned(),
                Cred::root(),
                true,
            )
            .unwrap()
            .unwrap();
        let pending_lane = pending.lane.lane_id;
        // The peer wins publication while the first reservation is in flight.
        let peer = coordinator
            .begin_directory_grant(
                requester(2),
                second,
                "/second".to_owned(),
                Cred::root(),
                true,
            )
            .unwrap()
            .unwrap();
        let peer = coordinator.finish_directory_grant(peer, 200, 16).unwrap();
        let closing = coordinator
            .begin_read_conflict(first_lease.parent)
            .unwrap()
            .unwrap();
        let lane = coordinator.geometry.lane(pending_lane).unwrap();
        let roots_before = mapping.read(lane.lane.offset + 4096, 4096).unwrap();
        assert_eq!(
            coordinator.finish_directory_grant(pending, 300, 16),
            Err(DirectMutationError::MembershipChanging)
        );
        assert_eq!(
            mapping.read(lane.lane.offset + 4096, 4096).unwrap(),
            roots_before,
            "collision rejection must precede lane initialization/publication"
        );
        {
            let state = coordinator.state.lock().unwrap();
            assert!(!state.pending_by_lane.contains_key(&pending_lane));
            let membership = state.by_parent.get(&second).unwrap();
            assert!(membership.pending_lanes.is_empty());
            assert_eq!(
                membership.active_lanes.iter().copied().collect::<Vec<_>>(),
                vec![peer.lane_id]
            );
        }
        // A catalog collision is unchanged external state, not a release.
        // Register before attempting admission, exactly as the async waiter does.
        // A self-notification here makes that waiter retry within one poll and
        // prevents the owner of the odd catalog entry from being scheduled.
        for mutation in [false, true] {
            let changed = coordinator.membership_changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            let result = if mutation {
                coordinator.begin_mutation_conflict(second)
            } else {
                coordinator.begin_read_conflict(second)
            };
            assert!(matches!(
                result,
                Err(DirectMutationError::MembershipChanging)
            ));
            let waker = futures::task::noop_waker();
            let mut context = std::task::Context::from_waker(&waker);
            assert!(
                std::future::Future::poll(changed.as_mut(), &mut context).is_pending(),
                "rejected catalog admission must not notify its own membership waiter"
            );
            let state = coordinator.state.lock().unwrap();
            let membership = &state.by_parent[&second];
            assert!(!membership.read_barrier_in_progress);
            assert!(!membership.mutation_barrier_in_progress);
        }
        // The same colliding close may reject a capacity rollover before it
        // acquires a catalog claim. This is a live owner, not a corrupt lease.
        assert!(coordinator
            .begin_lane_retirement(peer.lane_id)
            .unwrap()
            .is_none());
        assert!(!coordinator.state.lock().unwrap().by_parent[&second].retirement_in_progress);
        assert_eq!(coordinator.lease_for_lane(peer.lane_id), Some(peer));
        let released = coordinator.membership_changed.notified();
        let mut released = std::pin::pin!(released);
        released.as_mut().enable();
        coordinator.finish_read_conflict(closing).unwrap();
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        assert!(std::future::Future::poll(released.as_mut(), &mut context).is_ready());
        let retirement = coordinator
            .begin_lane_retirement(peer.lane_id)
            .unwrap()
            .unwrap();
        assert!(coordinator.retirement_quiescent(&retirement).unwrap());
        coordinator
            .abort_lane_retirement(peer.lane_id, retirement)
            .unwrap();
        let barrier = coordinator
            .begin_mutation_conflict(second)
            .unwrap()
            .unwrap();
        coordinator.abort_mutation_conflict(barrier).unwrap();
        let replacement = coordinator
            .begin_directory_grant(
                requester(1),
                second,
                "/second".to_owned(),
                Cred::root(),
                true,
            )
            .unwrap()
            .unwrap();
        assert_eq!(replacement.lane.lane_id, pending_lane);
        let replacement = coordinator
            .finish_directory_grant(replacement, 400, 16)
            .unwrap();
        assert_eq!(coordinator.lease_for_lane(pending_lane), Some(replacement));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn applied_lane_handoff_does_not_reuse_physical_storage_before_d() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-handoff-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let parent = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: 1,
        };
        let claim = coordinator
            .begin_directory_grant(requester, parent, "/".to_owned(), Cred::root(), false)
            .unwrap()
            .unwrap();
        let lease = coordinator.finish_directory_grant(claim, 2, 16).unwrap();
        let writer = DirectMutationWriter::open(Arc::clone(&mapping), layout, lease).unwrap();
        publish_empty_file_lifetime(
            &writer,
            lease,
            FileId {
                home_authority: 0,
                home_generation: 10,
                local_ino: lease.inode_start,
            },
            b"sealed",
            1,
            2,
            17,
            19,
        );
        let records = coordinator.captured_unapplied_batch(lease.lane_id).unwrap();
        assert_eq!(records.len(), 2);
        for (index, record) in records.iter().enumerate() {
            coordinator
                .mark_applied(record, 100 + index as u64)
                .unwrap();
        }
        assert_eq!(
            coordinator.next_ready_write_proof(lease.lane_id).unwrap(),
            None
        );
        assert!(coordinator.lane_runtime_empty(lease.lane_id).unwrap());
        assert!(!coordinator.lane_dependency_closed(lease.lane_id).unwrap());
        assert!(
            coordinator
                .idle_reassignment_candidates(requester)
                .unwrap()
                .is_empty(),
            "a first grant must not park its SPSC command behind this lane's future receipt"
        );

        // Reproduce the production dependency where A has reached V but the
        // producer's final proof is ordered behind the capacity request on
        // the same SPSC lane. Logical handoff must detach the immutable old
        // generation immediately. Its physical storage remains quarantined
        // until P and D catch up.
        {
            let mut state = coordinator.state.lock().unwrap();
            let active = state.by_lane.get_mut(&lease.lane_id).unwrap();
            active.next_proof -= 1;
        }
        let proof_pending = coordinator
            .begin_lane_retirement(lease.lane_id)
            .unwrap()
            .unwrap();
        assert!(coordinator.retirement_quiescent(&proof_pending).unwrap());
        assert!(coordinator
            .finish_lane_handoff(lease.lane_id, &proof_pending)
            .unwrap());
        assert!(coordinator.catalog.lookup_all(parent).unwrap().is_empty());
        assert_eq!(coordinator.revoked_lane_ids(), vec![lease.lane_id]);
        assert!(coordinator
            .begin_lane_retirement(lease.lane_id)
            .unwrap()
            .is_none());
        assert_eq!(
            coordinator.finish_revoked_lane(lease.lane_id),
            Err(DirectMutationError::InvalidTransition),
            "proof-pending A>D must keep the old physical lane quarantined"
        );

        // The reaper uses this same scan after handoff. This synthetic lag
        // points at a non-write record, so it closes immediately; a real
        // writer-proof record remains here until the producer publishes P.
        assert_eq!(
            coordinator.next_ready_write_proof(lease.lane_id).unwrap(),
            None
        );
        let (next_proof, next_apply) = {
            let state = coordinator.state.lock().unwrap();
            let active = &state.by_lane[&lease.lane_id];
            (active.next_proof, active.next_apply)
        };
        assert_eq!(next_proof, next_apply);
        assert_eq!(coordinator.lease_for_lane(lease.lane_id), Some(lease));
        assert_eq!(coordinator.revoked_lane_ids(), vec![lease.lane_id]);
        assert_eq!(
            coordinator.lease_for_requester_parent(requester, parent),
            None
        );
        assert!(coordinator.catalog.lookup_all(parent).unwrap().is_empty());
        assert_eq!(
            coordinator.finish_revoked_lane(lease.lane_id),
            Err(DirectMutationError::InvalidTransition),
            "A>D must keep the old physical lane quarantined"
        );

        let replacement_claim = coordinator
            .begin_directory_grant(requester, parent, "/".to_owned(), Cred::root(), false)
            .unwrap()
            .unwrap();
        assert_ne!(replacement_claim.lane.lane_id, lease.lane_id);
        let replacement = coordinator
            .finish_directory_grant(replacement_claim, 32, 16)
            .unwrap();
        assert!(replacement.lease_generation > lease.lease_generation);

        coordinator
            .mark_dependency_closed(lease.lane_id, 0)
            .unwrap();
        coordinator
            .mark_dependency_closed(lease.lane_id, 1)
            .unwrap();
        assert!(coordinator.finish_revoked_lane(lease.lane_id).unwrap());
        assert_eq!(coordinator.lease_for_lane(lease.lane_id), None);
        assert_eq!(
            coordinator
                .state
                .lock()
                .unwrap()
                .reusable_start_by_lane
                .get(&lease.lane_id),
            Some(&2)
        );
        drop(writer);
        drop(coordinator);
        drop(mapping);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn bounded_worker_progress_and_foreground_rollover_retry() {
        let root = std::env::temp_dir().join(format!(
            "legofs-bounded-worker-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator = DirectMutationCoordinator::open(mapping, layout, 0, 10).unwrap();

        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let lease = service
            .try_grant_directory(requester, Cred::root(), "/file".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        let writer =
            DirectMutationWriter::open(Arc::clone(&coordinator.mapping), layout, lease).unwrap();
        for index in 0..20u64 {
            publish_empty_file_lifetime(
                &writer,
                lease,
                FileId {
                    home_authority: 0,
                    home_generation: 10,
                    local_ino: lease.inode_start + index,
                },
                format!("bounded-{index}").as_bytes(),
                2 * index + 1,
                2 * index + 2,
                7,
                100 + index,
            );
        }
        // A conforming producer can be publishing the next shard head while
        // the authority reads an older, already visible immutable prefix.
        // An odd seqlock means retry, not a permanently failed worker.
        let first_key = DentryKey::new(lease.parent, b"bounded-0").unwrap();
        let shard = first_key.name_digest & 63;
        let root_offset = lease.region.offset + 4096 + shard * 64;
        let stable = coordinator
            .mapping
            .load_u64(root_offset, Ordering::Acquire)
            .unwrap();
        coordinator
            .mapping
            .store_u64(root_offset, stable + 1, Ordering::Release)
            .unwrap();
        let busy = service.progress_background_round().await;
        let mut explicit = Box::pin(service.drain_ready_batches());
        assert!(
            futures::poll!(explicit.as_mut()).is_pending(),
            "an explicit sync cut must park on the same changing shard instead of returning EIO"
        );
        drop(explicit);
        coordinator
            .mapping
            .store_u64(root_offset, stable, Ordering::Release)
            .unwrap();
        assert_eq!(
            busy,
            Ok(0),
            "a changing shard must not poison background apply"
        );
        assert!(!service.apply_failed.load(Ordering::Acquire));
        let batch = coordinator.ready_unapplied_batch(lease.lane_id).unwrap();
        assert_eq!(batch.len(), DIRECT_MUTATION_APPLY_BATCH);
        // A one-record cut splits create from terminal. Projection must
        // validate the suffix against authority state without cloning it.
        let first = coordinator
            .unapplied_batch(lease.lane_id, false, 1)
            .unwrap();
        assert_eq!(first.len(), 1);
        service.apply_and_mark(&first, 0).await.unwrap();
        let suffix = coordinator
            .unapplied_batch(lease.lane_id, false, 1)
            .unwrap();
        assert!(matches!(
            suffix[0],
            DirectMutationApplyRecord::WriterRelease(_)
        ));
        let lock = service.lane_apply_lock(lease.lane_id);
        let held = lock.lock().await;
        assert!(
            !tokio::time::timeout(
                std::time::Duration::from_millis(100),
                service.retire_lane_for_reassignment(lease.lane_id)
            )
            .await
            .unwrap()
            .unwrap(),
            "foreground must return Retry even while worker owns the lane"
        );
        drop(held);
        assert!(
            !service
                .retire_lane_for_reassignment(lease.lane_id)
                .await
                .unwrap(),
            "foreground must leave the unapplied capacity to the worker"
        );
        assert_eq!(
            coordinator.visible_cut(lease.lane_id).unwrap() - lease.start_sequence,
            40
        );
        let background = service.spawn_background();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !coordinator
                .lane_visible_prefix_applied(lease.lane_id)
                .unwrap()
            {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("fair bounded worker must eventually materialize the complete cut");
        background.abort();
        assert!(background.await.unwrap_err().is_cancelled());
        assert!(coordinator.lane_runtime_empty(lease.lane_id).unwrap());
        assert_eq!(service.drain_lane_applied(lease.lane_id).await.unwrap(), 0);

        service
            .server
            .wait_clean_owner_durable_prefix()
            .await
            .unwrap();
        service.drain_lane_durable(lease.lane_id).await.unwrap();
        let retirement = coordinator
            .begin_lane_retirement(lease.lane_id)
            .unwrap()
            .unwrap();
        assert!(coordinator.retirement_quiescent(&retirement).unwrap());
        assert!(coordinator
            .finish_lane_handoff(lease.lane_id, &retirement)
            .unwrap());
        // Teardown captures the requester lanes, then waits for apply
        // admission. A background reaper may finish the revoked generation
        // while that wait is pending. It must not turn a proven closed lane
        // into a false owner-release error (or touch a reused generation).
        let lock = service.lane_apply_lock(lease.lane_id);
        let held = lock.lock().await;
        {
            let close = service.close_requester_dependencies(requester, 7);
            tokio::pin!(close);
            assert!(futures::poll!(close.as_mut()).is_pending());
            assert_eq!(
                service.reap_revoked_lanes().await.unwrap(),
                0,
                "a reaper must not bypass an existing lane pin"
            );
            // The current guard can represent a reaper that acquired the
            // pin before teardown. It retires this closed generation and
            // releases the guard; teardown must recapture after its wait.
            assert!(coordinator.finish_revoked_lane(lease.lane_id).unwrap());
            drop(held);
            assert!(
                close.await.is_ok(),
                "retirement racing clean teardown must be safe"
            );
        }
        drop(writer);
        drop(service);
        drop(coordinator);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn background_round_groups_ready_prefixes_across_lanes() {
        let root = std::env::temp_dir().join(format!(
            "legofs-cross-lane-background-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester0 = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let requester1 = DirectMutationLaneIdentity {
            lane_id: 1,
            session_generation: 17,
            lane_generation: 19,
        };
        let lease0 = service
            .try_grant_directory(requester0, Cred::root(), "/lane-zero".to_owned())
            .await
            .unwrap();
        let lease1 = service
            .try_grant_directory(requester1, Cred::root(), "/lane-one".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester0).unwrap();
        service.accept_grant_handoff_for_test(requester1).unwrap();
        let writer0 = DirectMutationWriter::open(Arc::clone(&mapping), layout, lease0).unwrap();
        let writer1 = DirectMutationWriter::open(Arc::clone(&mapping), layout, lease1).unwrap();
        publish_empty_file_lifetime(
            &writer0,
            lease0,
            FileId {
                home_authority: 0,
                home_generation: 10,
                local_ino: lease0.inode_start,
            },
            b"lane-zero",
            1,
            2,
            7,
            9,
        );
        publish_empty_file_lifetime(
            &writer1,
            lease1,
            FileId {
                home_authority: 0,
                home_generation: 10,
                local_ino: lease1.inode_start,
            },
            b"lane-one",
            1,
            2,
            8,
            10,
        );

        let before = service.server.direct_mutation_group_counters_for_test();
        assert!(service.progress_background_round().await.unwrap() >= 4);
        assert!(writer0.publication_applied(1).unwrap());
        assert!(writer1.publication_applied(1).unwrap());
        let after = service.server.direct_mutation_group_counters_for_test();
        assert_eq!(after.0, before.0 + 1);
        assert_eq!(after.1, before.1 + 2);
        assert_eq!(after.2, before.2 + 1);

        // Backlogged lanes must not each decode32 and discard the excess.
        // The next round must start after the lane that consumed the budget.
        for (writer, lease, owner) in [(&writer0, lease0, 7), (&writer1, lease1, 8)] {
            for index in 0..20u64 {
                publish_empty_file_lifetime(
                    writer,
                    lease,
                    FileId {
                        home_authority: 0,
                        home_generation: 10,
                        local_ino: lease.inode_start + index + 1,
                    },
                    format!("budget-{owner}-{index}").as_bytes(),
                    2 * index + 3,
                    2 * index + 4,
                    owner,
                    100 + index,
                );
            }
        }
        let observed = coordinator.records_observed.load(Ordering::Relaxed);
        service.progress_background_round().await.unwrap();
        assert_eq!(
            coordinator.records_observed.load(Ordering::Relaxed) - observed,
            32
        );
        assert!(writer0.publication_applied(17).unwrap());
        assert!(writer1.publication_applied(17).unwrap());
        assert!(!writer0.publication_applied(33).unwrap());
        assert!(!writer1.publication_applied(33).unwrap());
        service.progress_background_round().await.unwrap();
        assert_eq!(
            coordinator.records_observed.load(Ordering::Relaxed) - observed,
            64
        );
        assert!(writer0.publication_applied(33).unwrap());
        assert!(writer1.publication_applied(33).unwrap());
        service.progress_background_round().await.unwrap(); // finish both8-record tails
        let first = coordinator.visible_cut(lease0.lane_id).unwrap();
        for index in 0..17u64 {
            publish_open_file_with_txid(
                &writer0,
                lease0,
                FileId {
                    home_authority: 0,
                    home_generation: 10,
                    local_ino: lease0.inode_start + 22 + index,
                },
                format!("prefix-{index}").as_bytes(),
                7,
                300 + index,
                1000 + index,
            );
        }
        publish_empty_file_lifetime(
            &writer0,
            lease0,
            FileId {
                home_authority: 0,
                home_generation: 10,
                local_ino: lease0.inode_start + 39,
            },
            b"prefix-terminal",
            1100,
            1101,
            7,
            399,
        );
        for index in 0..20u64 {
            publish_empty_file_lifetime(
                &writer1,
                lease1,
                FileId {
                    home_authority: 0,
                    home_generation: 10,
                    local_ino: lease1.inode_start + 22 + index,
                },
                format!("peer-{index}").as_bytes(),
                1200 + 2 * index,
                1201 + 2 * index,
                8,
                400 + index,
            );
        }
        service.background_lane_cursor.store(0, Ordering::Relaxed);
        service.progress_background_round().await.unwrap();
        assert!(
            !writer0.publication_applied(first).unwrap(),
            "short quota must not publish a create-only prefix"
        );
        assert_eq!(
            service.background_full_lane.load(Ordering::Relaxed),
            u64::from(lease0.lane_id)
        );
        service.progress_background_round().await.unwrap();
        assert!(
            writer0.publication_applied(first + 18).unwrap(),
            "the next full reservation must reach the terminal beyond the fair quota"
        );

        drop(writer0);
        drop(writer1);
        drop(service);
        drop(coordinator);
        drop(mapping);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn first_grant_reclaims_one_state_proven_idle_lane_at_pool_capacity() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-idle-reclaim-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();
        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let mutation_lane_count = DirectMutationGeometry::new(layout).unwrap().lane_count;
        for index in 0..=mutation_lane_count {
            LegofsService::create_metadata(
                server.clone(),
                Context::current(),
                Cred::root(),
                format!("/directory-{index}"),
                Metadata::new_dir(0o755, 0, 0, i64::from(index) + 2),
            )
            .await
            .unwrap();
        }
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let mut leases = Vec::new();
        for index in 0..mutation_lane_count {
            leases.push(
                service
                    .try_grant_directory(
                        requester,
                        Cred::root(),
                        format!("/directory-{index}/file"),
                    )
                    .await
                    .unwrap(),
            );
        }
        for _ in 0..leases.len() {
            service.accept_grant_handoff_for_test(requester).unwrap();
        }
        assert_eq!(
            coordinator.active_lane_ids().len(),
            mutation_lane_count as usize
        );
        assert!(
            service
                .begin_clean_mutation_barrier(&["/directory-0/file"], &[])
                .await
                .unwrap()
                .is_none(),
            "a grant still in its CQ must block full membership revocation"
        );
        assert!(
            coordinator
                .idle_reassignment_candidates(requester)
                .unwrap()
                .is_empty(),
            "a grant still in its CQ must not be mistaken for an idle generation"
        );
        let mut writers = Vec::new();
        for (index, lease) in leases.iter().copied().enumerate() {
            let writer = DirectMutationWriter::open(Arc::clone(&mapping), layout, lease).unwrap();
            publish_empty_file_lifetime(
                &writer,
                lease,
                FileId {
                    home_authority: 0,
                    home_generation: 10,
                    local_ino: lease.inode_start,
                },
                b"file",
                1,
                2,
                100 + index as u64,
                200 + index as u64,
            );
            writers.push(writer);
        }
        assert_eq!(
            service.drain_visible_prefixes().await.unwrap(),
            usize::try_from(mutation_lane_count).unwrap() * 2
        );
        service.close_durable_dependencies(None).await.unwrap();
        assert_eq!(
            coordinator
                .idle_reassignment_candidates(requester)
                .unwrap()
                .len(),
            mutation_lane_count as usize,
            "only dependency-closed generations with publication history are reclaimable"
        );
        // An idle apply scan may own each mutex without changing any cursor.
        // Pool exhaustion must await that mutex release, not escape as a
        // capacity fallback that requires another client command.
        let mut idle_scans = Vec::new();
        for lease in &leases {
            idle_scans.push(service.lane_apply_lock(lease.lane_id).lock_owned().await);
        }
        let attempts = coordinator.counters().lease_attempts;
        let mut grant = Box::pin(service.try_grant_directory(
            requester,
            Cred::root(),
            format!("/directory-{mutation_lane_count}/file"),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                assert!(
                    futures::poll!(grant.as_mut()).is_pending(),
                    "an idle apply mutex must not become a client-visible capacity fallback"
                );
                if coordinator.counters().lease_attempts > attempts {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(idle_scans);
        let reclaimed = tokio::time::timeout(std::time::Duration::from_secs(5), grant)
            .await
            .expect("mutex release must wake the original capacity request")
            .expect("the capacity request must reclaim an explicitly idle lane");
        service.accept_grant_handoff_for_test(requester).unwrap();
        assert_eq!(reclaimed.lane_id, leases[0].lane_id);
        assert_ne!(reclaimed.lease_generation, leases[0].lease_generation);
        assert_eq!(
            coordinator.active_lane_ids().len(),
            mutation_lane_count as usize
        );
        drop(writers);
        drop(service);
        drop(coordinator);
        drop(mapping);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn membership_barrier_waits_park_until_real_release() {
        let root = std::env::temp_dir().join(format!(
            "legofs-membership-wait-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator = DirectMutationCoordinator::open(mapping, layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let lease = service
            .try_grant_directory(requester, Cred::root(), "/first".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        struct WakeCount(AtomicU64);
        impl std::task::Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        for mutation in [false, true] {
            let held = service.begin_read_barrier(&["/first"], &[]).await.unwrap();
            let wake_count = Arc::new(WakeCount(AtomicU64::new(0)));
            let waker = std::task::Waker::from(Arc::clone(&wake_count));
            let mut context = std::task::Context::from_waker(&waker);
            let waiting = async {
                if mutation {
                    let barrier = service
                        .begin_transient_mutation_barrier(&["/first"], &[])
                        .await?;
                    service.abort_clean_mutation_barrier(barrier)?;
                } else {
                    let barrier = service.begin_read_barrier(&["/first"], &[]).await?;
                    service.finish_read_barrier(barrier)?;
                }
                Ok::<(), DirectMutationError>(())
            };
            tokio::pin!(waiting);
            for _ in 0..16 {
                assert!(std::future::Future::poll(waiting.as_mut(), &mut context).is_pending());
                assert_eq!(
                    wake_count.0.load(Ordering::Relaxed),
                    0,
                    "unchanged membership must not self-wake and consume execution polls"
                );
            }
            tokio::task::yield_now().await;
            assert_eq!(
                wake_count.0.load(Ordering::Relaxed),
                0,
                "waiter must remain parked after a scheduler turn"
            );
            service.finish_read_barrier(held).unwrap();
            assert!(
                wake_count.0.load(Ordering::Relaxed) > 0,
                "real membership release alone must wake the waiter"
            );
            tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                .await
                .unwrap()
                .unwrap();
        }
        // Pending grant completion AND cancellation are real enabling events.
        // Test coordinator notifications directly, without background polling.
        for cancel in [true, false] {
            let parent = FileId {
                local_ino: if cancel { 700 } else { 701 },
                ..lease.parent
            };
            let grant = coordinator
                .begin_directory_grant(requester, parent, "/pending".to_owned(), Cred::root(), true)
                .unwrap()
                .unwrap();
            let waiting = service.begin_membership_conflict(parent, false);
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            if cancel {
                coordinator.cancel_directory_grant(&grant).unwrap();
                assert!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                        .await
                        .unwrap()
                        .unwrap()
                        .is_none()
                );
            } else {
                coordinator.finish_directory_grant(grant, 1000, 16).unwrap();
                let read = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                coordinator.finish_read_conflict(read).unwrap();
                for retire in [false, true] {
                    let held = coordinator
                        .begin_mutation_conflict(parent)
                        .unwrap()
                        .unwrap();
                    let waiting = service.begin_membership_conflict(parent, false);
                    tokio::pin!(waiting);
                    assert!(futures::poll!(waiting.as_mut()).is_pending());
                    if retire {
                        coordinator.finish_mutation_conflict(held).unwrap();
                    } else {
                        coordinator.abort_mutation_conflict(held).unwrap();
                    }
                    let claim = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                        .await
                        .unwrap()
                        .unwrap();
                    if retire {
                        assert!(claim.is_none());
                    } else {
                        coordinator.finish_read_conflict(claim.unwrap()).unwrap();
                    }
                }
            }
        }
        for retire in [false, true] {
            let held = coordinator
                .begin_lane_retirement(lease.lane_id)
                .unwrap()
                .unwrap();
            let waiting = service.begin_membership_conflict(lease.parent, false);
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            if retire {
                coordinator
                    .finish_lane_retirement(lease.lane_id, held)
                    .unwrap();
            } else {
                coordinator
                    .abort_lane_retirement(lease.lane_id, held)
                    .unwrap();
            }
            let claim = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                .await
                .unwrap()
                .unwrap();
            if retire {
                assert!(claim.is_none());
            } else {
                coordinator.finish_read_conflict(claim.unwrap()).unwrap();
            }
        }
        let parent = FileId {
            local_ino: 702,
            ..lease.parent
        };
        let grant = coordinator
            .begin_directory_grant(requester, parent, "/failure".to_owned(), Cred::root(), true)
            .unwrap()
            .unwrap();
        {
            let waiting = service.begin_membership_conflict(parent, false);
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            service.mark_apply_failed();
            assert!(matches!(
                tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                    .await
                    .unwrap(),
                Err(DirectMutationError::InvalidTransition)
            ));
        }
        coordinator.cancel_directory_grant(&grant).unwrap();
        drop(service);
        drop(coordinator);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn capacity_rollover_wakes_when_peer_sync_applies_last_prefix() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-service-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let lease = service
            .try_grant_directory(requester, Cred::root(), "/first".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        let writer = DirectMutationWriter::open(mapping, layout, lease).unwrap();
        let file = FileId {
            local_ino: lease.inode_start,
            ..lease.parent
        };
        publish_empty_file_lifetime(&writer, lease, file, b"first", 1, 2, 7, 9);
        struct WakeCount(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let wakes = Arc::new(WakeCount(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&wakes));
        let mut cx = std::task::Context::from_waker(&waker);
        let mut waiting = Box::pin(service.complete_capacity_rollover(lease));
        assert!(std::future::Future::poll(waiting.as_mut(), &mut cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
        // Another rank's sync owns the last A/P/D transition. No background
        // worker, clock advance, or manual repoll may supply a missing wake.
        assert!(service.close_durable_dependencies(None).await.unwrap() > 0);
        assert!(coordinator
            .lane_visible_prefix_applied(lease.lane_id)
            .unwrap());
        assert!(coordinator.lane_runtime_empty(lease.lane_id).unwrap());
        assert!(coordinator.lane_dependency_closed(lease.lane_id).unwrap());
        assert!(
            wakes.0.load(Ordering::Relaxed) > 0,
            "peer sync reached V=A and closed D/OFD but did not wake capacity waiter"
        );
        assert!(matches!(
            std::future::Future::poll(waiting.as_mut(), &mut cx),
            std::task::Poll::Ready(Ok(()))
        ));
        drop(waiting);
        drop(writer);
        drop(service);
        drop(coordinator);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn capacity_rollover_wakes_when_foreground_applies_last_prefix() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-service-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator =
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let lease = service
            .try_grant_directory(requester, Cred::root(), "/first".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        let writer = DirectMutationWriter::open(mapping, layout, lease).unwrap();
        let file = FileId {
            local_ino: lease.inode_start,
            ..lease.parent
        };
        publish_empty_file_lifetime(&writer, lease, file, b"first", 1, 2, 7, 9);
        struct WakeCount(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let wakes = Arc::new(WakeCount(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&wakes));
        let mut cx = std::task::Context::from_waker(&waker);
        let mut waiting = Box::pin(service.complete_capacity_rollover(lease));
        assert!(std::future::Future::poll(waiting.as_mut(), &mut cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
        // A foreground dependency drain owns the last A transition. No background
        // worker, clock advance, or manual repoll may supply a missing wake.
        assert!(service.drain_lane_applied(lease.lane_id).await.unwrap() > 0);
        assert!(coordinator
            .lane_visible_prefix_applied(lease.lane_id)
            .unwrap());
        assert!(coordinator.lane_runtime_empty(lease.lane_id).unwrap());
        assert!(
            wakes.0.load(Ordering::Relaxed) > 0,
            "foreground drain reached V=A and closed OFD but did not wake capacity waiter"
        );
        assert!(matches!(
            std::future::Future::poll(waiting.as_mut(), &mut cx),
            std::task::Poll::Ready(Ok(()))
        ));
        drop(waiting);
        drop(writer);
        drop(service);
        drop(coordinator);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn capacity_rollover_wakes_on_idle_lane_mutex_release() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-service-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator = DirectMutationCoordinator::open(mapping, layout, 0, 10).unwrap();
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let requester = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let lease = service
            .try_grant_directory(requester, Cred::root(), "/first".to_owned())
            .await
            .unwrap();
        service.accept_grant_handoff_for_test(requester).unwrap();
        let before_publication = service.rollover_progress_epoch.load(Ordering::Acquire);
        service.signal_rollover_progress();
        {
            let wait = service.wait_for_protocol_progress(before_publication);
            tokio::pin!(wait);
            assert!(
                matches!(
                    futures::poll!(wait.as_mut()),
                    std::task::Poll::Ready(Ok(()))
                ),
                "progress between failed publication and park must not be lost"
            );
        }
        let peer = DirectMutationLaneIdentity {
            lane_id: 1,
            session_generation: 17,
            lane_generation: 19,
        };
        let barrier = service.begin_read_barrier(&["/first"], &[]).await.unwrap();
        let attempts = coordinator.counters().lease_attempts;
        {
            let joining =
                service.try_grant_directory_for_open(peer, Cred::root(), "/peer".to_owned(), None);
            tokio::pin!(joining);
            let mut admission_observed = false;
            for _ in 0..100_000 {
                assert!(futures::poll!(joining.as_mut()).is_pending(),
                    "a new participant must wait for the existing barrier, not fall back to client retry");
                if coordinator.counters().lease_attempts > attempts {
                    admission_observed = true;
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                admission_observed,
                "drive the actual admission, not just the preliminary metadata await"
            );
            service.finish_read_barrier(barrier).unwrap();
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), joining.as_mut())
                .await
                .expect("barrier completion must wake the original request")
                .unwrap();
            assert!(matches!(outcome, DirectMutationGrantOutcome::Granted(_)));
        }
        service.accept_grant_handoff_for_test(peer).unwrap();
        let lock = service.lane_apply_lock(lease.lane_id);
        let held = lock.lock().await;
        let epoch = service.rollover_progress_epoch.load(Ordering::Acquire);
        {
            let rollover = service.complete_capacity_rollover(lease);
            tokio::pin!(rollover);
            assert!(futures::poll!(rollover.as_mut()).is_pending());
            // Simulate a no-op background scan: only mutex release, no records
            // applied and no protocol-progress notification or timer advance.
            drop(held);
            assert_eq!(
                service.rollover_progress_epoch.load(Ordering::Acquire),
                epoch
            );
            assert!(
                matches!(
                    futures::poll!(rollover.as_mut()),
                    std::task::Poll::Ready(Ok(()))
                ),
                "idle lane release must wake the original capacity request"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_rollover_parks_one_request_until_fresh_generation() {
        let root = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-service-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region_path = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region_path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 0, 10, 1, 1, 1)
            .unwrap();
        let closed = gate.current().unwrap();
        gate.transition(closed, ServingGateState::Serving, 1)
            .unwrap();

        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        config.lifecycle_direct_final = true;
        config.lifecycle_device = Some(root.join("lifecycle.pool").display().to_string());
        config.lifecycle_max_extents = 128;
        config.cxl_map_alignment = 4096;
        config.lifecycle_pool_size =
            CxlPoolGeometry::new_aligned(1, config.lifecycle_max_extents, config.cxl_map_alignment)
                .unwrap()
                .required_bytes as u64;
        let server = LegofsServer::new(&config);
        let coordinator = DirectMutationCoordinator::open(mapping, layout, 0, 10).unwrap();
        let allocator_before_disabled = server.direct_mutation_allocator_next_inode_for_test();
        let disabled =
            DirectMutationService::new_disabled(Arc::clone(&coordinator), server.clone());
        assert!(disabled
            .try_grant_directory(
                DirectMutationLaneIdentity {
                    lane_id: 0,
                    session_generation: 11,
                    lane_generation: 13,
                },
                Cred::root(),
                "/disabled".to_owned(),
            )
            .await
            .is_none());
        assert_eq!(
            server.direct_mutation_allocator_next_inode_for_test(),
            allocator_before_disabled,
            "the production gate must reject create-only leases without durable work"
        );
        assert_eq!(coordinator.counters().lease_attempts, 0);
        drop(disabled);

        let lane = DirectMutationLaneIdentity {
            lane_id: 0,
            session_generation: 11,
            lane_generation: 13,
        };
        let competing_lane = DirectMutationLaneIdentity {
            lane_id: 1,
            session_generation: 17,
            lane_generation: 19,
        };
        let root_parent = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: 1,
        };
        let pending_claim = coordinator
            .begin_directory_grant(lane, root_parent, "/".to_owned(), Cred::root(), false)
            .unwrap()
            .expect("the first production participant must reserve the directory");
        assert!(coordinator
            .begin_directory_grant(
                competing_lane,
                root_parent,
                "/".to_owned(),
                Cred::root(),
                false,
            )
            .unwrap()
            .is_none());
        coordinator.cancel_directory_grant(&pending_claim).unwrap();

        // The production command-free profile admits multiple SPSC producer
        // lanes for one parent through per-lane bakery words.
        let service = DirectMutationService::new_command_free(Arc::clone(&coordinator), server);
        let lease = service
            .try_grant_directory(lane, Cred::root(), "/first".to_owned())
            .await
            .expect("eligible local root must receive a lease");
        service.accept_grant_handoff_for_test(lane).unwrap();
        assert_eq!(lease.parent.local_ino, 1);
        let expected_inode_grant = u32::try_from(
            DirectMutationGeometry::new(layout)
                .unwrap()
                .lane(lease.lane_id)
                .unwrap()
                .capacity()
                / DIRECT_MUTATION_RECORDS_PER_FILE,
        )
        .unwrap();
        assert_eq!(lease.inode_count, expected_inode_grant);
        assert!(lease.inode_count > 64);
        assert_eq!(coordinator.counters().lease_grants, 1);
        let pending_join = coordinator
            .begin_directory_grant(
                competing_lane,
                root_parent,
                "/".to_owned(),
                Cred::root(),
                true,
            )
            .unwrap()
            .expect("a peer join must reserve a second mutation arena");
        assert_eq!(
            coordinator
                .stable_lease_for_requester_parent(lane, root_parent)
                .unwrap(),
            Some(lease),
            "a pending peer join must not force the established requester to resubmit its command"
        );
        coordinator.cancel_directory_grant(&pending_join).unwrap();
        let allocator_after_grant = service
            .server
            .direct_mutation_allocator_next_inode_for_test();
        let replayed_lease = service
            .try_grant_directory(lane, Cred::root(), "/second".to_owned())
            .await
            .expect("the same requester-parent lease must be replayable");
        service.accept_grant_handoff_for_test(lane).unwrap();
        assert_eq!(replayed_lease, lease);
        assert_eq!(
            service
                .server
                .direct_mutation_allocator_next_inode_for_test(),
            allocator_after_grant,
            "replaying an existing lease must not consume another durable inode grant"
        );

        let conflicting_lane = competing_lane;
        let second_lease = service
            .try_grant_directory(
                conflicting_lane,
                Cred::root(),
                "/conflicting-parent".to_owned(),
            )
            .await
            .expect("a second SPSC lane must join the shared parent");
        service
            .accept_grant_handoff_for_test(conflicting_lane)
            .unwrap();
        assert_eq!(
            service
                .server
                .direct_mutation_allocator_next_inode_for_test(),
            allocator_after_grant + u64::from(expected_inode_grant),
            "one accepted shared-parent member consumes exactly one durable grant"
        );
        assert_eq!(second_lease.parent, lease.parent);
        assert_eq!(
            second_lease.directory_incarnation,
            lease.directory_incarnation
        );
        assert_ne!(second_lease.lease_generation, lease.lease_generation);
        let members = coordinator.catalog.lookup_all(lease.parent).unwrap();
        assert_eq!(members.len(), 2);
        assert_eq!(
            members[0].directory_incarnation,
            lease.directory_incarnation
        );
        assert_eq!(
            members[1].directory_incarnation,
            lease.directory_incarnation
        );

        let client_mapping = Arc::new(
            FabricRegionMapping::open(
                &region_path,
                0,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let writer =
            DirectMutationWriter::open(Arc::clone(&client_mapping), layout, lease).unwrap();
        let file = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: lease.inode_start,
        };
        let dentry = DentryKey::new(lease.parent, b"alpha").unwrap();
        let guard = writer.lock_create(&dentry).unwrap();
        let prepared = writer
            .prepare_create(
                &guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 0,
                    gid: 0,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 20,
                    mtime: 20,
                    ctime: 20,
                },
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: 1,
                },
                7,
                9,
            )
            .unwrap();
        let sealed = writer.seal_create(prepared).unwrap();
        writer.publish_create_visible(&guard, sealed).unwrap();
        drop(guard);

        let second_writer =
            DirectMutationWriter::open(client_mapping, layout, second_lease).unwrap();
        let second_file = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: second_lease.inode_start,
        };
        let second_dentry = DentryKey::new(second_lease.parent, b"beta").unwrap();
        let second_guard = second_writer.lock_create(&second_dentry).unwrap();
        let second_prepared = second_writer
            .prepare_create(
                &second_guard,
                &second_dentry,
                second_file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 0,
                    gid: 0,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 20,
                    mtime: 20,
                    ctime: 20,
                },
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: 1,
                },
                8,
                10,
            )
            .unwrap();
        let second_sealed = second_writer.seal_create(second_prepared).unwrap();
        second_writer
            .publish_create_visible(&second_guard, second_sealed)
            .unwrap();
        drop(second_guard);

        // A read conflict on /alpha closes only its parent membership, but
        // must capture both producer lanes admitted into that parent. The
        // barrier stays odd until the authoritative read completes.
        for lane in coordinator.publication_lane_ids() {
            assert!(coordinator.background_unapplied_batch(lane, 1).unwrap().is_empty(),
                "a one-record scheduling quota must retain the full create-only readiness threshold");
        }
        let background = service.spawn_background();
        tokio::task::yield_now().await;
        assert!(
            !background.is_finished(),
            "production must own an active apply worker"
        );
        background.abort();
        assert!(background.await.unwrap_err().is_cancelled());
        let mut active_lanes = coordinator.active_lane_ids();
        active_lanes.sort_unstable();
        assert_eq!(active_lanes, vec![0, 1]);
        assert!(coordinator.next_unapplied(0).unwrap().is_some());
        assert!(coordinator.next_unapplied(1).unwrap().is_some());
        assert_eq!(
            service.drain_ready_batches().await.unwrap(),
            0,
            "background batching must not materialize still-open create-only prefixes"
        );
        let counters_before = service.server.direct_mutation_group_counters_for_test();
        let ready_at = tokio::time::Instant::now();
        let barrier = service.begin_read_barrier(&["/alpha"], &[]).await.unwrap();
        assert_eq!(
            tokio::time::Instant::now(),
            ready_at,
            "a captured ready cohort needs no timer to invent future arrivals"
        );
        assert_eq!(barrier.claims.len(), 1);
        let mut barrier_lanes = barrier.claims[0].catalog.member_lane_ids().to_vec();
        barrier_lanes.sort_unstable();
        assert_eq!(barrier_lanes, vec![0, 1]);
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent),
            Err(DirectMutationError::MembershipChanging),
            "the relevant membership must remain closed through dispatch"
        );
        let counters_after = service.server.direct_mutation_group_counters_for_test();
        assert_eq!(
            counters_after.0,
            counters_before.0 + 1,
            "one sweep must produce one create commit group"
        );
        assert_eq!(
            counters_after.1,
            counters_before.1 + 2,
            "the create group must contain both producer lanes"
        );
        assert_eq!(
            counters_after.2,
            counters_before.2 + 1,
            "both creates must use one metadata-WAL durability barrier"
        );
        service.finish_read_barrier(barrier).unwrap();
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent).unwrap().len(),
            2
        );
        assert_eq!(service.drain_visible_prefixes().await.unwrap(), 0);
        assert!(coordinator.pending_durable(0).is_some());
        assert!(coordinator.pending_durable(1).is_some());
        assert_eq!(
            service.drain_lane_durable(0).await.unwrap(),
            1,
            "background cursor progress must consume an already durable target without forcing a boundary"
        );
        assert_eq!(coordinator.pending_durable(0), None);
        assert!(
            !service
                .retire_lane_for_reassignment(lease.lane_id)
                .await
                .unwrap(),
            "arena rotation must not turn an A>D prefix into a foreground fence"
        );
        assert_eq!(
            service.close_durable_dependencies(None).await.unwrap(),
            1,
            "the explicit sync boundary advances only the remaining A>D prefix"
        );
        let materialized = service
            .server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(materialized.ino, file.local_ino);
        assert_eq!(coordinator.pending_durable(0), None);
        let second_materialized = service
            .server
            .internal_read_namespace("/beta".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_materialized.ino, second_file.local_ino);
        assert_eq!(coordinator.pending_durable(1), None);
        assert!(!service
            .complete_generic_close_handoff(conflicting_lane, "/beta", second_file.local_ino, 8, 11)
            .unwrap());
        assert_eq!(
            service.complete_generic_close_handoff(
                conflicting_lane,
                "/wrong",
                second_file.local_ino,
                8,
                10
            ),
            Err(DirectMutationError::InvalidTransition)
        );
        assert!(service
            .complete_generic_close_handoff_by_identity(
                conflicting_lane,
                second_file.local_ino,
                8,
                10,
            )
            .unwrap());
        assert!(!service
            .complete_generic_close_handoff_by_identity(
                conflicting_lane,
                second_file.local_ino,
                8,
                10,
            )
            .unwrap());

        LegofsService::create_metadata(
            service.server.clone(),
            Context::current(),
            Cred::root(),
            "/pooled-parent".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 35),
        )
        .await
        .unwrap();
        let pooled = service
            .try_grant_directory(lane, Cred::root(), "/pooled-parent/file".to_owned())
            .await
            .expect("one transport lane must lazily acquire another mutation arena");
        service.accept_grant_handoff_for_test(lane).unwrap();
        assert_eq!(pooled.lane_id, 2);
        assert_eq!(coordinator.lease_for_lane(lease.lane_id), Some(lease));
        assert_eq!(
            coordinator.conflicting_parents(&["/alpha"], &[]),
            vec![lease.parent],
            "an unrelated directory lease must not enter the read barrier"
        );
        assert_eq!(
            coordinator.conflicting_parents(&["/pooled-parent/file"], &[]),
            vec![pooled.parent]
        );
        assert!(service
            .retire_lane_for_reassignment(pooled.lane_id)
            .await
            .unwrap());

        assert!(
            service
                .begin_clean_mutation_barrier(&["/alpha"], &[])
                .await
                .unwrap()
                .is_none(),
            "full revocation must still refuse a directory with a live direct OFD"
        );
        let captured_reader = DirectMutationLaneIdentity {
            lane_id: 2,
            session_generation: 29,
            lane_generation: 31,
        };
        coordinator
            .reader_registry
            .register(captured_reader)
            .unwrap();
        let captured_reader_layout = layout.lane(captured_reader.lane_id).unwrap();
        coordinator
            .mapping
            .store_u64(
                captured_reader_layout.direct_reader_active_offset,
                1,
                Ordering::Release,
            )
            .unwrap();
        let transient = service
            .begin_transient_mutation_barrier(&["/alpha"], &[])
            .await
            .expect("an authoritative remove must serialize without allocating a new lane");
        assert_eq!(transient.claims.len(), 1);
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent),
            Err(DirectMutationError::MembershipChanging),
            "the transient barrier must close membership across authority dispatch"
        );
        let reopened = {
            let parked_grant =
                service.try_grant_directory_for_open(lane, Cred::root(), "/alpha".to_owned(), None);
            tokio::pin!(parked_grant);
            assert!(
                futures::poll!(parked_grant.as_mut()).is_pending(),
                "an existing requester must keep its original SQE parked behind the barrier"
            );
            assert!(
                !service
                    .finish_or_reopen_remove_mutation_barrier(transient)
                    .await
                    .unwrap(),
                "remove completion must reopen instead of waiting on another lane's reader epoch"
            );
            let DirectMutationGrantOutcome::Granted(reopened) = parked_grant.await.unwrap() else {
                panic!(
                    "the parked request must receive its existing capability without resubmission"
                )
            };
            reopened
        };
        assert_eq!(reopened, lease);
        service.accept_grant_handoff_for_test(lane).unwrap();
        coordinator
            .mapping
            .store_u64(
                captured_reader_layout.direct_reader_active_offset,
                0,
                Ordering::Release,
            )
            .unwrap();
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent).unwrap().len(),
            2,
            "the transient remove boundary must reopen the unchanged producer set"
        );
        assert!(
            writer.lock_create(&dentry).is_ok(),
            "reopening the transient barrier must preserve the live direct OFD"
        );

        let grant = service
            .server
            .direct_mutation_acquire_arena_for_test(7, FabricRegionId::from_u128(0x711e))
            .unwrap();
        assert_eq!(grant.data_length, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES);
        let version_guard = writer.lock_create(&dentry).unwrap();
        let prepared = writer
            .prepare_file_version_and_release(
                &version_guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 0,
                    gid: 0,
                    nlink: 1,
                    size: 3901,
                    blocks: 8,
                    atime: 20,
                    mtime: 22,
                    ctime: 22,
                },
                2,
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: 2,
                },
                7,
                9,
                direct_ofd_token(lease, file, 7, 9).unwrap(),
                grant,
                LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap(),
                LifecycleDirtySpan {
                    offset: 0,
                    length: 3901,
                },
                true,
                true,
            )
            .unwrap();
        let sealed = writer.seal_file_version(prepared).unwrap();
        writer
            .publish_file_version_visible(&version_guard, &dentry, sealed)
            .unwrap();
        drop(version_guard);

        let version_barrier = service.begin_read_barrier(&["/alpha"], &[]).await.unwrap();
        assert_eq!(version_barrier.claims.len(), 1);
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent),
            Err(DirectMutationError::MembershipChanging)
        );
        let materialized = service
            .server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(materialized.ino, file.local_ino);
        assert_eq!(materialized.size, 3901);
        service.finish_read_barrier(version_barrier).unwrap();
        assert_eq!(
            service.close_requester_dependencies(lane, 7).await.unwrap(),
            1
        );
        assert_eq!(coordinator.pending_durable(0), None);
        assert_eq!(service.drain_lane_applied(0).await.unwrap(), 0);

        let empty_file = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: lease.inode_start + 1,
        };
        publish_empty_file_lifetime(&writer, lease, empty_file, b"empty", 3, 4, 17, 19);
        let second_empty_file = FileId {
            home_authority: 0,
            home_generation: 10,
            local_ino: lease.inode_start + 2,
        };
        publish_empty_file_lifetime(
            &writer,
            lease,
            second_empty_file,
            b"empty-two",
            5,
            6,
            17,
            23,
        );

        let counters_before_batch = service.server.direct_mutation_group_counters_for_test();
        assert_eq!(service.drain_ready_batches().await.unwrap(), 4);
        let counters_after_batch = service.server.direct_mutation_group_counters_for_test();
        assert_eq!(counters_after_batch.0, counters_before_batch.0 + 1);
        assert_eq!(counters_after_batch.1, counters_before_batch.1 + 2);
        assert_eq!(counters_after_batch.2, counters_before_batch.2 + 1);
        assert_eq!(
            service
                .close_requester_dependencies(lane, 99)
                .await
                .unwrap_err(),
            DirectMutationError::InvalidTransition,
            "a teardown cannot close another owner's direct prefix"
        );
        assert_eq!(
            service
                .close_requester_dependencies(lane, 17)
                .await
                .unwrap(),
            4,
            "graceful teardown must close this requester's continuous D prefix"
        );
        let empty = service
            .server
            .internal_read_namespace("/empty".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(empty.ino, empty_file.local_ino);
        assert_eq!(empty.size, 0);
        let second_empty = service
            .server
            .internal_read_namespace("/empty-two".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_empty.ino, second_empty_file.local_ino);
        assert_eq!(second_empty.size, 0);
        assert_eq!(coordinator.pending_durable(0), None);

        let empty_dentry = DentryKey::new(lease.parent, b"empty").unwrap();
        assert!(writer.publication_applied(3).unwrap());
        let unlink_guard = writer.lock_create(&empty_dentry).unwrap();
        let unlink = writer
            .prepare_unlink(
                &unlink_guard,
                &empty_dentry,
                empty_file,
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: 7,
                },
                17,
            )
            .unwrap();
        let unlink = writer.seal_unlink(unlink).unwrap();
        writer
            .publish_unlink_visible(&unlink_guard, unlink)
            .unwrap();
        drop(unlink_guard);
        // Conflict barriers publish the catalog generation as odd before
        // draining their captured prefixes. Authority apply must consume its
        // captured lease instead of trying to enter again as a direct reader.
        let unlink_barrier = service.begin_read_barrier(&["/empty"], &[]).await.unwrap();
        assert_eq!(unlink_barrier.claims.len(), 1);
        assert_eq!(
            coordinator.catalog.lookup_all(lease.parent),
            Err(DirectMutationError::MembershipChanging)
        );
        assert!(service
            .server
            .internal_read_namespace("/empty".to_owned())
            .await
            .unwrap()
            .is_none());
        service.finish_read_barrier(unlink_barrier).unwrap();
        assert_eq!(
            service
                .close_requester_dependencies(lane, 17)
                .await
                .unwrap(),
            1
        );
        assert_eq!(coordinator.pending_durable(0), None);

        LegofsService::create_metadata(
            service.server.clone(),
            Context::current(),
            Cred::root(),
            "/new-parent".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 40),
        )
        .await
        .unwrap();

        // Lane 2 is not a producer for the old directory, but it may have
        // entered the authority-local direct-read epoch before observing the
        // catalog close. Reassignment must wait for that reader as well as
        // the producer lanes captured in the retire claim.
        coordinator
            .reader_registry
            .register(captured_reader)
            .unwrap();
        let non_member = layout.lane(2).unwrap();
        coordinator
            .mapping
            .store_u64(non_member.direct_reader_active_offset, 1, Ordering::Release)
            .unwrap();
        let retire = coordinator
            .begin_lane_retirement(lane.lane_id)
            .unwrap()
            .expect("the dependency-closed lane must begin retirement");
        assert!(!coordinator.retirement_quiescent(&retire).unwrap());

        // A lane admitted only after the odd catalog generation was
        // published cannot have acquired the retired root.  It must not be
        // added retroactively to this grace period, even if it is already in
        // a later read epoch by the time the authority polls for quiescence.
        coordinator
            .reader_registry
            .register(DirectMutationLaneIdentity {
                lane_id: 3,
                session_generation: 37,
                lane_generation: 41,
            })
            .unwrap();
        let late_joiner = layout.lane(3).unwrap();
        coordinator
            .mapping
            .store_u64(
                late_joiner.direct_reader_active_offset,
                1,
                Ordering::Release,
            )
            .unwrap();
        coordinator
            .mapping
            .store_u64(non_member.direct_reader_active_offset, 0, Ordering::Release)
            .unwrap();
        assert!(
            coordinator.retirement_quiescent(&retire).unwrap(),
            "the grace period must wait only for the membership captured at catalog close"
        );
        coordinator
            .mapping
            .store_u64(
                late_joiner.direct_reader_active_offset,
                0,
                Ordering::Release,
            )
            .unwrap();
        coordinator
            .abort_lane_retirement(lane.lane_id, retire)
            .unwrap();

        LegofsService::create_metadata(
            service.server.clone(),
            Context::current(),
            Cred::root(),
            "/rollover-parent".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 45),
        )
        .await
        .unwrap();
        let rollover_lease = service
            .try_grant_directory(lane, Cred::root(), "/rollover-parent/first".to_owned())
            .await
            .expect("the isolated rollover parent must receive a clean lane");
        service.accept_grant_handoff_for_test(lane).unwrap();
        let rollover_lock = service.lane_apply_lock(rollover_lease.lane_id);
        assert!(
            !coordinator.requester_handoff_pending(lane.lane_id).unwrap(),
            "the capacity request must start after accepting every earlier grant"
        );
        let held_rollover_lock = rollover_lock.lock().await;
        let rollover = service.try_grant_directory_for_open(
            lane,
            Cred::root(),
            "/rollover-parent/capacity-next".to_owned(),
            Some(DirectMutationCapacitySignal {
                lane_id: rollover_lease.lane_id,
                lease_generation: rollover_lease.lease_generation,
            }),
        );
        let rollover = {
            tokio::pin!(rollover);
            assert!(
                futures::poll!(rollover.as_mut()).is_pending(),
                "the original request must park instead of returning Retry while progress owns the lane"
            );
            drop(held_rollover_lock);
            let mut completed = None;
            for _ in 0..100_000 {
                // Mutex release is the only transition. An idle worker has
                // no A/D change and must not need a synthetic notification.
                if let std::task::Poll::Ready(result) = futures::poll!(rollover.as_mut()) {
                    completed = Some(result.unwrap());
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::advance(std::time::Duration::from_millis(1)).await;
            }
            completed.expect("the parked request must wake on real progress")
        };
        let DirectMutationGrantOutcome::Granted(rolled) = rollover else {
            panic!("a dependency-closed capacity signal must grant a fresh lease")
        };
        service.accept_grant_handoff_for_test(lane).unwrap();
        assert_eq!(rolled.parent, rollover_lease.parent);
        assert_eq!(rolled.start_sequence, rollover_lease.start_sequence);
        assert!(rolled.lease_generation > rollover_lease.lease_generation);
        assert_eq!(
            service
                .drain_ready_lane_ids(vec![lease.lane_id])
                .await
                .unwrap(),
            0,
            "the fresh lease must start with no hidden publication work"
        );
        assert!(service
            .retire_lane_for_reassignment(rolled.lane_id)
            .await
            .unwrap());
        assert!(
            service
                .retire_lane_for_reassignment(lease.lane_id)
                .await
                .unwrap(),
            "the original root lane remains independently eligible for retirement"
        );

        let replacement = service
            .try_grant_directory(lane, Cred::root(), "/new-parent/file".to_owned())
            .await
            .expect("a clean lane must rotate to the requested local parent");
        service.accept_grant_handoff_for_test(lane).unwrap();
        assert_eq!(
            coordinator
                .catalog
                .lookup_all(lease.parent)
                .unwrap()
                .iter()
                .map(|entry| entry.lane_id)
                .collect::<Vec<_>>(),
            vec![1],
            "retiring the primary catalog member must preserve the probe chain"
        );
        assert!(matches!(
            writer.lock_create(&DentryKey::new(lease.parent, b"retired").unwrap()),
            Err(DirectMutationError::InvalidTransition)
        ));
        assert_eq!(replacement.start_sequence, 7);
        assert!(replacement.lease_generation > rolled.lease_generation);
        assert_eq!(
            coordinator
                .catalog
                .lookup_all(replacement.parent)
                .unwrap()
                .len(),
            1
        );
        DirectMutationWriter::open(
            Arc::new(
                FabricRegionMapping::open(
                    &region_path,
                    0,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            ),
            layout,
            replacement,
        )
        .unwrap();

        let active_before_sync = coordinator.active_lane_ids();
        assert_eq!(service.close_durable_dependencies(None).await.unwrap(), 0);
        assert_eq!(
            coordinator.active_lane_ids(),
            active_before_sync,
            "a filesystem-wide D boundary must preserve live runtime locality"
        );

        drop(service);
        drop(coordinator);
        std::fs::remove_dir_all(root).unwrap();
    }
}
