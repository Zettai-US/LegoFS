//! Authority-local lease bookkeeping for command-free mutations.
//!
//! The coordinator grants only the locality fast path: one live lane owns the
//! complete virtual-shard vector of one local parent. Cross-home or contended
//! directories retain the existing CXL SQ/CQ transaction path.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::TryFrom;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use badfs_common::cred::Cred;
use badfs_common::fabric_mapping::FabricRegionMapping;
use badfs_common::serving_transport::direct_mutation::{
    direct_ofd_token, AuthorityMutationReader, AuthorityVisibleCreate, AuthorityVisibleFileVersion,
    AuthorityVisibleUnlink, AuthorityVisibleWriterRelease, DirectDirectoryCatalog,
    DirectDirectoryRetireClaim, DirectMutationBody, DirectMutationError, DirectMutationGeometry,
    DirectMutationLease, DirectMutationRecord,
};
use badfs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use badfs_common::serving_transport::internal::{DentryKey, FileId};
use badfs_common::serving_transport::layout::ServingRegionLayout;

use crate::BadfsServer;

// An eligible small-file lifetime consumes exactly two immutable records in
// its producer arena: Create followed by FileVersion+WriterRelease (or an
// empty-file WriterRelease).  Derive the inode grant from that physical
// budget instead of imposing an unrelated 64-file cliff on a larger arena.
const DIRECT_MUTATION_RECORDS_PER_FILE: u64 = 2;
const DIRECT_MUTATION_DRAIN_IDLE: std::time::Duration = std::time::Duration::from_micros(100);
// Explicit apply/durability boundaries may close a large captured prefix on
// the single-worker QEMU functional model. Bound synchronous cursor updates
// between scheduler handoffs so serving progress can admit an independent
// resource-refill command. The boundary still returns only after its complete
// captured cut reaches the requested A/D state.
const DIRECT_MUTATION_SCHEDULER_RECORD_BUDGET: usize = 16;

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub struct DirectMutationLaneIdentity {
    pub lane_id: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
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
    pending_durable: VecDeque<PendingDirectMutationDurability>,
    open_files: HashMap<FileId, AppliedDirectFile>,
    revoked: bool,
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
    gate: badfs_common::serving_transport::gate::ServingGateSnapshot,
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
pub enum DirectMutationApplyRecord {
    Create(DirectMutationApplyCreate),
    FileVersion(DirectMutationApplyFileVersion),
    WriterRelease(DirectMutationApplyWriterRelease),
    Unlink(DirectMutationApplyUnlink),
}

impl DirectMutationApplyRecord {
    fn lane_id(&self) -> u32 {
        match self {
            Self::Create(apply) => apply.lane_id,
            Self::FileVersion(apply) => apply.lane_id,
            Self::WriterRelease(apply) => apply.lane_id,
            Self::Unlink(apply) => apply.lane_id,
        }
    }

    fn sequence(&self) -> u64 {
        match self {
            Self::Create(apply) => apply.visible.sequence,
            Self::FileVersion(apply) => apply.visible.sequence,
            Self::WriterRelease(apply) => apply.visible.sequence,
            Self::Unlink(apply) => apply.visible.sequence,
        }
    }

    fn file(&self) -> FileId {
        match self {
            Self::Create(apply) => apply.visible.file,
            Self::FileVersion(apply) => apply.visible.body.file,
            Self::WriterRelease(apply) => apply.visible.body.file,
            Self::Unlink(apply) => apply.visible.body.file,
        }
    }

    fn owner(&self) -> u64 {
        match self {
            Self::Create(apply) => apply.visible.owner,
            Self::FileVersion(apply) => apply.visible.body.owner,
            Self::WriterRelease(apply) => apply.owner,
            Self::Unlink(apply) => apply.visible.body.owner,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Create(_) => "create",
            Self::FileVersion(_) => "file-version",
            Self::WriterRelease(_) => "writer-release",
            Self::Unlink(_) => "unlink",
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
    lease_attempts: AtomicU64,
    lease_grants: AtomicU64,
    locality_fallbacks: AtomicU64,
    conflict_fallbacks: AtomicU64,
    records_observed: AtomicU64,
    records_durable: AtomicU64,
}

impl DirectMutationCoordinator {
    fn unapplied_record(
        active: &ActiveDirectoryLease,
        lane_id: u32,
        sequence: u64,
        open_files: &HashMap<FileId, AppliedDirectFile>,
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
                if open_files.contains_key(&visible.file) {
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
                let tracked = open_files
                    .get(&body.file)
                    .ok_or(DirectMutationError::InvalidTransition)?;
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
                let tracked = open_files
                    .get(&body.file)
                    .ok_or(DirectMutationError::InvalidTransition)?;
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
                if open_files.contains_key(&visible.body.file) {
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
        self.catalog.publish_lease(lease, grace_sequence)?;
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
                pending_durable: VecDeque::new(),
                open_files: HashMap::new(),
                revoked: false,
            },
        );
        self.lease_grants.fetch_add(1, Ordering::Relaxed);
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
        let lease = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DirectMutationError::InvalidTransition)?;
            let Some(membership) = state.by_parent.get_mut(&parent) else {
                return Ok(None);
            };
            if membership.retirement_in_progress
                || membership.read_barrier_in_progress
                || membership.mutation_barrier_in_progress
            {
                return Err(DirectMutationError::MembershipChanging);
            }
            if !membership.pending_lanes.is_empty() || membership.active_lanes.is_empty() {
                return Err(DirectMutationError::MembershipChanging);
            }
            let lane_id = *membership
                .active_lanes
                .iter()
                .min()
                .ok_or(DirectMutationError::InvalidTransition)?;
            membership.read_barrier_in_progress = true;
            state
                .by_lane
                .get(&lane_id)
                .map(|active| active.lease)
                .ok_or(DirectMutationError::InvalidTransition)?
        };
        match self.catalog.begin_retire_lease(lease) {
            Ok(catalog) => Ok(Some(DirectMutationReadConflictClaim {
                parent,
                catalog,
                reader_lanes: self.reader_registry.capture()?,
            })),
            Err(error) => {
                if let Ok(mut state) = self.state.lock() {
                    if let Some(membership) = state.by_parent.get_mut(&parent) {
                        membership.read_barrier_in_progress = false;
                    }
                }
                Err(error)
            }
        }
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
        Ok(())
    }

    fn begin_mutation_conflict(
        &self,
        parent: FileId,
    ) -> Result<Option<DirectMutationReadConflictClaim>, DirectMutationError> {
        let lease = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| DirectMutationError::InvalidTransition)?;
            let Some(membership) = state.by_parent.get_mut(&parent) else {
                return Ok(None);
            };
            if membership.retirement_in_progress
                || membership.read_barrier_in_progress
                || membership.mutation_barrier_in_progress
            {
                return Err(DirectMutationError::MembershipChanging);
            }
            if !membership.pending_lanes.is_empty() || membership.active_lanes.is_empty() {
                return Err(DirectMutationError::MembershipChanging);
            }
            let lane_id = *membership
                .active_lanes
                .iter()
                .min()
                .ok_or(DirectMutationError::InvalidTransition)?;
            membership.mutation_barrier_in_progress = true;
            state
                .by_lane
                .get(&lane_id)
                .map(|active| active.lease)
                .ok_or(DirectMutationError::InvalidTransition)?
        };
        match self.catalog.begin_retire_lease(lease) {
            Ok(catalog) => Ok(Some(DirectMutationReadConflictClaim {
                parent,
                catalog,
                reader_lanes: self.reader_registry.capture()?,
            })),
            Err(error) => {
                if let Ok(mut state) = self.state.lock() {
                    if let Some(membership) = state.by_parent.get_mut(&parent) {
                        membership.mutation_barrier_in_progress = false;
                    }
                }
                Err(error)
            }
        }
    }

    fn mutation_conflict_can_revoke(
        &self,
        claim: &DirectMutationReadConflictClaim,
    ) -> Result<bool, DirectMutationError> {
        let state = self
            .state
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        Ok(claim.catalog.member_lane_ids().iter().all(|lane_id| {
            state
                .by_lane
                .get(lane_id)
                .is_some_and(|active| !active.revoked && active.open_files.is_empty())
        }))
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
        let Some(apply) =
            Self::unapplied_record(active, lane_id, active.next_apply, &active.open_files)?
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
        self.unapplied_batch(lane_id, true)
    }

    fn captured_unapplied_batch(
        &self,
        lane_id: u32,
    ) -> Result<Vec<DirectMutationApplyRecord>, DirectMutationError> {
        self.unapplied_batch(lane_id, false)
    }

    fn unapplied_batch(
        &self,
        lane_id: u32,
        require_terminal: bool,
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
        let snapshot = active.reader.cursor_snapshot()?;
        let mut sequence = active.next_apply;
        let mut open_files = active.open_files.clone();
        let mut records = Vec::new();
        let mut has_terminal = false;
        while sequence < snapshot.visible {
            let Some(record) = Self::unapplied_record(active, lane_id, sequence, &open_files)?
            else {
                return Err(DirectMutationError::InvalidTransition);
            };
            has_terminal |= !matches!(record, DirectMutationApplyRecord::Create(_));
            Self::project_applied_record(active.lease, &mut open_files, &record)?;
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
        if require_terminal && !has_terminal {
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
        if tracked.path != path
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
            if !active.open_files.is_empty() {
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
                if let Ok(mut state) = self.state.lock() {
                    if let Some(membership) = state.by_parent.get_mut(&lease.parent) {
                        membership.retirement_in_progress = false;
                    }
                }
                Err(error)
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
                return Ok(false);
            }
        }
        Ok(true)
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
        if membership.active_lanes.is_empty() && membership.pending_lanes.is_empty() {
            state.by_parent.remove(&parent);
        }
        if state.reusable_start_by_lane.insert(lane_id, cut).is_some() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(cut)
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
/// client lane. Command-free publications stay in V until an explicit
/// conflict, durability boundary, or clean requester teardown captures their
/// prefix. The authority must not continuously poll producer-owned cachelines:
/// besides wasting CXL bandwidth, polling can race an active writer instead
/// of exploiting the phase/batch boundaries already present in the protocol.
pub struct DirectMutationService {
    coordinator: Arc<DirectMutationCoordinator>,
    server: BadfsServer,
    lease_publication_enabled: bool,
    background_apply_enabled: bool,
    // Multi-participant admission uses per-lane Lamport bakery words. Each
    // initiator writes only its own aligned choosing/ticket words, so the
    // production path requires coherent shared-memory load/store ordering,
    // not a cross-initiator CAS or a private provider callback.
    multi_participant_admission_enabled: bool,
    lane_apply: Mutex<HashMap<u32, Arc<tokio::sync::Mutex<()>>>>,
}

impl DirectMutationService {
    /// Construct the production service while the command-free packed
    /// write/last-close slice is incomplete. Keeping the create-only path
    /// dormant is a correctness/performance gate, not a runtime tuning knob.
    pub fn new_disabled(
        coordinator: Arc<DirectMutationCoordinator>,
        server: BadfsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: false,
            background_apply_enabled: false,
            multi_participant_admission_enabled: false,
            lane_apply: Mutex::new(HashMap::new()),
        })
    }

    /// Construct the complete create/write/last-close profile.  Callers must
    /// not select this constructor until their syscall capability gate has
    /// proved that every eligible final close publishes a FileVersion or
    /// WriterRelease without an SQE.
    pub fn new_command_free(
        coordinator: Arc<DirectMutationCoordinator>,
        server: BadfsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: true,
            background_apply_enabled: false,
            multi_participant_admission_enabled: true,
            lane_apply: Mutex::new(HashMap::new()),
        })
    }

    #[cfg(test)]
    pub fn new_create_only_test(
        coordinator: Arc<DirectMutationCoordinator>,
        server: BadfsServer,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator,
            server,
            lease_publication_enabled: true,
            background_apply_enabled: false,
            multi_participant_admission_enabled: true,
            lane_apply: Mutex::new(HashMap::new()),
        })
    }

    pub fn coordinator(&self) -> &Arc<DirectMutationCoordinator> {
        &self.coordinator
    }

    pub fn complete_generic_close_handoff(
        &self,
        requester: DirectMutationLaneIdentity,
        path: &str,
        file_id: u64,
        owner: u64,
        ofd_id: u64,
    ) -> Result<bool, DirectMutationError> {
        self.coordinator
            .complete_generic_close_handoff(requester, path, file_id, owner, ofd_id)
    }

    pub async fn try_grant_directory(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
    ) -> Option<DirectMutationLease> {
        self.try_grant_directory_inner(lane, cred, path, false)
            .await
    }

    /// Provision an unlink follow-up lane only when the successful fallback
    /// left another entry in the same parent.  A one-file directory has no
    /// locality to exploit; publishing an empty lease for it only grows the
    /// authority's background scan set until the next explicit sync.
    pub async fn try_grant_directory_after_remove(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
    ) -> Option<DirectMutationLease> {
        self.try_grant_directory_inner(lane, cred, path, true).await
    }

    async fn try_grant_directory_inner(
        &self,
        lane: DirectMutationLaneIdentity,
        cred: Cred,
        path: String,
        require_remaining_entry: bool,
    ) -> Option<DirectMutationLease> {
        if !self.lease_publication_enabled {
            return None;
        }
        let inspected = self
            .server
            .inspect_direct_mutation_directory(
                cred.clone(),
                path,
                self.coordinator.authority_id(),
                self.coordinator.format_generation(),
                require_remaining_entry,
            )
            .await
            .ok()??;
        let (parent, parent_path) = inspected;
        // The transport lane identifies the requesting SPSC session; direct
        // mutation arenas are a separate lazy, authority-bounded pool. Keep
        // prior parents sealed instead of forcing D merely to reuse the
        // requester's transport-lane number.
        if let Some(existing) = self.coordinator.lease_for_requester_parent(lane, parent) {
            // A catalog join can invalidate the client's first admission
            // after this exact lease was installed but before its create was
            // published. Reissue the same runtime capability so the caller
            // can retry after membership stabilizes. Falling through to the
            // authoritative path would wait for a dentry only this blocked
            // caller is able to publish.
            return Some(existing);
        }
        let claim = self
            .coordinator
            .begin_directory_grant(
                lane,
                parent,
                parent_path,
                cred,
                self.multi_participant_admission_enabled,
            )
            .ok()??;
        let inode_count = match self.coordinator.inode_grant_count(claim.lane.lane_id) {
            Ok(count) => count,
            Err(_) => {
                let _ = self.coordinator.cancel_directory_grant(&claim);
                return None;
            }
        };
        let inode_start = match self
            .server
            .reserve_direct_mutation_inode_block(inode_count)
            .await
        {
            Ok(Some(inode_start)) => inode_start,
            Ok(None) | Err(_) => {
                let _ = self.coordinator.cancel_directory_grant(&claim);
                return None;
            }
        };
        self.coordinator
            .finish_directory_grant(claim, inode_start, inode_count)
            .ok()
    }

    async fn retire_lane_for_reassignment(
        &self,
        lane_id: u32,
    ) -> Result<bool, DirectMutationError> {
        // First materialize the current prefix. A live provisional OFD makes
        // reassignment ineligible; it is never converted into timeout proof.
        self.drain_lane_applied(lane_id).await?;
        if !self.coordinator.lane_runtime_empty(lane_id)? {
            return Ok(false);
        }
        // Reassignment is never allowed to manufacture a foreground D cut.
        // If this arena still carries an A>D prefix, leave it sealed and let
        // the explicit sync/reclaim path close the dependency. A later
        // mutation-slot pool can select another arena without serializing the
        // current namespace operation behind a device-wide fence.
        if !self.coordinator.lane_dependency_closed(lane_id)? {
            return Ok(false);
        }
        let Some(claim) = self.coordinator.begin_lane_retirement(lane_id)? else {
            return Ok(false);
        };

        // Closing the catalog makes new readers/writers fail closed. Readers
        // admitted before the close and shard-ticket holders must each be
        // observed quiescent; elapsed time is deliberately irrelevant.
        while !self.coordinator.retirement_quiescent(&claim)? {
            tokio::task::yield_now().await;
        }

        // A writer may have crossed the close edge after the first drain but
        // before membership became odd. Its publication is valid, so reopen
        // the old membership and let normal progress/last-close consume it.
        if !self.coordinator.lane_runtime_empty(lane_id)?
            || !self.coordinator.lane_visible_prefix_applied(lane_id)?
        {
            self.coordinator.abort_lane_retirement(lane_id, claim)?;
            return Ok(false);
        }
        self.coordinator.finish_lane_retirement(lane_id, claim)?;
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
        if self.coordinator.lease_for_lane(lane_id).is_none() {
            return Ok(0);
        }
        let lock = self.lane_apply_lock(lane_id);
        let _drain = lock.lock().await;
        let mut applied = 0usize;
        loop {
            let Some(record) = self.coordinator.next_unapplied(lane_id)? else {
                return Ok(applied);
            };
            let apply_result = match &record {
                DirectMutationApplyRecord::Create(create) => self
                    .server
                    .apply_direct_mutation_create(create.clone())
                    .await
                    .map(|_| ()),
                DirectMutationApplyRecord::FileVersion(version) => {
                    self.server
                        .apply_direct_mutation_file_version(version.clone())
                        .await
                }
                DirectMutationApplyRecord::WriterRelease(release) => {
                    self.server
                        .apply_direct_mutation_writer_release(release.clone())
                        .await
                }
                DirectMutationApplyRecord::Unlink(unlink) => {
                    self.server
                        .apply_direct_mutation_unlink(unlink.clone())
                        .await
                }
            };
            if let Err(error) = apply_result {
                log::error!(
                    "BADFS_DIRECT_MUTATION_APPLY_FAILED mode=single kind={} lane={} sequence={} file={:?} owner={} error={:?}",
                    record.kind(),
                    record.lane_id(),
                    record.sequence(),
                    record.file(),
                    record.owner(),
                    error,
                );
                return Err(DirectMutationError::InvalidTransition);
            }
            self.mark_record_applied(&record)?;
            applied = applied.saturating_add(1);
        }
    }

    async fn apply_ready_batch(
        &self,
        records: &[DirectMutationApplyRecord],
    ) -> Result<(), DirectMutationError> {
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
                    "BADFS_DIRECT_MUTATION_APPLY_FAILED kind=create lane={} sequence={} error={:?}",
                    lane_id,
                    sequence,
                    error
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }

        // Every terminal record is ordered after all creates in this captured
        // prefix, but independent files enter the existing group coordinator
        // concurrently. That preserves per-file publication order without
        // turning one SPSC lane into a whole-directory serialization lock.
        let terminals = records
            .iter()
            .filter(|record| {
                !matches!(
                    record,
                    DirectMutationApplyRecord::Create(_) | DirectMutationApplyRecord::Unlink(_)
                )
            })
            .map(|record| async move {
                let result = match record {
                    DirectMutationApplyRecord::FileVersion(version) => {
                        self.server
                            .apply_direct_mutation_file_version(version.clone())
                            .await
                    }
                    DirectMutationApplyRecord::WriterRelease(release) => {
                        self.server
                            .apply_direct_mutation_writer_release(release.clone())
                            .await
                    }
                    DirectMutationApplyRecord::Create(_) | DirectMutationApplyRecord::Unlink(_) => {
                        unreachable!()
                    }
                };
                (record.kind(), record.lane_id(), record.sequence(), result)
            })
            .collect::<Vec<_>>();
        for (kind, lane_id, sequence, result) in futures::future::join_all(terminals).await {
            if let Err(error) = result {
                log::error!(
                    "BADFS_DIRECT_MUTATION_APPLY_FAILED kind={} lane={} sequence={} error={:?}",
                    kind,
                    lane_id,
                    sequence,
                    error
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }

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
                    "BADFS_DIRECT_MUTATION_APPLY_FAILED kind=unlink lane={} sequence={} error={:?}",
                    lane_id,
                    sequence,
                    error
                );
                return Err(DirectMutationError::InvalidTransition);
            }
        }
        Ok(())
    }

    /// Materialize every ready lane prefix as one authority cohort. The lane
    /// locks freeze each selected SPSC prefix while independent create and
    /// terminal requests are admitted together to the existing metadata and
    /// lifecycle group committers. A lone create remains directly visible in
    /// its overlay until close, sync, or an explicit conflict barrier.
    async fn drain_ready_batches(&self) -> Result<usize, DirectMutationError> {
        self.drain_ready_lane_ids(self.coordinator.publication_lane_ids())
            .await
    }

    async fn drain_ready_lane_ids(
        &self,
        mut lane_ids: Vec<u32>,
    ) -> Result<usize, DirectMutationError> {
        lane_ids.sort_unstable();
        let locks = lane_ids
            .iter()
            .map(|lane_id| self.lane_apply_lock(*lane_id))
            .collect::<Vec<_>>();
        let mut guards = Vec::with_capacity(locks.len());
        for lock in locks {
            guards.push(lock.lock_owned().await);
        }
        let mut records = Vec::new();
        for lane_id in lane_ids {
            match self.coordinator.ready_unapplied_batch(lane_id) {
                Ok(batch) => records.extend(batch),
                // A graceful requester teardown may retire a dependency-closed
                // lane after the background worker captured active_lane_ids()
                // but before it acquired the lane apply lock.  Once the
                // coordinator confirms that the exact lane is no longer
                // active, this is ordinary membership churn rather than a
                // malformed record.  Never mask InvalidIdentity for a lane
                // that is still present.
                Err(DirectMutationError::InvalidIdentity)
                    if self.coordinator.lease_for_lane(lane_id).is_none() => {}
                Err(error) => {
                    log::error!(
                        "BADFS_DIRECT_MUTATION_SCAN_FAILED lane={} error={}",
                        lane_id,
                        error
                    );
                    return Err(error);
                }
            }
        }
        if records.is_empty() {
            return Ok(0);
        }
        self.apply_ready_batch(&records).await?;
        for (index, record) in records.iter().enumerate() {
            if let Err(error) = self.mark_record_applied(record) {
                log::error!(
                    "BADFS_DIRECT_MUTATION_MARK_FAILED kind={} lane={} sequence={} error={}",
                    record.kind(),
                    record.lane_id(),
                    record.sequence(),
                    error
                );
                return Err(error);
            }
            if (index + 1) % DIRECT_MUTATION_SCHEDULER_RECORD_BUDGET == 0 {
                tokio::task::yield_now().await;
            }
        }
        Ok(records.len())
    }

    async fn drain_captured_lanes(&self, lane_ids: &[u32]) -> Result<usize, DirectMutationError> {
        let mut lane_ids = lane_ids.to_vec();
        lane_ids.sort_unstable();
        lane_ids.dedup();
        let locks = lane_ids
            .iter()
            .map(|lane_id| self.lane_apply_lock(*lane_id))
            .collect::<Vec<_>>();
        let mut guards = Vec::with_capacity(locks.len());
        for lock in locks {
            guards.push(lock.lock_owned().await);
        }
        let mut records = Vec::new();
        for lane_id in lane_ids {
            if self.coordinator.lease_for_lane(lane_id).is_some() {
                records.extend(self.coordinator.captured_unapplied_batch(lane_id)?);
            }
        }
        if records.is_empty() {
            return Ok(0);
        }
        self.apply_ready_batch(&records).await?;
        for (index, record) in records.iter().enumerate() {
            self.mark_record_applied(record)?;
            if (index + 1) % DIRECT_MUTATION_SCHEDULER_RECORD_BUDGET == 0 {
                tokio::task::yield_now().await;
            }
        }
        Ok(records.len())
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
                self.begin_clean_mutation_barrier_for_parents(vec![parent])
                    .await
            }
            None => Ok(Some(DirectMutationMutationBarrier { claims: Vec::new() })),
        }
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
            let claim = loop {
                match self.coordinator.begin_read_conflict(parent) {
                    Ok(claim) => break claim,
                    Err(DirectMutationError::MembershipChanging) => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => return Err(error),
                }
            };
            let Some(claim) = claim else {
                continue;
            };
            let mut ticket_waits = 0u64;
            while !self.coordinator.read_conflict_tickets_idle(&claim)? {
                ticket_waits = ticket_waits.saturating_add(1);
                if ticket_waits == 100_000 {
                    log::warn!(
                        "BADFS_DIRECT_MUTATION_STALL stage=mutation_conflict_tickets parent={} members={}",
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
        self.begin_clean_mutation_barrier_for_parents(parents).await
    }

    async fn begin_clean_mutation_barrier_for_parents(
        &self,
        mut parents: Vec<FileId>,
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
            let claim = loop {
                match self.coordinator.begin_mutation_conflict(parent) {
                    Ok(claim) => break claim,
                    Err(DirectMutationError::MembershipChanging) => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => return Err(error),
                }
            };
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
        Ok(Some(DirectMutationMutationBarrier { claims }))
    }

    pub fn abort_clean_mutation_barrier(
        &self,
        barrier: DirectMutationMutationBarrier,
    ) -> Result<(), DirectMutationError> {
        for claim in barrier.claims.into_iter().rev() {
            self.coordinator.abort_mutation_conflict(claim)?;
        }
        Ok(())
    }

    pub async fn finish_clean_mutation_barrier(
        &self,
        barrier: DirectMutationMutationBarrier,
    ) -> Result<(), DirectMutationError> {
        for claim in &barrier.claims {
            let mut grace_waits = 0u64;
            while !self.coordinator.mutation_conflict_quiescent(claim)? {
                grace_waits = grace_waits.saturating_add(1);
                if grace_waits == 100_000 {
                    log::warn!(
                        "BADFS_DIRECT_MUTATION_STALL stage=mutation_conflict_grace parent={} members={}",
                        claim.parent.local_ino,
                        claim.catalog.member_lane_ids().len()
                    );
                }
                tokio::task::yield_now().await;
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
                if self.coordinator.lane_runtime_empty(lane_id)?
                    && self.coordinator.lane_dependency_closed(lane_id)?
                {
                    let _ = self.coordinator.finish_revoked_lane(lane_id)?;
                }
            }
        }
        Ok(())
    }

    async fn drain_lane_durable(&self, lane_id: u32) -> Result<usize, DirectMutationError> {
        self.drain_lane_durable_through(lane_id, None).await
    }

    async fn drain_lane_durable_through(
        &self,
        lane_id: u32,
        target_sequence: Option<u64>,
    ) -> Result<usize, DirectMutationError> {
        let mut durable = 0usize;
        while let Some(pending) = self.coordinator.pending_durability(lane_id) {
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
                tokio::task::yield_now().await;
            }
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
        let mut progressed = self.drain_ready_lane_ids(lanes.clone()).await?;
        for lane_id in &lanes {
            if !self.coordinator.lane_owner_closed(*lane_id, owner)? {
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
            let _ = self.coordinator.finish_revoked_lane(lane_id)?;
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
        let applied = self.drain_lane_applied(lane_id).await?;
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

    async fn apply_active_lanes(&self) -> Vec<(u32, Result<usize, DirectMutationError>)> {
        let lanes = self.coordinator.active_lane_ids();
        futures::future::join_all(
            lanes
                .into_iter()
                .map(|lane_id| async move { (lane_id, self.drain_lane_applied(lane_id).await) }),
        )
        .await
    }

    /// Deterministic integration hook for one full worker sweep. Production
    /// reaches the same active-lane cohort from explicit protocol boundaries;
    /// it deliberately has no continuously polling mutation worker.
    #[doc(hidden)]
    pub async fn progress_visible_prefixes(&self) -> Result<usize, DirectMutationError> {
        let mut progressed = 0usize;
        for (_, result) in self.progress_active_lanes().await {
            progressed = progressed.saturating_add(result?);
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
                let mut progressed = false;
                // Preserve each SPSC prefix while submitting independent file
                // lifetimes as one authority cohort. Do not advance A -> D
                // here: fsync/sync, retirement and reuse close durability.
                match service.drain_ready_batches().await {
                    Ok(count) => progressed = count != 0,
                    Err(error) => log::error!(
                        "BADFS_DIRECT_MUTATION_DRAIN_FAILED stage=batch-apply error={}",
                        error
                    ),
                }
                if progressed {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(DIRECT_MUTATION_DRAIN_IDLE).await;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use badfs_common::backend::CxlPoolGeometry;
    use badfs_common::fabric::FabricRegionId;
    use badfs_common::fabric_mapping::FabricMapAccess;
    use badfs_common::lifecycle::{
        LifecycleDirtySpan, LogicalRange, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
    };
    use badfs_common::metadata::metadata::Metadata;
    use badfs_common::rpc::BadfsService;
    use badfs_common::serving_transport::direct_metadata::DirectStatMetadata;
    use badfs_common::serving_transport::direct_mutation::DirectMutationWriter;
    use badfs_common::serving_transport::gate::CxlServingGate;
    use badfs_common::serving_transport::internal::{DentryKey, TxId};
    use badfs_common::serving_transport::layout::DEFAULT_LANE_DEPTH;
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

    #[tokio::test]
    async fn one_existing_command_grants_one_durable_directory_lease() {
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
        let server = BadfsServer::new(&config);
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
        assert_eq!(u64::from(lease.inode_count) * 2, 220);
        assert_eq!(coordinator.counters().lease_grants, 1);
        let allocator_after_grant = service
            .server
            .direct_mutation_allocator_next_inode_for_test();
        let replayed_lease = service
            .try_grant_directory(lane, Cred::root(), "/second".to_owned())
            .await
            .expect("the same requester-parent lease must be replayable");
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
        service
            .spawn_background()
            .await
            .expect("production mutation progress task must stop without polling");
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
        let barrier = service.begin_read_barrier(&["/alpha"], &[]).await.unwrap();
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
            .complete_generic_close_handoff(conflicting_lane, "/beta", second_file.local_ino, 8, 10)
            .unwrap());
        assert!(!service
            .complete_generic_close_handoff(conflicting_lane, "/beta", second_file.local_ino, 8, 10)
            .unwrap());

        BadfsService::create_metadata(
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

        BadfsService::create_metadata(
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
            .register(DirectMutationLaneIdentity {
                lane_id: 2,
                session_generation: 29,
                lane_generation: 31,
            })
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

        assert!(service
            .retire_lane_for_reassignment(lease.lane_id)
            .await
            .unwrap());
        assert_eq!(
            service
                .drain_ready_lane_ids(vec![lease.lane_id])
                .await
                .unwrap(),
            0,
            "a background snapshot of a lane retired before lock acquisition is benign"
        );

        let replacement = service
            .try_grant_directory(lane, Cred::root(), "/new-parent/file".to_owned())
            .await
            .expect("a clean lane must rotate to the requested local parent");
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
        assert!(replacement.lease_generation > lease.lease_generation);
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
