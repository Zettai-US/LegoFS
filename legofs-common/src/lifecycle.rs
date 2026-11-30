//! Crash-recoverable candidate-extent lifecycle.
//!
//! Blob payloads remain the compatibility baseline. The optional direct-write
//! path exposes only an exact unpublished backend extent after the same
//! reserve/prepare contract. Direct reads expose only an immutable published
//! generation under a read lease; no whole-pool mapping is returned.

use crate::backend::{
    atomic_write, fsync_file, BackendCoherentRange, BackendDirectMapping, BackendReadLocation,
    BackendSmallRange, BlockBackend, LifecyclePublicationDescriptor,
    CXL_PUBLICATION_DESCRIPTOR_BYTES,
};
use crate::data::data::BLOCK_SIZE;
use crate::error::Error;
use crate::fabric::{fabric_checksum, FabricRegionId};
use crate::range_persist::RangePersistAdmission;
use crate::serving_transport::direct_metadata::{
    DirectFileLayoutResolver, DirectFileLayoutSnapshot, DirectMetadataAudit,
    DIRECT_FILE_LAYOUT_MAX_RANGES,
};
use crate::small_segment::{
    SmallCellRef, SmallCellState, SmallSegmentError, SmallSegmentPool, SmallSegmentState,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::convert::{TryFrom, TryInto};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::iter::FromIterator;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

mod arena_index;
use arena_index::ArenaReuseIndex;
mod pending_payloads;
use pending_payloads::PendingPayloads;

const LIFECYCLE_MAGIC: [u8; 8] = *b"BDFSLFC1";
const LIFECYCLE_VERSION_V1: u16 = 1;
const LIFECYCLE_VERSION_V2: u16 = 2;
const LIFECYCLE_VERSION_V3: u16 = 3;
const LIFECYCLE_VERSION_V4: u16 = 4;
const LIFECYCLE_VERSION_V5: u16 = 5;
const LIFECYCLE_VERSION: u16 = 6;
const LIFECYCLE_STATE_LOG_MAGIC: [u8; 8] = *b"BDFSLFL1";
const LIFECYCLE_STATE_LOG_VERSION_V1: u16 = 1;
const LIFECYCLE_STATE_LOG_VERSION_V2: u16 = 2;
const LIFECYCLE_STATE_LOG_VERSION_V3: u16 = 3;
const LIFECYCLE_STATE_LOG_VERSION_V4: u16 = 4;
const LIFECYCLE_STATE_LOG_VERSION: u16 = 5;
const LIFECYCLE_STATE_LOG_MAX_FRAME: usize = 64 * 1024 * 1024;
// Keep recovery bounded without serializing an ever-growing full-state image
// in the foreground every few hundred namespace operations. The WAL contains
// compact transaction write sets, so either bound is sufficient to trigger a
// new recovery base.
const LIFECYCLE_STATE_CHECKPOINT_RECORDS: u64 = 65_536;
// Keep each WAL suffix well below its codec limit. The complete recovery base
// can be larger because it represents the configured extent population, but
// frequent compact deltas should not accumulate behind it.
const LIFECYCLE_STATE_CHECKPOINT_BYTES: u64 = 48 * 1024 * 1024;
const MAX_OPERATION_ID_GRANT: u32 = 65_536;
const MAX_READ_RELEASE_TOMBSTONES: usize = 65_536;
pub const LIFECYCLE_READ_BATCH_MAX: usize = 4_096;
pub const LIFECYCLE_READ_RELEASE_MAX: usize = LIFECYCLE_READ_BATCH_MAX;
/// A compact immutable file layout can be transferred once and consumed by
/// many POSIX reads. Larger maps retain the bounded per-read batch path rather
/// than creating an unbounded control message or pinning an unbounded file.
///
/// Sixty-four full publication entries fit the fixed 8 KiB CXL completion
/// cell, including the enclosing metadata response. This is deliberately
/// smaller than the authority's general batch limit: a large file is not an
/// error and falls back to bounded per-read grants without moving payload off
/// the shared CXL mapping.
pub const LIFECYCLE_READ_SNAPSHOT_MAX_RANGES: usize = 64;
/// Extent-state inspection is paged so the authoritative audit remains within
/// one fixed CXL completion cell regardless of the configured pool capacity.
pub const LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS: u32 = 2_048;
pub const LIFECYCLE_RECOVERY_OWNER: u64 = u64::MAX;
/// Direct production I/O uses coherence and lifecycle identity for correctness;
/// zero marks the absence of an optional caller-side payload observation tag.
pub const LIFECYCLE_NO_PAYLOAD_CHECKSUM: u64 = 0;
const LIFECYCLE_AUTO_RECYCLE_MAX_BYTES: u32 = BLOCK_SIZE as u32;
const LIFECYCLE_RETIREMENT_REAP_BUDGET: usize = 64;
pub const LIFECYCLE_DIRECT_ARENA_SLOT_BYTES: u32 = 4 * 1024;
pub const LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES: u32 = 2 * 1024 * 1024;
pub const LIFECYCLE_DIRECT_ARENA_MAX_SLOTS: u32 = 256;
const LIFECYCLE_DIRECT_ARENA_FILE_ID: u64 = u64::MAX;
const LIFECYCLE_DIRECT_ARENA_FILE_NAME: &str = "\0legofs-direct-write-arena";
const PROCESS_EXIT_CODE: i32 = 73;

/// Data placement is intentionally coarser than semantic conflict ranges.
/// Small files remain on their namespace home while large files rotate whole
/// backing units across servers. This avoids turning every cacheline/page into
/// a distributed transaction and keeps the policy independent of syscall or
/// benchmark transfer sizes.
pub const LIFECYCLE_DATA_PLACEMENT_STRIPE_BYTES: u64 = BLOCK_SIZE as u64;
const LIFECYCLE_REMOTE_SHARD_FLAG: u64 = 1 << 63;
const LIFECYCLE_REMOTE_SHARD_HOME_SHIFT: u32 = 48;
const LIFECYCLE_REMOTE_SHARD_HOME_MASK: u64 = (1 << 15) - 1;
const LIFECYCLE_REMOTE_SHARD_INODE_MASK: u64 = (1 << 48) - 1;

/// Encode a namespace-home scoped inode for use on a non-home data server.
/// The marker keeps it disjoint from that server's local metadata inode space,
/// so recovery can preserve a data shard without manufacturing a namespace
/// replica.
pub fn lifecycle_remote_shard_file_id(home_server: usize, inode: u64) -> Result<u64, Error> {
    let home_server = u64::try_from(home_server).map_err(|_| Error::Invalid)?;
    if home_server > LIFECYCLE_REMOTE_SHARD_HOME_MASK
        || inode == 0
        || inode > LIFECYCLE_REMOTE_SHARD_INODE_MASK
    {
        return Err(Error::Invalid);
    }
    let file_id =
        LIFECYCLE_REMOTE_SHARD_FLAG | (home_server << LIFECYCLE_REMOTE_SHARD_HOME_SHIFT) | inode;
    if file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID {
        return Err(Error::Invalid);
    }
    Ok(file_id)
}

pub fn lifecycle_remote_shard_identity(file_id: u64) -> Option<(usize, u64)> {
    if file_id & LIFECYCLE_REMOTE_SHARD_FLAG == 0 || file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID {
        return None;
    }
    let home = (file_id >> LIFECYCLE_REMOTE_SHARD_HOME_SHIFT) & LIFECYCLE_REMOTE_SHARD_HOME_MASK;
    let inode = file_id & LIFECYCLE_REMOTE_SHARD_INODE_MASK;
    (inode != 0).then_some((home as usize, inode))
}

/// Return the stable data owner and that owner's lifecycle file identity for
/// one semantic range. Server membership/order is a mount-level invariant;
/// changing it requires an explicit layout migration rather than silently
/// remapping live data.
pub fn lifecycle_data_placement(
    server_count: usize,
    home_server: usize,
    inode: u64,
    range: LogicalRange,
) -> Result<(usize, u64), Error> {
    range.validate()?;
    if server_count == 0 || home_server >= server_count {
        return Err(Error::Invalid);
    }
    let range_length = u64::from(range.length);
    if range.start % range_length != 0 {
        return Err(Error::Invalid);
    }
    // Placement stripes contain an integral number of the file's immutable
    // semantic ranges. Using byte boundaries directly rejects every fixed
    // range class that does not divide 1 MiB (for example IO500's generic
    // 47,008-byte transfer) when a range eventually straddles that boundary.
    // Range ordinals preserve the existing mapping for divisor size classes
    // while making every valid per-file fixed range placeable.
    let ranges_per_stripe = (LIFECYCLE_DATA_PLACEMENT_STRIPE_BYTES / range_length).max(1);
    let range_ordinal = range.start / range_length;
    let stripe = range_ordinal / ranges_per_stripe;
    let target = (home_server
        + usize::try_from(stripe % server_count as u64).map_err(|_| Error::Invalid)?)
        % server_count;
    let target_file_id = if target == home_server {
        inode
    } else {
        lifecycle_remote_shard_file_id(home_server, inode)?
    };
    Ok((target, target_file_id))
}

pub fn lifecycle_direct_arena_slot_length_valid(length: u32) -> bool {
    (LIFECYCLE_DIRECT_ARENA_SLOT_BYTES..=LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES).contains(&length)
        && length.is_power_of_two()
}

pub fn lifecycle_direct_semantic_range_length_valid(length: u32) -> bool {
    (LIFECYCLE_DIRECT_ARENA_SLOT_BYTES..=LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES).contains(&length)
}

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
    /// Serialize a POSIX-style write against the range version current when
    /// server admission is granted. Explicit optimistic callers should use
    /// one of the versioned variants above.
    CurrentRange,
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

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum LifecyclePhysicalRef {
    LegacyWindow { window_id: u64, block_index: u32 },
    SmallCell(SmallCellRef),
}

impl LifecyclePhysicalRef {
    fn legacy(window_id: u64) -> Self {
        Self::LegacyWindow {
            window_id,
            block_index: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleMappingPlacement {
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_offset: u32,
    pub data_length: u32,
    pub physical: LifecyclePhysicalRef,
}

impl LifecycleMappingPlacement {
    pub fn validate(self, map_alignment: u64, region_size: u64) -> Result<(), Error> {
        let data_end = u64::from(self.data_offset)
            .checked_add(u64::from(self.data_length))
            .ok_or(Error::Invalid)?;
        let mapping_end = self
            .mapping_offset
            .checked_add(self.mapping_length)
            .ok_or(Error::Invalid)?;
        if map_alignment == 0
            || self.mapping_length == 0
            || self.data_length == 0
            || !self.mapping_offset.is_multiple_of(map_alignment)
            || !self.mapping_length.is_multiple_of(map_alignment)
            || data_end > self.mapping_length
            || mapping_end > region_size
        {
            return Err(Error::Invalid);
        }
        match self.physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } if window_id != 0 && block_index == 0 && self.data_offset == 0 => Ok(()),
            LifecyclePhysicalRef::SmallCell(reference)
                if self
                    .data_offset
                    .is_multiple_of(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
                    && self.data_length <= LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
                    && reference.segment_generation != 0
                    && reference.cell_generation != 0 =>
            {
                Ok(())
            }
            _ => Err(Error::Invalid),
        }
    }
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
    pub data_offset: u32,
    pub physical: LifecyclePhysicalRef,
}

/// One byte interval modified while an owner-private DAX slot is open. Spans
/// are relative to the semantic file range, sorted and non-overlapping on the
/// wire. Keeping only these intervals lets the server merge an established
/// COW base without copying payload through the control transport.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
pub struct LifecycleDirtySpan {
    pub offset: u32,
    pub length: u32,
}

/// One range in an fd-scoped DAX write window. The arena lease identifies the
/// owner-private physical extent; `request` supplies the filesystem identity
/// assigned only at the persist/publish boundary.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleDirectWriteBatchItem {
    pub arena_lease: LifecycleLease,
    pub request: LifecycleReserveRequest,
    pub dirty_spans: Vec<LifecycleDirtySpan>,
    /// The writer completed DAX cache writeback and the device persistence
    /// fence before dropping its mapping and sending this commit request.
    #[serde(default)]
    pub writer_persisted: bool,
    /// The trusted writer initialized the complete private candidate to zero
    /// before applying `dirty_spans` and included it in the persistence fence.
    /// This is only a fast-path hint when no older published generation exists.
    #[serde(default)]
    pub zero_initialized: bool,
}

/// Exact immutable payload dependency that a writer-host persistence worker
/// must close. This is a fixed-field LegoFS software identity layered on the
/// negotiated CXL region; it is not a hardware-defined CXL receipt.
pub const HOST_PERSIST_RECEIPT_BATCH_MAX: usize = 32;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq)]
pub enum PayloadPublicationIdentity {
    LayoutEpoch(u64),
    DirectMutation {
        lane_id: u32,
        lane_generation: u64,
        record_sequence: u64,
    },
    DirectWriteRing {
        lane_id: u32,
        lane_generation: u64,
        record_sequence: u64,
    },
}

impl PayloadPublicationIdentity {
    fn validate(self) -> Result<(), Error> {
        match self {
            Self::LayoutEpoch(epoch) if epoch != 0 => Ok(()),
            Self::DirectMutation {
                lane_generation, ..
            }
            | Self::DirectWriteRing {
                lane_generation, ..
            } if lane_generation != 0 => Ok(()),
            _ => Err(Error::Invalid),
        }
    }

    fn update_evidence_digest(self, digest: &mut Sha256) {
        match self {
            Self::LayoutEpoch(epoch) => {
                digest.update([0]);
                digest.update(epoch.to_le_bytes());
                digest.update(0u32.to_le_bytes());
                digest.update(0u64.to_le_bytes());
            }
            Self::DirectMutation {
                lane_id,
                lane_generation,
                record_sequence,
            } => {
                digest.update([1]);
                digest.update(record_sequence.to_le_bytes());
                digest.update(lane_id.to_le_bytes());
                digest.update(lane_generation.to_le_bytes());
            }
            Self::DirectWriteRing {
                lane_id,
                lane_generation,
                record_sequence,
            } => {
                digest.update([2]);
                digest.update(record_sequence.to_le_bytes());
                digest.update(lane_id.to_le_bytes());
                digest.update(lane_generation.to_le_bytes());
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq)]
pub struct PayloadPersistTicket {
    pub authority_id: u32,
    pub region_id: FabricRegionId,
    /// Durable allocator generation of the exact extent lease. This is not
    /// the runtime fabric serving epoch; serving identity is fenced by the
    /// current CXL lane/session gate when the receipt is consumed.
    pub allocation_generation: u64,
    pub writer_domain_id: u64,
    pub writer_session_generation: u64,
    pub file_id: u64,
    pub publication_identity: PayloadPublicationIdentity,
    pub op_id: u64,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_offset: u32,
    pub data_length: u32,
    pub range_count: u32,
    pub range_bytes: u64,
    pub range_set_digest: [u8; 32],
}

impl PayloadPersistTicket {
    pub fn validate(self) -> Result<(), Error> {
        let data_end = u64::from(self.data_offset)
            .checked_add(u64::from(self.data_length))
            .ok_or(Error::Invalid)?;
        if self.allocation_generation == 0
            || self.writer_domain_id == 0
            || self.writer_session_generation == 0
            || self.file_id == 0
            || self.publication_identity.validate().is_err()
            || self.op_id == 0
            || self.extent_id == 0
            || self.extent_generation == 0
            || self.mapping_length == 0
            || self.data_length == 0
            || data_end > self.mapping_length
            || self.range_count == 0
            || self.range_bytes == 0
            || self.range_bytes > u64::from(self.data_length)
            || self.range_set_digest == [0; 32]
        {
            return Err(Error::Invalid);
        }
        self.mapping_offset
            .checked_add(self.mapping_length)
            .ok_or(Error::Invalid)?;
        Ok(())
    }

    fn update_evidence_digest(self, digest: &mut Sha256) {
        digest.update(self.authority_id.to_le_bytes());
        digest.update(self.region_id.as_bytes());
        digest.update(self.allocation_generation.to_le_bytes());
        digest.update(self.writer_domain_id.to_le_bytes());
        digest.update(self.writer_session_generation.to_le_bytes());
        digest.update(self.file_id.to_le_bytes());
        self.publication_identity.update_evidence_digest(digest);
        digest.update(self.op_id.to_le_bytes());
        digest.update(self.extent_id.to_le_bytes());
        digest.update(self.extent_generation.to_le_bytes());
        digest.update(self.mapping_offset.to_le_bytes());
        digest.update(self.mapping_length.to_le_bytes());
        digest.update(self.data_offset.to_le_bytes());
        digest.update(self.data_length.to_le_bytes());
        digest.update(self.range_count.to_le_bytes());
        digest.update(self.range_bytes.to_le_bytes());
        digest.update(self.range_set_digest);
    }
}

/// Runtime proof that the writer host completed its provider operation for
/// one `PayloadPersistTicket`. Authority persistence of the corresponding
/// state cut, not this runtime object alone, is recovery authority.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct HostPersistReceipt {
    pub ticket: PayloadPersistTicket,
    pub provider_generation: u64,
    pub completed_range_count: u32,
    pub completed_bytes: u64,
    pub completion_sequence: u64,
    pub evidence_digest: [u8; 32],
}

impl HostPersistReceipt {
    pub fn new(
        ticket: PayloadPersistTicket,
        provider_generation: u64,
        completion_sequence: u64,
    ) -> Result<Self, Error> {
        ticket.validate()?;
        if provider_generation == 0 || completion_sequence == 0 {
            return Err(Error::Invalid);
        }
        let mut receipt = Self {
            ticket,
            provider_generation,
            completed_range_count: ticket.range_count,
            completed_bytes: ticket.range_bytes,
            completion_sequence,
            evidence_digest: [0; 32],
        };
        receipt.evidence_digest = receipt.expected_evidence_digest();
        Ok(receipt)
    }

    pub fn validate(self) -> Result<(), Error> {
        self.ticket.validate()?;
        if self.provider_generation == 0
            || self.completed_range_count != self.ticket.range_count
            || self.completed_bytes != self.ticket.range_bytes
            || self.completion_sequence == 0
            || self.evidence_digest != self.expected_evidence_digest()
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn expected_evidence_digest(self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"LegoFS HostPersistReceipt v1\0");
        self.ticket.update_evidence_digest(&mut digest);
        digest.update(self.provider_generation.to_le_bytes());
        digest.update(self.completed_range_count.to_le_bytes());
        digest.update(self.completed_bytes.to_le_bytes());
        digest.update(self.completion_sequence.to_le_bytes());
        digest.finalize().into()
    }
}

/// Hash only the already tracked physical dirty-range set. Payload bytes are
/// deliberately absent so receipt creation cannot add a full data scan.
pub fn payload_persist_range_set_digest(
    mapping_length: u64,
    ranges: &[(u32, u32)],
) -> Result<([u8; 32], u64), Error> {
    if mapping_length == 0 || ranges.is_empty() {
        return Err(Error::Invalid);
    }
    let mut digest = Sha256::new();
    digest.update(b"LegoFS PayloadPersistRangeSet v1\0");
    digest.update(mapping_length.to_le_bytes());
    digest.update((ranges.len() as u64).to_le_bytes());
    let mut previous_end = 0u64;
    let mut bytes = 0u64;
    for &(offset, length) in ranges {
        let start = u64::from(offset);
        let end = start
            .checked_add(u64::from(length))
            .filter(|end| length != 0 && *end <= mapping_length && start >= previous_end)
            .ok_or(Error::Invalid)?;
        digest.update(offset.to_le_bytes());
        digest.update(length.to_le_bytes());
        bytes = bytes.checked_add(u64::from(length)).ok_or(Error::Invalid)?;
        previous_end = end;
    }
    Ok((digest.finalize().into(), bytes))
}

/// Result of the production direct-write preparation barrier. A non-terminal
/// operation always carries the exact writable grant made durable by the same
/// barrier; rejected/idempotently completed operations carry no grant.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleDirectPrepareResult {
    pub operation: LifecycleOperationResult,
    pub grant: Option<LifecycleDirectGrant>,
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
    pub data_offset: u32,
    pub physical: LifecyclePhysicalRef,
    pub checksum: u64,
    #[serde(default)]
    pub publication: Option<LifecyclePublicationGrant>,
}

/// EOF-clipped byte range and leases selected under one lifecycle state cut.
/// A zero granularity with nonzero length denotes an entirely sparse range.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleByteReadPlan {
    pub offset: u64,
    pub length: u64,
    pub range_length: u32,
    pub grants: Vec<Option<LifecycleReadGrant>>,
}

impl LifecycleByteReadPlan {
    /// Validate bounded reply geometry before a client adopts any leases.
    /// Session, file, owner and region identity remain the caller's checks.
    pub fn matches_request(&self, offset: u64, length: u64, max_ranges: usize) -> bool {
        if self.offset != offset || self.length > length || offset.checked_add(length).is_none() {
            return false;
        }
        if self.length == 0 || self.range_length == 0 {
            return self.grants.is_empty();
        }
        if !lifecycle_direct_semantic_range_length_valid(self.range_length) {
            return false;
        }
        let granularity = u64::from(self.range_length);
        let within = offset % granularity;
        let Some(covered) = within.checked_add(self.length) else {
            return false;
        };
        let count = covered.div_ceil(granularity);
        if count > max_ranges as u64 || count != self.grants.len() as u64 {
            return false;
        }
        self.grants.iter().enumerate().all(|(index, grant)| {
            grant.is_none_or(|grant| {
                grant.lease.range.start == offset - within + index as u64 * granularity
                    && grant.lease.range.length == self.range_length
                    && grant.data_length == self.range_length
            })
        })
    }
}

/// One immutable layout entry carried by a file read snapshot. The entry has
/// no independent server lease: every generation in the vector is protected
/// by the enclosing snapshot lease until the client unmaps and releases it.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadSnapshotEntry {
    pub range: LogicalRange,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub layout_epoch: u64,
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_length: u32,
    pub data_offset: u32,
    pub physical: LifecyclePhysicalRef,
    pub checksum: u64,
    #[serde(default)]
    pub publication: Option<LifecyclePublicationGrant>,
}

/// One server-authoritative lifetime for a complete, bounded immutable file
/// layout. A later publish may invalidate an entry's coherent descriptor, but
/// cannot recycle any captured generation before this lease is released.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadSnapshotLease {
    pub read_snapshot_id: u64,
    pub owner: u64,
    pub server_epoch: u64,
    pub file_id: u64,
    pub layout_epoch: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadSnapshotGrant {
    pub lease: LifecycleReadSnapshotLease,
    pub region_id: FabricRegionId,
    pub entries: Vec<LifecycleReadSnapshotEntry>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleReadSnapshotRelease {
    pub lease: LifecycleReadSnapshotLease,
    /// True only for the active-to-released transition; exact replays return
    /// false and cannot clear a generation twice.
    pub first_release: bool,
    pub completed: bool,
    /// Number of captured layout entries, whether or not the client mapped
    /// them. This proves replay against the same bounded snapshot.
    pub range_count: u32,
    /// Number of distinct captured ranges that the client actually mapped.
    pub mapped_range_count: u32,
    /// Sum of the logical lengths of `mapped_range_count`.
    pub mapped_bytes: u64,
}

/// Exact read-only coherent-control envelope associated with a direct data
/// grant. The descriptor offset is absolute within the same stable fabric
/// region as the data mapping.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecyclePublicationGrant {
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub descriptor_offset: u64,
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

/// Reply-only evidence; not part of the durable operation record. Metadata
/// visibility alone is not evidence that payload persistence has completed.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum LifecyclePayloadDisposition {
    NotPublished,
    Deferred,
    Persisted,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleDirectWriteOutcome {
    pub operation: LifecycleOperationResult,
    pub payload: LifecyclePayloadDisposition,
}

impl std::ops::Deref for LifecycleDirectWriteOutcome {
    type Target = LifecycleOperationResult;
    fn deref(&self) -> &Self::Target {
        &self.operation
    }
}

impl LifecycleDirectWriteOutcome {
    /// Bind proof to the submitted operation and source capability. A merged,
    /// already-persisted result may name the group's primary extent; a deferred
    /// receipt must still name this exact source generation.
    pub fn writer_receipt_for(
        &self,
        request: &LifecycleReserveRequest,
        source: LifecycleLease,
    ) -> Result<bool, Error> {
        let required = self.writer_receipt_required()?;
        if self.op_id != request.op_id
            || self.owner != request.owner
            || self.file_id != request.file_id
            || self.range != request.range
            || source.owner != request.owner
            || self.layout_epoch == 0
            || self.extent_id == 0
            || self.extent_generation == 0
            || (required
                && (self.extent_id != source.extent_id
                    || self.extent_generation != source.extent_generation))
        {
            return Err(Error::Io);
        }
        Ok(required)
    }

    pub fn writer_receipt_required(&self) -> Result<bool, Error> {
        if self.operation.status != LifecycleOperationStatus::Success {
            return Err(Error::Io);
        }
        match self.payload {
            LifecyclePayloadDisposition::Deferred => Ok(true),
            LifecyclePayloadDisposition::Persisted => Ok(false),
            LifecyclePayloadDisposition::NotPublished => Err(Error::Io),
        }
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

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LifecycleDurabilityProfile {
    CoherentSealNoWriteback,
    CoherentSealNeedsWriteback,
    DBeforeV,
}

/// Selects the host that closes an immutable payload's durability dependency.
/// This is orthogonal to [`LifecycleDurabilityProfile`], which controls only
/// the ordering of visibility V and durability D.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PayloadPersistenceOwner {
    AuthorityBiAcquire,
    WriterReceipt,
    /// Route by physical placement: FileAuthority closes packed-small cells,
    /// while the writer host closes legacy windows with exact receipts. This
    /// keeps the packed segment's persistence domain at its allocator and
    /// avoids granting a writer-wide endpoint fence for each small-file
    /// cohort. Full writer ownership remains the explicit `WriterReceipt`
    /// profile until its cross-client handoff gate is proven independently.
    PlacementRouted,
    WriterBeforeVisibility,
}

impl Default for PayloadPersistenceOwner {
    fn default() -> Self {
        Self::default_for(LifecycleDurabilityProfile::DBeforeV)
    }
}

impl PayloadPersistenceOwner {
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "authority_bi_acquire" => Ok(Self::AuthorityBiAcquire),
            "writer_receipt" => Ok(Self::WriterReceipt),
            "placement_routed" => Ok(Self::PlacementRouted),
            "writer_before_visibility" => Ok(Self::WriterBeforeVisibility),
            _ => Err(Error::Invalid),
        }
    }

    pub fn default_for(profile: LifecycleDurabilityProfile) -> Self {
        match profile {
            // Runtime visibility follows the coherent-seal contract. Durable
            // closure is routed by placement: FileAuthority owns packed cells
            // and writer receipts own legacy windows.
            LifecycleDurabilityProfile::CoherentSealNoWriteback => Self::PlacementRouted,
            LifecycleDurabilityProfile::CoherentSealNeedsWriteback
            | LifecycleDurabilityProfile::DBeforeV => Self::WriterBeforeVisibility,
        }
    }

    pub fn validate_for(self, profile: LifecycleDurabilityProfile) -> Result<(), Error> {
        let supported = match profile {
            LifecycleDurabilityProfile::CoherentSealNoWriteback => {
                matches!(
                    self,
                    Self::AuthorityBiAcquire | Self::WriterReceipt | Self::PlacementRouted
                )
            }
            LifecycleDurabilityProfile::CoherentSealNeedsWriteback
            | LifecycleDurabilityProfile::DBeforeV => self == Self::WriterBeforeVisibility,
        };
        supported.then_some(()).ok_or(Error::NotSupported)
    }

    /// Whether the exact physical dependency is closed by a writer-host
    /// receipt. Placement routing is intentionally asymmetric.
    pub const fn uses_writer_receipt_for(self, physical: LifecyclePhysicalRef) -> bool {
        match self {
            Self::WriterReceipt => true,
            Self::PlacementRouted => {
                matches!(physical, LifecyclePhysicalRef::LegacyWindow { .. })
            }
            Self::AuthorityBiAcquire | Self::WriterBeforeVisibility => false,
        }
    }

    /// Whether FileAuthority must coherently acquire and persist the exact
    /// physical dependency before advancing D.
    pub const fn uses_authority_persist_for(self, physical: LifecyclePhysicalRef) -> bool {
        match self {
            Self::AuthorityBiAcquire => true,
            Self::PlacementRouted => matches!(physical, LifecyclePhysicalRef::SmallCell(_)),
            Self::WriterReceipt | Self::WriterBeforeVisibility => false,
        }
    }
}

/// Authority-internal ordering selected after the serving session has
/// validated the provider profile.  This is deliberately not part of the
/// client wire ABI: an untrusted request cannot opt itself into V-before-D.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LifecyclePublicationMode {
    Durable,
    DeferredState,
    DeferredPayloadAndState,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ArenaGrantPersistence {
    /// Legacy D-before-V behavior: the grant joins every preceding lifecycle
    /// dependency before its mapping is returned.
    CompleteLifecyclePrefix,
    /// Persist only recovery state that makes the private grant unavailable
    /// for reuse after a restart. Unrelated visible file versions remain out
    /// of D until their payload receipts arrive.
    DependencyIndependent,
}

impl LifecyclePublicationMode {
    fn durable_state(self) -> bool {
        self == Self::Durable
    }

    fn defer_payload(self) -> bool {
        self == Self::DeferredPayloadAndState
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum LifecycleUnlinkDurability {
    Durable,
    Deferred,
}

impl LifecycleUnlinkDurability {
    fn durable_state(self) -> bool {
        self == Self::Durable
    }

    fn permits_immediate_reuse(self) -> bool {
        self == Self::Durable
    }
}

impl Default for LifecycleDurabilityProfile {
    fn default() -> Self {
        Self::DBeforeV
    }
}

/// Authority-local visibility/durability evidence. The first implementation
/// increment remains D-before-V and therefore must report zero V-to-D lag.
/// Keeping this as a nested record lets later provider-gated V-before-D add a
/// real durable worker without changing the surrounding inspection schema.
#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleVisibilityDurabilityAudit {
    pub provider_profile: LifecycleDurabilityProfile,
    pub logical_mutations: u64,
    pub published_v: u64,
    pub durable_d: u64,
    pub visible_sequence: u64,
    pub durable_sequence: u64,
    pub v_to_d_lag: u64,
    pub max_v_to_d_lag: u64,
    pub foreground_d_waits: u64,
    /// Sum of successful syscall waits, including time queued for an existing
    /// authority-local semantic group. It is not an exclusive wall-time bucket.
    pub foreground_d_wait_ns: u64,
    pub semantic_batches: u64,
    pub semantic_batch_operations: u64,
    pub semantic_batch_bytes: u64,
    /// Actual dependency-closed D cuts performed by the authority worker.
    /// These are independent of semantic request grouping.
    pub persistence_batches: u64,
    pub persistence_batch_operations: u64,
    pub persistence_metadata_records: u64,
    pub persistence_metadata_bytes: u64,
    pub persistence_worker_ns: u64,
    pub persistence_worker_metadata_ns: u64,
    pub persistence_worker_lifecycle_ns: u64,
    pub dependency_closure_waits: u64,
    pub dependency_closure_wait_ns: u64,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleAudit {
    /// Nonzero only for a paged CXL audit. Every extent-state page must carry
    /// this identity so a verifier cannot splice a live reaper transition
    /// into an older summary.
    pub audit_snapshot_id: u64,
    pub server_epoch: u64,
    pub payload_persistence_owner: PayloadPersistenceOwner,
    pub layout_epoch: u64,
    pub namespace_epoch: u64,
    pub metadata_lsn: u64,
    pub extent_states: BTreeMap<u64, ExtentLifecycleState>,
    pub published_ranges: usize,
    /// Durable idempotency records still retained for live or unclean owners.
    pub retained_operations: usize,
    pub pending_operations: usize,
    /// Owner-private, unused DAX slots. They are pending resource leases, not
    /// incomplete filesystem mutations, and therefore do not block sync(2).
    pub pending_arena_slots: usize,
    pub quarantined_extents: usize,
    pub reusable_extents: usize,
    pub backend_live_extents: usize,
    /// Physical bytes still allocated by the backend, including retired
    /// direct-mapped extents that cannot yet be reused safely.
    pub backend_allocated_bytes: u64,
    /// Capacity-independent startup evidence. A fresh layout-v7 authority
    /// must report zero descriptor-table scan bytes and zero reset slots;
    /// recovery work is bounded by durable reachable state.
    pub backend_fresh_format_scan_bytes: u64,
    pub backend_publication_slots_reset: u64,
    pub startup_small_runtime_segments: u64,
    pub startup_small_runtime_cells: u64,
    pub active_read_leases: usize,
    pub read_release_inline_calls: u64,
    pub direct_mapped_extents: usize,
    /// Lifecycle payload bytes traversed solely to compute a checksum.
    pub payload_checksum_bytes: u64,
    pub payload_checksum_scans: u64,
    /// Dirty bytes covered by explicit server ownership acquisition before
    /// persistence. The CXL backend touches one byte per intersecting line.
    pub coherent_acquire_bytes: u64,
    pub coherent_acquire_ops: u64,
    /// Bytes copied from an old published generation into a COW candidate.
    pub cow_copy_bytes: u64,
    pub cow_copy_ops: u64,
    /// Payload range requested from the persistence provider. This is the
    /// logical persistence work before page/alignment expansion by a provider.
    pub payload_persist_bytes: u64,
    pub payload_persist_ops: u64,
    /// Immutable payload generations that are visible but not yet included
    /// in the authority's dependency-closed durable prefix.
    pub pending_payload_dependencies: u64,
    pub pending_payload_bytes: u64,
    pub deferred_payload_persist_batches: u64,
    /// Runtime dependency accounting uses publication generations, not the
    /// number of input write items or persistence ranges.  One batch may
    /// merge several input items into one generation, and one generation may
    /// contain several dirty ranges.
    pub deferred_payload_dependencies_created: u64,
    pub deferred_payload_dependencies_completed: u64,
    pub authority_payload_dependencies_completed: u64,
    pub writer_payload_dependencies_completed: u64,
    /// Authority-owned V-to-D closure. These counters are deliberately
    /// separate from generic backend traffic so an IO500 run can attribute
    /// time to the BI coherence acquisition and persistence provider stages.
    pub authority_coherent_acquire_jobs: u64,
    pub authority_coherent_acquire_ranges: u64,
    pub authority_coherent_acquire_bytes: u64,
    pub authority_coherent_acquire_ns: u64,
    pub authority_payload_persist_jobs: u64,
    pub authority_payload_persist_ranges: u64,
    pub authority_payload_persist_bytes: u64,
    pub authority_payload_persist_ns: u64,
    /// Writer-host persistence receipts accepted through the CXL serving ABI.
    /// These are runtime dependency evidence; D remains the recovery authority.
    pub host_persist_receipts_accepted: u64,
    pub host_persist_receipts_duplicate: u64,
    pub host_persist_receipts_rejected: u64,
    /// Direct-write items whose trusted writer completed DAX writeback and
    /// the device persistence fence before authority commit. These items do
    /// not require a duplicate server-side payload-provider barrier.
    pub writer_persisted_direct_items: u64,
    pub writer_persisted_direct_bytes: u64,
    /// Aggregate timing for successful direct-write commit groups. These are
    /// counters, not per-operation trace records, so production measurement
    /// does not add I/O to the write path.
    pub direct_write_commit_groups: u64,
    pub direct_write_commit_items: u64,
    /// Backing ranges that absorbed more than one semantic write delta in a
    /// single publication, plus their input-item and useful-byte workload.
    pub direct_write_merged_ranges: u64,
    pub direct_write_merged_items: u64,
    pub direct_write_merged_dirty_bytes: u64,
    pub direct_write_prepare_ns: u64,
    pub direct_write_state_lock_wait_ns: u64,
    pub direct_write_overlap_check_ns: u64,
    pub direct_write_materialize_ns: u64,
    pub direct_write_payload_persist_ns: u64,
    pub direct_write_state_build_ns: u64,
    pub direct_write_state_persist_ns: u64,
    pub direct_write_publish_ns: u64,
    pub direct_write_trace_ns: u64,
    pub direct_write_total_ns: u64,
    /// Successful owner-private arena refills and their non-overlapping
    /// server-side stages. These diagnose first-use provisioning without
    /// adding any shared-memory traffic to the serving hot path.
    pub arena_acquire_calls: u64,
    pub arena_acquire_slots: u64,
    pub arena_acquire_lock_wait_ns: u64,
    pub arena_acquire_state_clone_ns: u64,
    pub arena_acquire_allocation_plan_ns: u64,
    pub arena_acquire_backend_reserve_ns: u64,
    pub arena_acquire_state_build_ns: u64,
    pub arena_acquire_state_validate_ns: u64,
    pub arena_acquire_grant_install_ns: u64,
    pub arena_acquire_state_persist_ns: u64,
    pub arena_acquire_trace_ns: u64,
    pub arena_acquire_total_ns: u64,
    /// Runtime proof that the layout-v7 path, rather than an unrelated
    /// variable-extent refill, handled the small-object workload. Claim
    /// persistence is a lifecycle recovery cut; allocator barriers count
    /// only calls made to the physical backend allocator.
    pub small_segment_claims: u64,
    pub small_segment_claim_persist_ns: u64,
    pub small_cell_grants: u64,
    pub small_cell_commits: u64,
    pub small_cell_payload_bytes: u64,
    pub small_cell_payload_persist_bytes: u64,
    pub small_cell_allocator_persist_barriers: u64,
    /// Legacy variable-extent provisioning restricted to the 4 KiB semantic
    /// class. These counters stay separate from large-object refills so a
    /// packed candidate cannot pass by moving work between size classes.
    pub legacy_small_arena_reserve_calls: u64,
    pub legacy_small_arena_reserve_ns: u64,
    /// Durable recovery-state work, distinct from payload persistence.
    pub state_log_appends: u64,
    pub state_log_bytes: u64,
    pub state_log_barriers: u64,
    /// Terminal idempotency history is retired only after a clean owner
    /// release proves that owner will issue no further request or status
    /// replay. The replacement checkpoint prevents a large deletion delta.
    pub clean_owner_history_compactions: u64,
    pub clean_owner_operations_pruned: u64,
    /// Runtime state-log breakdown. These intervals are accumulated across
    /// all durable cuts and are not additive with syscall wall time.
    pub state_log_lock_wait_ns: u64,
    pub state_log_delta_ns: u64,
    pub state_log_encode_ns: u64,
    pub state_log_metadata_ns: u64,
    pub state_log_write_ns: u64,
    pub state_log_fsync_ns: u64,
    /// Background V-to-D capture breakdown, measured around the lifecycle
    /// store rather than inferred from the coordinator's outer duration.
    pub deferred_state_capture_lock_wait_ns: u64,
    /// Time to snapshot the changed records and their version identities.
    pub deferred_state_delta_capture_ns: u64,
    /// Historical whole-state snapshot cost. Current delta cuts leave this at
    /// zero; retaining the field keeps comparisons with earlier runs direct.
    pub deferred_state_clone_ns: u64,
    pub deferred_state_dependency_close_ns: u64,
    pub deferred_state_receipt_wait_ns: u64,
    pub deferred_state_append_ns: u64,
    /// Nonblocking coordinator cuts that stopped at missing payload evidence,
    /// and later successful retries of the retained exact cut.
    pub deferred_state_not_ready_cuts: u64,
    pub deferred_state_resumed_cuts: u64,
    /// Namespace metadata WAL persistence, measured at the actual file
    /// barrier rather than inferred from end-to-end request latency.
    pub metadata_wal_persist_barriers: u64,
    pub metadata_wal_persist_records: u64,
    pub metadata_wal_persist_bytes: u64,
    pub metadata_wal_persist_ns: u64,
    pub metadata_wal_deferred_appends: u64,
    pub metadata_wal_deferred_records: u64,
    pub metadata_wal_deferred_bytes: u64,
    pub metadata_wal_pending_records: u64,
    pub metadata_wal_durable_lsn: u64,
    /// Exact filesystem-to-provider calls. These are intentionally distinct
    /// from hardware/simulator cache-line or fence-message counts.
    pub provider_persist_barriers: u64,
    pub provider_persist_bytes: u64,
    pub provider_persist_ns: u64,
    pub provider_payload_barriers: u64,
    pub provider_payload_bytes: u64,
    pub provider_allocator_barriers: u64,
    pub provider_allocator_bytes: u64,
    pub state_checkpoints: u64,
    pub foreground_checkpoint_waits: u64,
    pub foreground_checkpoint_wait_ns: u64,
    /// Full request-path state validation is a development assertion. Release
    /// builds validate the reconstructed durable state before serving I/O,
    /// while each mutation enforces its own transition preconditions.
    pub state_deferred_updates: u64,
    pub state_validation_ops: u64,
    pub state_validation_ns: u64,
    /// Diagnostic trace work is not recovery authority. It is made durable
    /// per event only while destructive failpoints are enabled.
    pub trace_events: u64,
    pub trace_barriers: u64,
    pub trace_durable: bool,
    pub visibility_durability: LifecycleVisibilityDurabilityAudit,
    /// Runtime direct-metadata publication evidence. These counters describe
    /// visibility acceleration only; they are neither durable state nor
    /// recovery authority.
    pub direct_metadata: DirectMetadataAudit,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleAuditExtentStatesPage {
    pub audit_snapshot_id: u64,
    pub server_epoch: u64,
    pub layout_epoch: u64,
    pub namespace_epoch: u64,
    pub metadata_lsn: u64,
    pub total_extent_states: usize,
    pub extent_states: BTreeMap<u64, ExtentLifecycleState>,
    /// Exclusive cursor for the next request. `None` denotes the final page.
    pub next_after_extent_id: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleFileInfo {
    pub file_id: u64,
    pub name: String,
    pub exists: bool,
    pub namespace_epoch: u64,
    /// Zero until the first published/candidate data range. Afterwards every
    /// range of this file uses this fixed semantic granularity.
    pub range_length: u32,
    /// Data-derived attributes committed in the same recovery frame as the
    /// published layout. `None` denotes a namespace-only or legacy file.
    pub attributes: Option<LifecycleFileAttributes>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleFileAttributes {
    pub size: u64,
    pub mtime: i64,
    pub ctime: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct LifecycleNamespaceEntry {
    pub file_id: u64,
    pub name: String,
    pub size: u64,
    pub mtime: i64,
    pub ctime: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct FileRecord {
    name: String,
    exists: bool,
    attributes: Option<LifecycleFileAttributes>,
    /// The file's fixed logical range granularity. Zero means that the file
    /// has never admitted a data range.
    range_length: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct FileRecordV4 {
    name: String,
    exists: bool,
    attributes: Option<LifecycleFileAttributes>,
}

impl From<FileRecordV4> for FileRecord {
    fn from(old: FileRecordV4) -> Self {
        Self {
            name: old.name,
            exists: old.exists,
            attributes: old.attributes,
            range_length: 0,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct FileRecordV3 {
    name: String,
    exists: bool,
}

impl From<FileRecordV3> for FileRecord {
    fn from(old: FileRecordV3) -> Self {
        Self {
            name: old.name,
            exists: old.exists,
            attributes: None,
            range_length: 0,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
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
    physical: LifecyclePhysicalRef,
}

impl ExtentRecord {
    fn free(generation: u64, lease_epoch: u64, physical: LifecyclePhysicalRef) -> Self {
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
            physical,
        }
    }
}

/// Snapshot/log records through v5 identified physical storage implicitly by
/// the enclosing extent-map key. Keep an exact legacy decoder and perform one
/// explicit conversion; the current record never uses serde defaults to guess
/// a physical identity.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct ExtentRecordV5 {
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

impl ExtentRecordV5 {
    fn into_current(self, extent_id: u64) -> ExtentRecord {
        ExtentRecord {
            state: self.state,
            generation: self.generation,
            owner: self.owner,
            lease_epoch: self.lease_epoch,
            file_id: self.file_id,
            range: self.range,
            op_id: self.op_id,
            committed: self.committed,
            persisted: self.persisted,
            published: self.published,
            live_lease: self.live_lease,
            fenced: self.fenced,
            direct_mapped: self.direct_mapped,
            checksum: self.checksum,
            physical: LifecyclePhysicalRef::legacy(extent_id),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LayoutRecord {
    extent_id: u64,
    generation: u64,
    layout_epoch: u64,
    physical: LifecyclePhysicalRef,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LayoutRecordV5 {
    extent_id: u64,
    generation: u64,
    layout_epoch: u64,
}

impl LayoutRecordV5 {
    fn into_current(self) -> LayoutRecord {
        LayoutRecord {
            extent_id: self.extent_id,
            generation: self.generation,
            layout_epoch: self.layout_epoch,
            physical: LifecyclePhysicalRef::legacy(self.extent_id),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct DurableSmallSegmentRecord {
    generation: u64,
    owner: u64,
    state: SmallSegmentState,
}

fn migrate_legacy_extents(extents: BTreeMap<u64, ExtentRecordV5>) -> TrackedExtentMap {
    extents
        .into_iter()
        .map(|(extent_id, extent)| (extent_id, extent.into_current(extent_id)))
        .collect::<BTreeMap<_, _>>()
        .into()
}

fn migrate_legacy_layouts(
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecordV5>,
) -> TrackedMap<(u64, LogicalRange), LayoutRecord> {
    layouts
        .into_iter()
        .map(|(key, layout)| (key, layout.into_current()))
        .collect::<BTreeMap<_, _>>()
        .into()
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, Eq, PartialEq)]
struct FaultCounter {
    seen: u32,
    fired: u32,
}

// Equality tokens are process-local bookkeeping, never persistent identities.
// Cloned snapshots share tags until mutated; independent branches must not
// reuse a tag for different writes. Exhaustion fails closed instead of wrapping.
static NEXT_WRITE_SET_VERSION: AtomicU64 = AtomicU64::new(1);
fn next_write_set_version() -> u64 {
    NEXT_WRITE_SET_VERSION
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |version| {
            version.checked_add(1)
        })
        .expect("lifecycle write-set version exhausted")
}

#[derive(Debug, Clone, Default)]
struct LifecycleWriteSet {
    files: BTreeMap<u64, u64>,
    extents: BTreeMap<u64, u64>,
    layouts: BTreeMap<(u64, LogicalRange), u64>,
    operations: BTreeMap<u64, u64>,
    reusable: BTreeMap<u64, u64>,
    fault_counters: BTreeMap<String, u64>,
    small_segments: BTreeMap<u64, u64>,
}

impl LifecycleWriteSet {
    fn merge(&mut self, newer: Self) {
        self.files.extend(newer.files);
        self.extents.extend(newer.extents);
        self.layouts.extend(newer.layouts);
        self.operations.extend(newer.operations);
        self.reusable.extend(newer.reusable);
        self.fault_counters.extend(newer.fault_counters);
        self.small_segments.extend(newer.small_segments);
    }
}

fn retire_write_set<K: Ord>(dirty: &mut BTreeMap<K, u64>, completed: BTreeMap<K, u64>) {
    for (key, version) in completed {
        if dirty.get(&key) == Some(&version) {
            dirty.remove(&key);
        }
    }
}

/// A persistent ordered map with a transient transaction write set. The
/// serialized representation is exactly the underlying `BTreeMap`; dirty keys
/// exist only in memory and therefore do not change snapshot compatibility.
#[derive(Debug, Clone)]
struct TrackedMap<K: Ord, V> {
    entries: BTreeMap<K, V>,
    dirty: BTreeMap<K, u64>,
}

impl<K: Ord, V> Default for TrackedMap<K, V> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            dirty: BTreeMap::new(),
        }
    }
}

impl<K: Ord, V: PartialEq> PartialEq for TrackedMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl<K: Ord, V: Eq> Eq for TrackedMap<K, V> {}

impl<K, V> Serialize for TrackedMap<K, V>
where
    K: Ord + Serialize,
    V: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.entries.serialize(serializer)
    }
}

impl<'de, K, V> Deserialize<'de> for TrackedMap<K, V>
where
    K: Ord + Deserialize<'de>,
    V: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self {
            entries: BTreeMap::deserialize(deserializer)?,
            dirty: BTreeMap::new(),
        })
    }
}

impl<K: Clone + Ord, V> TrackedMap<K, V> {
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.dirty.insert(key.clone(), next_write_set_version());
        self.entries.insert(key, value)
    }

    fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        let owned = self.entries.get_key_value(key).map(|(key, _)| key.clone());
        if let Some(owned) = owned {
            self.dirty.insert(owned, next_write_set_version());
        }
        self.entries.remove(key)
    }

    fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        let owned = self.entries.get_key_value(key).map(|(key, _)| key.clone());
        if let Some(owned) = owned {
            self.dirty.insert(owned, next_write_set_version());
        }
        self.entries.get_mut(key)
    }

    fn entry(&mut self, key: K) -> std::collections::btree_map::Entry<'_, K, V> {
        self.dirty.insert(key.clone(), next_write_set_version());
        self.entries.entry(key)
    }

    fn clear_dirty(&mut self) {
        self.dirty.clear();
    }
}

impl<K: Ord, V> TrackedMap<K, V> {
    fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.entries.get(key)
    }

    fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.entries.contains_key(key)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn keys(&self) -> std::collections::btree_map::Keys<'_, K, V> {
        self.entries.keys()
    }

    fn values(&self) -> std::collections::btree_map::Values<'_, K, V> {
        self.entries.values()
    }

    fn iter(&self) -> std::collections::btree_map::Iter<'_, K, V> {
        self.entries.iter()
    }

    fn range<R>(&self, range: R) -> std::collections::btree_map::Range<'_, K, V>
    where
        R: std::ops::RangeBounds<K>,
    {
        self.entries.range(range)
    }
}

impl<K: Ord, V> From<BTreeMap<K, V>> for TrackedMap<K, V> {
    fn from(entries: BTreeMap<K, V>) -> Self {
        Self {
            entries,
            dirty: BTreeMap::new(),
        }
    }
}

impl<K: Ord, V> FromIterator<(K, V)> for TrackedMap<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        Self::from(iter.into_iter().collect::<BTreeMap<_, _>>())
    }
}

impl<'a, K: Ord, V> IntoIterator for &'a TrackedMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = std::collections::btree_map::Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

/// Extent map with derived counts for file-bound unpublished candidates and
/// general backend windows. The owner-private direct arena is intentionally
/// excluded from the first count: those slots are not bound to a namespace
/// file until their atomic commit, which the destructive admission gate already
/// rejects. Packed cells are excluded from the second count because they use
/// the separately bounded small-segment area rather than a general descriptor.
/// The counts are not serialized; extents remain the sole recovery authority
/// and deserialization rebuilds both hints.
#[derive(Debug, Clone)]
struct TrackedExtentMap {
    entries: BTreeMap<u64, ExtentRecord>,
    dirty: BTreeMap<u64, u64>,
    file_candidate_count: usize,
    legacy_window_count: usize,
}

impl Default for TrackedExtentMap {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            dirty: BTreeMap::new(),
            file_candidate_count: 0,
            legacy_window_count: 0,
        }
    }
}

impl PartialEq for TrackedExtentMap {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for TrackedExtentMap {}

impl Serialize for TrackedExtentMap {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.entries.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TrackedExtentMap {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self::from(BTreeMap::deserialize(deserializer)?))
    }
}

impl TrackedExtentMap {
    fn insert(&mut self, extent_id: u64, extent: ExtentRecord) -> Option<ExtentRecord> {
        self.dirty.insert(extent_id, next_write_set_version());
        let old = self.entries.insert(extent_id, extent);
        let old_candidate = old.as_ref().map(Self::is_file_candidate).unwrap_or(false);
        let old_legacy = old.as_ref().map(Self::is_legacy_window).unwrap_or(false);
        let new_candidate = self
            .entries
            .get(&extent_id)
            .map(Self::is_file_candidate)
            .unwrap_or(false);
        let new_legacy = self
            .entries
            .get(&extent_id)
            .map(Self::is_legacy_window)
            .unwrap_or(false);
        match (old_candidate, new_candidate) {
            (false, true) => {
                self.file_candidate_count = self.file_candidate_count.saturating_add(1)
            }
            (true, false) => {
                debug_assert_ne!(self.file_candidate_count, 0);
                self.file_candidate_count = self.file_candidate_count.saturating_sub(1);
            }
            _ => {}
        }
        match (old_legacy, new_legacy) {
            (false, true) => self.legacy_window_count = self.legacy_window_count.saturating_add(1),
            (true, false) => {
                debug_assert_ne!(self.legacy_window_count, 0);
                self.legacy_window_count = self.legacy_window_count.saturating_sub(1);
            }
            _ => {}
        }
        old
    }

    fn remove(&mut self, extent_id: &u64) -> Option<ExtentRecord> {
        let old = self.entries.remove(extent_id);
        if let Some(extent) = &old {
            self.dirty.insert(*extent_id, next_write_set_version());
            if Self::is_file_candidate(extent) {
                debug_assert_ne!(self.file_candidate_count, 0);
                self.file_candidate_count = self.file_candidate_count.saturating_sub(1);
            }
            if Self::is_legacy_window(extent) {
                debug_assert_ne!(self.legacy_window_count, 0);
                self.legacy_window_count = self.legacy_window_count.saturating_sub(1);
            }
        }
        old
    }

    fn get(&self, extent_id: &u64) -> Option<&ExtentRecord> {
        self.entries.get(extent_id)
    }

    fn contains_key(&self, extent_id: &u64) -> bool {
        self.entries.contains_key(extent_id)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn keys(&self) -> std::collections::btree_map::Keys<'_, u64, ExtentRecord> {
        self.entries.keys()
    }

    fn values(&self) -> std::collections::btree_map::Values<'_, u64, ExtentRecord> {
        self.entries.values()
    }

    fn iter(&self) -> std::collections::btree_map::Iter<'_, u64, ExtentRecord> {
        self.entries.iter()
    }

    fn file_candidate_count(&self) -> usize {
        self.file_candidate_count
    }

    fn legacy_window_count(&self) -> usize {
        self.legacy_window_count
    }

    fn clear_dirty(&mut self) {
        self.dirty.clear();
    }

    fn is_file_candidate(extent: &ExtentRecord) -> bool {
        extent.state.is_candidate()
            && extent.file_id != 0
            && extent.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
    }

    fn is_legacy_window(extent: &ExtentRecord) -> bool {
        matches!(extent.physical, LifecyclePhysicalRef::LegacyWindow { .. })
    }
}

impl From<BTreeMap<u64, ExtentRecord>> for TrackedExtentMap {
    fn from(entries: BTreeMap<u64, ExtentRecord>) -> Self {
        let file_candidate_count = entries
            .values()
            .filter(|extent| Self::is_file_candidate(extent))
            .count();
        let legacy_window_count = entries
            .values()
            .filter(|extent| Self::is_legacy_window(extent))
            .count();
        Self {
            entries,
            dirty: BTreeMap::new(),
            file_candidate_count,
            legacy_window_count,
        }
    }
}

impl FromIterator<(u64, ExtentRecord)> for TrackedExtentMap {
    fn from_iter<T: IntoIterator<Item = (u64, ExtentRecord)>>(iter: T) -> Self {
        Self::from(iter.into_iter().collect::<BTreeMap<_, _>>())
    }
}

impl<'a> IntoIterator for &'a TrackedExtentMap {
    type Item = (&'a u64, &'a ExtentRecord);
    type IntoIter = std::collections::btree_map::Iter<'a, u64, ExtentRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

/// Set counterpart used by the reusable-extent free list.
#[derive(Debug, Clone)]
struct TrackedSet<K: Ord> {
    entries: BTreeSet<K>,
    dirty: BTreeMap<K, u64>,
}

impl<K: Ord> Default for TrackedSet<K> {
    fn default() -> Self {
        Self {
            entries: BTreeSet::new(),
            dirty: BTreeMap::new(),
        }
    }
}

impl<K: Ord> PartialEq for TrackedSet<K> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl<K: Ord> Eq for TrackedSet<K> {}

impl<K> Serialize for TrackedSet<K>
where
    K: Ord + Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.entries.serialize(serializer)
    }
}

impl<'de, K> Deserialize<'de> for TrackedSet<K>
where
    K: Ord + Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self {
            entries: BTreeSet::deserialize(deserializer)?,
            dirty: BTreeMap::new(),
        })
    }
}

impl<K: Clone + Ord> TrackedSet<K> {
    fn insert(&mut self, value: K) -> bool {
        self.dirty.insert(value.clone(), next_write_set_version());
        self.entries.insert(value)
    }

    fn remove(&mut self, value: &K) -> bool {
        self.dirty.insert(value.clone(), next_write_set_version());
        self.entries.remove(value)
    }

    fn clear_dirty(&mut self) {
        self.dirty.clear();
    }
}

impl<K: Ord> TrackedSet<K> {
    fn contains<Q>(&self, value: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.entries.contains(value)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn iter(&self) -> std::collections::btree_set::Iter<'_, K> {
        self.entries.iter()
    }
}

impl<K: Ord> From<BTreeSet<K>> for TrackedSet<K> {
    fn from(entries: BTreeSet<K>) -> Self {
        Self {
            entries,
            dirty: BTreeMap::new(),
        }
    }
}

impl<'a, K: Ord> IntoIterator for &'a TrackedSet<K> {
    type Item = &'a K;
    type IntoIter = std::collections::btree_set::Iter<'a, K>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LifecycleDurableState {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    next_operation_id: u64,
    metadata_lsn: u64,
    files: TrackedMap<u64, FileRecord>,
    extents: TrackedExtentMap,
    layouts: TrackedMap<(u64, LogicalRange), LayoutRecord>,
    operations: TrackedMap<u64, LifecycleOperationResult>,
    reusable: TrackedSet<u64>,
    fault_counters: TrackedMap<String, FaultCounter>,
    small_segments: TrackedMap<u64, DurableSmallSegmentRecord>,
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
            files: TrackedMap::default(),
            extents: TrackedExtentMap::default(),
            layouts: TrackedMap::default(),
            operations: TrackedMap::default(),
            reusable: TrackedSet::default(),
            fault_counters: TrackedMap::default(),
            small_segments: TrackedMap::default(),
        }
    }
}

impl LifecycleDurableState {
    fn has_file_candidate_overlap(&self, file_id: u64, range: LogicalRange) -> bool {
        if self.extents.file_candidate_count() == 0 {
            return false;
        }
        self.extents.values().any(|extent| {
            extent.state.is_candidate() && extent.file_id == file_id && extent.range.overlaps(range)
        })
    }

    fn has_incompatible_layout_overlap(&self, file_id: u64, range: LogicalRange) -> bool {
        let first = (
            file_id,
            LogicalRange {
                start: 0,
                length: 0,
            },
        );
        let last = (
            file_id,
            LogicalRange {
                start: u64::MAX,
                length: u32::MAX,
            },
        );
        let target = (file_id, range);
        // Published ranges are non-overlapping by admission and recovery
        // validation. In their B-tree order, only the immediate predecessor
        // and successor of the requested key can overlap it. Avoid walking
        // every range of a large IOR file for each PGAS commit.
        let predecessor_overlaps = self
            .layouts
            .range(first..=target)
            .rev()
            .find(|(key, _)| **key != target)
            .is_some_and(|((_, candidate), _)| candidate.overlaps(range));
        predecessor_overlaps
            || self
                .layouts
                .range((Bound::Excluded(target), Bound::Included(last)))
                .next()
                .is_some_and(|((_, candidate), _)| candidate.overlaps(range))
    }

    fn derived_range_lengths(&self) -> Result<BTreeMap<u64, u32>, Error> {
        let mut selected = BTreeMap::new();
        let mut previous_layout = None;
        let mut observe = |file_id: u64, length: u32| -> Result<(), Error> {
            if file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID {
                return Ok(());
            }
            match selected.entry(file_id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(length);
                }
                std::collections::btree_map::Entry::Occupied(entry) if *entry.get() != length => {
                    return Err(Error::Io);
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
            Ok(())
        };
        for ((file_id, range), _) in &self.layouts {
            if previous_layout.is_some_and(
                |(previous_file, previous_range): (u64, LogicalRange)| {
                    previous_file == *file_id && previous_range.overlaps(*range)
                },
            ) {
                return Err(Error::Io);
            }
            observe(*file_id, range.length)?;
            previous_layout = Some((*file_id, *range));
        }
        for extent in self
            .extents
            .values()
            .filter(|extent| extent.state.is_candidate())
        {
            observe(extent.file_id, extent.range.length)?;
        }
        Ok(selected)
    }

    /// Upgrade pre-v5 snapshots/logs and verify that the persisted semantic
    /// granularity agrees with every live candidate and published layout.
    /// This is a recovery-only O(extents + layouts) pass.
    fn restore_and_validate_range_lengths(&mut self) -> Result<(), Error> {
        for (file_id, range_length) in self.derived_range_lengths()? {
            let file = self.files.get_mut(&file_id).ok_or(Error::Io)?;
            if file.range_length == 0 {
                file.range_length = range_length;
            } else if file.range_length != range_length {
                return Err(Error::Io);
            }
        }
        Ok(())
    }

    fn write_set(&self) -> LifecycleWriteSet {
        LifecycleWriteSet {
            files: self.files.dirty.clone(),
            extents: self.extents.dirty.clone(),
            layouts: self.layouts.dirty.clone(),
            operations: self.operations.dirty.clone(),
            reusable: self.reusable.dirty.clone(),
            fault_counters: self.fault_counters.dirty.clone(),
            small_segments: self.small_segments.dirty.clone(),
        }
    }

    fn retire_write_set(&mut self, completed: LifecycleWriteSet) {
        retire_write_set(&mut self.files.dirty, completed.files);
        retire_write_set(&mut self.extents.dirty, completed.extents);
        retire_write_set(&mut self.layouts.dirty, completed.layouts);
        retire_write_set(&mut self.operations.dirty, completed.operations);
        retire_write_set(&mut self.reusable.dirty, completed.reusable);
        retire_write_set(&mut self.fault_counters.dirty, completed.fault_counters);
        retire_write_set(&mut self.small_segments.dirty, completed.small_segments);
    }

    fn clear_dirty(&mut self) {
        self.files.clear_dirty();
        self.extents.clear_dirty();
        self.layouts.clear_dirty();
        self.operations.clear_dirty();
        self.reusable.clear_dirty();
        self.fault_counters.clear_dirty();
        self.small_segments.clear_dirty();
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LifecycleDurableStateV3 {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    next_operation_id: u64,
    metadata_lsn: u64,
    files: BTreeMap<u64, FileRecordV3>,
    extents: BTreeMap<u64, ExtentRecordV5>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecordV5>,
    operations: BTreeMap<u64, LifecycleOperationResult>,
    reusable: BTreeSet<u64>,
    fault_counters: BTreeMap<String, FaultCounter>,
}

impl Default for LifecycleDurableStateV3 {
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

impl From<LifecycleDurableStateV3> for LifecycleDurableState {
    fn from(old: LifecycleDurableStateV3) -> Self {
        Self {
            server_epoch: old.server_epoch,
            layout_epoch: old.layout_epoch,
            namespace_epoch: old.namespace_epoch,
            next_extent_id: old.next_extent_id,
            next_operation_id: old.next_operation_id,
            metadata_lsn: old.metadata_lsn,
            files: old
                .files
                .into_iter()
                .map(|(file_id, file)| (file_id, file.into()))
                .collect(),
            extents: migrate_legacy_extents(old.extents),
            layouts: migrate_legacy_layouts(old.layouts),
            operations: old.operations.into(),
            reusable: old.reusable.into(),
            fault_counters: old.fault_counters.into(),
            small_segments: TrackedMap::default(),
        }
    }
}

/// Snapshot v4 added committed POSIX attributes but did not persist the
/// file's fixed lifecycle range granularity.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LifecycleDurableStateV4 {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    next_operation_id: u64,
    metadata_lsn: u64,
    files: BTreeMap<u64, FileRecordV4>,
    extents: BTreeMap<u64, ExtentRecordV5>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecordV5>,
    operations: BTreeMap<u64, LifecycleOperationResult>,
    reusable: BTreeSet<u64>,
    fault_counters: BTreeMap<String, FaultCounter>,
}

impl Default for LifecycleDurableStateV4 {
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

impl From<LifecycleDurableStateV4> for LifecycleDurableState {
    fn from(old: LifecycleDurableStateV4) -> Self {
        Self {
            server_epoch: old.server_epoch,
            layout_epoch: old.layout_epoch,
            namespace_epoch: old.namespace_epoch,
            next_extent_id: old.next_extent_id,
            next_operation_id: old.next_operation_id,
            metadata_lsn: old.metadata_lsn,
            files: old
                .files
                .into_iter()
                .map(|(file_id, file)| (file_id, file.into()))
                .collect(),
            extents: migrate_legacy_extents(old.extents),
            layouts: migrate_legacy_layouts(old.layouts),
            operations: old.operations.into(),
            reusable: old.reusable.into(),
            fault_counters: old.fault_counters.into(),
            small_segments: TrackedMap::default(),
        }
    }
}

/// Snapshot v5 is the final format whose physical identity was implicit in
/// `extent_id`. It already persisted fixed per-file range length.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
struct LifecycleDurableStateV5 {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    next_operation_id: u64,
    metadata_lsn: u64,
    files: BTreeMap<u64, FileRecord>,
    extents: BTreeMap<u64, ExtentRecordV5>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecordV5>,
    operations: BTreeMap<u64, LifecycleOperationResult>,
    reusable: BTreeSet<u64>,
    fault_counters: BTreeMap<String, FaultCounter>,
}

impl From<LifecycleDurableStateV5> for LifecycleDurableState {
    fn from(old: LifecycleDurableStateV5) -> Self {
        Self {
            server_epoch: old.server_epoch,
            layout_epoch: old.layout_epoch,
            namespace_epoch: old.namespace_epoch,
            next_extent_id: old.next_extent_id,
            next_operation_id: old.next_operation_id,
            metadata_lsn: old.metadata_lsn,
            files: old.files.into(),
            extents: migrate_legacy_extents(old.extents),
            layouts: migrate_legacy_layouts(old.layouts),
            operations: old.operations.into(),
            reusable: old.reusable.into(),
            fault_counters: old.fault_counters.into(),
            small_segments: TrackedMap::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct LifecycleDurableStateV1 {
    server_epoch: u64,
    layout_epoch: u64,
    namespace_epoch: u64,
    next_extent_id: u64,
    files: BTreeMap<u64, FileRecordV3>,
    extents: BTreeMap<u64, ExtentRecordV5>,
    layouts: BTreeMap<(u64, LogicalRange), LayoutRecordV5>,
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
            files: old
                .files
                .into_iter()
                .map(|(file_id, file)| (file_id, file.into()))
                .collect(),
            extents: migrate_legacy_extents(old.extents),
            layouts: migrate_legacy_layouts(old.layouts),
            operations: old.operations.into(),
            reusable: old.reusable.into(),
            fault_counters: old.fault_counters.into(),
            small_segments: TrackedMap::default(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelope {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    state: LifecycleDurableState,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV2 {
    magic: [u8; 8],
    version: u16,
    state: LifecycleDurableStateV3,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV3 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    state: LifecycleDurableStateV3,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV4 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    state: LifecycleDurableStateV4,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV5 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    state: LifecycleDurableStateV5,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleEnvelopeV1 {
    magic: [u8; 8],
    version: u16,
    state: LifecycleDurableStateV1,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleStateLogEnvelopeV1 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    sequence: u64,
    state: LifecycleDurableStateV3,
}

#[cfg(test)]
fn changed_map<K, V>(before: &BTreeMap<K, V>, after: &BTreeMap<K, V>) -> BTreeMap<K, Option<V>>
where
    K: Clone + Ord,
    V: Clone + PartialEq,
{
    use std::cmp::Ordering as KeyOrdering;

    // Both inputs are already ordered. Walk them once instead of cloning all
    // keys into a temporary set and performing two logarithmic lookups per
    // key. Arena batching deliberately keeps thousands of durable extents;
    // the old implementation made every unrelated metadata commit pay for
    // that capacity.
    let mut changes = BTreeMap::new();
    let mut old = before.iter().peekable();
    let mut new = after.iter().peekable();
    loop {
        match (old.peek(), new.peek()) {
            (Some((old_key, old_value)), Some((new_key, new_value))) => {
                match old_key.cmp(new_key) {
                    KeyOrdering::Less => {
                        changes.insert((*old_key).clone(), None);
                        old.next();
                    }
                    KeyOrdering::Greater => {
                        changes.insert((*new_key).clone(), Some((*new_value).clone()));
                        new.next();
                    }
                    KeyOrdering::Equal => {
                        if *old_value != *new_value {
                            changes.insert((*new_key).clone(), Some((*new_value).clone()));
                        }
                        old.next();
                        new.next();
                    }
                }
            }
            (Some((old_key, _)), None) => {
                changes.insert((*old_key).clone(), None);
                old.next();
            }
            (None, Some((new_key, new_value))) => {
                changes.insert((*new_key).clone(), Some((*new_value).clone()));
                new.next();
            }
            (None, None) => break,
        }
    }
    changes
}

fn tracked_map_changes<K, V>(
    before: &TrackedMap<K, V>,
    after: &TrackedMap<K, V>,
) -> BTreeMap<K, Option<V>>
where
    K: Clone + Ord,
    V: Clone + PartialEq,
{
    after
        .dirty
        .keys()
        .filter_map(|key| {
            let old = before.entries.get(key);
            let new = after.entries.get(key);
            (old != new).then(|| (key.clone(), new.cloned()))
        })
        .collect()
}

fn tracked_extent_map_changes(
    before: &TrackedExtentMap,
    after: &TrackedExtentMap,
) -> BTreeMap<u64, Option<ExtentRecord>> {
    after
        .dirty
        .keys()
        .filter_map(|extent_id| {
            let old = before.entries.get(extent_id);
            let new = after.entries.get(extent_id);
            (old != new).then(|| (*extent_id, new.cloned()))
        })
        .collect()
}

fn apply_tracked_map_changes<K, V>(target: &mut TrackedMap<K, V>, changes: BTreeMap<K, Option<V>>)
where
    K: Clone + Ord,
{
    for (key, value) in changes {
        match value {
            Some(value) => {
                target.insert(key, value);
            }
            None => {
                target.remove(&key);
            }
        }
    }
}

fn apply_tracked_extent_map_changes(
    target: &mut TrackedExtentMap,
    changes: BTreeMap<u64, Option<ExtentRecord>>,
) {
    for (extent_id, extent) in changes {
        match extent {
            Some(extent) => {
                target.insert(extent_id, extent);
            }
            None => {
                target.remove(&extent_id);
            }
        }
    }
}

fn apply_legacy_extent_changes(
    target: &mut TrackedExtentMap,
    changes: BTreeMap<u64, Option<ExtentRecordV5>>,
) {
    for (extent_id, extent) in changes {
        match extent {
            Some(extent) => {
                target.insert(extent_id, extent.into_current(extent_id));
            }
            None => {
                target.remove(&extent_id);
            }
        }
    }
}

fn apply_legacy_layout_changes(
    target: &mut TrackedMap<(u64, LogicalRange), LayoutRecord>,
    changes: BTreeMap<(u64, LogicalRange), Option<LayoutRecordV5>>,
) {
    for (key, layout) in changes {
        match layout {
            Some(layout) => {
                target.insert(key, layout.into_current());
            }
            None => {
                target.remove(&key);
            }
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, Eq, PartialEq)]
struct LifecycleStateDelta {
    server_epoch: Option<u64>,
    layout_epoch: Option<u64>,
    namespace_epoch: Option<u64>,
    next_extent_id: Option<u64>,
    next_operation_id: Option<u64>,
    metadata_lsn: Option<u64>,
    files: BTreeMap<u64, Option<FileRecord>>,
    extents: BTreeMap<u64, Option<ExtentRecord>>,
    layouts: BTreeMap<(u64, LogicalRange), Option<LayoutRecord>>,
    operations: BTreeMap<u64, Option<LifecycleOperationResult>>,
    reusable: BTreeMap<u64, bool>,
    fault_counters: BTreeMap<String, Option<FaultCounter>>,
    small_segments: BTreeMap<u64, Option<DurableSmallSegmentRecord>>,
}

impl LifecycleStateDelta {
    #[cfg(test)]
    fn between(before: &LifecycleDurableState, after: &LifecycleDurableState) -> Self {
        let scalar = |old, new| (old != new).then_some(new);
        let reusable = before
            .reusable
            .entries
            .union(&after.reusable.entries)
            .filter_map(|extent_id| {
                let old = before.reusable.contains(extent_id);
                let new = after.reusable.contains(extent_id);
                (old != new).then_some((*extent_id, new))
            })
            .collect();
        Self {
            server_epoch: scalar(before.server_epoch, after.server_epoch),
            layout_epoch: scalar(before.layout_epoch, after.layout_epoch),
            namespace_epoch: scalar(before.namespace_epoch, after.namespace_epoch),
            next_extent_id: scalar(before.next_extent_id, after.next_extent_id),
            next_operation_id: scalar(before.next_operation_id, after.next_operation_id),
            metadata_lsn: scalar(before.metadata_lsn, after.metadata_lsn),
            files: changed_map(&before.files.entries, &after.files.entries),
            extents: changed_map(&before.extents.entries, &after.extents.entries),
            layouts: changed_map(&before.layouts.entries, &after.layouts.entries),
            operations: changed_map(&before.operations.entries, &after.operations.entries),
            reusable,
            fault_counters: changed_map(
                &before.fault_counters.entries,
                &after.fault_counters.entries,
            ),
            small_segments: changed_map(
                &before.small_segments.entries,
                &after.small_segments.entries,
            ),
        }
    }

    fn write_set_between(before: &LifecycleDurableState, after: &LifecycleDurableState) -> Self {
        let scalar = |old, new| (old != new).then_some(new);
        let reusable = after
            .reusable
            .dirty
            .keys()
            .filter_map(|extent_id| {
                let old = before.reusable.contains(extent_id);
                let new = after.reusable.contains(extent_id);
                (old != new).then_some((*extent_id, new))
            })
            .collect();
        Self {
            server_epoch: scalar(before.server_epoch, after.server_epoch),
            layout_epoch: scalar(before.layout_epoch, after.layout_epoch),
            namespace_epoch: scalar(before.namespace_epoch, after.namespace_epoch),
            next_extent_id: scalar(before.next_extent_id, after.next_extent_id),
            next_operation_id: scalar(before.next_operation_id, after.next_operation_id),
            metadata_lsn: scalar(before.metadata_lsn, after.metadata_lsn),
            files: tracked_map_changes(&before.files, &after.files),
            extents: tracked_extent_map_changes(&before.extents, &after.extents),
            layouts: tracked_map_changes(&before.layouts, &after.layouts),
            operations: tracked_map_changes(&before.operations, &after.operations),
            reusable,
            fault_counters: tracked_map_changes(&before.fault_counters, &after.fault_counters),
            small_segments: tracked_map_changes(&before.small_segments, &after.small_segments),
        }
    }

    fn apply(self, state: &mut LifecycleDurableState) {
        if let Some(value) = self.server_epoch {
            state.server_epoch = value;
        }
        if let Some(value) = self.layout_epoch {
            state.layout_epoch = value;
        }
        if let Some(value) = self.namespace_epoch {
            state.namespace_epoch = value;
        }
        if let Some(value) = self.next_extent_id {
            state.next_extent_id = value;
        }
        if let Some(value) = self.next_operation_id {
            state.next_operation_id = value;
        }
        if let Some(value) = self.metadata_lsn {
            state.metadata_lsn = value;
        }
        apply_tracked_map_changes(&mut state.files, self.files);
        apply_tracked_extent_map_changes(&mut state.extents, self.extents);
        apply_tracked_map_changes(&mut state.layouts, self.layouts);
        apply_tracked_map_changes(&mut state.operations, self.operations);
        for (extent_id, present) in self.reusable {
            if present {
                state.reusable.insert(extent_id);
            } else {
                state.reusable.remove(&extent_id);
            }
        }
        apply_tracked_map_changes(&mut state.fault_counters, self.fault_counters);
        apply_tracked_map_changes(&mut state.small_segments, self.small_segments);
    }
}

/// State-log v3 persisted POSIX attributes but derived fixed range
/// granularity by scanning every layout/extent.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Eq, PartialEq)]
struct LifecycleStateDeltaV3 {
    server_epoch: Option<u64>,
    layout_epoch: Option<u64>,
    namespace_epoch: Option<u64>,
    next_extent_id: Option<u64>,
    next_operation_id: Option<u64>,
    metadata_lsn: Option<u64>,
    files: BTreeMap<u64, Option<FileRecordV4>>,
    extents: BTreeMap<u64, Option<ExtentRecordV5>>,
    layouts: BTreeMap<(u64, LogicalRange), Option<LayoutRecordV5>>,
    operations: BTreeMap<u64, Option<LifecycleOperationResult>>,
    reusable: BTreeMap<u64, bool>,
    fault_counters: BTreeMap<String, Option<FaultCounter>>,
}

impl LifecycleStateDeltaV3 {
    fn apply(self, state: &mut LifecycleDurableState) {
        if let Some(value) = self.server_epoch {
            state.server_epoch = value;
        }
        if let Some(value) = self.layout_epoch {
            state.layout_epoch = value;
        }
        if let Some(value) = self.namespace_epoch {
            state.namespace_epoch = value;
        }
        if let Some(value) = self.next_extent_id {
            state.next_extent_id = value;
        }
        if let Some(value) = self.next_operation_id {
            state.next_operation_id = value;
        }
        if let Some(value) = self.metadata_lsn {
            state.metadata_lsn = value;
        }
        for (file_id, file) in self.files {
            match file {
                Some(file) => {
                    state.files.insert(file_id, file.into());
                }
                None => {
                    state.files.remove(&file_id);
                }
            }
        }
        apply_legacy_extent_changes(&mut state.extents, self.extents);
        apply_legacy_layout_changes(&mut state.layouts, self.layouts);
        apply_tracked_map_changes(&mut state.operations, self.operations);
        for (extent_id, present) in self.reusable {
            if present {
                state.reusable.insert(extent_id);
            } else {
                state.reusable.remove(&extent_id);
            }
        }
        apply_tracked_map_changes(&mut state.fault_counters, self.fault_counters);
    }
}

/// State-log v4 persisted current file records but still derived physical
/// identity from `extent_id`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Eq, PartialEq)]
struct LifecycleStateDeltaV4 {
    server_epoch: Option<u64>,
    layout_epoch: Option<u64>,
    namespace_epoch: Option<u64>,
    next_extent_id: Option<u64>,
    next_operation_id: Option<u64>,
    metadata_lsn: Option<u64>,
    files: BTreeMap<u64, Option<FileRecord>>,
    extents: BTreeMap<u64, Option<ExtentRecordV5>>,
    layouts: BTreeMap<(u64, LogicalRange), Option<LayoutRecordV5>>,
    operations: BTreeMap<u64, Option<LifecycleOperationResult>>,
    reusable: BTreeMap<u64, bool>,
    fault_counters: BTreeMap<String, Option<FaultCounter>>,
}

impl LifecycleStateDeltaV4 {
    fn apply(self, state: &mut LifecycleDurableState) {
        if let Some(value) = self.server_epoch {
            state.server_epoch = value;
        }
        if let Some(value) = self.layout_epoch {
            state.layout_epoch = value;
        }
        if let Some(value) = self.namespace_epoch {
            state.namespace_epoch = value;
        }
        if let Some(value) = self.next_extent_id {
            state.next_extent_id = value;
        }
        if let Some(value) = self.next_operation_id {
            state.next_operation_id = value;
        }
        if let Some(value) = self.metadata_lsn {
            state.metadata_lsn = value;
        }
        apply_tracked_map_changes(&mut state.files, self.files);
        apply_legacy_extent_changes(&mut state.extents, self.extents);
        apply_legacy_layout_changes(&mut state.layouts, self.layouts);
        apply_tracked_map_changes(&mut state.operations, self.operations);
        for (extent_id, present) in self.reusable {
            if present {
                state.reusable.insert(extent_id);
            } else {
                state.reusable.remove(&extent_id);
            }
        }
        apply_tracked_map_changes(&mut state.fault_counters, self.fault_counters);
    }
}

/// State-log v2 used the pre-attribute file record. Keep an explicit decoder
/// so existing local lifecycle pools migrate without requiring a clean run.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Eq, PartialEq)]
struct LifecycleStateDeltaV2 {
    server_epoch: Option<u64>,
    layout_epoch: Option<u64>,
    namespace_epoch: Option<u64>,
    next_extent_id: Option<u64>,
    next_operation_id: Option<u64>,
    metadata_lsn: Option<u64>,
    files: BTreeMap<u64, Option<FileRecordV3>>,
    extents: BTreeMap<u64, Option<ExtentRecordV5>>,
    layouts: BTreeMap<(u64, LogicalRange), Option<LayoutRecordV5>>,
    operations: BTreeMap<u64, Option<LifecycleOperationResult>>,
    reusable: BTreeMap<u64, bool>,
    fault_counters: BTreeMap<String, Option<FaultCounter>>,
}

impl LifecycleStateDeltaV2 {
    fn apply(self, state: &mut LifecycleDurableState) {
        if let Some(value) = self.server_epoch {
            state.server_epoch = value;
        }
        if let Some(value) = self.layout_epoch {
            state.layout_epoch = value;
        }
        if let Some(value) = self.namespace_epoch {
            state.namespace_epoch = value;
        }
        if let Some(value) = self.next_extent_id {
            state.next_extent_id = value;
        }
        if let Some(value) = self.next_operation_id {
            state.next_operation_id = value;
        }
        if let Some(value) = self.metadata_lsn {
            state.metadata_lsn = value;
        }
        for (file_id, file) in self.files {
            match file {
                Some(file) => {
                    state.files.insert(file_id, file.into());
                }
                None => {
                    state.files.remove(&file_id);
                }
            }
        }
        apply_legacy_extent_changes(&mut state.extents, self.extents);
        apply_legacy_layout_changes(&mut state.layouts, self.layouts);
        apply_tracked_map_changes(&mut state.operations, self.operations);
        for (extent_id, present) in self.reusable {
            if present {
                state.reusable.insert(extent_id);
            } else {
                state.reusable.remove(&extent_id);
            }
        }
        apply_tracked_map_changes(&mut state.fault_counters, self.fault_counters);
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleStateLogEnvelope {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    sequence: u64,
    delta: LifecycleStateDelta,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleStateLogEnvelopeV2 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    sequence: u64,
    delta: LifecycleStateDeltaV2,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleStateLogEnvelopeV3 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    sequence: u64,
    delta: LifecycleStateDeltaV3,
}

#[derive(Debug, Serialize, Deserialize)]
struct LifecycleStateLogEnvelopeV4 {
    magic: [u8; 8],
    version: u16,
    state_log_epoch: u64,
    sequence: u64,
    delta: LifecycleStateDeltaV4,
}

struct LifecycleStateLog {
    file: File,
    epoch: u64,
    next_sequence: u64,
    records_since_checkpoint: u64,
    bytes_since_checkpoint: u64,
    durable_state: LifecycleDurableState,
}

struct LifecycleStateLogAppendOutcome {
    bytes: usize,
    delta_ns: u64,
    encode_ns: u64,
    metadata_ns: u64,
    write_ns: u64,
    fsync_ns: u64,
}

impl LifecycleStateLog {
    fn path_for(snapshot_path: &Path) -> PathBuf {
        let mut path = snapshot_path.as_os_str().to_os_string();
        path.push(".wal");
        PathBuf::from(path)
    }

    fn open(
        snapshot_path: &Path,
        base: LifecycleDurableState,
        snapshot_epoch: u64,
    ) -> Result<(Self, LifecycleDurableState), Error> {
        let path = Self::path_for(snapshot_path);
        let (mut state, valid_len, last_sequence, record_count) =
            Self::replay(&path, base, snapshot_epoch)?;
        state.restore_and_validate_range_lengths()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(true)
            .open(&path)
            .map_err(|_| Error::Io)?;
        if file.metadata().map_err(|_| Error::Io)?.len() > valid_len {
            file.set_len(valid_len).map_err(|_| Error::Io)?;
            fsync_file(&file).map_err(|_| Error::Io)?;
        }
        let durable_state = state.clone();
        Ok((
            Self {
                file,
                epoch: snapshot_epoch,
                next_sequence: last_sequence.saturating_add(1).max(1),
                records_since_checkpoint: record_count,
                bytes_since_checkpoint: valid_len,
                durable_state,
            },
            state,
        ))
    }

    fn replay(
        path: &Path,
        mut state: LifecycleDurableState,
        snapshot_epoch: u64,
    ) -> Result<(LifecycleDurableState, u64, u64, u64), Error> {
        if !path.exists() {
            return Ok((state, 0, 0, 0));
        }
        let mut file = File::open(path).map_err(|_| Error::Io)?;
        let mut valid_len = 0u64;
        let mut last_sequence = 0u64;
        let mut record_count = 0u64;
        loop {
            let mut header = [0u8; 8];
            match file.read_exact(&mut header) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(_) => return Err(Error::Io),
            }
            let length =
                u32::from_le_bytes(header[0..4].try_into().map_err(|_| Error::Io)?) as usize;
            let expected_crc = u32::from_le_bytes(header[4..8].try_into().map_err(|_| Error::Io)?);
            if length == 0 || length > LIFECYCLE_STATE_LOG_MAX_FRAME {
                break;
            }
            let mut encoded = vec![0u8; length];
            if file.read_exact(&mut encoded).is_err()
                || crate::persistence::crc32(&encoded) != expected_crc
            {
                break;
            }
            enum Payload {
                Delta(LifecycleStateDelta),
                LegacyDeltaV4(LifecycleStateDeltaV4),
                LegacyDeltaV3(LifecycleStateDeltaV3),
                LegacyDeltaV2(LifecycleStateDeltaV2),
                LegacyFull(LifecycleDurableStateV3),
            }
            let decoded = match bincode::deserialize::<LifecycleStateLogEnvelope>(&encoded) {
                Ok(envelope)
                    if envelope.magic == LIFECYCLE_STATE_LOG_MAGIC
                        && envelope.version == LIFECYCLE_STATE_LOG_VERSION =>
                {
                    Some((
                        envelope.state_log_epoch,
                        envelope.sequence,
                        Payload::Delta(envelope.delta),
                    ))
                }
                _ => match bincode::deserialize::<LifecycleStateLogEnvelopeV4>(&encoded) {
                    Ok(envelope)
                        if envelope.magic == LIFECYCLE_STATE_LOG_MAGIC
                            && envelope.version == LIFECYCLE_STATE_LOG_VERSION_V4 =>
                    {
                        Some((
                            envelope.state_log_epoch,
                            envelope.sequence,
                            Payload::LegacyDeltaV4(envelope.delta),
                        ))
                    }
                    _ => match bincode::deserialize::<LifecycleStateLogEnvelopeV3>(&encoded) {
                        Ok(envelope)
                            if envelope.magic == LIFECYCLE_STATE_LOG_MAGIC
                                && envelope.version == LIFECYCLE_STATE_LOG_VERSION_V3 =>
                        {
                            Some((
                                envelope.state_log_epoch,
                                envelope.sequence,
                                Payload::LegacyDeltaV3(envelope.delta),
                            ))
                        }
                        _ => match bincode::deserialize::<LifecycleStateLogEnvelopeV2>(&encoded) {
                            Ok(envelope)
                                if envelope.magic == LIFECYCLE_STATE_LOG_MAGIC
                                    && envelope.version == LIFECYCLE_STATE_LOG_VERSION_V2 =>
                            {
                                Some((
                                    envelope.state_log_epoch,
                                    envelope.sequence,
                                    Payload::LegacyDeltaV2(envelope.delta),
                                ))
                            }
                            _ => {
                                match bincode::deserialize::<LifecycleStateLogEnvelopeV1>(&encoded)
                                {
                                    Ok(envelope)
                                        if envelope.magic == LIFECYCLE_STATE_LOG_MAGIC
                                            && envelope.version
                                                == LIFECYCLE_STATE_LOG_VERSION_V1 =>
                                    {
                                        Some((
                                            envelope.state_log_epoch,
                                            envelope.sequence,
                                            Payload::LegacyFull(envelope.state),
                                        ))
                                    }
                                    _ => None,
                                }
                            }
                        },
                    },
                },
            };
            let Some((state_log_epoch, sequence, payload)) = decoded else {
                break;
            };
            if state_log_epoch == 0 || sequence == 0 || sequence <= last_sequence {
                break;
            }
            if state_log_epoch > snapshot_epoch {
                return Err(Error::Io);
            }
            if state_log_epoch == snapshot_epoch {
                match payload {
                    Payload::Delta(delta) => delta.apply(&mut state),
                    Payload::LegacyDeltaV4(delta) => delta.apply(&mut state),
                    Payload::LegacyDeltaV3(delta) => delta.apply(&mut state),
                    Payload::LegacyDeltaV2(delta) => delta.apply(&mut state),
                    Payload::LegacyFull(full) => state = full.into(),
                }
                record_count = record_count.saturating_add(1);
            }
            last_sequence = sequence;
            valid_len = valid_len.saturating_add(8 + length as u64);
        }
        Ok((state, valid_len, last_sequence, record_count))
    }

    fn append(
        &mut self,
        state: &mut LifecycleDurableState,
        durable: bool,
    ) -> Result<LifecycleStateLogAppendOutcome, Error> {
        let delta_started = Instant::now();
        let delta = LifecycleStateDelta::write_set_between(&self.durable_state, state);
        let delta_ns = u64::try_from(delta_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let outcome = self.append_delta(delta, delta_ns, durable)?;
        state.clear_dirty();
        debug_assert_eq!(&self.durable_state, state);
        Ok(outcome)
    }

    /// Append an exact delta captured while `durability_cut` excluded another
    /// state-log writer.  This is the deferred-publication path: the live
    /// state may already contain a newer suffix, so it must not be cleared or
    /// compared with the newly durable prefix here.
    fn append_delta(
        &mut self,
        delta: LifecycleStateDelta,
        delta_ns: u64,
        durable: bool,
    ) -> Result<LifecycleStateLogAppendOutcome, Error> {
        let encode_started = Instant::now();
        let envelope = LifecycleStateLogEnvelope {
            magic: LIFECYCLE_STATE_LOG_MAGIC,
            version: LIFECYCLE_STATE_LOG_VERSION,
            state_log_epoch: self.epoch,
            sequence: self.next_sequence,
            delta: delta.clone(),
        };
        let encoded = bincode::serialize(&envelope).map_err(|_| Error::Io)?;
        let encode_ns = u64::try_from(encode_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if encoded.len() > LIFECYCLE_STATE_LOG_MAX_FRAME {
            return Err(Error::NoSpace);
        }
        let length = u32::try_from(encoded.len()).map_err(|_| Error::NoSpace)?;
        let crc = crate::persistence::crc32(&encoded);
        let metadata_started = Instant::now();
        let start = self.file.metadata().map_err(|_| Error::Io)?.len();
        let metadata_ns = u64::try_from(metadata_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let mut write_ns = 0;
        let mut fsync_ns = 0;
        let result = (|| -> std::io::Result<()> {
            let write_started = Instant::now();
            self.file.write_all(&length.to_le_bytes())?;
            self.file.write_all(&crc.to_le_bytes())?;
            self.file.write_all(&encoded)?;
            write_ns = u64::try_from(write_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if durable {
                let fsync_started = Instant::now();
                fsync_file(&self.file)?;
                fsync_ns = u64::try_from(fsync_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = self.file.set_len(start);
            let _ = fsync_file(&self.file);
            return Err(Error::Io);
        }
        delta.apply(&mut self.durable_state);
        self.durable_state.clear_dirty();
        self.next_sequence = self.next_sequence.saturating_add(1).max(1);
        self.records_since_checkpoint = self.records_since_checkpoint.saturating_add(1);
        let frame_bytes = 8 + encoded.len();
        self.bytes_since_checkpoint = self
            .bytes_since_checkpoint
            .saturating_add(frame_bytes as u64);
        Ok(LifecycleStateLogAppendOutcome {
            bytes: frame_bytes,
            delta_ns,
            encode_ns,
            metadata_ns,
            write_ns,
            fsync_ns,
        })
    }

    fn clear_after_checkpoint(&mut self, next_epoch: u64) -> Result<(), Error> {
        if next_epoch <= self.epoch {
            return Err(Error::Invalid);
        }
        self.file.set_len(0).map_err(|_| Error::Io)?;
        fsync_file(&self.file).map_err(|_| Error::Io)?;
        self.epoch = next_epoch;
        self.next_sequence = 1;
        self.records_since_checkpoint = 0;
        self.bytes_since_checkpoint = 0;
        Ok(())
    }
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
    /// Zero-based member of an exact deferred-payload range set.
    #[serde(default)]
    pub dependency_range_index: u32,
    /// Number of members in the exact deferred-payload range set.
    #[serde(default)]
    pub dependency_range_count: u32,
    /// Sum of the unaligned semantic bytes in the deferred-payload range set.
    #[serde(default)]
    pub dependency_range_bytes: u64,
    /// Stable digest of the ordered deferred-payload range set.
    #[serde(default)]
    pub dependency_range_set_digest: String,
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
    writer: BufWriter<File>,
    next_seq: u64,
}

struct LifecycleTrace {
    run_id: String,
    host: String,
    enabled: bool,
    ordering_only: bool,
    stdout: bool,
    durable: bool,
    events: AtomicU64,
    barriers: AtomicU64,
    inner: Mutex<TraceInner>,
}

impl LifecycleTrace {
    fn open(path: &Path, run_id: String, durable: bool) -> std::io::Result<Self> {
        let stdout = crate::env_compat::var("LEGOFS_LIFECYCLE_TRACE_STDOUT").as_deref() == Ok("1");
        let mode =
            crate::env_compat::var("LEGOFS_LIFECYCLE_TRACE_MODE").unwrap_or_else(|_| "full".to_owned());
        let (enabled, ordering_only) = match mode.as_str() {
            "off" => (false, false),
            "ordering" => (true, true),
            "full" => (true, false),
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "LEGOFS_LIFECYCLE_TRACE_MODE must be off, ordering, or full",
                ));
            }
        };
        Self::open_with_options(path, run_id, stdout, durable, enabled, ordering_only)
    }

    #[cfg(test)]
    fn open_with_stdout(path: &Path, run_id: String, stdout: bool) -> std::io::Result<Self> {
        Self::open_with_options(path, run_id, stdout, true, true, false)
    }

    fn open_with_options(
        path: &Path,
        run_id: String,
        stdout: bool,
        durable: bool,
        enabled: bool,
        ordering_only: bool,
    ) -> std::io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut next_seq = 1;
        if enabled && path.exists() {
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
            host: crate::env_compat::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_owned()),
            enabled,
            ordering_only,
            stdout,
            durable,
            events: AtomicU64::new(0),
            barriers: AtomicU64::new(0),
            inner: Mutex::new(TraceInner {
                writer: BufWriter::with_capacity(256 * 1024, file),
                next_seq,
            }),
        })
    }

    fn emit(&self, mut event: LifecycleTraceEvent) -> Result<(), Error> {
        if !self.enabled {
            return Ok(());
        }
        if self.ordering_only
            && !matches!(
                event.event.as_str(),
                "store_direct_begin"
                    | "store_direct_success"
                    | "payload_dependency_acquired"
                    | "payload_dependency_persisted"
            )
        {
            return Ok(());
        }
        let mut inner = self.inner.lock().map_err(|_| Error::Io)?;
        event.seq = inner.next_seq;
        event.monotonic_ns = inner.next_seq;
        event.run_id = self.run_id.clone();
        event.host = self.host.clone();
        inner.next_seq = inner.next_seq.saturating_add(1);
        let encoded = serde_json::to_vec(&event).map_err(|_| Error::Io)?;
        inner.writer.write_all(&encoded).map_err(|_| Error::Io)?;
        inner.writer.write_all(b"\n").map_err(|_| Error::Io)?;
        self.events.fetch_add(1, Ordering::Relaxed);
        if self.durable {
            inner.writer.flush().map_err(|_| Error::Io)?;
            fsync_file(inner.writer.get_ref()).map_err(|_| Error::Io)?;
            self.barriers.fetch_add(1, Ordering::Relaxed);
        }
        if self.stdout {
            write_stdout_record(b"LEGOFS_LIFECYCLE_TRACE_JSON ", &encoded)?;
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), Error> {
        if !self.enabled {
            return Ok(());
        }
        self.inner
            .lock()
            .map_err(|_| Error::Io)?
            .writer
            .flush()
            .map_err(|_| Error::Io)
    }

    fn event_count(&self) -> u64 {
        self.events.load(Ordering::Relaxed)
    }

    fn barrier_count(&self) -> u64 {
        self.barriers.load(Ordering::Relaxed)
    }

    fn enabled(&self) -> bool {
        self.enabled
    }
}

fn write_stdout_record(prefix: &[u8], encoded: &[u8]) -> Result<(), Error> {
    let mut line = Vec::with_capacity(prefix.len() + encoded.len() + 1);
    line.extend_from_slice(prefix);
    line.extend_from_slice(encoded);
    line.push(b'\n');
    // std::io::Stdout is line buffered and may split one JSON record into
    // multiple writes. Tiny's concurrent guest processes can then interleave
    // their proof records on the shared console. One write(2) keeps each
    // bounded record indivisible at the tty write boundary.
    let written = unsafe { libc::write(libc::STDOUT_FILENO, line.as_ptr().cast(), line.len()) };
    if written == line.len() as libc::ssize_t {
        Ok(())
    } else {
        Err(Error::Io)
    }
}

/// Authoritative lifecycle store. State changes remain serialized; direct
/// mappings cover only prepared unpublished candidates, and lock splitting is
/// a post-correctness optimization.
#[derive(Clone, Copy)]
struct LifecycleDirectGrantRecord {
    lease: LifecycleLease,
    region_id: FabricRegionId,
    placement: LifecycleMappingPlacement,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct DeferredPayloadDependency {
    region_id: FabricRegionId,
    allocation_generation: u64,
    writer_domain_id: u64,
    file_id: u64,
    publication_identity: PayloadPublicationIdentity,
    layout_epoch: u64,
    op_id: u64,
    extent_id: u64,
    extent_generation: u64,
    mapping_offset: u64,
    mapping_length: u64,
    data_offset: u32,
    data_length: u32,
    range_count: u32,
    range_bytes: u64,
    range_set_digest: [u8; 32],
    physical: LifecyclePhysicalRef,
    persist_ranges: Vec<(u32, u32)>,
}

/// One exact authority-local recovery cut represented by the changed records
/// and their process-local write identities.  Capturing the delta avoids
/// cloning every historical extent, layout and operation on each durability
/// round.  The write set still lets completion retire only the versions that
/// belonged to this cut; a newer mutation of the same key stays dirty.
#[derive(Debug, Clone)]
struct CapturedLifecycleStateCut {
    layout_epoch: u64,
    delta: LifecycleStateDelta,
    write_set: LifecycleWriteSet,
    delta_ns: u64,
}

/// A cut retained while its payload dependencies are incomplete.  Pairing the
/// exact delta with the coordinator's matching visible sequence prevents a
/// later wake from folding a newer volatile suffix into the older D prefix.
#[derive(Debug, Clone)]
struct PendingDeferredStateCut {
    visible_sequence: u64,
    cut: CapturedLifecycleStateCut,
    dependencies: Vec<DeferredPayloadDependency>,
}

#[derive(Clone, Copy)]
struct DeferredRetirement {
    layout_epoch: u64,
    extent_id: u64,
    generation: u64,
}

/// State-serialized retirement order and an O(log R) read-release guard.
/// The FIFO is monotonic in retirement epoch, not payload publication epoch.
/// No durable schema change: recovery contains only dependency-closed state.
#[derive(Default)]
struct DeferredRetirements {
    ordered: VecDeque<DeferredRetirement>,
    generations: BTreeSet<(u64, u64)>,
}

impl DeferredPayloadDependency {
    fn matches(&self, receipt: HostPersistReceipt) -> bool {
        let ticket = receipt.ticket;
        ticket.region_id == self.region_id
            && ticket.allocation_generation == self.allocation_generation
            && ticket.writer_domain_id == self.writer_domain_id
            && ticket.file_id == self.file_id
            && ticket.publication_identity == self.publication_identity
            && ticket.op_id == self.op_id
            && ticket.extent_id == self.extent_id
            && ticket.extent_generation == self.extent_generation
            && ticket.mapping_offset == self.mapping_offset
            && ticket.mapping_length == self.mapping_length
            && ticket.data_offset == self.data_offset
            && ticket.data_length == self.data_length
            && ticket.range_count == self.range_count
            && ticket.range_bytes == self.range_bytes
            && ticket.range_set_digest == self.range_set_digest
    }

    fn dependency_id(&self) -> PayloadPersistDependencyId {
        PayloadPersistDependencyId {
            file_id: self.file_id,
            publication_identity: self.publication_identity,
            op_id: self.op_id,
        }
    }

    fn first_mismatch(&self, receipt: HostPersistReceipt) -> &'static str {
        let ticket = receipt.ticket;
        if ticket.region_id != self.region_id {
            "region_id"
        } else if ticket.allocation_generation != self.allocation_generation {
            "allocation_generation"
        } else if ticket.writer_domain_id != self.writer_domain_id {
            "writer_domain_id"
        } else if ticket.file_id != self.file_id {
            "file_id"
        } else if ticket.publication_identity != self.publication_identity {
            "publication_identity"
        } else if ticket.op_id != self.op_id {
            "op_id"
        } else if ticket.extent_id != self.extent_id {
            "extent_id"
        } else if ticket.extent_generation != self.extent_generation {
            "extent_generation"
        } else if ticket.mapping_offset != self.mapping_offset {
            "mapping_offset"
        } else if ticket.mapping_length != self.mapping_length {
            "mapping_length"
        } else if ticket.data_offset != self.data_offset {
            "data_offset"
        } else if ticket.data_length != self.data_length {
            "data_length"
        } else if ticket.range_count != self.range_count {
            "range_count"
        } else if ticket.range_bytes != self.range_bytes {
            "range_bytes"
        } else if ticket.range_set_digest != self.range_set_digest {
            "range_set_digest"
        } else {
            "unknown"
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
struct PayloadPersistDependencyId {
    file_id: u64,
    publication_identity: PayloadPublicationIdentity,
    op_id: u64,
}

impl From<PayloadPersistTicket> for PayloadPersistDependencyId {
    fn from(ticket: PayloadPersistTicket) -> Self {
        Self {
            file_id: ticket.file_id,
            publication_identity: ticket.publication_identity,
            op_id: ticket.op_id,
        }
    }
}

#[derive(Clone, Default)]
struct HostPersistReceiptLedger {
    by_dependency: HashMap<PayloadPersistDependencyId, HostPersistReceipt>,
    by_sequence: HashMap<(u64, u64, u64), PayloadPersistDependencyId>,
}

pub struct LifecycleStore {
    backend: Arc<dyn BlockBackend>,
    max_extents: Option<usize>,
    direct_grants: Mutex<BTreeMap<(u64, u64, u64, u64, u64), LifecycleDirectGrantRecord>>,
    small_segment_pool: Mutex<Option<SmallSegmentPool>>,
    /// Derived runtime free-list acceleration. Lock only while holding state;
    /// never serialize or clone this index into a durable cut or staged state.
    reusable_arena: Mutex<ArenaReuseIndex>,
    startup_small_runtime_segments: u64,
    startup_small_runtime_cells: u64,
    read_leases: Mutex<ReadLeaseRegistry>,
    next_read_lease_id: std::sync::atomic::AtomicU64,
    read_release_inline_calls: AtomicU64,
    destructive_files: Mutex<BTreeSet<u64>>,
    #[cfg(test)]
    pub(crate) fail_truncate_after_layout: std::sync::atomic::AtomicBool,
    state_path: PathBuf,
    state_log: Mutex<LifecycleStateLog>,
    state: Mutex<LifecycleDurableState>,
    /// Monotonic lower-bound cache for the in-memory metadata replay cursor.
    /// A stale value only takes the exact locked path; it never authorizes
    /// replay or WAL trimming.
    metadata_lsn_hint: AtomicU64,
    /// Exact lifecycle D watermark used to schedule layout enrichment. This
    /// deliberately does not advance for V-only deferred state updates.
    durable_metadata_lsn_hint: AtomicU64,
    /// A cut retires only its exact completed mutation tags. Completion never
    /// reacquires state while holding durability_cut; the next state owner
    /// applies acknowledgements, preserving newer writes and lock ordering.
    completed_write_sets: Mutex<LifecycleWriteSet>,
    /// Serializes durable cuts without serializing ordinary V publication.
    /// The lock order is state -> durability_cut -> pending_deferred_state_cut
    /// -> pending_payloads.
    durability_cut: Mutex<()>,
    pending_deferred_state_cut: Mutex<Option<PendingDeferredStateCut>>,
    pending_payloads: Mutex<PendingPayloads>,
    /// Access only under `state`; never acquire state from cut completion.
    deferred_retirements: Mutex<DeferredRetirements>,
    /// Published only after state append AND runtime payload completion.
    /// Dependency-independent arena cuts must not advance this watermark.
    completed_layout_epoch: AtomicU64,
    payload_persistence_owner: PayloadPersistenceOwner,
    host_persist_receipts: Mutex<HostPersistReceiptLedger>,
    host_persist_receipts_changed: Condvar,
    trace: LifecycleTrace,
    allow_process_exit: bool,
    healthy: AtomicBool,
    payload_checksum_bytes: AtomicU64,
    payload_checksum_scans: AtomicU64,
    coherent_acquire_bytes: AtomicU64,
    coherent_acquire_ops: AtomicU64,
    cow_copy_bytes: AtomicU64,
    cow_copy_ops: AtomicU64,
    payload_persist_bytes: AtomicU64,
    payload_persist_ops: AtomicU64,
    deferred_payload_persist_batches: AtomicU64,
    deferred_payload_dependencies_created: AtomicU64,
    deferred_payload_dependencies_completed: AtomicU64,
    authority_payload_dependencies_completed: AtomicU64,
    writer_payload_dependencies_completed: AtomicU64,
    authority_coherent_acquire_jobs: AtomicU64,
    authority_coherent_acquire_ranges: AtomicU64,
    authority_coherent_acquire_bytes: AtomicU64,
    authority_coherent_acquire_ns: AtomicU64,
    authority_payload_persist_jobs: AtomicU64,
    authority_payload_persist_ranges: AtomicU64,
    authority_payload_persist_bytes: AtomicU64,
    authority_payload_persist_ns: AtomicU64,
    host_persist_receipts_accepted: AtomicU64,
    host_persist_receipts_duplicate: AtomicU64,
    host_persist_receipts_rejected: AtomicU64,
    writer_persisted_direct_items: AtomicU64,
    writer_persisted_direct_bytes: AtomicU64,
    direct_write_commit_groups: AtomicU64,
    direct_write_commit_items: AtomicU64,
    direct_write_merged_ranges: AtomicU64,
    direct_write_merged_items: AtomicU64,
    direct_write_merged_dirty_bytes: AtomicU64,
    direct_write_prepare_ns: AtomicU64,
    direct_write_state_lock_wait_ns: AtomicU64,
    direct_write_overlap_check_ns: AtomicU64,
    direct_write_materialize_ns: AtomicU64,
    direct_write_payload_persist_ns: AtomicU64,
    direct_write_state_build_ns: AtomicU64,
    direct_write_state_persist_ns: AtomicU64,
    direct_write_publish_ns: AtomicU64,
    direct_write_trace_ns: AtomicU64,
    direct_write_total_ns: AtomicU64,
    arena_acquire_calls: AtomicU64,
    arena_acquire_slots: AtomicU64,
    arena_acquire_lock_wait_ns: AtomicU64,
    arena_acquire_state_clone_ns: AtomicU64,
    arena_acquire_allocation_plan_ns: AtomicU64,
    arena_acquire_backend_reserve_ns: AtomicU64,
    arena_acquire_state_build_ns: AtomicU64,
    arena_acquire_state_validate_ns: AtomicU64,
    arena_acquire_grant_install_ns: AtomicU64,
    arena_acquire_state_persist_ns: AtomicU64,
    arena_acquire_trace_ns: AtomicU64,
    arena_acquire_total_ns: AtomicU64,
    small_segment_claims: AtomicU64,
    small_segment_claim_persist_ns: AtomicU64,
    small_cell_grants: AtomicU64,
    small_cell_commits: AtomicU64,
    small_cell_payload_bytes: AtomicU64,
    small_cell_payload_persist_bytes: AtomicU64,
    small_cell_allocator_persist_barriers: AtomicU64,
    legacy_small_arena_reserve_calls: AtomicU64,
    legacy_small_arena_reserve_ns: AtomicU64,
    state_log_appends: AtomicU64,
    state_log_bytes: AtomicU64,
    state_log_barriers: AtomicU64,
    clean_owner_history_compactions: AtomicU64,
    clean_owner_operations_pruned: AtomicU64,
    state_log_lock_wait_ns: AtomicU64,
    state_log_delta_ns: AtomicU64,
    state_log_encode_ns: AtomicU64,
    state_log_metadata_ns: AtomicU64,
    state_log_write_ns: AtomicU64,
    state_log_fsync_ns: AtomicU64,
    deferred_state_capture_lock_wait_ns: AtomicU64,
    deferred_state_delta_capture_ns: AtomicU64,
    deferred_state_clone_ns: AtomicU64,
    deferred_state_dependency_close_ns: AtomicU64,
    deferred_state_receipt_wait_ns: AtomicU64,
    deferred_state_append_ns: AtomicU64,
    deferred_state_not_ready_cuts: AtomicU64,
    deferred_state_resumed_cuts: AtomicU64,
    state_checkpoints: AtomicU64,
    foreground_checkpoint_waits: AtomicU64,
    foreground_checkpoint_wait_ns: AtomicU64,
    state_deferred_updates: AtomicU64,
    state_validation_ops: AtomicU64,
    state_validation_ns: AtomicU64,
}

#[derive(Default)]
struct ReadLeaseRegistry {
    active: BTreeMap<u64, LifecycleReadLease>,
    /// Number of active mappings for each physical generation. Release and
    /// owner-death must decide whether a generation is still mapped without
    /// scanning every unrelated lease in the server.
    active_generations: HashMap<(u64, u64), usize>,
    released: BTreeMap<u64, ReleasedReadLease>,
    active_snapshots: BTreeMap<u64, ActiveReadSnapshot>,
    released_snapshots: BTreeMap<u64, ReleasedReadSnapshot>,
    released_snapshot_range_count: usize,
    /// A missing or failed unmap acknowledgement poisons only that physical
    /// generation. Later successful readers must not accidentally turn an
    /// uncertain old mapping into a reuse proof.
    unsafe_generations: BTreeSet<(u64, u64)>,
}

#[derive(Clone)]
struct ReleasedReadLease {
    lease: LifecycleReadLease,
    completed: bool,
    /// Preserve the generation identity for idempotent replay even after a
    /// completed last-reader release has recycled the durable extent record.
    extent: ExtentRecord,
}

#[derive(Clone)]
struct ActiveReadSnapshot {
    lease: LifecycleReadSnapshotLease,
    generations: Vec<(u64, u64)>,
    ranges: Vec<LogicalRange>,
}

#[derive(Clone)]
struct ReleasedReadSnapshot {
    lease: LifecycleReadSnapshotLease,
    completed: bool,
    generations: Vec<(u64, u64)>,
    mapped_ranges: Vec<LogicalRange>,
}

impl ReadLeaseRegistry {
    fn add_generation(&mut self, generation: (u64, u64)) {
        *self.active_generations.entry(generation).or_default() += 1;
    }

    fn remove_generation(&mut self, generation: (u64, u64)) -> Result<(), Error> {
        let count = self
            .active_generations
            .get(&generation)
            .copied()
            .filter(|count| *count != 0)
            .ok_or(Error::Io)?;
        if count == 1 {
            self.active_generations.remove(&generation);
        } else {
            self.active_generations.insert(generation, count - 1);
        }
        Ok(())
    }

    fn insert_active(&mut self, lease: LifecycleReadLease) -> Result<(), Error> {
        match self.active.entry(lease.read_lease_id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(lease);
            }
            std::collections::btree_map::Entry::Occupied(_) => return Err(Error::Io),
        }
        self.add_generation((lease.extent_id, lease.extent_generation));
        Ok(())
    }

    fn remove_active(&mut self, lease: LifecycleReadLease) -> Result<(), Error> {
        if self.active.get(&lease.read_lease_id) != Some(&lease) {
            return Err(Error::Io);
        }
        let removed = self.active.remove(&lease.read_lease_id);
        debug_assert_eq!(removed, Some(lease));
        self.remove_generation((lease.extent_id, lease.extent_generation))?;
        Ok(())
    }

    fn insert_snapshot(&mut self, snapshot: ActiveReadSnapshot) -> Result<(), Error> {
        let id = snapshot.lease.read_snapshot_id;
        if id == 0 || self.active_snapshots.contains_key(&id) {
            return Err(Error::Io);
        }
        for generation in &snapshot.generations {
            self.add_generation(*generation);
        }
        self.active_snapshots.insert(id, snapshot);
        Ok(())
    }

    fn remove_snapshot(
        &mut self,
        lease: LifecycleReadSnapshotLease,
    ) -> Result<ActiveReadSnapshot, Error> {
        if self
            .active_snapshots
            .get(&lease.read_snapshot_id)
            .map(|snapshot| snapshot.lease)
            != Some(lease)
        {
            return Err(Error::Io);
        }
        let snapshot = self
            .active_snapshots
            .remove(&lease.read_snapshot_id)
            .ok_or(Error::Io)?;
        for generation in &snapshot.generations {
            self.remove_generation(*generation)?;
        }
        Ok(snapshot)
    }
}

impl DirectFileLayoutResolver for LifecycleStore {
    fn durable_metadata_lsn(&self) -> u64 {
        self.durable_metadata_lsn_hint.load(Ordering::Acquire)
    }

    fn resolve_layout(
        &self,
        file: crate::serving_transport::internal::FileId,
        metadata: &crate::metadata::metadata::Metadata,
    ) -> io::Result<Option<DirectFileLayoutSnapshot>> {
        if metadata.ino != file.local_ino {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "direct layout metadata identity mismatch",
            ));
        }
        self.direct_runtime_layout_snapshot(file, metadata)
            .map_err(|error| {
                io::Error::new(
                    io::ErrorKind::Other,
                    format!("direct lifecycle layout unavailable: {error:?}"),
                )
            })
    }
}

impl LifecycleStore {
    fn arena_reuse_class(backend: &dyn BlockBackend, extent_id: u64) -> Option<usize> {
        let length = backend.block_len(extent_id, 0);
        let mapping = backend.direct_mapping(extent_id, 0)?;
        (length != 0 && mapping.length >= length as u64).then_some(length)
    }

    fn add_reusable_locked(
        &self,
        state: &mut LifecycleDurableState,
        extent_id: u64,
    ) -> Result<(), Error> {
        let extent = state.extents.get(&extent_id).ok_or(Error::Io)?;
        if extent.state != ExtentLifecycleState::Free || !extent.fenced {
            return Err(Error::Io);
        }
        let class = match extent.physical {
            LifecyclePhysicalRef::LegacyWindow { .. } => {
                Self::arena_reuse_class(self.backend.as_ref(), extent_id)
            }
            LifecyclePhysicalRef::SmallCell(_) => None,
        };
        let mut index = self.reusable_arena.lock().map_err(|_| Error::Io)?;
        state.reusable.insert(extent_id);
        index.update(extent_id, class);
        Ok(())
    }

    fn remove_reusable_locked(
        &self,
        state: &mut LifecycleDurableState,
        extent_id: u64,
    ) -> Result<(), Error> {
        let mut index = self.reusable_arena.lock().map_err(|_| Error::Io)?;
        state.reusable.remove(&extent_id);
        index.remove(extent_id);
        Ok(())
    }

    fn reusable_arena_candidates(
        &self,
        state: &LifecycleDurableState,
        count: u32,
        slot_length: u32,
    ) -> Result<Vec<u64>, Error> {
        let selected = self
            .reusable_arena
            .lock()
            .map_err(|_| Error::Io)?
            .candidates(slot_length as usize, count as usize);
        for &id in &selected {
            if !state.reusable.contains(&id)
                || !state.extents.get(&id).is_some_and(|extent| {
                    extent.state == ExtentLifecycleState::Free
                        && extent.fenced
                        && matches!(extent.physical, LifecyclePhysicalRef::LegacyWindow { .. })
                })
                || Self::arena_reuse_class(self.backend.as_ref(), id) != Some(slot_length as usize)
            {
                return Err(Error::Io);
            }
        }
        Ok(selected)
    }

    /// Backend allocation counters, not logical file sizes. Retained extents
    /// remain allocated until their physical retirement is complete.
    pub fn data_space_usage(&self) -> (u64, u64) {
        let capacity = self.backend.data_capacity_bytes();
        (capacity, self.backend.allocated_bytes().min(capacity))
    }

    /// Server construction sets this before wrapping the store in `Arc` and
    /// before opening serving admission. Direct unit fixtures retain the
    /// receipt owner so existing receipt-specific tests remain explicit.
    pub fn set_payload_persistence_owner(&mut self, owner: PayloadPersistenceOwner) {
        self.payload_persistence_owner = owner;
    }

    pub fn install_range_persist_admission(
        &self,
        admission: Arc<dyn RangePersistAdmission>,
    ) -> Result<(), Error> {
        self.backend.install_range_persist_admission(admission)
    }

    /// An extent with no outstanding direct mapping can return to the logical
    /// free set once its layout is durably removed. This includes server-copy
    /// Blob data and owner-private write windows whose unmap + BI completion
    /// preceded publication. Direct-read mappings retain `direct_mapped` and
    /// remain fail-closed without a hardware revoke. The backend allocation is
    /// retained as a clean-on-next-reserve slot.
    fn auto_recycle_unmapped_locked(
        &self,
        state: &mut LifecycleDurableState,
        extent_id: u64,
    ) -> Result<Option<(u64, ExtentRecord, ExtentRecord)>, Error> {
        let retired = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
        if retired.state != ExtentLifecycleState::Retired
            || retired.direct_mapped
            || retired.live_lease
            || retired.owner != 0
            || retired.published
            || retired.range.length > LIFECYCLE_AUTO_RECYCLE_MAX_BYTES
            || self
                .deferred_retirements
                .lock()
                .map_err(|_| Error::Io)?
                .generations
                .contains(&(extent_id, retired.generation))
        {
            return Ok(None);
        }
        if let LifecyclePhysicalRef::SmallCell(reference) = retired.physical {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            let pool = pool.as_mut().ok_or(Error::Io)?;
            match pool.cell_state(reference).map_err(|_| Error::Io)? {
                SmallCellState::PublishedImmutable => {
                    pool.retire_cell(reference).map_err(|_| Error::Io)?
                }
                // A repeated software reclamation check is not another
                // transition and cannot relax the pool's Written/Durable gate.
                SmallCellState::Retired => {}
                _ => return Err(Error::Io),
            }
            return Ok(None);
        }
        let free = ExtentRecord::free(retired.generation, retired.lease_epoch, retired.physical);
        state.extents.insert(extent_id, free.clone());
        self.add_reusable_locked(state, extent_id)?;
        Ok(Some((extent_id, retired, free)))
    }

    fn defer_retirement_locked(&self, retirement: DeferredRetirement) -> Result<(), Error> {
        let mut pending = self.deferred_retirements.lock().map_err(|_| Error::Io)?;
        if pending
            .ordered
            .back()
            .is_some_and(|last| last.layout_epoch > retirement.layout_epoch)
            || !pending
                .generations
                .insert((retirement.extent_id, retirement.generation))
        {
            self.healthy.store(false, Ordering::Release);
            return Err(Error::Io);
        }
        pending.ordered.push_back(retirement);
        Ok(())
    }

    /// At most one fixed quantum on state admission. D releases the queue's
    /// guard; an outstanding reader then owns the remaining physical hold and
    /// its existing release path performs the final recycle. No busy scan of
    /// pinned generations, no state/pool lock acquired by the cut completer.
    fn reap_retirements_locked(&self, state: &mut LifecycleDurableState) -> Result<(), Error> {
        let through = self.completed_layout_epoch.load(Ordering::Acquire);
        let mut started = None;
        let mut reaped = 0;
        for _ in 0..LIFECYCLE_RETIREMENT_REAP_BUDGET {
            let retirement = {
                let mut pending = self.deferred_retirements.lock().map_err(|_| Error::Io)?;
                if !pending
                    .ordered
                    .front()
                    .is_some_and(|first| first.layout_epoch <= through)
                {
                    break;
                }
                let retirement = pending.ordered.pop_front().ok_or(Error::Io)?;
                if !pending
                    .generations
                    .remove(&(retirement.extent_id, retirement.generation))
                {
                    return Err(Error::Io);
                }
                retirement
            };
            started.get_or_insert_with(Instant::now);
            reaped += 1;
            if state
                .extents
                .get(&retirement.extent_id)
                .is_some_and(|extent| extent.generation == retirement.generation)
            {
                if let Some((extent_id, old, free)) =
                    self.auto_recycle_unmapped_locked(state, retirement.extent_id)?
                {
                    // Explicit epoch avoids recursively locking state for trace.
                    self.emit_transition_with_evidence(
                        "recycle_unmapped",
                        &old,
                        &free,
                        extent_id,
                        "retirement_cut",
                        LifecycleOperationStatus::Success,
                        "",
                        None,
                        LifecycleTraceReadIdentity::default(),
                        LifecycleTraceConcurrencySnapshot::default(),
                        LifecycleTracePhysicalRange::default(),
                        Some(state.layout_epoch),
                    )?;
                }
            }
        }
        if let Some(started) = started {
            let elapsed_ns = started.elapsed().as_nanos();
            if reaped == LIFECYCLE_RETIREMENT_REAP_BUDGET || elapsed_ns >= 10_000_000 {
                let line = format!("LEGOFS_RETIREMENT_REAP completed_layout_epoch={} records={} budget={} elapsed_ns={}\n",
                    through, reaped, LIFECYCLE_RETIREMENT_REAP_BUDGET, elapsed_ns);
                let _ = std::io::stderr().lock().write_all(line.as_bytes());
            }
        }
        Ok(())
    }

    fn reconstruct_small_segment_pool(
        backend: &Arc<dyn BlockBackend>,
        state: &mut LifecycleDurableState,
    ) -> Result<Option<SmallSegmentPool>, Error> {
        let geometry = match backend.packed_small_geometry() {
            Some(geometry) => geometry,
            None => {
                if !state.small_segments.entries.is_empty()
                    || state
                        .extents
                        .values()
                        .any(|extent| matches!(extent.physical, LifecyclePhysicalRef::SmallCell(_)))
                {
                    return Err(Error::Io);
                }
                return Ok(None);
            }
        };

        let segment_ids = state.small_segments.keys().copied().collect::<Vec<_>>();
        for segment_id in segment_ids {
            let record = state.small_segments.get_mut(&segment_id).ok_or(Error::Io)?;
            if segment_id >= u64::from(geometry.small_segment_count)
                || record.generation == 0
                || record.owner == 0
                || record.state == SmallSegmentState::CleanFree
            {
                return Err(Error::Io);
            }
            // An append owner or an interrupted sanitizer may still have
            // stores in flight. Restart proves neither writer death nor
            // complete sanitization, so both remain unavailable until a
            // later clean handoff or physical-isolation proof.
            if matches!(
                record.state,
                SmallSegmentState::ActiveAppend | SmallSegmentState::Sanitizing
            ) {
                record.state = SmallSegmentState::Quarantined;
            }
        }

        let mut cells = BTreeMap::<u64, Vec<(SmallCellRef, SmallCellState)>>::new();
        let mut seen = BTreeSet::new();
        for extent in state.extents.values() {
            let LifecyclePhysicalRef::SmallCell(reference) = extent.physical else {
                continue;
            };
            geometry.validate_ref(reference).map_err(|_| Error::Io)?;
            if extent.state == ExtentLifecycleState::Free {
                continue;
            }
            if !seen.insert(reference) {
                return Err(Error::Io);
            }
            let segment = state
                .small_segments
                .get(&reference.segment_id)
                .ok_or(Error::Io)?;
            if segment.generation != reference.segment_generation {
                return Err(Error::Io);
            }
            let cell_state = match extent.state {
                ExtentLifecycleState::Published => SmallCellState::PublishedImmutable,
                ExtentLifecycleState::Retired => SmallCellState::Retired,
                ExtentLifecycleState::Committed if extent.persisted => SmallCellState::Durable,
                ExtentLifecycleState::Writing => SmallCellState::Written,
                ExtentLifecycleState::Free => unreachable!(),
                _ => SmallCellState::Granted,
            };
            cells
                .entry(reference.segment_id)
                .or_default()
                .push((reference, cell_state));
        }

        let mut pool = SmallSegmentPool::new(geometry);
        for (&segment_id, record) in &state.small_segments {
            pool.restore_segment(
                segment_id,
                record.generation,
                record.owner,
                record.state,
                cells.get(&segment_id).map(Vec::as_slice).unwrap_or(&[]),
            )
            .map_err(|_| Error::Io)?;
        }
        Ok(Some(pool))
    }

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
        // A trace is diagnostic evidence, not recovery authority. Destructive
        // failpoint runs need every pre-exit event durable; normal performance
        // runs retain the complete trace without putting an fsync in every
        // lifecycle transition.
        let trace = LifecycleTrace::open(trace_path.as_ref(), run_id.into(), allow_process_exit)
            .map_err(|_| Error::Io)?;
        let (snapshot, snapshot_epoch) = Self::load_state(&state_path)?;
        let (mut state_log, mut state) =
            LifecycleStateLog::open(&state_path, snapshot, snapshot_epoch)?;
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
        if matches!(max_extents, Some(max) if state.extents.legacy_window_count() > max) {
            return Err(Error::Io);
        }
        let old_epoch = state.server_epoch;
        state.server_epoch = state.server_epoch.saturating_add(1).max(1);

        let backend_ids: BTreeSet<u64> = backend.live_window_ids().into_iter().collect();
        let mut recovery_events = Vec::new();
        let extent_ids: Vec<u64> = state.extents.keys().copied().collect();
        for extent_id in extent_ids {
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            let present = match old.physical {
                LifecyclePhysicalRef::LegacyWindow { window_id, .. } => {
                    backend_ids.contains(&window_id)
                }
                LifecyclePhysicalRef::SmallCell(reference) => {
                    backend.packed_small_segment_mapping(reference).is_some()
                }
            };
            let recover_physical = || match old.physical {
                LifecyclePhysicalRef::LegacyWindow {
                    window_id,
                    block_index,
                } if block_index == 0 => backend.recover_window(window_id),
                LifecyclePhysicalRef::SmallCell(reference)
                    if backend.packed_small_segment_mapping(reference).is_some() =>
                {
                    Ok(())
                }
                _ => Err(Error::Io),
            };
            let mut new = old.clone();
            let event = match old.state {
                ExtentLifecycleState::Free => None,
                ExtentLifecycleState::Reserved
                | ExtentLifecycleState::Prepared
                | ExtentLifecycleState::Writing => {
                    if present {
                        recover_physical()?;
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
                    recover_physical()?;
                    new.live_lease = false;
                    Some("restart_preserve_committed")
                }
                ExtentLifecycleState::Committed => {
                    if present {
                        recover_physical()?;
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
                ExtentLifecycleState::Published => {
                    if !present {
                        return Err(Error::Io);
                    }
                    recover_physical()?;
                    // Read-map guards are intentionally barrier-free during a
                    // server epoch. After restart we cannot know which old
                    // clients retained a mapping, so conservatively protect
                    // every recovered published extent before serving I/O.
                    if !old.direct_mapped {
                        new.direct_mapped = true;
                        Some("restart_mapping_guard")
                    } else {
                        None
                    }
                }
                ExtentLifecycleState::Retired => {
                    if !present {
                        return Err(Error::Io);
                    }
                    recover_physical()?;
                    None
                }
                ExtentLifecycleState::Quarantined => {
                    if present {
                        recover_physical()?;
                        None
                    } else if old.fenced {
                        new = ExtentRecord::free(old.generation, old.lease_epoch, old.physical);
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
            .filter_map(|(_, extent)| match extent.physical {
                LifecyclePhysicalRef::LegacyWindow { window_id, .. }
                    if extent.state != ExtentLifecycleState::Free =>
                {
                    Some(window_id)
                }
                _ => None,
            })
            .collect();
        for orphan in backend_ids.difference(&state_ids) {
            backend.release_checked(*orphan)?;
        }
        let small_segment_pool = Self::reconstruct_small_segment_pool(&backend, &mut state)?;
        let startup_small_runtime_segments = small_segment_pool
            .as_ref()
            .map(|pool| pool.runtime_segment_count() as u64)
            .unwrap_or(0);
        let startup_small_runtime_cells = small_segment_pool
            .as_ref()
            .map(|pool| pool.runtime_cell_count() as u64)
            .unwrap_or(0);
        Self::validate_state(&state)?;
        // Make the recovered epoch/state the newest log frame before replacing
        // the checkpoint. A crash between these steps therefore replays the
        // same recovered state instead of an older pre-restart tail.
        let _ = state_log.append(&mut state, true)?;
        let recovered_epoch = state_log.epoch.checked_add(1).ok_or(Error::NoSpace)?;
        Self::persist_state_path(&state_path, &state, recovered_epoch)?;
        state_log.clear_after_checkpoint(recovered_epoch)?;

        let recovered_metadata_lsn = state.metadata_lsn;
        let mut reusable_arena = ArenaReuseIndex::default();
        for &id in &state.reusable {
            if matches!(
                state.extents.get(&id).map(|extent| extent.physical),
                Some(LifecyclePhysicalRef::LegacyWindow { .. })
            ) {
                reusable_arena.update(id, Self::arena_reuse_class(backend.as_ref(), id));
            }
        }
        let store = Self {
            backend,
            max_extents,
            direct_grants: Mutex::new(BTreeMap::new()),
            small_segment_pool: Mutex::new(small_segment_pool),
            reusable_arena: Mutex::new(reusable_arena),
            startup_small_runtime_segments,
            startup_small_runtime_cells,
            read_leases: Mutex::new(ReadLeaseRegistry::default()),
            next_read_lease_id: std::sync::atomic::AtomicU64::new(1),
            read_release_inline_calls: AtomicU64::new(0),
            destructive_files: Mutex::new(BTreeSet::new()),
            #[cfg(test)]
            fail_truncate_after_layout: std::sync::atomic::AtomicBool::new(false),
            state_path,
            state_log: Mutex::new(state_log),
            completed_layout_epoch: AtomicU64::new(state.layout_epoch),
            state: Mutex::new(state),
            metadata_lsn_hint: AtomicU64::new(recovered_metadata_lsn),
            durable_metadata_lsn_hint: AtomicU64::new(recovered_metadata_lsn),
            completed_write_sets: Mutex::new(LifecycleWriteSet::default()),
            durability_cut: Mutex::new(()),
            pending_deferred_state_cut: Mutex::new(None),
            pending_payloads: Mutex::new(PendingPayloads::default()),
            deferred_retirements: Mutex::new(DeferredRetirements::default()),
            payload_persistence_owner: PayloadPersistenceOwner::WriterReceipt,
            host_persist_receipts: Mutex::new(HostPersistReceiptLedger::default()),
            host_persist_receipts_changed: Condvar::new(),
            trace,
            allow_process_exit,
            healthy: AtomicBool::new(true),
            payload_checksum_bytes: AtomicU64::new(0),
            payload_checksum_scans: AtomicU64::new(0),
            coherent_acquire_bytes: AtomicU64::new(0),
            coherent_acquire_ops: AtomicU64::new(0),
            cow_copy_bytes: AtomicU64::new(0),
            cow_copy_ops: AtomicU64::new(0),
            payload_persist_bytes: AtomicU64::new(0),
            payload_persist_ops: AtomicU64::new(0),
            deferred_payload_persist_batches: AtomicU64::new(0),
            deferred_payload_dependencies_created: AtomicU64::new(0),
            deferred_payload_dependencies_completed: AtomicU64::new(0),
            authority_payload_dependencies_completed: AtomicU64::new(0),
            writer_payload_dependencies_completed: AtomicU64::new(0),
            authority_coherent_acquire_jobs: AtomicU64::new(0),
            authority_coherent_acquire_ranges: AtomicU64::new(0),
            authority_coherent_acquire_bytes: AtomicU64::new(0),
            authority_coherent_acquire_ns: AtomicU64::new(0),
            authority_payload_persist_jobs: AtomicU64::new(0),
            authority_payload_persist_ranges: AtomicU64::new(0),
            authority_payload_persist_bytes: AtomicU64::new(0),
            authority_payload_persist_ns: AtomicU64::new(0),
            host_persist_receipts_accepted: AtomicU64::new(0),
            host_persist_receipts_duplicate: AtomicU64::new(0),
            host_persist_receipts_rejected: AtomicU64::new(0),
            writer_persisted_direct_items: AtomicU64::new(0),
            writer_persisted_direct_bytes: AtomicU64::new(0),
            direct_write_commit_groups: AtomicU64::new(0),
            direct_write_commit_items: AtomicU64::new(0),
            direct_write_merged_ranges: AtomicU64::new(0),
            direct_write_merged_items: AtomicU64::new(0),
            direct_write_merged_dirty_bytes: AtomicU64::new(0),
            direct_write_prepare_ns: AtomicU64::new(0),
            direct_write_state_lock_wait_ns: AtomicU64::new(0),
            direct_write_overlap_check_ns: AtomicU64::new(0),
            direct_write_materialize_ns: AtomicU64::new(0),
            direct_write_payload_persist_ns: AtomicU64::new(0),
            direct_write_state_build_ns: AtomicU64::new(0),
            direct_write_state_persist_ns: AtomicU64::new(0),
            direct_write_publish_ns: AtomicU64::new(0),
            direct_write_trace_ns: AtomicU64::new(0),
            direct_write_total_ns: AtomicU64::new(0),
            arena_acquire_calls: AtomicU64::new(0),
            arena_acquire_slots: AtomicU64::new(0),
            arena_acquire_lock_wait_ns: AtomicU64::new(0),
            arena_acquire_state_clone_ns: AtomicU64::new(0),
            arena_acquire_allocation_plan_ns: AtomicU64::new(0),
            arena_acquire_backend_reserve_ns: AtomicU64::new(0),
            arena_acquire_state_build_ns: AtomicU64::new(0),
            arena_acquire_state_validate_ns: AtomicU64::new(0),
            arena_acquire_grant_install_ns: AtomicU64::new(0),
            arena_acquire_state_persist_ns: AtomicU64::new(0),
            arena_acquire_trace_ns: AtomicU64::new(0),
            arena_acquire_total_ns: AtomicU64::new(0),
            small_segment_claims: AtomicU64::new(0),
            small_segment_claim_persist_ns: AtomicU64::new(0),
            small_cell_grants: AtomicU64::new(0),
            small_cell_commits: AtomicU64::new(0),
            small_cell_payload_bytes: AtomicU64::new(0),
            small_cell_payload_persist_bytes: AtomicU64::new(0),
            small_cell_allocator_persist_barriers: AtomicU64::new(0),
            legacy_small_arena_reserve_calls: AtomicU64::new(0),
            legacy_small_arena_reserve_ns: AtomicU64::new(0),
            state_log_appends: AtomicU64::new(0),
            state_log_bytes: AtomicU64::new(0),
            state_log_barriers: AtomicU64::new(0),
            clean_owner_history_compactions: AtomicU64::new(0),
            clean_owner_operations_pruned: AtomicU64::new(0),
            state_log_lock_wait_ns: AtomicU64::new(0),
            state_log_delta_ns: AtomicU64::new(0),
            state_log_encode_ns: AtomicU64::new(0),
            state_log_metadata_ns: AtomicU64::new(0),
            state_log_write_ns: AtomicU64::new(0),
            state_log_fsync_ns: AtomicU64::new(0),
            deferred_state_capture_lock_wait_ns: AtomicU64::new(0),
            deferred_state_delta_capture_ns: AtomicU64::new(0),
            deferred_state_clone_ns: AtomicU64::new(0),
            deferred_state_dependency_close_ns: AtomicU64::new(0),
            deferred_state_receipt_wait_ns: AtomicU64::new(0),
            deferred_state_append_ns: AtomicU64::new(0),
            deferred_state_not_ready_cuts: AtomicU64::new(0),
            deferred_state_resumed_cuts: AtomicU64::new(0),
            state_checkpoints: AtomicU64::new(0),
            foreground_checkpoint_waits: AtomicU64::new(0),
            foreground_checkpoint_wait_ns: AtomicU64::new(0),
            state_deferred_updates: AtomicU64::new(0),
            state_validation_ops: AtomicU64::new(0),
            state_validation_ns: AtomicU64::new(0),
        };
        store.rebuild_publications()?;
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

    fn load_state(path: &Path) -> Result<(LifecycleDurableState, u64), Error> {
        if !path.exists() {
            return Ok((LifecycleDurableState::default(), 1));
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
                Ok((envelope.state.into(), 1))
            }
            LIFECYCLE_VERSION_V2 => {
                let envelope: LifecycleEnvelopeV2 =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC || envelope.version != LIFECYCLE_VERSION_V2 {
                    return Err(Error::Io);
                }
                Ok((envelope.state.into(), 1))
            }
            LIFECYCLE_VERSION_V3 => {
                let envelope: LifecycleEnvelopeV3 =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC
                    || envelope.version != LIFECYCLE_VERSION_V3
                    || envelope.state_log_epoch == 0
                {
                    return Err(Error::Io);
                }
                Ok((envelope.state.into(), envelope.state_log_epoch))
            }
            LIFECYCLE_VERSION_V4 => {
                let envelope: LifecycleEnvelopeV4 =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC
                    || envelope.version != LIFECYCLE_VERSION_V4
                    || envelope.state_log_epoch == 0
                {
                    return Err(Error::Io);
                }
                Ok((envelope.state.into(), envelope.state_log_epoch))
            }
            LIFECYCLE_VERSION_V5 => {
                let envelope: LifecycleEnvelopeV5 =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC
                    || envelope.version != LIFECYCLE_VERSION_V5
                    || envelope.state_log_epoch == 0
                {
                    return Err(Error::Io);
                }
                Ok((envelope.state.into(), envelope.state_log_epoch))
            }
            LIFECYCLE_VERSION => {
                let envelope: LifecycleEnvelope =
                    bincode::deserialize(&bytes).map_err(|_| Error::Io)?;
                if envelope.magic != LIFECYCLE_MAGIC
                    || envelope.version != LIFECYCLE_VERSION
                    || envelope.state_log_epoch == 0
                {
                    return Err(Error::Io);
                }
                Ok((envelope.state, envelope.state_log_epoch))
            }
            _ => Err(Error::Io),
        }
    }

    fn persist_state_path(
        path: &Path,
        state: &LifecycleDurableState,
        state_log_epoch: u64,
    ) -> Result<(), Error> {
        if state_log_epoch == 0 {
            return Err(Error::Invalid);
        }
        let envelope = LifecycleEnvelope {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION,
            state_log_epoch,
            state: state.clone(),
        };
        let bytes = bincode::serialize(&envelope).map_err(|_| Error::Io)?;
        atomic_write(path, &bytes).map_err(|_| Error::Io)
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, LifecycleDurableState>, Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        let completed =
            std::mem::take(&mut *self.completed_write_sets.lock().map_err(|_| Error::Io)?);
        state.retire_write_set(completed);
        self.reap_retirements_locked(&mut state).map_err(|error| {
            self.healthy.store(false, Ordering::Release);
            error
        })?;
        Ok(state)
    }

    /// Record writer-host completion evidence without advancing D. The CXL
    /// lane supplies the expected authority/session identities; Task 3 binds
    /// the accepted receipt to the pending payload dependency before a
    /// durable state cut may consume it.
    pub fn record_host_persist_receipt(
        &self,
        expected_authority_id: u32,
        expected_session_generation: u64,
        receipt: HostPersistReceipt,
    ) -> Result<bool, Error> {
        self.record_host_persist_receipts(
            expected_authority_id,
            expected_session_generation,
            std::slice::from_ref(&receipt),
        )
        .map(|inserted| inserted != 0)
    }

    /// Export an exact pending dependency for an already authorized operation.
    /// Callers bind authority/session and OFD ownership; clients cannot choose
    /// mapping geometry, generation or persistence ranges for this ticket.
    #[allow(clippy::too_many_arguments)]
    pub fn pending_host_persist_ticket(
        &self,
        authority_id: u32,
        session_generation: u64,
        writer_domain_id: u64,
        file_id: u64,
        publication_identity: PayloadPublicationIdentity,
        op_id: u64,
    ) -> Result<PayloadPersistTicket, Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        publication_identity.validate()?;
        if session_generation == 0 || writer_domain_id == 0 || file_id == 0 || op_id == 0 {
            return Err(Error::Invalid);
        }
        let pending = self.pending_payloads.lock().map_err(|_| Error::Io)?;
        let dependency = pending
            .find_proof(
                writer_domain_id,
                PayloadPersistDependencyId {
                    file_id,
                    publication_identity,
                    op_id,
                },
            )
            .ok_or(Error::Invalid)?;
        let ticket = PayloadPersistTicket {
            authority_id,
            region_id: dependency.region_id,
            allocation_generation: dependency.allocation_generation,
            writer_domain_id: dependency.writer_domain_id,
            writer_session_generation: session_generation,
            file_id: dependency.file_id,
            publication_identity: dependency.publication_identity,
            op_id: dependency.op_id,
            extent_id: dependency.extent_id,
            extent_generation: dependency.extent_generation,
            mapping_offset: dependency.mapping_offset,
            mapping_length: dependency.mapping_length,
            data_offset: dependency.data_offset,
            data_length: dependency.data_length,
            range_count: dependency.range_count,
            range_bytes: dependency.range_bytes,
            range_set_digest: dependency.range_set_digest,
        };
        ticket.validate()?;
        Ok(ticket)
    }

    /// Admit a proof batch only for exact live dependencies. A self-consistent
    /// digest over different geometry is not evidence for the issued write.
    /// Lock order is pending dependencies -> receipt ledger, never reversed.
    pub fn record_pending_host_persist_receipts(
        &self,
        authority_id: u32,
        session_generation: u64,
        writer_domain_id: u64,
        receipts: &[HostPersistReceipt],
    ) -> Result<usize, Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        if writer_domain_id == 0
            || receipts.is_empty()
            || receipts.len() > HOST_PERSIST_RECEIPT_BATCH_MAX
        {
            return Err(Error::Invalid);
        }
        let pending = self.pending_payloads.lock().map_err(|_| Error::Io)?;
        for receipt in receipts {
            if receipt.ticket.writer_domain_id != writer_domain_id
                || !pending
                    .find_proof(
                        writer_domain_id,
                        PayloadPersistDependencyId::from(receipt.ticket),
                    )
                    .is_some_and(|dependency| dependency.matches(*receipt))
            {
                return Err(Error::Invalid);
            }
        }
        // Keep dependencies pinned until the complete cohort is installed;
        // completion cannot remove them and then leave orphan ledger entries.
        self.record_host_persist_receipts(authority_id, session_generation, receipts)
    }

    /// Reconstruct and validate the full writer receipt named by one compact
    /// direct-mutation proof.  The shared proof intentionally carries only
    /// producer-owned completion fields; every allocation, placement, dirty
    /// range and publication field comes from the authority's pending
    /// dependency.  This keeps a client from changing the durable object by
    /// publishing a self-consistent but different ticket.
    #[allow(clippy::too_many_arguments)]
    pub fn record_direct_mutation_write_proof(
        &self,
        expected_authority_id: u32,
        expected_session_generation: u64,
        writer_domain_id: u64,
        file_id: u64,
        publication_identity: PayloadPublicationIdentity,
        op_id: u64,
        provider_generation: u64,
        completion_sequence: u64,
        evidence_digest: [u8; 32],
    ) -> Result<bool, Error> {
        publication_identity.validate()?;
        if !matches!(
            publication_identity,
            PayloadPublicationIdentity::DirectMutation { .. }
                | PayloadPublicationIdentity::DirectWriteRing { .. }
        ) || expected_session_generation == 0
            || writer_domain_id == 0
            || file_id == 0
            || op_id == 0
            || provider_generation == 0
            || completion_sequence == 0
            || evidence_digest == [0; 32]
        {
            return Err(Error::Invalid);
        }
        let ticket = self.pending_host_persist_ticket(
            expected_authority_id,
            expected_session_generation,
            writer_domain_id,
            file_id,
            publication_identity,
            op_id,
        ).map_err(|error| {
            eprintln!(
                "LEGOFS_DIRECT_PROOF_REJECT stage=dependency authority={} session={} writer={} file={} publication={:?} op={}",
                expected_authority_id, expected_session_generation, writer_domain_id,
                file_id, publication_identity, op_id,
            );
            error
        })?;
        let mut receipt =
            HostPersistReceipt::new(ticket, provider_generation, completion_sequence)?;
        if receipt.evidence_digest != evidence_digest {
            eprintln!(
                "LEGOFS_DIRECT_PROOF_REJECT stage=evidence expected={:02x?} observed={:02x?} ticket={:?} provider_generation={} completion_sequence={}",
                receipt.evidence_digest,
                evidence_digest,
                ticket,
                provider_generation,
                completion_sequence,
            );
            return Err(Error::Invalid);
        }
        // Preserve the bytes read from the producer cell so the common
        // receipt validator remains the single evidence check.
        receipt.evidence_digest = evidence_digest;
        self.record_host_persist_receipt(
            expected_authority_id,
            expected_session_generation,
            receipt,
        )
    }

    /// Validate and install one writer-host persistence cohort atomically.
    /// A malformed/conflicting member rejects the complete SQE, so a batched
    /// transport optimization cannot manufacture a partially accepted proof.
    pub fn record_host_persist_receipts(
        &self,
        expected_authority_id: u32,
        expected_session_generation: u64,
        receipts: &[HostPersistReceipt],
    ) -> Result<usize, Error> {
        if receipts.is_empty() || receipts.len() > HOST_PERSIST_RECEIPT_BATCH_MAX {
            eprintln!(
                "LEGOFS_HOST_RECEIPT_REJECT stage=batch_shape authority={} session_generation={} batch_items={} max_items={}",
                expected_authority_id,
                expected_session_generation,
                receipts.len(),
                HOST_PERSIST_RECEIPT_BATCH_MAX,
            );
            self.host_persist_receipts_rejected
                .fetch_add(receipts.len().max(1) as u64, Ordering::Relaxed);
            return Err(Error::Invalid);
        }
        for (index, receipt) in receipts.iter().enumerate() {
            if let Err(error) = receipt.validate() {
                eprintln!(
                    "LEGOFS_HOST_RECEIPT_REJECT stage=receipt_validation index={} authority={} session_generation={} receipt_authority={} receipt_session_generation={} writer_domain={} file={} sequence={} op={} extent={} extent_generation={} error={:?}",
                    index,
                    expected_authority_id,
                    expected_session_generation,
                    receipt.ticket.authority_id,
                    receipt.ticket.writer_session_generation,
                    receipt.ticket.writer_domain_id,
                    receipt.ticket.file_id,
                    receipt.completion_sequence,
                    receipt.ticket.op_id,
                    receipt.ticket.extent_id,
                    receipt.ticket.extent_generation,
                    error,
                );
                self.host_persist_receipts_rejected
                    .fetch_add(receipts.len() as u64, Ordering::Relaxed);
                return Err(Error::Invalid);
            }
            if receipt.ticket.authority_id != expected_authority_id
                || receipt.ticket.writer_session_generation != expected_session_generation
            {
                eprintln!(
                    "LEGOFS_HOST_RECEIPT_REJECT stage=route_identity index={} authority={} session_generation={} receipt_authority={} receipt_session_generation={} writer_domain={} file={} sequence={} op={} extent={} extent_generation={}",
                    index,
                    expected_authority_id,
                    expected_session_generation,
                    receipt.ticket.authority_id,
                    receipt.ticket.writer_session_generation,
                    receipt.ticket.writer_domain_id,
                    receipt.ticket.file_id,
                    receipt.completion_sequence,
                    receipt.ticket.op_id,
                    receipt.ticket.extent_id,
                    receipt.ticket.extent_generation,
                );
                self.host_persist_receipts_rejected
                    .fetch_add(receipts.len() as u64, Ordering::Relaxed);
                return Err(Error::Invalid);
            }
        }

        let mut ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
        // Stage only this batch. Consult the unchanged ledger as a read-through
        // base, then publish both indexes after all entries validate. Cloning
        // the ledger makes every receipt O(all outstanding receipts).
        let mut candidate = HostPersistReceiptLedger::default();
        let mut inserted = 0usize;
        let mut duplicates = 0usize;
        for &receipt in receipts {
            let dependency = PayloadPersistDependencyId::from(receipt.ticket);
            let sequence = (
                receipt.ticket.writer_domain_id,
                receipt.ticket.writer_session_generation,
                receipt.completion_sequence,
            );
            if let Some(existing) = candidate
                .by_dependency
                .get(&dependency)
                .or_else(|| ledger.by_dependency.get(&dependency))
            {
                if *existing == receipt {
                    duplicates = duplicates.saturating_add(1);
                    continue;
                }
                eprintln!(
                    "LEGOFS_HOST_RECEIPT_REJECT stage=dependency_conflict authority={} session_generation={} writer_domain={} file={} sequence={} op={} extent={} extent_generation={} existing_sequence={} existing_op={}",
                    expected_authority_id,
                    expected_session_generation,
                    receipt.ticket.writer_domain_id,
                    receipt.ticket.file_id,
                    receipt.completion_sequence,
                    receipt.ticket.op_id,
                    receipt.ticket.extent_id,
                    receipt.ticket.extent_generation,
                    existing.completion_sequence,
                    existing.ticket.op_id,
                );
                self.host_persist_receipts_rejected
                    .fetch_add(receipts.len() as u64, Ordering::Relaxed);
                return Err(Error::Invalid);
            }
            if let Some(existing_dependency) = candidate
                .by_sequence
                .get(&sequence)
                .or_else(|| ledger.by_sequence.get(&sequence))
            {
                eprintln!(
                    "LEGOFS_HOST_RECEIPT_REJECT stage=sequence_conflict authority={} session_generation={} writer_domain={} file={} sequence={} op={} extent={} extent_generation={} existing_dependency={:?}",
                    expected_authority_id,
                    expected_session_generation,
                    receipt.ticket.writer_domain_id,
                    receipt.ticket.file_id,
                    receipt.completion_sequence,
                    receipt.ticket.op_id,
                    receipt.ticket.extent_id,
                    receipt.ticket.extent_generation,
                    existing_dependency,
                );
                self.host_persist_receipts_rejected
                    .fetch_add(receipts.len() as u64, Ordering::Relaxed);
                return Err(Error::Invalid);
            }
            candidate.by_sequence.insert(sequence, dependency);
            candidate.by_dependency.insert(dependency, receipt);
            inserted = inserted.saturating_add(1);
        }
        ledger.by_sequence.extend(candidate.by_sequence);
        ledger.by_dependency.extend(candidate.by_dependency);
        self.host_persist_receipts_accepted
            .fetch_add(inserted as u64, Ordering::Relaxed);
        self.host_persist_receipts_duplicate
            .fetch_add(duplicates as u64, Ordering::Relaxed);
        drop(ledger);
        if inserted != 0 {
            self.host_persist_receipts_changed.notify_all();
        }
        Ok(inserted)
    }

    /// Wait until every payload dependency in the captured V prefix has an
    /// exact writer-host persistence receipt. The authority deliberately
    /// never maps, scans, writes back, or persists these remote dirty ranges:
    /// doing so would transfer cacheline ownership away from the writer and
    /// recreate the measured read-path BI storm. A timeout is not durability
    /// evidence, so this wait has no timeout escape hatch.
    #[track_caller]
    fn wait_for_payload_receipts(
        &self,
        dependencies: &[DeferredPayloadDependency],
    ) -> Result<(), Error> {
        if dependencies.is_empty() {
            return Ok(());
        }
        let caller = std::panic::Location::caller();
        let started = Instant::now();
        let mut waits = 0u64;
        let mut ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
        loop {
            let mut missing = 0usize;
            let mut first_missing = None;
            for dependency in dependencies {
                match ledger.by_dependency.get(&dependency.dependency_id()) {
                    Some(receipt) if dependency.matches(*receipt) => {}
                    Some(receipt) => {
                        eprintln!(
                            "LEGOFS_DURABLE_DEPENDENCY_FAILURE stage=blocking_receipt_mismatch field={} dependency={:?} ticket={:?}",
                            dependency.first_mismatch(*receipt),
                            dependency,
                            receipt.ticket,
                        );
                        log::error!(
                            "legofs: writer-host receipt dependency mismatch field={} dependency={:?} ticket={:?}",
                            dependency.first_mismatch(*receipt),
                            dependency,
                            receipt.ticket,
                        );
                        self.host_persist_receipts_rejected
                            .fetch_add(1, Ordering::Relaxed);
                        self.healthy.store(false, Ordering::Release);
                        return Err(Error::Invalid);
                    }
                    None => {
                        missing += 1;
                        first_missing.get_or_insert(dependency);
                    }
                }
            }
            if missing == 0 {
                if waits != 0 {
                    let line = format!("LEGOFS_PAYLOAD_RECEIPT_WAIT_COMPLETE caller={} dependencies={} waits={} elapsed_ns={}\n",
                        caller, dependencies.len(), waits, started.elapsed().as_nanos());
                    let _ = std::io::stderr().lock().write_all(line.as_bytes());
                }
                return Ok(());
            }
            waits = waits.saturating_add(1);
            if waits.is_power_of_two() {
                let first = first_missing.expect("missing dependency counted above");
                let line = format!("LEGOFS_PAYLOAD_RECEIPT_STALL caller={} dependencies={} missing={} waits={} elapsed_ns={} ledger_entries={} first_file={} first_publication={:?} first_op={} first_extent={} first_extent_generation={} first_writer_domain={} first_range_bytes={} first_physical={:?}\n",
                    caller, dependencies.len(), missing, waits, started.elapsed().as_nanos(), ledger.by_dependency.len(),
                    first.file_id, first.publication_identity, first.op_id, first.extent_id, first.extent_generation,
                    first.writer_domain_id, first.range_bytes, first.physical);
                let _ = std::io::stderr().lock().write_all(line.as_bytes());
            }
            let (next, _) = self
                .host_persist_receipts_changed
                .wait_timeout(ledger, std::time::Duration::from_secs(2))
                .map_err(|_| Error::Io)?;
            ledger = next;
        }
    }

    /// Check an exact receipt set without waiting.  A missing receipt is an
    /// ordinary not-ready result; a present but mismatched receipt is a
    /// protocol violation and poisons the authority just like the blocking
    /// path above.
    fn payload_receipts_ready<'a>(
        &self,
        dependencies: impl IntoIterator<Item = &'a DeferredPayloadDependency>,
    ) -> Result<bool, Error> {
        let ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
        let mut missing = false;
        for dependency in dependencies {
            match ledger.by_dependency.get(&dependency.dependency_id()) {
                Some(receipt) if dependency.matches(*receipt) => {}
                Some(receipt) => {
                    eprintln!(
                        "LEGOFS_DURABLE_DEPENDENCY_FAILURE stage=ready_receipt_mismatch field={} dependency={:?} ticket={:?}",
                        dependency.first_mismatch(*receipt),
                        dependency,
                        receipt.ticket,
                    );
                    log::error!(
                        "legofs: writer-host receipt dependency mismatch field={} dependency={:?} ticket={:?}",
                        dependency.first_mismatch(*receipt),
                        dependency,
                        receipt.ticket,
                    );
                    self.host_persist_receipts_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    self.healthy.store(false, Ordering::Release);
                    return Err(Error::Invalid);
                }
                None => missing = true,
            }
        }
        Ok(!missing)
    }

    fn payload_dependencies_ready(
        &self,
        dependencies: &[DeferredPayloadDependency],
    ) -> Result<bool, Error> {
        match self.payload_persistence_owner {
            PayloadPersistenceOwner::AuthorityBiAcquire => Ok(true),
            PayloadPersistenceOwner::WriterReceipt => self.payload_receipts_ready(dependencies),
            PayloadPersistenceOwner::PlacementRouted => {
                let writer_dependencies = dependencies.iter().filter(|dependency| {
                    self.payload_persistence_owner
                        .uses_writer_receipt_for(dependency.physical)
                });
                self.payload_receipts_ready(writer_dependencies)
            }
            PayloadPersistenceOwner::WriterBeforeVisibility if dependencies.is_empty() => Ok(true),
            PayloadPersistenceOwner::WriterBeforeVisibility => Err(Error::Invalid),
        }
    }

    /// Close a captured payload prefix from FileAuthority by using only the
    /// already negotiated coherent CXL mapping and the backend's existing
    /// persistence provider. The range-set identity is recomputed before any
    /// access so an in-memory corruption cannot broaden the operation.
    fn emit_payload_dependency_ranges(
        &self,
        event: &str,
        dependencies: &[DeferredPayloadDependency],
    ) -> Result<(), Error> {
        if !self.trace.enabled() {
            return Ok(());
        }
        let persisted = event == "payload_dependency_persisted";
        for dependency in dependencies {
            let digest = dependency
                .range_set_digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            for (index, &(relative_offset, length)) in dependency.persist_ranges.iter().enumerate()
            {
                let relative_end = relative_offset.checked_add(length).ok_or(Error::Invalid)?;
                if length == 0 || u64::from(relative_end) > dependency.mapping_length {
                    return Err(Error::Invalid);
                }
                let mapping_offset = dependency
                    .mapping_offset
                    .checked_add(u64::from(relative_offset))
                    .ok_or(Error::Invalid)?;
                self.trace.emit(LifecycleTraceEvent {
                    schema_version: "legofs.lifecycle.v1".to_owned(),
                    run_id: String::new(),
                    seq: 0,
                    monotonic_ns: 0,
                    actor: "file-authority".to_owned(),
                    host: String::new(),
                    pid: std::process::id(),
                    op_id: dependency.op_id,
                    file_id: dependency.file_id,
                    logical_range: format!("0:{}", dependency.data_length),
                    layout_epoch: dependency.layout_epoch,
                    extent_id: dependency.extent_id,
                    extent_generation: dependency.extent_generation,
                    owner: dependency.writer_domain_id,
                    request_owner: 0,
                    read_lease_id: 0,
                    active_candidate_op_ids: Vec::new(),
                    active_read_lease_ids: Vec::new(),
                    lease_id: format!(
                        "extent-{}-{}",
                        dependency.extent_id, dependency.extent_generation
                    ),
                    lease_epoch: dependency.allocation_generation,
                    state_from: "Published".to_owned(),
                    state_to: "Published".to_owned(),
                    wal_lsn: 0,
                    snapshot_lsn: 0,
                    fault_point: if persisted {
                        "authority_payload_persist"
                    } else {
                        "authority_coherent_acquire"
                    }
                    .to_owned(),
                    fault_seed: 0,
                    fault_trigger_limit: 0,
                    result: LifecycleOperationStatus::Success.as_trace().to_owned(),
                    error: String::new(),
                    checksum: "0000000000000000".to_owned(),
                    persist_state: if persisted {
                        "persisted".to_owned()
                    } else {
                        "not_persisted".to_owned()
                    },
                    committed: true,
                    published: true,
                    fenced: true,
                    mapping_offset,
                    mapping_length: u64::from(length),
                    dependency_range_index: u32::try_from(index).map_err(|_| Error::Invalid)?,
                    dependency_range_count: dependency.range_count,
                    dependency_range_bytes: dependency.range_bytes,
                    dependency_range_set_digest: digest.clone(),
                    event: event.to_owned(),
                })?;
            }
        }
        Ok(())
    }

    fn persist_authority_payload_dependencies(
        &self,
        dependencies: &[DeferredPayloadDependency],
    ) -> Result<(), Error> {
        if dependencies.is_empty() {
            return Ok(());
        }
        let mut acquire_ranges = Vec::new();
        let mut persist_ranges = Vec::new();
        let mut packed_acquire_ranges = Vec::new();
        let mut packed_persist_ranges = Vec::new();
        let mut bytes = 0u64;
        for dependency in dependencies {
            let (digest, range_bytes) = payload_persist_range_set_digest(
                dependency.mapping_length,
                &dependency.persist_ranges,
            )?;
            if dependency.persist_ranges.len() != dependency.range_count as usize
                || range_bytes != dependency.range_bytes
                || digest != dependency.range_set_digest
            {
                self.healthy.store(false, Ordering::Release);
                return Err(Error::Invalid);
            }
            match dependency.physical {
                LifecyclePhysicalRef::LegacyWindow {
                    window_id,
                    block_index,
                } => {
                    for &(offset, length) in &dependency.persist_ranges {
                        acquire_ranges.push(BackendCoherentRange {
                            window_id,
                            block_index: block_index as usize,
                            offset: offset as usize,
                            length: length as usize,
                        });
                        persist_ranges.push((
                            window_id,
                            block_index as usize,
                            offset as usize,
                            length as usize,
                        ));
                    }
                }
                LifecyclePhysicalRef::SmallCell(reference) => {
                    let data_end = dependency
                        .data_offset
                        .checked_add(dependency.data_length)
                        .ok_or(Error::Invalid)?;
                    for &(offset, length) in &dependency.persist_ranges {
                        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
                        if offset < dependency.data_offset || end > data_end {
                            self.healthy.store(false, Ordering::Release);
                            return Err(Error::Invalid);
                        }
                        let range = BackendSmallRange {
                            reference,
                            offset: (offset - dependency.data_offset) as usize,
                            length: length as usize,
                        };
                        packed_acquire_ranges.push(range);
                        packed_persist_ranges.push(range);
                    }
                }
            }
            bytes = bytes.checked_add(range_bytes).ok_or(Error::NoSpace)?;
        }

        let acquire_started = Instant::now();
        if !acquire_ranges.is_empty() {
            self.backend.acquire_coherent_ranges(&acquire_ranges)?;
        }
        if !packed_acquire_ranges.is_empty() {
            self.backend
                .acquire_packed_small_ranges(&packed_acquire_ranges)?;
        }
        let acquire_ns = u64::try_from(acquire_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let range_count = acquire_ranges
            .len()
            .saturating_add(packed_acquire_ranges.len());
        let diagnostic_batch = range_count >= 64;
        let batch_started = Instant::now();
        if diagnostic_batch {
            eprintln!(
                "LEGOFS_AUTHORITY_PAYLOAD_PERSIST_BEGIN dependencies={} ranges={} bytes={}",
                dependencies.len(),
                range_count,
                bytes,
            );
        }
        self.coherent_acquire_ops
            .fetch_add(range_count as u64, Ordering::Relaxed);
        self.coherent_acquire_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.authority_coherent_acquire_jobs
            .fetch_add(1, Ordering::Relaxed);
        self.authority_coherent_acquire_ranges
            .fetch_add(range_count as u64, Ordering::Relaxed);
        self.authority_coherent_acquire_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.authority_coherent_acquire_ns
            .fetch_add(acquire_ns, Ordering::Relaxed);
        self.emit_payload_dependency_ranges("payload_dependency_acquired", dependencies)?;
        if diagnostic_batch {
            eprintln!(
                "LEGOFS_AUTHORITY_PAYLOAD_ACQUIRE_COMPLETE dependencies={} ranges={} bytes={} acquire_ns={}",
                dependencies.len(),
                range_count,
                bytes,
                acquire_ns,
            );
        }

        let persist_started = Instant::now();
        if !persist_ranges.is_empty() {
            self.backend.persist_ranges(&persist_ranges)?;
        }
        if !packed_persist_ranges.is_empty() {
            self.backend
                .persist_packed_small_ranges(&packed_persist_ranges)?;
        }
        let persist_ns = u64::try_from(persist_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.payload_persist_ops
            .fetch_add(range_count as u64, Ordering::Relaxed);
        self.payload_persist_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.authority_payload_persist_jobs
            .fetch_add(1, Ordering::Relaxed);
        self.authority_payload_persist_ranges
            .fetch_add(range_count as u64, Ordering::Relaxed);
        self.authority_payload_persist_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.authority_payload_persist_ns
            .fetch_add(persist_ns, Ordering::Relaxed);
        self.emit_payload_dependency_ranges("payload_dependency_persisted", dependencies)?;
        self.deferred_payload_persist_batches
            .fetch_add(1, Ordering::Relaxed);
        if diagnostic_batch {
            eprintln!(
                "LEGOFS_AUTHORITY_PAYLOAD_PERSIST_COMPLETE dependencies={} ranges={} bytes={} acquire_ns={} persist_ns={} total_ns={}",
                dependencies.len(),
                range_count,
                bytes,
                acquire_ns,
                persist_ns,
                batch_started.elapsed().as_nanos(),
            );
        }
        Ok(())
    }

    #[track_caller]
    fn close_payload_dependencies(
        &self,
        dependencies: &[DeferredPayloadDependency],
    ) -> Result<(), Error> {
        match self.payload_persistence_owner {
            PayloadPersistenceOwner::AuthorityBiAcquire => {
                self.persist_authority_payload_dependencies(dependencies)
            }
            PayloadPersistenceOwner::WriterReceipt => self.wait_for_payload_receipts(dependencies),
            PayloadPersistenceOwner::PlacementRouted => {
                let authority_dependencies = dependencies
                    .iter()
                    .filter(|dependency| {
                        self.payload_persistence_owner
                            .uses_authority_persist_for(dependency.physical)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let writer_dependencies = dependencies
                    .iter()
                    .filter(|dependency| {
                        self.payload_persistence_owner
                            .uses_writer_receipt_for(dependency.physical)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if authority_dependencies.len() + writer_dependencies.len() != dependencies.len() {
                    self.healthy.store(false, Ordering::Release);
                    return Err(Error::Invalid);
                }
                self.persist_authority_payload_dependencies(&authority_dependencies)?;
                self.wait_for_payload_receipts(&writer_dependencies)
            }
            PayloadPersistenceOwner::WriterBeforeVisibility if dependencies.is_empty() => Ok(()),
            PayloadPersistenceOwner::WriterBeforeVisibility => Err(Error::Invalid),
        }
    }

    fn pending_payloads_through(
        &self,
        layout_epoch: u64,
    ) -> Result<Vec<DeferredPayloadDependency>, Error> {
        let pending = self.pending_payloads.lock().map_err(|_| Error::Io)?;
        Ok(pending.through(layout_epoch).cloned().collect())
    }

    fn complete_payloads_through(&self, layout_epoch: u64) -> Result<(), Error> {
        let mut pending = self.pending_payloads.lock().map_err(|_| Error::Io)?;
        let mut authority_completed = 0u64;
        let mut writer_completed = 0u64;
        for dependency in pending.through(layout_epoch) {
            let authority = self
                .payload_persistence_owner
                .uses_authority_persist_for(dependency.physical);
            let writer = self
                .payload_persistence_owner
                .uses_writer_receipt_for(dependency.physical);
            if authority == writer {
                self.healthy.store(false, Ordering::Release);
                return Err(Error::Invalid);
            }
            if authority {
                authority_completed = authority_completed.saturating_add(1);
            } else {
                writer_completed = writer_completed.saturating_add(1);
            }
        }
        let completed = pending.take_through(layout_epoch);
        drop(pending);

        let packed_completed = completed
            .iter()
            .filter_map(|dependency| match dependency.physical {
                LifecyclePhysicalRef::SmallCell(reference) => Some((
                    dependency.writer_domain_id,
                    reference,
                    dependency.range_bytes,
                )),
                LifecyclePhysicalRef::LegacyWindow { .. } => None,
            })
            .collect::<Vec<_>>();
        if !packed_completed.is_empty() {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            let pool = pool.as_mut().ok_or(Error::Io)?;
            for &(owner, reference, _) in &packed_completed {
                pool.mark_durable(owner, reference).map_err(|_| Error::Io)?;
                pool.mark_published(owner, reference)
                    .map_err(|_| Error::Io)?;
            }
            self.small_cell_payload_persist_bytes.fetch_add(
                packed_completed
                    .iter()
                    .fold(0u64, |sum, (_, _, bytes)| sum.saturating_add(*bytes)),
                Ordering::Relaxed,
            );
        }

        let mut ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
        for dependency in completed {
            if let Some(receipt) = ledger.by_dependency.remove(&dependency.dependency_id()) {
                ledger.by_sequence.remove(&(
                    receipt.ticket.writer_domain_id,
                    receipt.ticket.writer_session_generation,
                    receipt.completion_sequence,
                ));
            }
        }
        drop(ledger);
        let completed = authority_completed.saturating_add(writer_completed);
        self.deferred_payload_dependencies_completed
            .fetch_add(completed, Ordering::Relaxed);
        self.authority_payload_dependencies_completed
            .fetch_add(authority_completed, Ordering::Relaxed);
        self.writer_payload_dependencies_completed
            .fetch_add(writer_completed, Ordering::Relaxed);
        self.completed_layout_epoch
            .fetch_max(layout_epoch, Ordering::Release);
        Ok(())
    }

    /// Append one already dependency-closed state snapshot. The caller holds
    /// `durability_cut`, so the state-log durable prefix cannot be reordered
    /// around another payload flush or state cut.
    fn append_state_cut(&self, state: &mut LifecycleDurableState) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }

        #[cfg(debug_assertions)]
        {
            let validation_started = Instant::now();
            let validation = Self::validate_state(state);
            self.state_validation_ops.fetch_add(1, Ordering::Relaxed);
            self.state_validation_ns.fetch_add(
                u64::try_from(validation_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            if let Err(error) = validation {
                self.healthy.store(false, Ordering::Release);
                return Err(error);
            }
        }

        let write_set = state.write_set();
        let result = (|| {
            let lock_started = Instant::now();
            let mut log = self.state_log.lock().map_err(|_| Error::Io)?;
            self.state_log_lock_wait_ns.fetch_add(
                u64::try_from(lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            let outcome = log.append(state, true)?;
            self.finish_state_log_append_locked(&mut log, outcome, write_set)
        })();
        if result.is_err() {
            self.healthy.store(false, Ordering::Release);
        }
        result
    }

    /// Record one successful append and checkpoint the log's exact durable
    /// prefix when needed.  Using `log.durable_state` is essential for a
    /// captured delta because the live state may already contain a newer V
    /// suffix by the time the append completes.
    fn finish_state_log_append_locked(
        &self,
        log: &mut LifecycleStateLog,
        outcome: LifecycleStateLogAppendOutcome,
        write_set: LifecycleWriteSet,
    ) -> Result<(), Error> {
        self.state_log_appends.fetch_add(1, Ordering::Relaxed);
        self.state_log_bytes
            .fetch_add(outcome.bytes as u64, Ordering::Relaxed);
        self.state_log_barriers.fetch_add(1, Ordering::Relaxed);
        self.state_log_delta_ns
            .fetch_add(outcome.delta_ns, Ordering::Relaxed);
        self.state_log_encode_ns
            .fetch_add(outcome.encode_ns, Ordering::Relaxed);
        self.state_log_metadata_ns
            .fetch_add(outcome.metadata_ns, Ordering::Relaxed);
        self.state_log_write_ns
            .fetch_add(outcome.write_ns, Ordering::Relaxed);
        self.state_log_fsync_ns
            .fetch_add(outcome.fsync_ns, Ordering::Relaxed);
        if log.records_since_checkpoint >= LIFECYCLE_STATE_CHECKPOINT_RECORDS
            || log.bytes_since_checkpoint >= LIFECYCLE_STATE_CHECKPOINT_BYTES
        {
            let checkpoint_started = Instant::now();
            let next_epoch = log.epoch.checked_add(1).ok_or(Error::NoSpace)?;
            Self::persist_state_path(&self.state_path, &log.durable_state, next_epoch)?;
            log.clear_after_checkpoint(next_epoch)?;
            self.state_checkpoints.fetch_add(1, Ordering::Relaxed);
            self.foreground_checkpoint_waits
                .fetch_add(1, Ordering::Relaxed);
            self.foreground_checkpoint_wait_ns.fetch_add(
                u64::try_from(checkpoint_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        self.durable_metadata_lsn_hint
            .fetch_max(log.durable_state.metadata_lsn, Ordering::Release);
        // The serialized state and any checkpoint are durable now. These
        // tags acknowledge this cut only; later mutations remain dirty.
        self.completed_write_sets
            .lock()
            .map_err(|_| Error::Io)?
            .merge(write_set);
        Ok(())
    }

    /// Capture the exact dirty prefix with O(changed records) work.  The
    /// caller holds both `state` and `durability_cut`, so the state-log base
    /// cannot move until this delta has either been retained or appended.
    fn capture_state_cut_locked(
        &self,
        state: &LifecycleDurableState,
    ) -> Result<CapturedLifecycleStateCut, Error> {
        let lock_started = Instant::now();
        let log = self.state_log.lock().map_err(|_| Error::Io)?;
        self.state_log_lock_wait_ns.fetch_add(
            u64::try_from(lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let delta_started = Instant::now();
        let delta = LifecycleStateDelta::write_set_between(&log.durable_state, state);
        let delta_ns = u64::try_from(delta_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        Ok(CapturedLifecycleStateCut {
            layout_epoch: state.layout_epoch,
            delta,
            write_set: state.write_set(),
            delta_ns,
        })
    }

    /// Append a previously captured exact prefix without touching the newer
    /// live suffix.  In debug builds reconstruct and validate the target cut;
    /// production avoids that whole-state clone on every durability round.
    fn append_captured_state_cut(&self, cut: CapturedLifecycleStateCut) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let result = (|| {
            let lock_started = Instant::now();
            let mut log = self.state_log.lock().map_err(|_| Error::Io)?;
            self.state_log_lock_wait_ns.fetch_add(
                u64::try_from(lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            #[cfg(debug_assertions)]
            {
                let validation_started = Instant::now();
                let mut target = log.durable_state.clone();
                cut.delta.clone().apply(&mut target);
                let validation = Self::validate_state(&target);
                self.state_validation_ops.fetch_add(1, Ordering::Relaxed);
                self.state_validation_ns.fetch_add(
                    u64::try_from(validation_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
                validation?;
            }
            let outcome = log.append_delta(cut.delta, cut.delta_ns, true)?;
            self.finish_state_log_append_locked(&mut log, outcome, cut.write_set)
        })();
        if result.is_err() {
            self.healthy.store(false, Ordering::Release);
        }
        result
    }

    /// Merge a later dependency-independent arena grant into an older exact
    /// deferred cut.  The grant has already established its own recovery
    /// point, so the older cut may preserve it but must never regress allocator
    /// watermarks or overwrite it with a pre-grant value.  These overlay
    /// records are deliberately absent from the cut's write set: the grant's
    /// separate append owns their runtime acknowledgement.
    fn overlay_arena_grant_recovery_delta(
        target: &mut LifecycleStateDelta,
        runtime: &LifecycleDurableState,
        extent_ids: &[u64],
        segment_ids: &[u64],
    ) -> Result<(), Error> {
        // Empty grant sets reserve allocator watermarks only. In particular,
        // operation-ID refill must not join an unrelated missing writer proof.
        target.next_extent_id = Some(
            target
                .next_extent_id
                .unwrap_or(0)
                .max(runtime.next_extent_id),
        );
        target.next_operation_id = Some(
            target
                .next_operation_id
                .unwrap_or(0)
                .max(runtime.next_operation_id),
        );

        if !extent_ids.is_empty() {
            let arena = runtime
                .files
                .get(&LIFECYCLE_DIRECT_ARENA_FILE_ID)
                .cloned()
                .ok_or(Error::Io)?;
            target
                .files
                .insert(LIFECYCLE_DIRECT_ARENA_FILE_ID, Some(arena));
        }
        for extent_id in extent_ids {
            let extent = runtime.extents.get(extent_id).cloned().ok_or(Error::Io)?;
            let operation = runtime
                .operations
                .get(&extent.op_id)
                .cloned()
                .ok_or(Error::Io)?;
            let lease = LifecycleLease {
                op_id: extent.op_id,
                owner: extent.owner,
                file_id: extent.file_id,
                range: extent.range,
                extent_id: *extent_id,
                extent_generation: extent.generation,
                lease_epoch: extent.lease_epoch,
                prepared_layout_epoch: operation.layout_epoch,
            };
            if extent.state != ExtentLifecycleState::Prepared
                || extent.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                || !extent.live_lease
                || !extent.direct_mapped
                || extent.published
                || operation.status != LifecycleOperationStatus::Pending
                || !Self::operation_matches_lease(&operation, lease)
            {
                return Err(Error::Io);
            }
            target.extents.insert(*extent_id, Some(extent));
            target.operations.insert(operation.op_id, Some(operation));
            target.reusable.insert(*extent_id, false);
        }
        for segment_id in segment_ids {
            let segment = runtime
                .small_segments
                .get(segment_id)
                .cloned()
                .ok_or(Error::Io)?;
            if segment.generation == 0
                || segment.owner == 0
                || !matches!(
                    segment.state,
                    SmallSegmentState::ActiveAppend | SmallSegmentState::SealedLive
                )
            {
                return Err(Error::Io);
            }
            target.small_segments.insert(
                *segment_id,
                Some(DurableSmallSegmentRecord {
                    generation: segment.generation,
                    owner: segment.owner,
                    state: SmallSegmentState::ActiveAppend,
                }),
            );
        }
        Ok(())
    }

    fn arena_grant_write_set(
        runtime: &LifecycleDurableState,
        extent_ids: &[u64],
        segment_ids: &[u64],
    ) -> Result<LifecycleWriteSet, Error> {
        let mut write_set = LifecycleWriteSet::default();
        if !extent_ids.is_empty() {
            if let Some(version) = runtime.files.dirty.get(&LIFECYCLE_DIRECT_ARENA_FILE_ID) {
                write_set
                    .files
                    .insert(LIFECYCLE_DIRECT_ARENA_FILE_ID, *version);
            }
        }
        for extent_id in extent_ids {
            let extent = runtime.extents.get(extent_id).ok_or(Error::Io)?;
            write_set.extents.insert(
                *extent_id,
                *runtime.extents.dirty.get(extent_id).ok_or(Error::Io)?,
            );
            write_set.operations.insert(
                extent.op_id,
                *runtime
                    .operations
                    .dirty
                    .get(&extent.op_id)
                    .ok_or(Error::Io)?,
            );
            if let Some(version) = runtime.reusable.dirty.get(extent_id) {
                write_set.reusable.insert(*extent_id, *version);
            }
        }
        for segment_id in segment_ids {
            write_set.small_segments.insert(
                *segment_id,
                *runtime
                    .small_segments
                    .dirty
                    .get(segment_id)
                    .ok_or(Error::Io)?,
            );
        }
        Ok(write_set)
    }

    /// Append only the durable lease/allocator subset needed to make newly
    /// returned private grants recoverable. The caller holds `state`; this
    /// method follows the normal state -> durability-cut ordering but never
    /// inspects or waits for payload receipts.
    fn persist_dependency_independent_arena_grant_locked(
        &self,
        runtime: &LifecycleDurableState,
        extent_ids: &[u64],
        segment_ids: &[u64],
    ) -> Result<(), Error> {
        let write_set = Self::arena_grant_write_set(runtime, extent_ids, segment_ids)?;
        self.persist_independent_recovery_delta_locked(write_set, |delta| {
            Self::overlay_arena_grant_recovery_delta(delta, runtime, extent_ids, segment_ids)
        })
    }

    /// Caller holds state and supplies only proven dependency-independent
    /// recovery changes. Overlay the same changes into any older captured cut
    /// so its later append cannot resurrect returned leases or old watermarks.
    fn persist_independent_recovery_delta_locked(
        &self,
        write_set: LifecycleWriteSet,
        overlay: impl Fn(&mut LifecycleStateDelta) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let _cut = self.durability_cut.lock().map_err(|_| Error::Io)?;
        let mut pending = self
            .pending_deferred_state_cut
            .lock()
            .map_err(|_| Error::Io)?;
        let delta_started = Instant::now();
        let mut durable_delta = LifecycleStateDelta::default();
        overlay(&mut durable_delta)?;
        let delta_ns = u64::try_from(delta_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let result = (|| {
            let lock_started = Instant::now();
            let mut log = self.state_log.lock().map_err(|_| Error::Io)?;
            self.state_log_lock_wait_ns.fetch_add(
                u64::try_from(lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            #[cfg(debug_assertions)]
            {
                let validation_started = Instant::now();
                let mut target = log.durable_state.clone();
                durable_delta.clone().apply(&mut target);
                let validation = Self::validate_state(&target);
                self.state_validation_ops.fetch_add(1, Ordering::Relaxed);
                self.state_validation_ns.fetch_add(
                    u64::try_from(validation_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
                validation?;
            }
            let outcome = log.append_delta(durable_delta, delta_ns, true)?;
            self.finish_state_log_append_locked(&mut log, outcome, write_set)
        })();
        if result.is_err() {
            self.healthy.store(false, Ordering::Release);
        }
        result?;
        // The caller still holds state; the already validated overlay reads
        // the same immutable records. Change only its exact keys, not a clone
        // of every captured operation and pending payload dependency.
        if let Some(pending) = pending.as_mut() {
            if let Err(error) = overlay(&mut pending.cut.delta) {
                self.healthy.store(false, Ordering::Release);
                return Err(error);
            }
        }
        Ok(())
    }

    #[track_caller]
    fn persist_locked_with_barrier(
        &self,
        state: &mut LifecycleDurableState,
        durable: bool,
    ) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        // A deferred transition does not establish a recovery cut. Its
        // caller has already made the namespace WAL authoritative, or a later
        // lifecycle commit will carry the state. Re-walking every historical
        // file, extent, layout and operation here is therefore neither a
        // durability operation nor required for the transition's local
        // correctness. Debug builds retain the whole-state assertion so new
        // transition code is still checked exhaustively during development.
        if !durable {
            #[cfg(debug_assertions)]
            if let Err(error) = Self::validate_state(state) {
                self.healthy.store(false, Ordering::Release);
                return Err(error);
            }
            self.state_deferred_updates.fetch_add(1, Ordering::Relaxed);
            self.publish_metadata_lsn_hint(state.metadata_lsn);
            return Ok(());
        }

        let _cut = self.durability_cut.lock().map_err(|_| Error::Io)?;
        let layout_epoch = state.layout_epoch;
        let dependencies = self.pending_payloads_through(layout_epoch)?;
        self.close_payload_dependencies(&dependencies)?;
        self.append_state_cut(state)?;
        self.complete_payloads_through(layout_epoch)?;
        *self
            .pending_deferred_state_cut
            .lock()
            .map_err(|_| Error::Io)? = None;
        self.publish_metadata_lsn_hint(state.metadata_lsn);
        Ok(())
    }

    #[track_caller]
    fn persist_locked(&self, state: &mut LifecycleDurableState) -> Result<(), Error> {
        self.persist_locked_with_barrier(state, true)
    }

    /// Replace the durable recovery prefix with the exact live state without
    /// first encoding its removals as one WAL frame. This is reserved for a
    /// clean owner retirement: the client has closed its mutation lane and
    /// attested that it will not replay the retired operation identities.
    ///
    /// The checkpoint is installed before the old WAL is cleared. Recovery
    /// therefore sees either the old checkpoint plus its log, or the new
    /// checkpoint epoch; old-epoch frames cannot be replayed onto the latter.
    fn compact_state_locked(&self, state: &mut LifecycleDurableState) -> Result<(), Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let _cut = self.durability_cut.lock().map_err(|_| Error::Io)?;
        let layout_epoch = state.layout_epoch;
        let dependencies = self.pending_payloads_through(layout_epoch)?;
        self.close_payload_dependencies(&dependencies)?;

        #[cfg(debug_assertions)]
        {
            let validation_started = Instant::now();
            let validation = Self::validate_state(state);
            self.state_validation_ops.fetch_add(1, Ordering::Relaxed);
            self.state_validation_ns.fetch_add(
                u64::try_from(validation_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            if let Err(error) = validation {
                self.healthy.store(false, Ordering::Release);
                return Err(error);
            }
        }

        let checkpoint_started = Instant::now();
        let result = (|| {
            let lock_started = Instant::now();
            let mut log = self.state_log.lock().map_err(|_| Error::Io)?;
            self.state_log_lock_wait_ns.fetch_add(
                u64::try_from(lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            let next_epoch = log.epoch.checked_add(1).ok_or(Error::NoSpace)?;
            let mut durable_state = state.clone();
            durable_state.clear_dirty();
            Self::persist_state_path(&self.state_path, &durable_state, next_epoch)?;
            log.durable_state = durable_state;
            log.clear_after_checkpoint(next_epoch)
        })();
        if result.is_err() {
            self.healthy.store(false, Ordering::Release);
            return result;
        }

        state.clear_dirty();
        *self.completed_write_sets.lock().map_err(|_| Error::Io)? = LifecycleWriteSet::default();
        self.state_log_barriers.fetch_add(1, Ordering::Relaxed);
        self.durable_metadata_lsn_hint
            .fetch_max(state.metadata_lsn, Ordering::Release);
        self.state_checkpoints.fetch_add(1, Ordering::Relaxed);
        self.foreground_checkpoint_waits
            .fetch_add(1, Ordering::Relaxed);
        self.foreground_checkpoint_wait_ns.fetch_add(
            u64::try_from(checkpoint_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.complete_payloads_through(layout_epoch)?;
        *self
            .pending_deferred_state_cut
            .lock()
            .map_err(|_| Error::Io)? = None;
        self.publish_metadata_lsn_hint(state.metadata_lsn);
        Ok(())
    }

    fn publication_descriptor_locked(
        state: &LifecycleDurableState,
        extent_id: u64,
    ) -> Result<LifecyclePublicationDescriptor, Error> {
        let extent = state.extents.get(&extent_id).ok_or(Error::NotFound)?;
        let layout = state.layouts.get(&(extent.file_id, extent.range));
        let published = extent.state == ExtentLifecycleState::Published
            && extent.published
            && extent.committed
            && extent.persisted
            && layout
                .map(|layout| {
                    layout.extent_id == extent_id && layout.generation == extent.generation
                })
                .unwrap_or(false);
        Ok(LifecyclePublicationDescriptor {
            server_epoch: state.server_epoch,
            file_id: extent.file_id,
            range_start: extent.range.start,
            range_length: extent.range.length,
            published,
            extent_id,
            extent_generation: extent.generation,
            layout_epoch: layout
                .filter(|layout| layout.extent_id == extent_id)
                .map(|layout| layout.layout_epoch)
                .unwrap_or(state.layout_epoch),
        })
    }

    /// Update the volatile coherent control plane only after the authoritative
    /// lifecycle transition is durable. A v4/non-CXL backend has no mapping
    /// and retains the existing per-read RPC path.
    fn sync_publication_locked(
        &self,
        state: &LifecycleDurableState,
        extent_id: u64,
    ) -> Result<(), Error> {
        let extent = state.extents.get(&extent_id).ok_or(Error::NotFound)?;
        // A descriptor is armed lazily by the first direct-read grant. Before
        // that point no client can hold a cached mapping, so eager publication
        // would add write/delete-side coherent traffic without protecting a
        // reader.
        if !extent.direct_mapped {
            return Ok(());
        }
        let descriptor = Self::publication_descriptor_locked(state, extent_id)?;
        let result = match extent.physical {
            LifecyclePhysicalRef::LegacyWindow { .. } => {
                if self
                    .backend
                    .lifecycle_publication_mapping(extent_id)
                    .is_none()
                {
                    return Ok(());
                }
                self.backend.write_lifecycle_publication(descriptor)
            }
            LifecyclePhysicalRef::SmallCell(reference) => {
                if self
                    .backend
                    .packed_small_publication_mapping(reference)
                    .is_none()
                {
                    return Err(Error::Io);
                }
                self.backend
                    .write_packed_small_publication(reference, descriptor)
            }
        };
        if let Err(error) = result {
            self.healthy.store(false, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }

    /// Publication records are a coherent cache, not durable authority. Every
    /// server epoch invalidates the table, including an interrupted odd
    /// sequence. A new-epoch read grant lazily republishes its generation;
    /// old cached grants necessarily mismatch the reset record/server epoch.
    fn rebuild_publications(&self) -> Result<(), Error> {
        let small_references = {
            let state = self.lock_state()?;
            state
                .extents
                .values()
                .filter_map(|extent| match extent.physical {
                    LifecyclePhysicalRef::SmallCell(reference) => Some(reference),
                    LifecyclePhysicalRef::LegacyWindow { .. } => None,
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        };
        if let Err(error) = self.backend.reset_lifecycle_publications().and_then(|()| {
            self.backend
                .reset_packed_small_publications(&small_references)
        }) {
            self.healthy.store(false, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }

    pub fn server_epoch(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.server_epoch)
            .unwrap_or(0)
    }

    pub fn checked_layout_epoch(&self) -> Result<u64, Error> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        Ok(self.state.lock().map_err(|_| Error::Io)?.layout_epoch)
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
        self.grant_operation_ids_with_barrier(owner, count, true)
    }

    /// Persist only the allocator reservation, preserving an older pending
    /// cut's watermark without closing unrelated visible payload dependencies.
    pub fn grant_operation_ids_independent(
        &self,
        owner: u64,
        count: u32,
    ) -> Result<LifecycleOperationIdGrant, Error> {
        if owner == 0 || count == 0 || count > MAX_OPERATION_ID_GRANT {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let first = state.next_operation_id.max(1);
        state.next_operation_id = first.checked_add(u64::from(count)).ok_or(Error::NoSpace)?;
        self.persist_dependency_independent_arena_grant_locked(&state, &[], &[])?;
        Ok(LifecycleOperationIdGrant {
            owner,
            first,
            count,
        })
    }

    fn grant_operation_ids_with_barrier(
        &self,
        owner: u64,
        count: u32,
        durable_success: bool,
    ) -> Result<LifecycleOperationIdGrant, Error> {
        if owner == 0 || count == 0 || count > MAX_OPERATION_ID_GRANT {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let first = state.next_operation_id.max(1);
        let next = first.checked_add(u64::from(count)).ok_or(Error::NoSpace)?;
        state.next_operation_id = next;
        self.persist_locked_with_barrier(&mut state, durable_success)?;
        Ok(LifecycleOperationIdGrant {
            owner,
            first,
            count,
        })
    }

    /// Establish first-write geometry under the file's lifecycle authority.
    /// An empty file has no candidate/payload dependency, so its exact record
    /// can be persisted independently of unrelated files' outstanding receipts.
    /// Existing geometry wins; callers must stage using the returned length.
    pub fn select_file_range_length(&self, file_id: u64, preferred: u32) -> Result<u32, Error> {
        if file_id == 0
            || file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
            || !lifecycle_direct_semantic_range_length_valid(preferred)
        {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let file = state.files.get(&file_id).ok_or(Error::NotFound)?;
        if !file.exists {
            return Err(Error::NotFound);
        }
        if file.range_length != 0 {
            return Ok(file.range_length);
        }
        let file = state.files.get_mut(&file_id).ok_or(Error::Io)?;
        file.range_length = preferred;
        let selected = file.clone();
        let mut write_set = LifecycleWriteSet::default();
        write_set
            .files
            .insert(file_id, *state.files.dirty.get(&file_id).ok_or(Error::Io)?);
        self.persist_independent_recovery_delta_locked(write_set, |delta| {
            delta.files.insert(file_id, Some(selected.clone()));
            Ok(())
        })?;
        Ok(preferred)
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

    fn ensure_files_with_metadata_lsn(
        &self,
        files: &[(u64, String)],
        metadata_lsn: Option<u64>,
        durable: bool,
    ) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let mut unique = BTreeSet::new();
        for (file_id, _) in files {
            if *file_id == 0 || !unique.insert(*file_id) {
                return Err(Error::Invalid);
            }
            if state.files.get(file_id).is_some_and(|file| !file.exists) {
                return Err(Error::NotFound);
            }
        }
        let mut changed = false;
        for (file_id, name) in files {
            if !state.files.contains_key(file_id) {
                state.files.insert(
                    *file_id,
                    FileRecord {
                        name: name.clone(),
                        exists: true,
                        attributes: None,
                        range_length: 0,
                    },
                );
                changed = true;
            }
        }
        if let Some(lsn) = metadata_lsn {
            if lsn > state.metadata_lsn {
                state.metadata_lsn = lsn;
                changed = true;
            }
        }
        if !changed {
            return Ok(());
        }
        self.persist_locked_with_barrier(&mut state, durable)
    }

    pub fn ensure_file(&self, file_id: u64, name: impl Into<String>) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(&[(file_id, name.into())], None, true)
    }

    /// Apply a metadata-WAL create and advance its replay watermark in one
    /// lifecycle recovery frame. The metadata WAL is already durable before
    /// this call: a crash before this frame replays the create, while a crash
    /// after it observes both the file record and the matching watermark.
    pub fn ensure_file_at_metadata_lsn(
        &self,
        file_id: u64,
        name: impl Into<String>,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(&[(file_id, name.into())], Some(metadata_lsn), true)
    }

    /// Materialize several independent regular-file identities and advance
    /// the metadata replay watermark in one lifecycle durability frame.
    pub fn ensure_files_at_metadata_lsn(
        &self,
        files: &[(u64, String)],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(files, Some(metadata_lsn), true)
    }

    pub fn ensure_files(&self, files: &[(u64, String)]) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(files, None, true)
    }

    /// Install empty-file identities in the live lifecycle state without a
    /// second durability cut. The namespace WAL already makes these creates
    /// recoverable; the first real data/layout commit carries the identities,
    /// while startup reconciliation rebuilds them after an earlier crash.
    pub fn ensure_files_at_metadata_lsn_deferred(
        &self,
        files: &[(u64, String)],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(files, Some(metadata_lsn), false)
    }

    pub fn ensure_files_deferred(&self, files: &[(u64, String)]) -> Result<(), Error> {
        self.ensure_files_with_metadata_lsn(files, None, false)
    }

    pub fn file_info(&self, file_id: u64) -> Result<LifecycleFileInfo, Error> {
        let state = self.lock_state()?;
        let file = state.files.get(&file_id).ok_or(Error::NotFound)?;
        Ok(LifecycleFileInfo {
            file_id,
            name: file.name.clone(),
            exists: file.exists,
            namespace_epoch: state.namespace_epoch,
            range_length: file.range_length,
            attributes: file.attributes,
        })
    }

    /// Observe accepted file state without waiting or running retirement work.
    /// The caller must leave maintenance to the normal lifecycle progress path.
    /// None means contention, not an absent file or a stale metadata cache.
    pub fn try_file_info(&self, file_id: u64) -> Result<Option<LifecycleFileInfo>, Error> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let file = state.files.get(&file_id).ok_or(Error::NotFound)?;
        Ok(Some(LifecycleFileInfo {
            file_id,
            name: file.name.clone(),
            exists: file.exists,
            namespace_epoch: state.namespace_epoch,
            range_length: file.range_length,
            attributes: file.attributes,
        }))
    }

    pub fn files_are_namespace_only(&self, file_ids: &[u64]) -> Result<bool, Error> {
        let state = self.lock_state()?;
        for file_id in file_ids {
            let file = state.files.get(file_id).ok_or(Error::NotFound)?;
            if file.range_length != 0 {
                return Ok(false);
            }
        }
        Ok(true)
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
        // Diagnostic evidence is buffered off the mutation path. Audit is
        // the explicit observation boundary used by verifiers and therefore
        // flushes it once without adding a persistence barrier.
        self.trace.flush()?;
        let state = self.lock_state()?;
        let active_read_leases = {
            let leases = self.read_leases.lock().map_err(|_| Error::Io)?;
            leases.active.len() + leases.active_snapshots.len()
        };
        let provider = self.backend.persist_stats();
        let startup = self.backend.startup_stats();
        let pending_payloads = self.pending_payloads.lock().map_err(|_| Error::Io)?;
        if pending_payloads.is_empty() {
            let ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
            for receipt in ledger.by_dependency.values().take(8) {
                eprintln!("LEGOFS_HOST_RECEIPT_UNCONSUMED pending_dependencies=0 ledger_items={} receipt={:?}", ledger.by_dependency.len(), receipt);
            }
        }
        Ok(LifecycleAudit {
            audit_snapshot_id: 0,
            server_epoch: state.server_epoch,
            payload_persistence_owner: self.payload_persistence_owner,
            layout_epoch: state.layout_epoch,
            namespace_epoch: state.namespace_epoch,
            metadata_lsn: state.metadata_lsn,
            extent_states: state
                .extents
                .iter()
                .map(|(id, extent)| (*id, extent.state))
                .collect(),
            published_ranges: state.layouts.len(),
            retained_operations: state.operations.len(),
            pending_operations: state
                .operations
                .values()
                .filter(|operation| operation.status == LifecycleOperationStatus::Pending)
                .count(),
            pending_arena_slots: state
                .operations
                .values()
                .filter(|operation| {
                    operation.status == LifecycleOperationStatus::Pending
                        && operation.file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
                })
                .count(),
            quarantined_extents: state
                .extents
                .values()
                .filter(|extent| extent.state == ExtentLifecycleState::Quarantined)
                .count(),
            reusable_extents: state.reusable.len(),
            backend_live_extents: self.backend.live_window_ids().len(),
            backend_allocated_bytes: self.backend.allocated_bytes(),
            backend_fresh_format_scan_bytes: startup.fresh_format_scan_bytes,
            backend_publication_slots_reset: startup.publication_slots_reset,
            startup_small_runtime_segments: self.startup_small_runtime_segments,
            startup_small_runtime_cells: self.startup_small_runtime_cells,
            active_read_leases,
            read_release_inline_calls: self.read_release_inline_calls.load(Ordering::Relaxed),
            direct_mapped_extents: state
                .extents
                .values()
                .filter(|extent| extent.direct_mapped)
                .count(),
            payload_checksum_bytes: self.payload_checksum_bytes.load(Ordering::Relaxed),
            payload_checksum_scans: self.payload_checksum_scans.load(Ordering::Relaxed),
            coherent_acquire_bytes: self.coherent_acquire_bytes.load(Ordering::Relaxed),
            coherent_acquire_ops: self.coherent_acquire_ops.load(Ordering::Relaxed),
            cow_copy_bytes: self.cow_copy_bytes.load(Ordering::Relaxed),
            cow_copy_ops: self.cow_copy_ops.load(Ordering::Relaxed),
            payload_persist_bytes: self.payload_persist_bytes.load(Ordering::Relaxed),
            payload_persist_ops: self.payload_persist_ops.load(Ordering::Relaxed),
            pending_payload_dependencies: pending_payloads.len() as u64,
            pending_payload_bytes: pending_payloads.iter().fold(0u64, |bytes, dependency| {
                bytes.saturating_add(dependency.range_bytes)
            }),
            deferred_payload_persist_batches: self
                .deferred_payload_persist_batches
                .load(Ordering::Relaxed),
            deferred_payload_dependencies_created: self
                .deferred_payload_dependencies_created
                .load(Ordering::Relaxed),
            deferred_payload_dependencies_completed: self
                .deferred_payload_dependencies_completed
                .load(Ordering::Relaxed),
            authority_payload_dependencies_completed: self
                .authority_payload_dependencies_completed
                .load(Ordering::Relaxed),
            writer_payload_dependencies_completed: self
                .writer_payload_dependencies_completed
                .load(Ordering::Relaxed),
            authority_coherent_acquire_jobs: self
                .authority_coherent_acquire_jobs
                .load(Ordering::Relaxed),
            authority_coherent_acquire_ranges: self
                .authority_coherent_acquire_ranges
                .load(Ordering::Relaxed),
            authority_coherent_acquire_bytes: self
                .authority_coherent_acquire_bytes
                .load(Ordering::Relaxed),
            authority_coherent_acquire_ns: self
                .authority_coherent_acquire_ns
                .load(Ordering::Relaxed),
            authority_payload_persist_jobs: self
                .authority_payload_persist_jobs
                .load(Ordering::Relaxed),
            authority_payload_persist_ranges: self
                .authority_payload_persist_ranges
                .load(Ordering::Relaxed),
            authority_payload_persist_bytes: self
                .authority_payload_persist_bytes
                .load(Ordering::Relaxed),
            authority_payload_persist_ns: self.authority_payload_persist_ns.load(Ordering::Relaxed),
            host_persist_receipts_accepted: self
                .host_persist_receipts_accepted
                .load(Ordering::Relaxed),
            host_persist_receipts_duplicate: self
                .host_persist_receipts_duplicate
                .load(Ordering::Relaxed),
            host_persist_receipts_rejected: self
                .host_persist_receipts_rejected
                .load(Ordering::Relaxed),
            writer_persisted_direct_items: self
                .writer_persisted_direct_items
                .load(Ordering::Relaxed),
            writer_persisted_direct_bytes: self
                .writer_persisted_direct_bytes
                .load(Ordering::Relaxed),
            direct_write_commit_groups: self.direct_write_commit_groups.load(Ordering::Relaxed),
            direct_write_commit_items: self.direct_write_commit_items.load(Ordering::Relaxed),
            direct_write_merged_ranges: self.direct_write_merged_ranges.load(Ordering::Relaxed),
            direct_write_merged_items: self.direct_write_merged_items.load(Ordering::Relaxed),
            direct_write_merged_dirty_bytes: self
                .direct_write_merged_dirty_bytes
                .load(Ordering::Relaxed),
            direct_write_prepare_ns: self.direct_write_prepare_ns.load(Ordering::Relaxed),
            direct_write_state_lock_wait_ns: self
                .direct_write_state_lock_wait_ns
                .load(Ordering::Relaxed),
            direct_write_overlap_check_ns: self
                .direct_write_overlap_check_ns
                .load(Ordering::Relaxed),
            direct_write_materialize_ns: self.direct_write_materialize_ns.load(Ordering::Relaxed),
            direct_write_payload_persist_ns: self
                .direct_write_payload_persist_ns
                .load(Ordering::Relaxed),
            direct_write_state_build_ns: self.direct_write_state_build_ns.load(Ordering::Relaxed),
            direct_write_state_persist_ns: self
                .direct_write_state_persist_ns
                .load(Ordering::Relaxed),
            direct_write_publish_ns: self.direct_write_publish_ns.load(Ordering::Relaxed),
            direct_write_trace_ns: self.direct_write_trace_ns.load(Ordering::Relaxed),
            direct_write_total_ns: self.direct_write_total_ns.load(Ordering::Relaxed),
            arena_acquire_calls: self.arena_acquire_calls.load(Ordering::Relaxed),
            arena_acquire_slots: self.arena_acquire_slots.load(Ordering::Relaxed),
            arena_acquire_lock_wait_ns: self.arena_acquire_lock_wait_ns.load(Ordering::Relaxed),
            arena_acquire_state_clone_ns: self.arena_acquire_state_clone_ns.load(Ordering::Relaxed),
            arena_acquire_allocation_plan_ns: self
                .arena_acquire_allocation_plan_ns
                .load(Ordering::Relaxed),
            arena_acquire_backend_reserve_ns: self
                .arena_acquire_backend_reserve_ns
                .load(Ordering::Relaxed),
            arena_acquire_state_build_ns: self.arena_acquire_state_build_ns.load(Ordering::Relaxed),
            arena_acquire_state_validate_ns: self
                .arena_acquire_state_validate_ns
                .load(Ordering::Relaxed),
            arena_acquire_grant_install_ns: self
                .arena_acquire_grant_install_ns
                .load(Ordering::Relaxed),
            arena_acquire_state_persist_ns: self
                .arena_acquire_state_persist_ns
                .load(Ordering::Relaxed),
            arena_acquire_trace_ns: self.arena_acquire_trace_ns.load(Ordering::Relaxed),
            arena_acquire_total_ns: self.arena_acquire_total_ns.load(Ordering::Relaxed),
            small_segment_claims: self.small_segment_claims.load(Ordering::Relaxed),
            small_segment_claim_persist_ns: self
                .small_segment_claim_persist_ns
                .load(Ordering::Relaxed),
            small_cell_grants: self.small_cell_grants.load(Ordering::Relaxed),
            small_cell_commits: self.small_cell_commits.load(Ordering::Relaxed),
            small_cell_payload_bytes: self.small_cell_payload_bytes.load(Ordering::Relaxed),
            small_cell_payload_persist_bytes: self
                .small_cell_payload_persist_bytes
                .load(Ordering::Relaxed),
            small_cell_allocator_persist_barriers: self
                .small_cell_allocator_persist_barriers
                .load(Ordering::Relaxed),
            legacy_small_arena_reserve_calls: self
                .legacy_small_arena_reserve_calls
                .load(Ordering::Relaxed),
            legacy_small_arena_reserve_ns: self
                .legacy_small_arena_reserve_ns
                .load(Ordering::Relaxed),
            state_log_appends: self.state_log_appends.load(Ordering::Relaxed),
            state_log_bytes: self.state_log_bytes.load(Ordering::Relaxed),
            state_log_barriers: self.state_log_barriers.load(Ordering::Relaxed),
            clean_owner_history_compactions: self
                .clean_owner_history_compactions
                .load(Ordering::Relaxed),
            clean_owner_operations_pruned: self
                .clean_owner_operations_pruned
                .load(Ordering::Relaxed),
            state_log_lock_wait_ns: self.state_log_lock_wait_ns.load(Ordering::Relaxed),
            state_log_delta_ns: self.state_log_delta_ns.load(Ordering::Relaxed),
            state_log_encode_ns: self.state_log_encode_ns.load(Ordering::Relaxed),
            state_log_metadata_ns: self.state_log_metadata_ns.load(Ordering::Relaxed),
            state_log_write_ns: self.state_log_write_ns.load(Ordering::Relaxed),
            state_log_fsync_ns: self.state_log_fsync_ns.load(Ordering::Relaxed),
            deferred_state_capture_lock_wait_ns: self
                .deferred_state_capture_lock_wait_ns
                .load(Ordering::Relaxed),
            deferred_state_delta_capture_ns: self
                .deferred_state_delta_capture_ns
                .load(Ordering::Relaxed),
            deferred_state_clone_ns: self.deferred_state_clone_ns.load(Ordering::Relaxed),
            deferred_state_dependency_close_ns: self
                .deferred_state_dependency_close_ns
                .load(Ordering::Relaxed),
            deferred_state_receipt_wait_ns: self
                .deferred_state_receipt_wait_ns
                .load(Ordering::Relaxed),
            deferred_state_append_ns: self.deferred_state_append_ns.load(Ordering::Relaxed),
            deferred_state_not_ready_cuts: self
                .deferred_state_not_ready_cuts
                .load(Ordering::Relaxed),
            deferred_state_resumed_cuts: self.deferred_state_resumed_cuts.load(Ordering::Relaxed),
            metadata_wal_persist_barriers: 0,
            metadata_wal_persist_records: 0,
            metadata_wal_persist_bytes: 0,
            metadata_wal_persist_ns: 0,
            metadata_wal_deferred_appends: 0,
            metadata_wal_deferred_records: 0,
            metadata_wal_deferred_bytes: 0,
            metadata_wal_pending_records: 0,
            metadata_wal_durable_lsn: 0,
            provider_persist_barriers: provider.barriers,
            provider_persist_bytes: provider.bytes,
            provider_persist_ns: provider.persist_ns,
            provider_payload_barriers: provider.payload_barriers,
            provider_payload_bytes: provider.payload_bytes,
            provider_allocator_barriers: provider.allocator_barriers,
            provider_allocator_bytes: provider.allocator_bytes,
            state_checkpoints: self.state_checkpoints.load(Ordering::Relaxed),
            foreground_checkpoint_waits: self.foreground_checkpoint_waits.load(Ordering::Relaxed),
            foreground_checkpoint_wait_ns: self
                .foreground_checkpoint_wait_ns
                .load(Ordering::Relaxed),
            state_deferred_updates: self.state_deferred_updates.load(Ordering::Relaxed),
            state_validation_ops: self.state_validation_ops.load(Ordering::Relaxed),
            state_validation_ns: self.state_validation_ns.load(Ordering::Relaxed),
            trace_events: self.trace.event_count(),
            trace_barriers: self.trace.barrier_count(),
            trace_durable: self.trace.durable,
            visibility_durability: LifecycleVisibilityDurabilityAudit::default(),
            direct_metadata: DirectMetadataAudit::default(),
        })
    }

    pub fn audit_extent_states_page(
        &self,
        after_extent_id: Option<u64>,
        limit: u32,
    ) -> Result<LifecycleAuditExtentStatesPage, Error> {
        if limit == 0 || limit > LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS {
            return Err(Error::Invalid);
        }
        let state = self.lock_state()?;
        let lower = after_extent_id.map_or(Bound::Unbounded, Bound::Excluded);
        let mut entries = state
            .extents
            .entries
            .range((lower, Bound::Unbounded))
            .take(limit as usize + 1)
            .map(|(extent_id, extent)| (*extent_id, extent.state))
            .collect::<Vec<_>>();
        let has_more = entries.len() > limit as usize;
        entries.truncate(limit as usize);
        let next_after_extent_id = if has_more {
            Some(entries.last().ok_or(Error::Io)?.0)
        } else {
            None
        };
        Ok(LifecycleAuditExtentStatesPage {
            audit_snapshot_id: 0,
            server_epoch: state.server_epoch,
            layout_epoch: state.layout_epoch,
            namespace_epoch: state.namespace_epoch,
            metadata_lsn: state.metadata_lsn,
            total_extent_states: state.extents.len(),
            extent_states: entries.into_iter().collect(),
            next_after_extent_id,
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
        for (file_id, range_length) in state.derived_range_lengths()? {
            let Some(file) = state.files.get(&file_id) else {
                return Err(Error::Io);
            };
            if file.range_length != range_length {
                return Err(Error::Io);
            }
        }
        let candidates: Vec<&ExtentRecord> = state
            .extents
            .values()
            .filter(|extent| extent.state.is_candidate())
            .collect();
        let file_candidates = candidates
            .iter()
            .filter(|extent| extent.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID)
            .count();
        if file_candidates != state.extents.file_candidate_count() {
            return Err(Error::Io);
        }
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
                    if layout.extent_id != *extent_id
                        || layout.generation != extent.generation
                        || layout.physical != extent.physical
                    {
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
                || extent.physical != layout.physical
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
        if !self.trace.enabled() {
            return Ok(());
        }
        let layout_epoch = layout_epoch.unwrap_or_else(|| self.layout_epoch());
        self.trace.emit(LifecycleTraceEvent {
            schema_version: "legofs.lifecycle.v1".to_owned(),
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
            dependency_range_index: 0,
            dependency_range_count: 0,
            dependency_range_bytes: 0,
            dependency_range_set_digest: String::new(),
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
        if !self.trace.enabled() {
            return Ok(());
        }
        self.trace.emit(LifecycleTraceEvent {
            schema_version: "legofs.lifecycle.v1".to_owned(),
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
            dependency_range_index: 0,
            dependency_range_count: 0,
            dependency_range_bytes: 0,
            dependency_range_set_digest: String::new(),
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

    fn operation_matches_request(
        operation: &LifecycleOperationResult,
        request: &LifecycleReserveRequest,
    ) -> bool {
        operation.op_id == request.op_id
            && operation.owner == request.owner
            && operation.file_id == request.file_id
            && operation.range == request.range
    }

    fn operation_is_pending_arena_identity(
        operation: &LifecycleOperationResult,
        arena_lease: LifecycleLease,
        request: &LifecycleReserveRequest,
    ) -> bool {
        request.op_id == arena_lease.op_id
            && arena_lease.file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
            && operation.status == LifecycleOperationStatus::Pending
            && Self::operation_matches_lease(operation, arena_lease)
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
        region_id: FabricRegionId,
        placement: LifecycleMappingPlacement,
    ) -> Result<(), Error> {
        self.direct_grants.lock().map_err(|_| Error::Io)?.insert(
            Self::direct_grant_key(lease),
            LifecycleDirectGrantRecord {
                lease,
                region_id,
                placement,
            },
        );
        Ok(())
    }

    fn direct_grant_placement(
        &self,
        lease: LifecycleLease,
    ) -> Result<Option<LifecycleMappingPlacement>, Error> {
        Ok(self
            .direct_grants
            .lock()
            .map_err(|_| Error::Io)?
            .get(&Self::direct_grant_key(lease))
            .map(|record| record.placement))
    }

    fn direct_grant_mapping(
        &self,
        lease: LifecycleLease,
    ) -> Result<Option<BackendDirectMapping>, Error> {
        Ok(self
            .direct_grant_placement(lease)?
            .map(|placement| BackendDirectMapping {
                offset: placement.mapping_offset,
                length: placement.mapping_length,
            }))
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
        self.payload_checksum_scans.fetch_add(1, Ordering::Relaxed);
        self.payload_checksum_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(fabric_checksum(&data))
    }

    fn acquire_direct_dirty_range(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
    ) -> Result<(), Error> {
        self.acquire_direct_dirty_ranges(&[(lease, dirty_offset, dirty_length)])
    }

    fn acquire_direct_dirty_ranges(
        &self,
        ranges: &[(LifecycleLease, u32, u32)],
    ) -> Result<(), Error> {
        let backend_ranges = ranges
            .iter()
            .map(|(lease, offset, length)| BackendCoherentRange {
                window_id: lease.extent_id,
                block_index: 0,
                offset: *offset as usize,
                length: *length as usize,
            })
            .collect::<Vec<_>>();
        self.backend.acquire_coherent_ranges(&backend_ranges)?;
        self.coherent_acquire_ops
            .fetch_add(ranges.len() as u64, Ordering::Relaxed);
        let bytes = ranges
            .iter()
            .map(|(_, _, length)| u64::from(*length))
            .sum::<u64>();
        self.coherent_acquire_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn read_physical_range(
        &self,
        physical: LifecyclePhysicalRef,
        offset: usize,
        length: usize,
    ) -> Result<Vec<u8>, Error> {
        match physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => {
                let bytes = self
                    .backend
                    .read(window_id, block_index as usize, offset, length);
                (bytes.len() == length).then_some(bytes).ok_or(Error::Io)
            }
            LifecyclePhysicalRef::SmallCell(reference) => self
                .backend
                .read_packed_small_range(reference, offset, length),
        }
    }

    fn write_physical_range(
        &self,
        physical: LifecyclePhysicalRef,
        offset: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        match physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => (self
                .backend
                .write(window_id, block_index as usize, offset, data)
                == data.len())
            .then_some(())
            .ok_or(Error::Io),
            LifecyclePhysicalRef::SmallCell(reference) => self
                .backend
                .write_packed_small_range(reference, offset, data),
        }
    }

    fn copy_physical_range(
        &self,
        source: LifecyclePhysicalRef,
        source_offset: usize,
        destination: LifecyclePhysicalRef,
        destination_offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        if length == 0 {
            return Err(Error::Invalid);
        }
        match (source, destination) {
            (
                LifecyclePhysicalRef::LegacyWindow {
                    window_id: source_window,
                    block_index: source_block,
                },
                LifecyclePhysicalRef::LegacyWindow {
                    window_id: destination_window,
                    block_index: destination_block,
                },
            ) => self.backend.copy_range(
                source_window,
                source_block as usize,
                source_offset,
                destination_window,
                destination_block as usize,
                destination_offset,
                length,
            ),
            _ => {
                let bytes = self.read_physical_range(source, source_offset, length)?;
                self.write_physical_range(destination, destination_offset, &bytes)
            }
        }
    }

    fn zero_physical_range(
        &self,
        physical: LifecyclePhysicalRef,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        match physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => self
                .backend
                .zero_range(window_id, block_index as usize, offset, length),
            LifecyclePhysicalRef::SmallCell(reference) => self
                .backend
                .zero_packed_small_range(reference, offset, length),
        }
    }

    fn mapping_placement_for(
        &self,
        physical: LifecyclePhysicalRef,
        data_length: u32,
    ) -> Result<LifecycleMappingPlacement, Error> {
        let (mapping, data_offset) = match physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => (
                self.backend
                    .direct_mapping(window_id, block_index as usize)
                    .ok_or(Error::NotSupported)?,
                0,
            ),
            LifecyclePhysicalRef::SmallCell(reference) => (
                self.backend
                    .packed_small_segment_mapping(reference)
                    .ok_or(Error::NotSupported)?,
                reference
                    .cell_index
                    .checked_mul(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
                    .ok_or(Error::Invalid)?,
            ),
        };
        let placement = LifecycleMappingPlacement {
            mapping_offset: mapping.offset,
            mapping_length: mapping.length,
            data_offset,
            data_length,
            physical,
        };
        placement.validate(self.backend.map_alignment(), self.backend.device_size())?;
        Ok(placement)
    }

    fn publication_mapping_for(
        &self,
        extent_id: u64,
        physical: LifecyclePhysicalRef,
    ) -> Option<crate::backend::BackendPublicationMapping> {
        match physical {
            LifecyclePhysicalRef::LegacyWindow { .. } => {
                self.backend.lifecycle_publication_mapping(extent_id)
            }
            LifecyclePhysicalRef::SmallCell(reference) => {
                self.backend.packed_small_publication_mapping(reference)
            }
        }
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
        self.reserve_with_barrier(request, true)
    }

    fn reserve_with_barrier(
        &self,
        request: LifecycleReserveRequest,
        durable_success: bool,
    ) -> Result<LifecycleOperationResult, Error> {
        if request.op_id == 0 || request.owner == 0 || request.file_id == 0 {
            return Err(Error::Invalid);
        }
        request.range.validate()?;
        if !request
            .range
            .start
            .is_multiple_of(u64::from(request.range.length))
        {
            return Err(Error::Invalid);
        }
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
            self.persist_locked(&mut state)?;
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

        let established_range_length = match state.files.get(&request.file_id) {
            Some(file) if file.exists => file.range_length,
            _ => {
                let result = Self::terminal_without_extent(
                    &request,
                    LifecycleOperationStatus::NotFound,
                    state.layout_epoch,
                    "file_not_found",
                );
                state.operations.insert(request.op_id, result.clone());
                self.persist_locked(&mut state)?;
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
        };
        if established_range_length != 0 && established_range_length != request.range.length {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Conflict,
                state.layout_epoch,
                "range_granularity_conflict",
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&mut state)?;
            drop(state);
            self.emit_anchor_with_owner(
                request.owner,
                request.op_id,
                request.file_id,
                request.range,
                "reserve_rejected",
                "range_granularity",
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
        let precondition_error = match request.precondition {
            LifecycleWritePrecondition::CurrentRange => None,
            LifecycleWritePrecondition::LayoutEpoch(expected) if expected != state.layout_epoch => {
                Some("layout_epoch_mismatch")
            }
            LifecycleWritePrecondition::RangeGeneration(expected)
                if expected != range_generation =>
            {
                Some("range_generation_mismatch")
            }
            LifecycleWritePrecondition::LayoutEpoch(_)
            | LifecycleWritePrecondition::RangeGeneration(_) => None,
        };
        if let Some(error) = precondition_error {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Stale,
                state.layout_epoch,
                error,
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&mut state)?;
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
        let candidate_conflict = state.has_file_candidate_overlap(request.file_id, request.range);
        // The lifecycle protocol supports exact-range replacement only. An
        // incompatible overlap with an already-published key must be rejected
        // rather than creating two simultaneously visible interpretations.
        let published_range_conflict =
            state.has_incompatible_layout_overlap(request.file_id, request.range);
        if candidate_conflict || published_range_conflict {
            let result = Self::terminal_without_extent(
                &request,
                LifecycleOperationStatus::Conflict,
                state.layout_epoch,
                "range_conflict",
            );
            state.operations.insert(request.op_id, result.clone());
            self.persist_locked(&mut state)?;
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
                Some(max_extents) if state.extents.legacy_window_count() >= max_extents
            )
        {
            return Err(Error::NoSpace);
        }
        let old_extent =
            state.extents.get(&extent_id).cloned().unwrap_or_else(|| {
                ExtentRecord::free(0, 0, LifecyclePhysicalRef::legacy(extent_id))
            });
        if old_extent.state != ExtentLifecycleState::Free || !old_extent.fenced {
            return Err(Error::Io);
        }
        let reusing = state.reusable.contains(&extent_id);

        let before_record_fault = self.arm_failpoint(
            &mut state,
            request.op_id,
            LifecycleFailpoint::AfterAllocateBeforeReserveRecord,
            request.failpoint.as_ref(),
        )?;
        self.backend
            .reserve_block(extent_id, 0, 0, request.range.length as usize)?;
        if reusing {
            // The backend may enlarge a retained free allocation before the
            // reserve record (or an injected EIO). Keep its derived size class
            // current even when no new lifecycle lease is issued.
            let class = Self::arena_reuse_class(self.backend.as_ref(), extent_id);
            self.reusable_arena
                .lock()
                .map_err(|_| Error::Io)?
                .update(extent_id, class);
            // Auto-recycled backend slots deliberately retain their physical
            // allocation. Clear the complete new semantic range before any
            // direct grant or Blob update can observe it. Durability is not
            // needed until the candidate payload persist step because this
            // generation is still unpublished.
            let zeros = vec![0u8; request.range.length as usize];
            if self.backend.write(extent_id, 0, 0, &zeros) != zeros.len() {
                return Err(Error::Io);
            }
        }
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
            physical: LifecyclePhysicalRef::legacy(extent_id),
        };
        self.remove_reusable_locked(&mut state, extent_id)?;
        if extent_id == state.next_extent_id {
            state.next_extent_id = state.next_extent_id.checked_add(1).ok_or(Error::NoSpace)?;
        }
        if request.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID {
            let file = state
                .files
                .get_mut(&request.file_id)
                .ok_or(Error::NotFound)?;
            if file.range_length == 0 {
                file.range_length = request.range.length;
            } else if file.range_length != request.range.length {
                return Err(Error::Io);
            }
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
        self.persist_locked_with_barrier(&mut state, durable_success)?;
        let after_reserve_fault = self.arm_failpoint(
            &mut state,
            request.op_id,
            LifecycleFailpoint::AfterReserve,
            request.failpoint.as_ref(),
        )?;
        let mut active_candidate_op_ids: Vec<u64> = if self.trace.enabled() {
            state
                .extents
                .values()
                .filter(|extent| extent.state.is_candidate() && extent.op_id != 0)
                .map(|extent| extent.op_id)
                .collect()
        } else {
            Vec::new()
        };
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
        self.prepare_with_barrier(lease, failpoint, true)
    }

    fn prepare_with_barrier(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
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

        if let Some(base_layout) = state.layouts.get(&(lease.file_id, lease.range)).cloned() {
            // Logical extent ids are not physical window ids for layout-v7
            // packed cells.  Every COW source and destination must dispatch
            // through its durable physical reference so generic operations
            // such as partial truncate work across layout generations.
            let base =
                self.read_physical_range(base_layout.physical, 0, lease.range.length as usize)?;
            self.write_physical_range(old.physical, 0, &base)?;
            self.cow_copy_ops.fetch_add(1, Ordering::Relaxed);
            self.cow_copy_bytes
                .fetch_add(base.len() as u64, Ordering::Relaxed);
        }

        let mut new = old.clone();
        new.state = ExtentLifecycleState::Prepared;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked_with_barrier(&mut state, durable_success)?;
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
        self.direct_grant_with_barrier(lease, region_id, true)
    }

    fn direct_grant_with_barrier(
        &self,
        lease: LifecycleLease,
        region_id: FabricRegionId,
        durable_success: bool,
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
        self.persist_locked_with_barrier(&mut state, durable_success)?;
        let placement = LifecycleMappingPlacement {
            mapping_offset: mapping.offset,
            mapping_length: mapping.length,
            data_offset: 0,
            data_length: lease.range.length,
            physical: extent.physical,
        };
        self.remember_direct_grant(lease, region_id, placement)?;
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
            data_offset: 0,
            physical: extent.physical,
        })
    }

    fn fail_ungranted_direct_prepare(
        &self,
        op_id: u64,
        reason: &str,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut state = self.lock_state()?;
        let operation = state
            .operations
            .get(&op_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        if operation.status.is_terminal() {
            return Ok(operation);
        }
        let old = state
            .extents
            .get(&operation.extent_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        let mut quarantined = old.clone();
        quarantined.state = ExtentLifecycleState::Quarantined;
        quarantined.live_lease = false;
        quarantined.published = false;
        // This helper runs only before a grant has been returned to the RPC
        // client, so no remote writable mapping can exist.
        quarantined.direct_mapped = false;
        quarantined.fenced = true;
        state
            .extents
            .insert(operation.extent_id, quarantined.clone());
        let result = state.operations.get_mut(&op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Eio;
        result.error = reason.to_owned();
        let result = result.clone();
        self.persist_locked(&mut state)?;
        self.forget_direct_grant(result.lease().ok_or(Error::Io)?)?;
        drop(state);
        self.emit_transition(
            "direct_prepare_failure",
            &old,
            &quarantined,
            operation.extent_id,
            "before_grant_reply",
            LifecycleOperationStatus::Eio,
            reason,
            None,
        )?;
        Ok(result)
    }

    fn fail_direct_finish(
        &self,
        lease: LifecycleLease,
        reason: &str,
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
        if !Self::candidate_matches(&old, lease) {
            return Err(Error::Invalid);
        }
        let mut quarantined = old.clone();
        quarantined.state = ExtentLifecycleState::Quarantined;
        quarantined.live_lease = false;
        quarantined.published = false;
        // A remote mapping was issued. Failed ownership acquisition cannot be
        // promoted into a reuse proof, even though the client reported unmap.
        quarantined.fenced = false;
        state.extents.insert(lease.extent_id, quarantined.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Eio;
        result.error = reason.to_owned();
        let result = result.clone();
        self.persist_locked(&mut state)?;
        self.forget_direct_grant(lease)?;
        drop(state);
        self.emit_transition(
            "direct_finish_failure",
            &old,
            &quarantined,
            lease.extent_id,
            "after_grant",
            LifecycleOperationStatus::Eio,
            reason,
            None,
        )?;
        Ok(result)
    }

    /// Production direct-write preparation has one externally meaningful
    /// durability point: the candidate is fully prepared and its exact grant
    /// is recoverable before the client can map it. Intermediate reserve and
    /// prepare transitions remain in memory and the grant transition writes
    /// their one complete recovery frame.
    pub fn prepare_direct_write(
        &self,
        request: LifecycleReserveRequest,
        region_id: FabricRegionId,
    ) -> Result<LifecycleDirectPrepareResult, Error> {
        if request.failpoint.is_some() {
            return Err(Error::Invalid);
        }
        let op_id = request.op_id;
        let operation = self.reserve_with_barrier(request, false)?;
        if operation.status.is_terminal() {
            return Ok(LifecycleDirectPrepareResult {
                operation,
                grant: None,
            });
        }
        let lease = operation.lease().ok_or(Error::Io)?;
        let operation = match self.prepare_with_barrier(lease, None, false) {
            Ok(operation) => operation,
            Err(_) => {
                let operation = self
                    .fail_ungranted_direct_prepare(op_id, "direct_prepare_initialization_failed")?;
                return Ok(LifecycleDirectPrepareResult {
                    operation,
                    grant: None,
                });
            }
        };
        if operation.status.is_terminal() {
            return Ok(LifecycleDirectPrepareResult {
                operation,
                grant: None,
            });
        }
        match self.direct_grant(lease, region_id) {
            Ok(grant) => Ok(LifecycleDirectPrepareResult {
                operation,
                grant: Some(grant),
            }),
            Err(_) => {
                let operation = self.fail_ungranted_direct_prepare(op_id, "direct_grant_failed")?;
                Ok(LifecycleDirectPrepareResult {
                    operation,
                    grant: None,
                })
            }
        }
    }

    /// Reserve an owner-private pool of same-sized final DAX extents with one
    /// lifecycle durability cut. Slot contents are private and undefined; the
    /// trusted client initializes the complete semantic extent before first
    /// commit. Avoiding eager zeroing means a refill does work only for slots
    /// the client actually consumes. A later commit rebinds one slot to a file
    /// range, so the write syscall needs no per-range prepare/grant RPC.
    pub fn acquire_direct_write_arena(
        &self,
        owner: u64,
        count: u32,
        slot_length: u32,
        region_id: FabricRegionId,
    ) -> Result<Vec<LifecycleDirectGrant>, Error> {
        self.acquire_direct_write_arena_with_persistence(
            owner,
            count,
            slot_length,
            region_id,
            ArenaGrantPersistence::CompleteLifecyclePrefix,
        )
    }

    /// Reserve a crash-recoverable private arena without joining unrelated
    /// V-only file publications. This is the V-before-D serving entry point:
    /// the selective grant cut is durable before the mapping escapes, while
    /// the authority's file D prefix advances only after payload dependency
    /// closure.
    pub fn acquire_direct_write_arena_independent(
        &self,
        owner: u64,
        count: u32,
        slot_length: u32,
        region_id: FabricRegionId,
    ) -> Result<Vec<LifecycleDirectGrant>, Error> {
        self.acquire_direct_write_arena_with_persistence(
            owner,
            count,
            slot_length,
            region_id,
            ArenaGrantPersistence::DependencyIndependent,
        )
    }

    fn acquire_direct_write_arena_with_persistence(
        &self,
        owner: u64,
        count: u32,
        slot_length: u32,
        region_id: FabricRegionId,
        grant_persistence: ArenaGrantPersistence,
    ) -> Result<Vec<LifecycleDirectGrant>, Error> {
        let total_started = Instant::now();
        if owner == 0
            || count == 0
            || count > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS
            || !lifecycle_direct_arena_slot_length_valid(slot_length)
        {
            return Err(Error::Invalid);
        }
        if slot_length == LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
            && self.backend.packed_small_geometry().is_some()
        {
            return self.acquire_packed_small_write_arena(
                owner,
                count,
                slot_length,
                region_id,
                total_started,
                grant_persistence,
            );
        }
        let lock_started = Instant::now();
        let mut state = self.lock_state()?;
        let lock_wait_ns = lock_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        match state.files.get(&LIFECYCLE_DIRECT_ARENA_FILE_ID) {
            Some(file) if file.exists && file.name == LIFECYCLE_DIRECT_ARENA_FILE_NAME => {}
            Some(_) => return Err(Error::Io),
            None => {}
        }
        // Build the exact grant patch before changing live state. Release
        // builds never copy the historical namespace/layout maps merely to
        // add at most 64 independent arena records. Debug builds reconstruct
        // and validate the prospective state below.
        let allocation_plan_started = Instant::now();
        let first = state.next_operation_id.max(1);
        let next_operation_id = first.checked_add(u64::from(count)).ok_or(Error::NoSpace)?;

        // A DAX mapping is an alignment envelope, not the backend extent's
        // logical capacity.  In particular, a 4 KiB extent can have a 2 MiB
        // mapping on device-dax.  Reusing it as a 16 KiB arena slot would let
        // the first partial generation publish, then make a later COW gap
        // copy fail past the descriptor's 4 KiB `used_len`.  Keep the free
        // pool size-classed by the authoritative backend length.  This also
        // avoids descriptor rewrites and over-sanitizing a larger extent on
        // the arena refill fast path.
        let mut extent_ids = self.reusable_arena_candidates(&state, count, slot_length)?;
        let fresh_count = count as usize - extent_ids.len();
        if matches!(
            self.max_extents,
            Some(max_extents)
                if state
                    .extents
                    .legacy_window_count()
                    .saturating_add(fresh_count)
                    > max_extents
        ) {
            // Diagnose admission exhaustion from the already-held state cut.
            // This walk runs only on failure, never on successful refill.
            let mut classes = BTreeMap::<String, usize>::new();
            for extent in state.extents.values() {
                if !matches!(extent.physical, LifecyclePhysicalRef::LegacyWindow { .. }) {
                    continue;
                }
                let key = format!(
                    "{:?}/bytes={}/mapped={}/lease={}/published={}",
                    extent.state,
                    extent.range.length,
                    extent.direct_mapped,
                    extent.live_lease,
                    extent.published,
                );
                *classes.entry(key).or_default() += 1;
            }
            let pending = self.deferred_retirements.lock().map_err(|_| Error::Io)?;
            eprintln!(
                "LEGOFS_LIFECYCLE_EXTENT_CENSUS classes={:?} retirement_pending={} retirement_front_epoch={:?} completed_layout_epoch={} visible_layout_epoch={} backend_allocated_bytes={} backend_capacity_bytes={}",
                classes, pending.ordered.len(), pending.ordered.front().map(|entry| entry.layout_epoch),
                self.completed_layout_epoch.load(Ordering::Acquire), state.layout_epoch,
                self.backend.allocated_bytes(), self.backend.data_capacity_bytes(),
            );
            eprintln!(
                "LEGOFS_LIFECYCLE_ALLOCATION_EXHAUSTED resource=general-extents limit={:?} retained={} reusable={} requested_slots={} fresh_slots={} slot_bytes={}",
                self.max_extents,
                state.extents.legacy_window_count(),
                state.reusable.len(),
                count,
                fresh_count,
                slot_length,
            );
            return Err(Error::NoSpace);
        }
        let mut next_extent_id = state.next_extent_id.max(1);
        for _ in 0..fresh_count {
            extent_ids.push(next_extent_id);
            next_extent_id = next_extent_id.checked_add(1).ok_or(Error::NoSpace)?;
        }
        let fresh_allocations = extent_ids
            .iter()
            .filter(|extent_id| !state.extents.contains_key(extent_id))
            .map(|extent_id| (*extent_id, slot_length as usize))
            .collect::<Vec<_>>();
        let legacy_small_backend_reserve =
            slot_length == LIFECYCLE_DIRECT_ARENA_SLOT_BYTES && !fresh_allocations.is_empty();
        let allocation_plan_ns = allocation_plan_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let backend_reserve_started = Instant::now();
        self.backend
            .reserve_fresh_windows_batch(&fresh_allocations)
            .map_err(|error| {
                log::warn!(
                    "legofs: arena backend batch allocation failed slots={} length={}: {:?}",
                    fresh_allocations.len(),
                    slot_length,
                    error
                );
                error
            })?;
        let backend_reserve_ns = backend_reserve_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let state_build_started = Instant::now();
        let mut grants = Vec::with_capacity(count as usize);
        let mut placements = Vec::with_capacity(count as usize);
        let mut traces = Vec::with_capacity(count as usize);
        let mut operations = Vec::with_capacity(count as usize);
        for (index, extent_id) in extent_ids.into_iter().enumerate() {
            let op_id = first
                .checked_add(u64::try_from(index).map_err(|_| Error::NoSpace)?)
                .ok_or(Error::NoSpace)?;
            let start = op_id
                .checked_mul(u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES))
                .ok_or(Error::NoSpace)?;
            let range = LogicalRange::new(start, slot_length)?;
            let old = state.extents.get(&extent_id).cloned().unwrap_or_else(|| {
                ExtentRecord::free(0, 0, LifecyclePhysicalRef::legacy(extent_id))
            });
            if old.state != ExtentLifecycleState::Free || !old.fenced {
                return Err(Error::Io);
            }
            let generation = old.generation.saturating_add(1).max(1);
            let lease_epoch = state.server_epoch.max(old.lease_epoch.saturating_add(1));
            let lease = LifecycleLease {
                op_id,
                owner,
                file_id: LIFECYCLE_DIRECT_ARENA_FILE_ID,
                range,
                extent_id,
                extent_generation: generation,
                lease_epoch,
                prepared_layout_epoch: state.layout_epoch,
            };
            let mapping = self
                .backend
                .direct_mapping(extent_id, 0)
                .ok_or(Error::NotSupported)?;
            if self.backend.block_len(extent_id, 0) != slot_length as usize
                || mapping.length < u64::from(range.length)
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
            let reserved = ExtentRecord {
                state: ExtentLifecycleState::Reserved,
                generation,
                owner,
                lease_epoch,
                file_id: LIFECYCLE_DIRECT_ARENA_FILE_ID,
                range,
                op_id,
                committed: false,
                persisted: false,
                published: false,
                live_lease: true,
                fenced: false,
                direct_mapped: false,
                checksum: 0,
                physical: old.physical,
            };
            let mut prepared = reserved.clone();
            prepared.state = ExtentLifecycleState::Prepared;
            let mut granted = prepared.clone();
            granted.direct_mapped = true;
            operations.push((
                op_id,
                LifecycleOperationResult {
                    op_id,
                    owner,
                    file_id: LIFECYCLE_DIRECT_ARENA_FILE_ID,
                    range,
                    extent_id,
                    extent_generation: generation,
                    lease_epoch,
                    layout_epoch: state.layout_epoch,
                    status: LifecycleOperationStatus::Pending,
                    checksum: 0,
                    error: String::new(),
                },
            ));
            let physical = old.physical;
            placements.push((
                lease,
                LifecycleMappingPlacement {
                    mapping_offset: mapping.offset,
                    mapping_length: mapping.length,
                    data_offset: 0,
                    data_length: range.length,
                    physical,
                },
            ));
            traces.push((extent_id, old, reserved, prepared, granted));
            grants.push(LifecycleDirectGrant {
                lease,
                region_id,
                mapping_offset: mapping.offset,
                mapping_length: mapping.length,
                data_length: range.length,
                data_offset: 0,
                physical,
            });
        }
        let state_build_ns = state_build_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let apply_patch = |target: &mut LifecycleDurableState| {
            target
                .files
                .entry(LIFECYCLE_DIRECT_ARENA_FILE_ID)
                .or_insert_with(|| FileRecord {
                    name: LIFECYCLE_DIRECT_ARENA_FILE_NAME.to_owned(),
                    exists: true,
                    attributes: None,
                    range_length: 0,
                });
            target.next_operation_id = next_operation_id;
            target.next_extent_id = next_extent_id;
            for (extent_id, _, _, _, granted) in &traces {
                target.reusable.remove(extent_id);
                target.extents.insert(*extent_id, granted.clone());
            }
            for (op_id, operation) in &operations {
                target.operations.insert(*op_id, operation.clone());
            }
        };

        #[cfg(debug_assertions)]
        let clone_started = Instant::now();
        #[cfg(debug_assertions)]
        let mut staged = state.clone();
        #[cfg(debug_assertions)]
        let state_clone_ns = clone_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        #[cfg(not(debug_assertions))]
        let state_clone_ns = 0;
        let state_validate_started = Instant::now();
        #[cfg(debug_assertions)]
        {
            apply_patch(&mut staged);
            Self::validate_state(&staged).map_err(|error| {
                log::warn!(
                    "legofs: arena staged-state validation failed count={} length={}: {:?}",
                    count,
                    slot_length,
                    error
                );
                error
            })?;
        }
        let state_validate_ns = state_validate_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let grant_install_started = Instant::now();
        let mut direct_grants = self.direct_grants.lock().map_err(|_| Error::Io)?;
        apply_patch(&mut state);
        // Do not mutate the runtime index when applying a debug/staged patch.
        // Only the accepted live transition removes these retained allocations.
        {
            let mut index = self.reusable_arena.lock().map_err(|_| Error::Io)?;
            for (extent_id, _, _, _, _) in &traces {
                index.remove(*extent_id);
            }
        }
        {
            for &(lease, placement) in &placements {
                direct_grants.insert(
                    Self::direct_grant_key(lease),
                    LifecycleDirectGrantRecord {
                        lease,
                        region_id,
                        placement,
                    },
                );
            }
        }
        drop(direct_grants);
        let grant_install_ns = grant_install_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let state_persist_started = Instant::now();
        let grant_extent_ids = traces
            .iter()
            .map(|(extent_id, ..)| *extent_id)
            .collect::<Vec<_>>();
        let persisted = match grant_persistence {
            ArenaGrantPersistence::CompleteLifecyclePrefix => self.persist_locked(&mut state),
            ArenaGrantPersistence::DependencyIndependent => self
                .persist_dependency_independent_arena_grant_locked(&state, &grant_extent_ids, &[]),
        };
        persisted.map_err(|error| {
            log::warn!(
                "legofs: arena lifecycle persistence failed count={} length={}: {:?}",
                count,
                slot_length,
                error
            );
            error
        })?;
        let state_persist_ns = state_persist_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        drop(state);
        let trace_started = Instant::now();
        for (extent_id, old, reserved, prepared, granted) in traces {
            self.emit_transition(
                "reserve",
                &old,
                &reserved,
                extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            self.emit_transition(
                "prepare",
                &reserved,
                &prepared,
                extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            self.emit_transition(
                "grant_direct",
                &prepared,
                &granted,
                extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
        }
        let trace_ns = trace_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let total_ns = total_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.arena_acquire_calls.fetch_add(1, Ordering::Relaxed);
        self.arena_acquire_slots
            .fetch_add(u64::from(count), Ordering::Relaxed);
        self.arena_acquire_lock_wait_ns
            .fetch_add(lock_wait_ns, Ordering::Relaxed);
        self.arena_acquire_state_clone_ns
            .fetch_add(state_clone_ns, Ordering::Relaxed);
        self.arena_acquire_allocation_plan_ns
            .fetch_add(allocation_plan_ns, Ordering::Relaxed);
        self.arena_acquire_backend_reserve_ns
            .fetch_add(backend_reserve_ns, Ordering::Relaxed);
        self.arena_acquire_state_build_ns
            .fetch_add(state_build_ns, Ordering::Relaxed);
        self.arena_acquire_state_validate_ns
            .fetch_add(state_validate_ns, Ordering::Relaxed);
        self.arena_acquire_grant_install_ns
            .fetch_add(grant_install_ns, Ordering::Relaxed);
        self.arena_acquire_state_persist_ns
            .fetch_add(state_persist_ns, Ordering::Relaxed);
        self.arena_acquire_trace_ns
            .fetch_add(trace_ns, Ordering::Relaxed);
        self.arena_acquire_total_ns
            .fetch_add(total_ns, Ordering::Relaxed);
        if legacy_small_backend_reserve {
            self.legacy_small_arena_reserve_calls
                .fetch_add(1, Ordering::Relaxed);
            self.legacy_small_arena_reserve_ns
                .fetch_add(backend_reserve_ns, Ordering::Relaxed);
        }
        Ok(grants)
    }

    fn acquire_packed_small_write_arena(
        &self,
        owner: u64,
        count: u32,
        slot_length: u32,
        region_id: FabricRegionId,
        total_started: Instant,
        grant_persistence: ArenaGrantPersistence,
    ) -> Result<Vec<LifecycleDirectGrant>, Error> {
        let lock_started = Instant::now();
        let mut state = self.lock_state()?;
        let mut pool_guard = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
        let lock_wait_ns = lock_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let clone_started = Instant::now();
        let mut staged_pool = pool_guard
            .as_mut()
            .ok_or(Error::NotSupported)?
            .allocation_transaction();
        let state_clone_ns = clone_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let allocator_barriers_before = self.backend.persist_stats().allocator_barriers;

        let first_op = state.next_operation_id.max(1);
        let first_extent = state.next_extent_id.max(1);
        state.next_operation_id = first_op
            .checked_add(u64::from(count))
            .ok_or(Error::NoSpace)?;
        state.next_extent_id = first_extent
            .checked_add(u64::from(count))
            .ok_or(Error::NoSpace)?;

        let allocation_started = Instant::now();
        let mut claims = BTreeSet::new();
        let mut segment_updates = BTreeMap::new();
        let mut touched_segments = BTreeSet::new();
        let mut grants = Vec::with_capacity(count as usize);
        let mut placements = Vec::with_capacity(count as usize);
        for index in 0..count {
            let cell = staged_pool.allocate(owner).map_err(|error| match error {
                SmallSegmentError::NoSpace => Error::NoSpace,
                _ => Error::Io,
            })?;
            let op_id = first_op
                .checked_add(u64::from(index))
                .ok_or(Error::NoSpace)?;
            let extent_id = first_extent
                .checked_add(u64::from(index))
                .ok_or(Error::NoSpace)?;
            let start = op_id
                .checked_mul(u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES))
                .ok_or(Error::NoSpace)?;
            let range = LogicalRange::new(start, slot_length)?;
            let lease = LifecycleLease {
                op_id,
                owner,
                file_id: LIFECYCLE_DIRECT_ARENA_FILE_ID,
                range,
                extent_id,
                extent_generation: cell.reference.cell_generation,
                lease_epoch: state.server_epoch,
                prepared_layout_epoch: state.layout_epoch,
            };
            let mapping = self
                .backend
                .packed_small_segment_mapping(cell.reference)
                .ok_or(Error::Io)?;
            let data_offset = cell
                .reference
                .cell_index
                .checked_mul(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
                .ok_or(Error::NoSpace)?;
            let placement = LifecycleMappingPlacement {
                mapping_offset: mapping.offset,
                mapping_length: mapping.length,
                data_offset,
                data_length: slot_length,
                physical: LifecyclePhysicalRef::SmallCell(cell.reference),
            };
            placement.validate(self.backend.map_alignment(), self.backend.device_size())?;
            if let Some(claim) = cell.claim {
                if !claims.insert(claim.segment_id)
                    || state.small_segments.contains_key(&claim.segment_id)
                {
                    return Err(Error::Io);
                }
                segment_updates.insert(
                    claim.segment_id,
                    DurableSmallSegmentRecord {
                        generation: claim.segment_generation,
                        owner: claim.owner,
                        state: SmallSegmentState::ActiveAppend,
                    },
                );
            }
            touched_segments.insert(cell.reference.segment_id);
            placements.push((lease, placement));
            grants.push(LifecycleDirectGrant {
                lease,
                region_id,
                mapping_offset: placement.mapping_offset,
                mapping_length: placement.mapping_length,
                data_length: placement.data_length,
                data_offset: placement.data_offset,
                physical: placement.physical,
            });
        }
        for segment_id in touched_segments {
            let runtime_state = staged_pool.segment_state(segment_id).ok_or(Error::Io)?;
            if !segment_updates.contains_key(&segment_id) {
                segment_updates.insert(
                    segment_id,
                    state
                        .small_segments
                        .get(&segment_id)
                        .cloned()
                        .ok_or(Error::Io)?,
                );
            }
            let durable = segment_updates.get_mut(&segment_id).ok_or(Error::Io)?;
            if durable.owner != owner {
                return Err(Error::Io);
            }
            durable.state = runtime_state;
        }
        let allocation_ns = allocation_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;

        // Cut completion also advances packed payload states. Do not hold
        // this lock while waiting for durability_cut. Commit only the touched
        // segments after every allocation validates. State remains locked, so no new
        // allocation/mapping can escape before grant persistence succeeds.
        staged_pool.commit();
        for (segment_id, durable) in segment_updates {
            state.small_segments.insert(segment_id, durable);
        }
        drop(pool_guard);
        let persist_started = Instant::now();
        if !claims.is_empty() {
            // One recovery-authority cut makes each newly claimed segment
            // discoverable before any cell mapping can escape. Grants inside
            // an existing active segment require no allocator persistence.
            match grant_persistence {
                ArenaGrantPersistence::CompleteLifecyclePrefix => {
                    self.persist_locked(&mut state)?
                }
                ArenaGrantPersistence::DependencyIndependent => {
                    let segment_ids = claims.iter().copied().collect::<Vec<_>>();
                    self.persist_dependency_independent_arena_grant_locked(
                        &state,
                        &[],
                        &segment_ids,
                    )?;
                }
            }
        }
        let persist_ns = persist_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let grant_install_started = Instant::now();
        {
            let mut direct_grants = self.direct_grants.lock().map_err(|_| Error::Io)?;
            for (lease, placement) in placements {
                direct_grants.insert(
                    Self::direct_grant_key(lease),
                    LifecycleDirectGrantRecord {
                        lease,
                        region_id,
                        placement,
                    },
                );
            }
        }
        let grant_install_ns = grant_install_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        drop(state);
        if self.trace.enabled() {
            for grant in &grants {
                let lease = grant.lease;
                let before =
                    ExtentRecord::free(lease.extent_generation, lease.lease_epoch, grant.physical);
                let mut prepared = before.clone();
                prepared.state = ExtentLifecycleState::Prepared;
                prepared.owner = lease.owner;
                prepared.file_id = lease.file_id;
                prepared.range = lease.range;
                prepared.op_id = lease.op_id;
                prepared.live_lease = true;
                prepared.direct_mapped = true;
                self.emit_transition_with_physical_range(
                    "grant_small_cell",
                    &before,
                    &prepared,
                    lease.extent_id,
                    "packed_small_cell",
                    LifecycleOperationStatus::Success,
                    "",
                    None,
                    BackendDirectMapping {
                        offset: grant.mapping_offset,
                        length: grant.mapping_length,
                    },
                    lease.prepared_layout_epoch,
                )?;
            }
        }
        let allocator_barriers_after = self.backend.persist_stats().allocator_barriers;
        let allocator_barriers = allocator_barriers_after.saturating_sub(allocator_barriers_before);
        let claim_count = claims.len() as u64;

        self.arena_acquire_calls.fetch_add(1, Ordering::Relaxed);
        self.arena_acquire_slots
            .fetch_add(u64::from(count), Ordering::Relaxed);
        self.arena_acquire_lock_wait_ns
            .fetch_add(lock_wait_ns, Ordering::Relaxed);
        self.arena_acquire_state_clone_ns
            .fetch_add(state_clone_ns, Ordering::Relaxed);
        self.arena_acquire_allocation_plan_ns
            .fetch_add(allocation_ns, Ordering::Relaxed);
        self.arena_acquire_grant_install_ns
            .fetch_add(grant_install_ns, Ordering::Relaxed);
        self.arena_acquire_state_persist_ns
            .fetch_add(persist_ns, Ordering::Relaxed);
        self.arena_acquire_total_ns.fetch_add(
            total_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        self.small_segment_claims
            .fetch_add(claim_count, Ordering::Relaxed);
        if claim_count != 0 {
            self.small_segment_claim_persist_ns
                .fetch_add(persist_ns, Ordering::Relaxed);
        }
        self.small_cell_grants
            .fetch_add(u64::from(count), Ordering::Relaxed);
        self.small_cell_allocator_persist_barriers
            .fetch_add(allocator_barriers, Ordering::Relaxed);
        Ok(grants)
    }

    /// Publish one fully overwritten arena slot as a previously unused file
    /// range. The client has dropped its writable mapping before this call.
    /// Payload ownership acquisition and persistence precede the single
    /// authoritative lifecycle commit frame.
    pub fn commit_direct_write_arena_slot(
        &self,
        arena_lease: LifecycleLease,
        request: LifecycleReserveRequest,
    ) -> Result<LifecycleOperationResult, Error> {
        if request.failpoint.is_some()
            || request.owner == 0
            || request.owner != arena_lease.owner
            || request.file_id == 0
            || request.file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
            || !lifecycle_direct_arena_slot_length_valid(arena_lease.range.length)
            || !lifecycle_direct_semantic_range_length_valid(request.range.length)
            || request.range.length > arena_lease.range.length
            || !matches!(
                request.precondition,
                LifecycleWritePrecondition::RangeGeneration(0)
            )
        {
            return Err(Error::Invalid);
        }
        request.range.validate()?;

        if matches!(
            self.direct_grant_placement(arena_lease)?,
            Some(LifecycleMappingPlacement {
                physical: LifecyclePhysicalRef::SmallCell(_),
                ..
            })
        ) {
            return self
                .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                    arena_lease,
                    request: request.clone(),
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: request.range.length,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }])
                .and_then(|mut results| results.pop().ok_or(Error::Io));
        }

        let (actual_lease, reuses_arena_identity) = {
            let mut state = self.lock_state()?;
            let reuses_arena_identity = match state.operations.get(&request.op_id) {
                Some(operation) if Self::operation_matches_request(operation, &request) => {
                    return Ok(operation.clone());
                }
                Some(operation)
                    if Self::operation_is_pending_arena_identity(
                        operation,
                        arena_lease,
                        &request,
                    ) =>
                {
                    true
                }
                Some(_) => return Err(Error::Invalid),
                None => false,
            };
            let file = state.files.get(&request.file_id).ok_or(Error::NotFound)?;
            if !file.exists {
                return Ok(Self::terminal_without_extent(
                    &request,
                    LifecycleOperationStatus::NotFound,
                    state.layout_epoch,
                    "file_not_found",
                ));
            }
            if file.range_length != 0 && file.range_length != request.range.length {
                return Ok(Self::terminal_without_extent(
                    &request,
                    LifecycleOperationStatus::Conflict,
                    state.layout_epoch,
                    "range_granularity_conflict",
                ));
            }
            if state
                .layouts
                .contains_key(&(request.file_id, request.range))
                || state.has_file_candidate_overlap(request.file_id, request.range)
            {
                // The slot is deliberately not consumed on a failed
                // generation-0 precondition. The client can zero and reuse
                // the same owner-private mapping without another allocation.
                return Ok(Self::terminal_without_extent(
                    &request,
                    LifecycleOperationStatus::Stale,
                    state.layout_epoch,
                    "range_generation_mismatch",
                ));
            }
            let arena_operation = state
                .operations
                .get(&arena_lease.op_id)
                .cloned()
                .ok_or(Error::NotFound)?;
            if !Self::operation_matches_lease(&arena_operation, arena_lease)
                || arena_operation.status.is_terminal()
                || arena_lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
            {
                return Err(Error::Invalid);
            }
            let old = state
                .extents
                .get(&arena_lease.extent_id)
                .cloned()
                .ok_or(Error::NotFound)?;
            if !Self::candidate_matches(&old, arena_lease)
                || old.state != ExtentLifecycleState::Prepared
                || !old.live_lease
                || !old.direct_mapped
                || old.fenced
            {
                return Err(Error::Invalid);
            }
            let mut grant_record = self
                .direct_grants
                .lock()
                .map_err(|_| Error::Io)?
                .remove(&Self::direct_grant_key(arena_lease))
                .ok_or(Error::Invalid)?;

            let actual_lease = LifecycleLease {
                op_id: request.op_id,
                owner: request.owner,
                file_id: request.file_id,
                range: request.range,
                extent_id: arena_lease.extent_id,
                extent_generation: arena_lease.extent_generation,
                lease_epoch: arena_lease.lease_epoch,
                prepared_layout_epoch: state.layout_epoch,
            };
            state.next_operation_id = state
                .next_operation_id
                .max(request.op_id.checked_add(1).ok_or(Error::NoSpace)?);
            grant_record.lease = actual_lease;
            self.direct_grants
                .lock()
                .map_err(|_| Error::Io)?
                .insert(Self::direct_grant_key(actual_lease), grant_record);

            if !reuses_arena_identity {
                let old_result = state
                    .operations
                    .get_mut(&arena_lease.op_id)
                    .ok_or(Error::Io)?;
                old_result.status = LifecycleOperationStatus::Stale;
                old_result.error = "arena_slot_consumed".to_owned();
            }
            let mut rebound = old;
            rebound.op_id = request.op_id;
            rebound.file_id = request.file_id;
            rebound.range = request.range;
            let file = state
                .files
                .get_mut(&request.file_id)
                .ok_or(Error::NotFound)?;
            if file.range_length == 0 {
                file.range_length = request.range.length;
            }
            state.extents.insert(actual_lease.extent_id, rebound);
            let layout_epoch = state.layout_epoch;
            state.operations.insert(
                request.op_id,
                LifecycleOperationResult {
                    op_id: request.op_id,
                    owner: request.owner,
                    file_id: request.file_id,
                    range: request.range,
                    extent_id: actual_lease.extent_id,
                    extent_generation: actual_lease.extent_generation,
                    lease_epoch: actual_lease.lease_epoch,
                    layout_epoch,
                    status: LifecycleOperationStatus::Pending,
                    checksum: LIFECYCLE_NO_PAYLOAD_CHECKSUM,
                    error: String::new(),
                },
            );
            (actual_lease, reuses_arena_identity)
        };

        let trace_reserved = ExtentRecord {
            state: ExtentLifecycleState::Reserved,
            generation: actual_lease.extent_generation,
            owner: actual_lease.owner,
            lease_epoch: actual_lease.lease_epoch,
            file_id: actual_lease.file_id,
            range: actual_lease.range,
            op_id: actual_lease.op_id,
            committed: false,
            persisted: false,
            published: false,
            live_lease: true,
            fenced: false,
            direct_mapped: false,
            checksum: LIFECYCLE_NO_PAYLOAD_CHECKSUM,
            physical: LifecyclePhysicalRef::legacy(actual_lease.extent_id),
        };
        let mut trace_prepared = trace_reserved.clone();
        trace_prepared.state = ExtentLifecycleState::Prepared;
        let mut trace_granted = trace_prepared.clone();
        trace_granted.direct_mapped = true;
        if !reuses_arena_identity {
            let trace_free = ExtentRecord::free(
                actual_lease.extent_generation.saturating_sub(1),
                actual_lease.lease_epoch.saturating_sub(1),
                trace_reserved.physical,
            );
            self.emit_transition(
                "reserve",
                &trace_free,
                &trace_reserved,
                actual_lease.extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            self.emit_transition(
                "prepare",
                &trace_reserved,
                &trace_prepared,
                actual_lease.extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            self.emit_transition(
                "grant_direct",
                &trace_prepared,
                &trace_granted,
                actual_lease.extent_id,
                "",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
        }
        self.finish_direct_write(
            actual_lease,
            0,
            actual_lease.range.length,
            LIFECYCLE_NO_PAYLOAD_CHECKSUM,
        )
    }

    fn validate_direct_write_batch_item(
        item: &LifecycleDirectWriteBatchItem,
    ) -> Result<(), &'static str> {
        let request = &item.request;
        if request.failpoint.is_some() {
            return Err("item_failpoint");
        }
        if request.op_id == 0 || request.owner == 0 {
            return Err("item_zero_identity");
        }
        if request.file_id == 0 || request.file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID {
            return Err("item_file_identity");
        }
        if request.owner != item.arena_lease.owner {
            return Err("item_owner");
        }
        if !lifecycle_direct_arena_slot_length_valid(item.arena_lease.range.length)
            || !lifecycle_direct_semantic_range_length_valid(request.range.length)
            || request.range.length > item.arena_lease.range.length
        {
            return Err("item_range_length");
        }
        if !matches!(
            request.precondition,
            LifecycleWritePrecondition::CurrentRange
                | LifecycleWritePrecondition::RangeGeneration(0)
        ) {
            return Err("item_precondition");
        }
        if item.dirty_spans.is_empty() {
            return Err("item_empty_dirty");
        }
        if !request
            .range
            .start
            .is_multiple_of(u64::from(request.range.length))
        {
            return Err("item_range_alignment");
        }
        if request.range.validate().is_err() {
            return Err("item_range");
        }
        let mut previous_end = 0u32;
        for (index, span) in item.dirty_spans.iter().enumerate() {
            let Some(end) = span
                .offset
                .checked_add(span.length)
                .filter(|end| span.length != 0 && *end <= request.range.length)
            else {
                return Err("item_dirty_bounds");
            };
            if index != 0 && span.offset < previous_end {
                return Err("item_dirty_order");
            }
            previous_end = end;
        }
        Ok(())
    }

    fn reject_direct_write_batch(
        items: &[LifecycleDirectWriteBatchItem],
        reason: &'static str,
    ) -> Error {
        let first = items.first();
        eprintln!(
            "legofs: direct-write batch rejected reason={} items={} file={} range={}:{}",
            reason,
            items.len(),
            first.map(|item| item.request.file_id).unwrap_or(0),
            first.map(|item| item.request.range.start).unwrap_or(0),
            first.map(|item| item.request.range.length).unwrap_or(0),
        );
        Error::Invalid
    }

    fn direct_write_stage_error(
        items: &[LifecycleDirectWriteBatchItem],
        stage: &'static str,
        error: Error,
    ) -> Error {
        let first = items.first();
        eprintln!(
            "legofs: direct-write batch failed stage={} error={:?} items={} file={} range={}:{}",
            stage,
            error,
            items.len(),
            first.map(|item| item.request.file_id).unwrap_or(0),
            first.map(|item| item.request.range.start).unwrap_or(0),
            first.map(|item| item.request.range.length).unwrap_or(0),
        );
        error
    }

    /// Atomically publish one or more fd-scoped owner-private DAX write
    /// windows. Callers normally pass one file; the server group-commit path
    /// may combine disjoint files and owners. Data already resides in arena
    /// extents, so this method only acquires dirty CXL lines, merges unchanged
    /// bytes, persists the candidates, and records every layout change in one
    /// lifecycle WAL cut. A crash before that cut leaves only private arena
    /// resources; a crash after it recovers the complete group.
    pub fn commit_direct_write_arena_batch(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
    ) -> Result<Vec<LifecycleOperationResult>, Error> {
        self.commit_direct_write_arena_batch_with_attributes(items, &[])
    }

    /// Commit data, layout, and the exact visible file attributes in one
    /// recovery-authority frame. Metadata indexes may project these values in
    /// memory after return; a restart reconstructs that projection from this
    /// state instead of requiring a second metadata-WAL durability cut.
    pub fn commit_direct_write_arena_batch_with_attributes(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
        file_attributes: &[(u64, LifecycleFileAttributes)],
    ) -> Result<Vec<LifecycleOperationResult>, Error> {
        self.commit_direct_write_arena_batch_with_attributes_durability(
            items,
            file_attributes,
            true,
        )
    }

    /// Publish one immutable direct-write generation. `durable_state` selects
    /// only whether this call establishes the lifecycle recovery cut; payload
    /// persistence and the coherent publication protocol are unchanged.
    ///
    /// The deferred form is valid only behind an authority-level durability
    /// coordinator which eventually calls [`Self::persist_deferred_state`]
    /// and makes fsync/sync wait for the captured continuous prefix. Existing
    /// callers retain D-before-V through the durable wrapper above.
    pub fn commit_direct_write_arena_batch_with_attributes_durability(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
        file_attributes: &[(u64, LifecycleFileAttributes)],
        durable_state: bool,
    ) -> Result<Vec<LifecycleOperationResult>, Error> {
        self.commit_direct_write_arena_batch_with_attributes_publication(
            items,
            file_attributes,
            if durable_state {
                LifecyclePublicationMode::Durable
            } else {
                LifecyclePublicationMode::DeferredState
            },
        )
    }

    /// Authority-internal publication entry point. Only the serving session
    /// may select payload deferral after validating the provider capability;
    /// the client request carries no such privilege.
    pub fn commit_direct_write_arena_batch_with_attributes_publication(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
        file_attributes: &[(u64, LifecycleFileAttributes)],
        publication_mode: LifecyclePublicationMode,
    ) -> Result<Vec<LifecycleOperationResult>, Error> {
        self.commit_direct_write_arena_batch_with_attributes_publication_identities(
            items,
            file_attributes,
            publication_mode,
            &[],
        )
    }

    /// Authority-internal variant used by the direct-mutation drainer. The
    /// identities come from already verified lane records and never from an
    /// untrusted serving request.
    pub fn commit_direct_write_arena_batch_with_attributes_publication_identities(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
        file_attributes: &[(u64, LifecycleFileAttributes)],
        publication_mode: LifecyclePublicationMode,
        publication_identities: &[(u64, PayloadPublicationIdentity)],
    ) -> Result<Vec<LifecycleOperationResult>, Error> {
        self.commit_direct_write_arena_batch_outcomes(
            items,
            file_attributes,
            publication_mode,
            publication_identities,
        )
        .map(|outcomes| {
            outcomes
                .into_iter()
                .map(|outcome| outcome.operation)
                .collect()
        })
    }

    /// The reply disposition describes actual payload evidence, not merely
    /// the requested publication mode. COW may persist before V even when
    /// fresh ranges in the same batch are deferred.
    pub fn commit_direct_write_arena_batch_outcomes(
        &self,
        items: &[LifecycleDirectWriteBatchItem],
        file_attributes: &[(u64, LifecycleFileAttributes)],
        publication_mode: LifecyclePublicationMode,
        publication_identities: &[(u64, PayloadPublicationIdentity)],
    ) -> Result<Vec<LifecycleDirectWriteOutcome>, Error> {
        let commit_started = Instant::now();
        if items.is_empty() || items.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
            return Err(Self::reject_direct_write_batch(items, "item_count"));
        }
        for item in items {
            if let Err(reason) = Self::validate_direct_write_batch_item(item) {
                return Err(Self::reject_direct_write_batch(items, reason));
            }
        }
        let mut operation_ids = BTreeSet::new();
        let mut arena_operations = BTreeSet::new();
        let mut arena_extents = BTreeSet::new();
        for item in items {
            if !operation_ids.insert(item.request.op_id)
                || !arena_operations.insert(item.arena_lease.op_id)
                || !arena_extents.insert(item.arena_lease.extent_id)
            {
                return Err(Self::reject_direct_write_batch(items, "duplicate_identity"));
            }
        }
        let mut publication_by_op = BTreeMap::new();
        for &(op_id, identity) in publication_identities {
            identity.validate()?;
            if !operation_ids.contains(&op_id)
                || publication_by_op.insert(op_id, identity).is_some()
            {
                return Err(Self::reject_direct_write_batch(
                    items,
                    "publication_identity",
                ));
            }
        }
        let item_files = items
            .iter()
            .map(|item| item.request.file_id)
            .collect::<BTreeSet<_>>();
        let mut attribute_files = BTreeSet::new();
        if file_attributes.iter().any(|(file_id, _)| {
            *file_id == 0
                || *file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
                || !item_files.contains(file_id)
                || !attribute_files.insert(*file_id)
        }) {
            return Err(Self::reject_direct_write_batch(items, "attribute_file_set"));
        }

        let state_lock_started = Instant::now();
        let destructive_files = self.destructive_files.lock().map_err(|_| Error::Io)?;
        if items
            .iter()
            .any(|item| destructive_files.contains(&item.request.file_id))
        {
            return Err(Self::reject_direct_write_batch(items, "destructive_file"));
        }
        let mut state = self.lock_state()?;
        let state_lock_wait_ns = state_lock_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        drop(destructive_files);

        let mut replayed = Vec::with_capacity(items.len());
        let mut final_operations = 0usize;
        for item in items {
            match state.operations.get(&item.request.op_id) {
                Some(operation)
                    if Self::operation_matches_request(operation, &item.request)
                        && operation.status == LifecycleOperationStatus::Success =>
                {
                    final_operations += 1;
                    replayed.push(operation.clone());
                }
                Some(operation)
                    if Self::operation_is_pending_arena_identity(
                        operation,
                        item.arena_lease,
                        &item.request,
                    ) => {}
                // Separate final IDs from older clients and packed-cell
                // arena grants have no durable operation record until this
                // atomic commit installs their result. The server-private
                // grant capability below remains mandatory in both cases.
                None => {}
                _ => return Err(Self::reject_direct_write_batch(items, "operation_identity")),
            }
        }
        if final_operations == items.len() {
            // One O((P + B) log B) pass only on replay, never a per-item scan
            // on the fresh commit path. Pending publication identities are
            // immutable; completed dependencies already carry real D proof.
            let pending = self.pending_payloads.lock().map_err(|_| Error::Io)?;
            let deferred_ops = pending
                .iter()
                .filter(|dependency| operation_ids.contains(&dependency.op_id))
                .map(|dependency| dependency.op_id)
                .collect::<BTreeSet<_>>();
            return Ok(replayed
                .into_iter()
                .map(|operation| {
                    let payload = if deferred_ops.contains(&operation.op_id) {
                        LifecyclePayloadDisposition::Deferred
                    } else {
                        LifecyclePayloadDisposition::Persisted
                    };
                    LifecycleDirectWriteOutcome { operation, payload }
                })
                .collect());
        }
        if final_operations != 0 {
            // Group dispatch can combine an idempotent replay with a fresh fd
            // window. Reject that mixed shape so the RPC layer retries each
            // independent window without weakening atomic per-window replay.
            return Err(Self::reject_direct_write_batch(items, "mixed_replay_group"));
        }
        let generation_zero_overlap_started = Instant::now();
        let generation_zero_overlap = items.iter().any(|item| {
            matches!(
                item.request.precondition,
                LifecycleWritePrecondition::RangeGeneration(0)
            ) && (state
                .layouts
                .contains_key(&(item.request.file_id, item.request.range))
                || state.has_file_candidate_overlap(item.request.file_id, item.request.range))
        });
        let mut overlap_check_ns = generation_zero_overlap_started.elapsed().as_nanos();
        if generation_zero_overlap {
            if items.len() != 1 {
                return Err(Self::reject_direct_write_batch(
                    items,
                    "mixed_generation_zero_group",
                ));
            }
            return Ok(vec![LifecycleDirectWriteOutcome {
                operation: Self::terminal_without_extent(
                    &items[0].request,
                    LifecycleOperationStatus::Stale,
                    state.layout_epoch,
                    "range_generation_mismatch",
                ),
                payload: LifecyclePayloadDisposition::NotPublished,
            }]);
        }
        let mut requested_range_lengths = BTreeMap::<u64, u32>::new();
        for item in items {
            let file_id = item.request.file_id;
            match requested_range_lengths.entry(file_id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(item.request.range.length);
                }
                std::collections::btree_map::Entry::Occupied(entry)
                    if *entry.get() != item.request.range.length =>
                {
                    return Err(Self::reject_direct_write_batch(
                        items,
                        "mixed_file_range_length",
                    ));
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
        }
        for (&file_id, &range_length) in &requested_range_lengths {
            let file = state.files.get(&file_id).ok_or(Error::NotFound)?;
            if !file.exists {
                return Err(Error::NotFound);
            }
            if file.range_length != 0 && file.range_length != range_length {
                return Err(Self::reject_direct_write_batch(
                    items,
                    "established_range_length",
                ));
            }
        }

        // The grant table is the server-private capability issued only after
        // the backend fixed this live extent's mapping. Live extents cannot be
        // relocated or released, so re-locking both tables for every item
        // merely revalidates an invariant already protected by the lifecycle
        // lease. Snapshot all capabilities under one lock instead.
        let granted_mappings = {
            let direct_grants = self.direct_grants.lock().map_err(|_| Error::Io)?;
            items
                .iter()
                .map(|item| {
                    direct_grants
                        .get(&Self::direct_grant_key(item.arena_lease))
                        .copied()
                        .ok_or_else(|| {
                            Self::reject_direct_write_batch(items, "missing_direct_grant")
                        })
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        struct BatchPrepared {
            actual_lease: LifecycleLease,
            arena_old: ExtentRecord,
            prepared: ExtentRecord,
            mapping: BackendDirectMapping,
            region_id: FabricRegionId,
            placement: LifecycleMappingPlacement,
            previous: Option<(u64, ExtentRecord)>,
        }

        let overlap_started = Instant::now();
        let requested_ranges = items
            .iter()
            .map(|item| (item.request.file_id, item.request.range))
            .collect::<BTreeSet<_>>();
        if requested_ranges.iter().any(|(file_id, range)| {
            state.has_file_candidate_overlap(*file_id, *range)
                || state.has_incompatible_layout_overlap(*file_id, *range)
        }) {
            return Err(Self::reject_direct_write_batch(items, "overlapping_range"));
        }
        overlap_check_ns = overlap_check_ns.saturating_add(overlap_started.elapsed().as_nanos());

        let mut prepared_items = Vec::with_capacity(items.len());
        for (item, grant_record) in items.iter().zip(granted_mappings) {
            let placement = grant_record.placement;
            let request = &item.request;
            let arena_old = match placement.physical {
                LifecyclePhysicalRef::SmallCell(reference) => {
                    if item.arena_lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                        || item.arena_lease.lease_epoch != state.server_epoch
                        || item.arena_lease.extent_generation != reference.cell_generation
                    {
                        return Err(Self::reject_direct_write_batch(items, "packed_arena_lease"));
                    }
                    let segment = state
                        .small_segments
                        .get(&reference.segment_id)
                        .ok_or(Error::NotFound)?;
                    if segment.generation != reference.segment_generation
                        || segment.owner != item.arena_lease.owner
                        || !matches!(
                            segment.state,
                            SmallSegmentState::ActiveAppend | SmallSegmentState::SealedLive
                        )
                    {
                        return Err(Self::reject_direct_write_batch(items, "packed_segment"));
                    }
                    ExtentRecord {
                        state: ExtentLifecycleState::Prepared,
                        generation: item.arena_lease.extent_generation,
                        owner: item.arena_lease.owner,
                        lease_epoch: item.arena_lease.lease_epoch,
                        file_id: LIFECYCLE_DIRECT_ARENA_FILE_ID,
                        range: item.arena_lease.range,
                        op_id: item.arena_lease.op_id,
                        committed: false,
                        persisted: false,
                        published: false,
                        live_lease: true,
                        fenced: false,
                        direct_mapped: true,
                        checksum: 0,
                        physical: placement.physical,
                    }
                }
                LifecyclePhysicalRef::LegacyWindow { .. } => {
                    let arena_operation = state
                        .operations
                        .get(&item.arena_lease.op_id)
                        .cloned()
                        .ok_or(Error::NotFound)?;
                    if !Self::operation_matches_lease(&arena_operation, item.arena_lease)
                        || arena_operation.status.is_terminal()
                        || item.arena_lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                    {
                        return Err(Self::reject_direct_write_batch(items, "arena_operation"));
                    }
                    let arena_old = state
                        .extents
                        .get(&item.arena_lease.extent_id)
                        .cloned()
                        .ok_or(Error::NotFound)?;
                    if !Self::candidate_matches(&arena_old, item.arena_lease)
                        || arena_old.state != ExtentLifecycleState::Prepared
                        || !arena_old.live_lease
                        || !arena_old.direct_mapped
                        || arena_old.fenced
                    {
                        return Err(Self::reject_direct_write_batch(items, "arena_extent"));
                    }
                    arena_old
                }
            };
            if placement.data_length < request.range.length
                || placement.physical != arena_old.physical
                || placement
                    .validate(self.backend.map_alignment(), self.backend.device_size())
                    .is_err()
            {
                return Err(Error::Io);
            }
            let mapping = BackendDirectMapping {
                offset: placement.mapping_offset,
                length: placement.mapping_length,
            };
            let actual_lease = LifecycleLease {
                op_id: request.op_id,
                owner: request.owner,
                file_id: request.file_id,
                range: request.range,
                extent_id: item.arena_lease.extent_id,
                extent_generation: item.arena_lease.extent_generation,
                lease_epoch: item.arena_lease.lease_epoch,
                prepared_layout_epoch: state.layout_epoch,
            };
            let mut prepared = arena_old.clone();
            prepared.owner = request.owner;
            prepared.file_id = request.file_id;
            prepared.range = request.range;
            prepared.op_id = request.op_id;
            let previous = state
                .layouts
                .get(&(request.file_id, request.range))
                .and_then(|layout| {
                    state
                        .extents
                        .get(&layout.extent_id)
                        .cloned()
                        .map(|extent| (layout.extent_id, extent))
                });
            prepared_items.push(BatchPrepared {
                actual_lease,
                arena_old,
                prepared,
                mapping,
                region_id: grant_record.region_id,
                placement,
                previous,
            });
        }
        let (packed_commit_items, packed_payload_bytes) = items
            .iter()
            .zip(&prepared_items)
            .filter(|(_, prepared)| {
                matches!(
                    prepared.prepared.physical,
                    LifecyclePhysicalRef::SmallCell(_)
                )
            })
            .fold((0u64, 0u64), |(count, bytes), (item, _)| {
                (
                    count.saturating_add(1),
                    bytes.saturating_add(u64::from(item.request.range.length)),
                )
            });

        // COW publishes without waiting for the replaced generation's
        // receipt: its caller may flush that receipt only after this reply.
        // Physical retirement is registered at the new layout epoch below;
        // neither the old dependency nor its immutable bytes are discarded.

        // The backing range remains the persistence/layout unit, while each
        // item contributes only its exact semantic byte deltas.  Concurrent
        // pwrite calls to one large range can therefore enter the same group
        // without manufacturing ten serial COW generations.
        let mut range_groups = BTreeMap::<(u64, LogicalRange), Vec<usize>>::new();
        for (index, item) in items.iter().enumerate() {
            range_groups
                .entry((item.request.file_id, item.request.range))
                .or_default()
                .push(index);
        }

        // Older clients require the server to acquire their dirty lines. A
        // NO_WRITEBACK serving session has already validated the cross-host
        // coherent-seal contract, so writer_persisted=false means V-ready but
        // not yet in D; it must not manufacture a redundant ownership scan.
        let mut legacy_dirty_ranges = Vec::new();
        let mut packed_dirty_ranges = Vec::new();
        for (item, prepared) in items.iter().zip(&prepared_items) {
            let coherently_sealed = item.writer_persisted || publication_mode.defer_payload();
            let ownership_proof = if item.writer_persisted {
                "writer_persisted"
            } else if coherently_sealed {
                "coherent_seal"
            } else {
                "dirty_range_ownership"
            };
            self.emit_transition_with_physical_range(
                "store_direct_begin",
                &prepared.prepared,
                &prepared.prepared,
                prepared.actual_lease.extent_id,
                ownership_proof,
                LifecycleOperationStatus::Pending,
                "",
                None,
                prepared.mapping,
                state.layout_epoch,
            )?;
            if !coherently_sealed {
                for span in &item.dirty_spans {
                    match prepared.placement.physical {
                        LifecyclePhysicalRef::LegacyWindow {
                            window_id,
                            block_index,
                        } => legacy_dirty_ranges.push(BackendCoherentRange {
                            window_id,
                            block_index: block_index as usize,
                            offset: span.offset as usize,
                            length: span.length as usize,
                        }),
                        LifecyclePhysicalRef::SmallCell(reference) => {
                            packed_dirty_ranges.push(BackendSmallRange {
                                reference,
                                offset: span.offset as usize,
                                length: span.length as usize,
                            });
                        }
                    }
                }
            }
        }
        if !legacy_dirty_ranges.is_empty() {
            self.backend
                .acquire_coherent_ranges(&legacy_dirty_ranges)
                .map_err(|error| {
                    Self::direct_write_stage_error(items, "acquire_dirty_ranges", error)
                })?;
        }
        if !packed_dirty_ranges.is_empty() {
            self.backend
                .acquire_packed_small_ranges(&packed_dirty_ranges)
                .map_err(|error| {
                    Self::direct_write_stage_error(items, "acquire_packed_dirty_ranges", error)
                })?;
        }
        let acquired_ops = legacy_dirty_ranges
            .len()
            .saturating_add(packed_dirty_ranges.len()) as u64;
        let acquired_bytes = legacy_dirty_ranges
            .iter()
            .map(|range| range.length as u64)
            .chain(packed_dirty_ranges.iter().map(|range| range.length as u64))
            .sum();
        self.coherent_acquire_ops
            .fetch_add(acquired_ops, Ordering::Relaxed);
        self.coherent_acquire_bytes
            .fetch_add(acquired_bytes, Ordering::Relaxed);

        let mut merged_ranges = 0u64;
        let mut merged_items = 0u64;
        let mut merged_dirty_bytes = 0u64;
        let mut materialized_ranges = BTreeSet::new();
        let materialize_started = Instant::now();
        for (range_key, indices) in &range_groups {
            let primary_index = indices[0];
            let primary = &prepared_items[primary_index];
            let range_length = items[primary_index].request.range.length as usize;
            if let Some((_, old_extent)) = &primary.previous {
                if old_extent.state != ExtentLifecycleState::Published
                    || old_extent.range.length as usize != range_length
                {
                    return Err(Error::Io);
                }
            }
            let has_persistent_zero_base = primary.previous.is_none()
                && (items[primary_index].writer_persisted || publication_mode.defer_payload())
                && items[primary_index].zero_initialized;

            let mut dirty_intervals = indices
                .iter()
                .flat_map(|index| {
                    items[*index]
                        .dirty_spans
                        .iter()
                        .map(|span| (span.offset as usize, (span.offset + span.length) as usize))
                })
                .collect::<Vec<_>>();
            dirty_intervals.sort_unstable();
            let mut union = Vec::<(usize, usize)>::with_capacity(dirty_intervals.len());
            for (start, end) in dirty_intervals {
                if let Some((_, previous_end)) = union.last_mut() {
                    if start <= *previous_end {
                        *previous_end = (*previous_end).max(end);
                        continue;
                    }
                }
                union.push((start, end));
            }
            let dirty_coverage = union.iter().map(|(start, end)| end - start).sum::<usize>();
            if dirty_coverage > range_length {
                return Err(Self::reject_direct_write_batch(items, "dirty_coverage"));
            }

            // A complete writer-persisted candidate is already the next
            // immutable generation. Publishing its mapping directly avoids a
            // server payload read, copy, and second persistence pass.
            let direct_candidate_ready = items[primary_index].writer_persisted
                || (publication_mode.defer_payload() && primary.previous.is_none());
            if indices.len() == 1
                && direct_candidate_ready
                && (dirty_coverage == range_length || has_persistent_zero_base)
            {
                continue;
            }
            materialized_ranges.insert(*range_key);

            // The primary arena extent already contains its writer's dirty
            // bytes. Fill only bytes not supplied by any delta, then copy
            // secondary deltas in request order. Reading the whole old range
            // and overwriting the whole primary extent needlessly touched
            // cache lines that the application had already replaced.
            let old_physical = primary.previous.as_ref().map(|(_, extent)| extent.physical);
            let fill_gap = |start: usize, end: usize| -> Result<(), Error> {
                if start >= end {
                    return Ok(());
                }
                let length = end - start;
                if let Some(source) = old_physical {
                    self.copy_physical_range(
                        source,
                        start,
                        primary.prepared.physical,
                        start,
                        length,
                    )
                    .map_err(|error| {
                        Self::direct_write_stage_error(items, "copy_previous_gap", error)
                    })?;
                } else if !has_persistent_zero_base {
                    self.zero_physical_range(primary.prepared.physical, start, length)
                        .map_err(|error| {
                            Self::direct_write_stage_error(items, "zero_new_gap", error)
                        })?;
                }
                Ok(())
            };
            let mut cursor = 0usize;
            for (start, end) in &union {
                fill_gap(cursor, *start)?;
                cursor = *end;
            }
            fill_gap(cursor, range_length)?;

            if indices.len() > 1 {
                // One backing generation absorbs all concurrent semantic
                // deltas. The first source remains in place; later sources
                // overwrite only their exact spans, which also preserves the
                // deterministic order for overlapping writes.
                for index in indices {
                    for span in &items[*index].dirty_spans {
                        merged_dirty_bytes =
                            merged_dirty_bytes.saturating_add(u64::from(span.length));
                    }
                }
                for index in indices.iter().copied().skip(1) {
                    let source_physical = prepared_items[index].prepared.physical;
                    for span in &items[index].dirty_spans {
                        let start = span.offset as usize;
                        let length = span.length as usize;
                        self.copy_physical_range(
                            source_physical,
                            start,
                            primary.prepared.physical,
                            start,
                            length,
                        )
                        .map_err(|error| {
                            Self::direct_write_stage_error(items, "copy_merged_delta", error)
                        })?;
                    }
                }
                merged_ranges = merged_ranges.saturating_add(1);
                merged_items = merged_items.saturating_add(indices.len() as u64);
            }

            if primary.previous.is_some() {
                let copied = range_length - dirty_coverage;
                if copied != 0 {
                    self.cow_copy_ops.fetch_add(1, Ordering::Relaxed);
                    self.cow_copy_bytes
                        .fetch_add(copied as u64, Ordering::Relaxed);
                }
            }
        }
        let materialize_ns = materialize_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let prepare_ns = commit_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let payload_persist_started = Instant::now();
        {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            for indices in range_groups.values() {
                let index = indices[0];
                let item = &items[index];
                let prepared = &prepared_items[index];
                if let LifecyclePhysicalRef::SmallCell(reference) = prepared.prepared.physical {
                    pool.as_mut()
                        .ok_or(Error::Io)?
                        .mark_written(item.request.owner, reference)
                        .map_err(|_| Error::Io)?;
                }
            }
        }
        let deferred_payload_ranges = range_groups
            .iter()
            .filter_map(|(range_key, indices)| {
                let index = indices[0];
                let item = &items[index];
                let prepared = &prepared_items[index];
                (publication_mode.defer_payload()
                    // `writer_persisted` is already the payload dependency
                    // closure for this generation. Registering a host receipt
                    // as well creates an impossible dependency: the client
                    // intentionally emits no receipt for a payload it made
                    // durable before V. A later overwrite would then wait
                    // forever while trying to close the old V\\D generation.
                    && !item.writer_persisted
                    && prepared.previous.is_none()
                    && !materialized_ranges.contains(range_key))
                .then_some(*range_key)
            })
            .collect::<BTreeSet<_>>();
        let mut legacy_persist_ranges = Vec::new();
        let mut packed_persist_ranges = Vec::new();
        for (_, indices) in range_groups.iter().filter(|(range_key, _)| {
            materialized_ranges.contains(range_key) && !deferred_payload_ranges.contains(range_key)
        }) {
            let index = indices[0];
            match prepared_items[index].prepared.physical {
                LifecyclePhysicalRef::LegacyWindow {
                    window_id,
                    block_index,
                } => legacy_persist_ranges.push((
                    window_id,
                    block_index as usize,
                    0,
                    items[index].request.range.length as usize,
                )),
                LifecyclePhysicalRef::SmallCell(reference) => {
                    packed_persist_ranges.push(BackendSmallRange {
                        reference,
                        offset: 0,
                        length: items[index].request.range.length as usize,
                    });
                }
            }
        }
        if !legacy_persist_ranges.is_empty() {
            self.backend
                .persist_ranges(&legacy_persist_ranges)
                .map_err(|error| {
                    Self::direct_write_stage_error(items, "persist_materialized_ranges", error)
                })?;
        }
        if !packed_persist_ranges.is_empty() {
            self.backend
                .persist_packed_small_ranges(&packed_persist_ranges)
                .map_err(|error| {
                    Self::direct_write_stage_error(
                        items,
                        "persist_materialized_packed_ranges",
                        error,
                    )
                })?;
        }
        let packed_payload_persist_bytes =
            packed_persist_ranges.iter().fold(0u64, |bytes, range| {
                bytes.saturating_add(range.length as u64)
            });
        {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            for (range_key, indices) in &range_groups {
                if deferred_payload_ranges.contains(range_key) {
                    continue;
                }
                let index = indices[0];
                let item = &items[index];
                let prepared = &prepared_items[index];
                if let LifecyclePhysicalRef::SmallCell(reference) = prepared.prepared.physical {
                    pool.as_mut()
                        .ok_or(Error::Io)?
                        .mark_durable(item.request.owner, reference)
                        .map_err(|_| Error::Io)?;
                }
            }
        }
        self.payload_persist_ops.fetch_add(
            legacy_persist_ranges
                .len()
                .saturating_add(packed_persist_ranges.len()) as u64,
            Ordering::Relaxed,
        );
        self.payload_persist_bytes.fetch_add(
            legacy_persist_ranges
                .iter()
                .map(|(_, _, _, length)| *length as u64)
                .chain(
                    packed_persist_ranges
                        .iter()
                        .map(|range| range.length as u64),
                )
                .sum(),
            Ordering::Relaxed,
        );
        let payload_persist_ns = payload_persist_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;

        struct BatchTrace {
            actual_lease: LifecycleLease,
            reuses_arena_identity: bool,
            prepared: ExtentRecord,
            published: ExtentRecord,
            retired: Option<(u64, ExtentRecord, ExtentRecord)>,
            mapping: BackendDirectMapping,
            merged_sources: Vec<(LifecycleReserveRequest, u64, ExtentRecord, ExtentRecord)>,
        }
        let mut results = vec![None; items.len()];
        let mut traces = Vec::with_capacity(range_groups.len());
        let mut retired_publications = Vec::new();
        let mut new_pending_payloads = Vec::with_capacity(deferred_payload_ranges.len());
        let state_build_started = Instant::now();
        for (range_key, indices) in &range_groups {
            let primary_index = indices[0];
            let primary_item = &items[primary_index];
            let primary_request = &primary_item.request;
            let primary_prepared = &prepared_items[primary_index];
            for index in indices {
                let item = &items[*index];
                if item.request.op_id != item.arena_lease.op_id {
                    if let Some(arena_result) = state.operations.get_mut(&item.arena_lease.op_id) {
                        arena_result.status = LifecycleOperationStatus::Stale;
                        arena_result.error = "arena_slot_consumed".to_owned();
                    } else if matches!(
                        prepared_items[*index].prepared.physical,
                        LifecyclePhysicalRef::LegacyWindow { .. }
                    ) {
                        return Err(Error::Io);
                    }
                }
                state.next_operation_id = state
                    .next_operation_id
                    .max(item.request.op_id.checked_add(1).ok_or(Error::NoSpace)?);
            }

            let mut retired_trace = None;
            state.layout_epoch = state.layout_epoch.checked_add(1).ok_or(Error::NoSpace)?;
            let publish_epoch = state.layout_epoch;
            if let Some((retired_id, retired_old)) = &primary_prepared.previous {
                self.defer_retirement_locked(DeferredRetirement {
                    layout_epoch: publish_epoch,
                    extent_id: *retired_id,
                    generation: retired_old.generation,
                })?;
                let mut retired_new = retired_old.clone();
                retired_new.state = ExtentLifecycleState::Retired;
                retired_new.published = false;
                retired_new.live_lease = false;
                retired_new.owner = 0;
                retired_new.fenced = false;
                state.extents.insert(*retired_id, retired_new.clone());
                retired_trace = Some((*retired_id, retired_old.clone(), retired_new));
                retired_publications.push(*retired_id);
            }

            let mut published = primary_prepared.prepared.clone();
            published.state = ExtentLifecycleState::Published;
            published.committed = true;
            published.persisted = true;
            published.published = true;
            published.live_lease = false;
            published.owner = 0;
            published.fenced = true;
            // Unlike a cached direct-read mapping, this owner-private write
            // mapping was destroyed before BI ownership acquisition. Keeping
            // the durable mapping bit set would both contradict the trusted
            // unmap proof and leak every write candidate forever.
            published.direct_mapped = false;
            published.checksum = LIFECYCLE_NO_PAYLOAD_CHECKSUM;
            state
                .extents
                .insert(primary_prepared.actual_lease.extent_id, published.clone());
            state.layouts.insert(
                (primary_request.file_id, primary_request.range),
                LayoutRecord {
                    extent_id: primary_prepared.actual_lease.extent_id,
                    generation: primary_prepared.actual_lease.extent_generation,
                    layout_epoch: publish_epoch,
                    physical: published.physical,
                },
            );
            if deferred_payload_ranges.contains(range_key) {
                let persist_ranges = if primary_item.zero_initialized {
                    vec![(
                        primary_prepared.placement.data_offset,
                        primary_request.range.length,
                    )]
                } else {
                    primary_item
                        .dirty_spans
                        .iter()
                        .map(|span| {
                            primary_prepared
                                .placement
                                .data_offset
                                .checked_add(span.offset)
                                .map(|offset| (offset, span.length))
                                .ok_or(Error::Invalid)
                        })
                        .collect::<Result<Vec<_>, _>>()?
                };
                let (range_set_digest, range_bytes) = payload_persist_range_set_digest(
                    primary_prepared.placement.mapping_length,
                    &persist_ranges,
                )?;
                new_pending_payloads.push(DeferredPayloadDependency {
                    region_id: primary_prepared.region_id,
                    allocation_generation: primary_prepared.actual_lease.lease_epoch,
                    writer_domain_id: primary_request.owner,
                    file_id: primary_request.file_id,
                    publication_identity: publication_by_op
                        .get(&primary_request.op_id)
                        .copied()
                        .unwrap_or(PayloadPublicationIdentity::LayoutEpoch(publish_epoch)),
                    layout_epoch: publish_epoch,
                    op_id: primary_request.op_id,
                    extent_id: primary_prepared.actual_lease.extent_id,
                    extent_generation: primary_prepared.actual_lease.extent_generation,
                    mapping_offset: primary_prepared.placement.mapping_offset,
                    mapping_length: primary_prepared.placement.mapping_length,
                    data_offset: primary_prepared.placement.data_offset,
                    data_length: primary_prepared.placement.data_length,
                    range_count: u32::try_from(persist_ranges.len()).map_err(|_| Error::Invalid)?,
                    range_bytes,
                    range_set_digest,
                    physical: primary_prepared.placement.physical,
                    persist_ranges,
                });
            }

            let mut merged_sources = Vec::with_capacity(indices.len().saturating_sub(1));
            for index in indices.iter().copied().skip(1) {
                let source = &prepared_items[index];
                let free = match source.arena_old.physical {
                    LifecyclePhysicalRef::LegacyWindow { .. } => ExtentRecord::free(
                        source.arena_old.generation,
                        source.arena_old.lease_epoch,
                        source.arena_old.physical,
                    ),
                    LifecyclePhysicalRef::SmallCell(_) => {
                        let mut retired = source.prepared.clone();
                        retired.state = ExtentLifecycleState::Retired;
                        retired.owner = 0;
                        retired.live_lease = false;
                        retired.fenced = false;
                        retired.direct_mapped = false;
                        retired
                    }
                };
                state
                    .extents
                    .insert(source.actual_lease.extent_id, free.clone());
                if matches!(free.physical, LifecyclePhysicalRef::LegacyWindow { .. }) {
                    self.add_reusable_locked(&mut state, source.actual_lease.extent_id)?;
                }
                merged_sources.push((
                    items[index].request.clone(),
                    source.actual_lease.extent_id,
                    source.prepared.clone(),
                    free,
                ));
            }

            for index in indices {
                let request = &items[*index].request;
                let result = LifecycleOperationResult {
                    op_id: request.op_id,
                    owner: request.owner,
                    file_id: request.file_id,
                    range: request.range,
                    extent_id: primary_prepared.actual_lease.extent_id,
                    extent_generation: primary_prepared.actual_lease.extent_generation,
                    lease_epoch: primary_prepared.actual_lease.lease_epoch,
                    layout_epoch: publish_epoch,
                    status: LifecycleOperationStatus::Success,
                    checksum: LIFECYCLE_NO_PAYLOAD_CHECKSUM,
                    error: String::new(),
                };
                state.operations.insert(request.op_id, result.clone());
                results[*index] = Some(LifecycleDirectWriteOutcome {
                    operation: result,
                    payload: if deferred_payload_ranges.contains(range_key) {
                        LifecyclePayloadDisposition::Deferred
                    } else {
                        LifecyclePayloadDisposition::Persisted
                    },
                });
            }
            traces.push(BatchTrace {
                actual_lease: primary_prepared.actual_lease,
                reuses_arena_identity: primary_item.request.op_id == primary_item.arena_lease.op_id,
                prepared: primary_prepared.prepared.clone(),
                published,
                retired: retired_trace,
                mapping: primary_prepared.mapping,
                merged_sources,
            });
        }

        let results = results
            .into_iter()
            .map(|result| result.ok_or(Error::Io))
            .collect::<Result<Vec<_>, _>>()?;

        for (file_id, range_length) in requested_range_lengths {
            let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
            if file.range_length == 0 {
                file.range_length = range_length;
            } else if file.range_length != range_length {
                return Err(Error::Io);
            }
        }
        for (file_id, attributes) in file_attributes {
            let file = state.files.get_mut(file_id).ok_or(Error::NotFound)?;
            if !file.exists {
                return Err(Error::NotFound);
            }
            file.attributes = Some(match file.attributes {
                Some(current) => LifecycleFileAttributes {
                    // Ordinary writes publish a high-watermark; only the
                    // explicit truncate protocol is allowed to shrink EOF.
                    size: current.size.max(attributes.size),
                    // A write resets mtime/ctime to its commit time even when
                    // utimens previously installed a timestamp in the future.
                    mtime: attributes.mtime,
                    ctime: attributes.ctime,
                },
                None => *attributes,
            });
        }
        let state_build_ns = state_build_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;

        // Queue the physical dependency before dropping the state lock: no
        // reader can observe the new layout without the matching V\D record.
        if !new_pending_payloads.is_empty() {
            let created = new_pending_payloads.len() as u64;
            self.pending_payloads
                .lock()
                .map_err(|_| Error::Io)?
                .extend(new_pending_payloads)
                .map_err(|error| {
                    self.healthy.store(false, Ordering::Release);
                    error
                })?;
            self.deferred_payload_dependencies_created
                .fetch_add(created, Ordering::Relaxed);
        }

        // D-before-V and DeferredState have already persisted payload. The
        // NO_WRITEBACK path records only V here; its durability worker orders
        // the queued payload ranges before appending this lifecycle state.
        let state_persist_started = Instant::now();
        self.persist_locked_with_barrier(&mut state, publication_mode.durable_state())
            .map_err(|error| {
                Self::direct_write_stage_error(items, "persist_lifecycle_state", error)
            })?;
        let state_persist_ns = state_persist_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let publish_started = Instant::now();
        {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            for (trace, range_key) in traces.iter().zip(range_groups.keys()) {
                if let LifecyclePhysicalRef::SmallCell(reference) = trace.published.physical {
                    if !deferred_payload_ranges.contains(range_key) {
                        pool.as_mut()
                            .ok_or(Error::Io)?
                            .mark_published(trace.actual_lease.owner, reference)
                            .map_err(|_| Error::Io)?;
                    }
                }
                for (request, _, prepared, _) in &trace.merged_sources {
                    if let LifecyclePhysicalRef::SmallCell(reference) = prepared.physical {
                        pool.as_mut()
                            .ok_or(Error::Io)?
                            .retire_unpublished(request.owner, reference)
                            .map_err(|_| Error::Io)?;
                    }
                }
            }
        }
        for extent_id in retired_publications {
            self.sync_publication_locked(&state, extent_id)
                .map_err(|error| {
                    Self::direct_write_stage_error(items, "clear_retired_publication", error)
                })?;
        }
        {
            let mut direct_grants = self.direct_grants.lock().map_err(|_| Error::Io)?;
            for item in items {
                direct_grants.remove(&Self::direct_grant_key(item.arena_lease));
            }
        }
        let publish_ns = publish_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        drop(state);

        let trace_started = Instant::now();
        for trace in traces {
            // Rebinding an already prepared owner-private arena extent is the
            // reserve/prepare/grant sequence of the final file operation.
            // Current clients retain the arena identity through commit; older
            // clients may still supply a separate final ID. Emit the logical
            // file sequence only after the atomic batch state is durable.
            let mut reserved = trace.prepared.clone();
            reserved.state = ExtentLifecycleState::Reserved;
            reserved.direct_mapped = false;
            let mut prepared = reserved.clone();
            prepared.state = ExtentLifecycleState::Prepared;
            if !trace.reuses_arena_identity {
                let trace_free = ExtentRecord::free(
                    trace.actual_lease.extent_generation.saturating_sub(1),
                    trace.actual_lease.lease_epoch.saturating_sub(1),
                    trace.prepared.physical,
                );
                self.emit_transition(
                    "reserve",
                    &trace_free,
                    &reserved,
                    trace.actual_lease.extent_id,
                    "arena_rebind",
                    LifecycleOperationStatus::Pending,
                    "",
                    None,
                )?;
                self.emit_transition(
                    "prepare",
                    &reserved,
                    &prepared,
                    trace.actual_lease.extent_id,
                    "arena_rebind",
                    LifecycleOperationStatus::Pending,
                    "",
                    None,
                )?;
                self.emit_transition(
                    "grant_direct",
                    &prepared,
                    &trace.prepared,
                    trace.actual_lease.extent_id,
                    "arena_rebind",
                    LifecycleOperationStatus::Pending,
                    "",
                    None,
                )?;
            }
            let mut writing = trace.prepared.clone();
            writing.state = ExtentLifecycleState::Writing;
            writing.live_lease = false;
            writing.fenced = true;
            writing.direct_mapped = false;
            self.emit_transition(
                "store_direct",
                &trace.prepared,
                &writing,
                trace.actual_lease.extent_id,
                "trusted_unmap",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            self.emit_transition_with_physical_range(
                "store_direct_success",
                &trace.prepared,
                &writing,
                trace.actual_lease.extent_id,
                "dirty_range_ownership",
                LifecycleOperationStatus::Pending,
                "",
                None,
                trace.mapping,
                trace.actual_lease.prepared_layout_epoch,
            )?;
            let mut persisted = writing.clone();
            persisted.persisted = true;
            self.emit_transition(
                "persist",
                &writing,
                &persisted,
                trace.actual_lease.extent_id,
                "batch",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            let mut committed = persisted.clone();
            committed.state = ExtentLifecycleState::Committed;
            committed.committed = true;
            self.emit_transition(
                "commit",
                &persisted,
                &committed,
                trace.actual_lease.extent_id,
                "batch",
                LifecycleOperationStatus::Pending,
                "",
                None,
            )?;
            if let Some((extent_id, old, retired)) = trace.retired {
                self.emit_transition(
                    "retire",
                    &old,
                    &retired,
                    extent_id,
                    "batch",
                    LifecycleOperationStatus::Success,
                    "",
                    None,
                )?;
            }
            for (request, extent_id, source, free) in trace.merged_sources {
                self.emit_transition(
                    "merge_source_recycle",
                    &source,
                    &free,
                    extent_id,
                    "semantic_delta_merged",
                    LifecycleOperationStatus::Success,
                    "",
                    None,
                )?;
                self.emit_anchor_with_owner(
                    request.owner,
                    request.op_id,
                    request.file_id,
                    request.range,
                    "merge_commit",
                    "semantic_delta_merged",
                    LifecycleOperationStatus::Success,
                    "",
                    None,
                )?;
            }
            self.emit_transition(
                "publish",
                &committed,
                &trace.published,
                trace.actual_lease.extent_id,
                "batch",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        let trace_ns = trace_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let total_ns = commit_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let (writer_persisted_items, writer_persisted_bytes) = items
            .iter()
            .filter(|item| item.writer_persisted)
            .fold((0u64, 0u64), |(count, bytes), item| {
                let fenced_bytes = if item.zero_initialized {
                    u64::from(item.request.range.length)
                } else {
                    item.dirty_spans
                        .iter()
                        .fold(0u64, |sum, span| sum.saturating_add(u64::from(span.length)))
                };
                (count.saturating_add(1), bytes.saturating_add(fenced_bytes))
            });
        self.direct_write_commit_groups
            .fetch_add(1, Ordering::Relaxed);
        self.direct_write_commit_items
            .fetch_add(items.len() as u64, Ordering::Relaxed);
        self.writer_persisted_direct_items
            .fetch_add(writer_persisted_items, Ordering::Relaxed);
        self.writer_persisted_direct_bytes
            .fetch_add(writer_persisted_bytes, Ordering::Relaxed);
        self.direct_write_merged_ranges
            .fetch_add(merged_ranges, Ordering::Relaxed);
        self.direct_write_merged_items
            .fetch_add(merged_items, Ordering::Relaxed);
        self.direct_write_merged_dirty_bytes
            .fetch_add(merged_dirty_bytes, Ordering::Relaxed);
        self.direct_write_prepare_ns
            .fetch_add(prepare_ns, Ordering::Relaxed);
        self.direct_write_state_lock_wait_ns
            .fetch_add(state_lock_wait_ns, Ordering::Relaxed);
        self.direct_write_overlap_check_ns.fetch_add(
            overlap_check_ns.min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        self.direct_write_materialize_ns
            .fetch_add(materialize_ns, Ordering::Relaxed);
        self.direct_write_payload_persist_ns
            .fetch_add(payload_persist_ns, Ordering::Relaxed);
        self.direct_write_state_build_ns
            .fetch_add(state_build_ns, Ordering::Relaxed);
        self.direct_write_state_persist_ns
            .fetch_add(state_persist_ns, Ordering::Relaxed);
        self.direct_write_publish_ns
            .fetch_add(publish_ns, Ordering::Relaxed);
        self.direct_write_trace_ns
            .fetch_add(trace_ns, Ordering::Relaxed);
        self.direct_write_total_ns
            .fetch_add(total_ns, Ordering::Relaxed);
        self.small_cell_commits
            .fetch_add(packed_commit_items, Ordering::Relaxed);
        self.small_cell_payload_bytes
            .fetch_add(packed_payload_bytes, Ordering::Relaxed);
        self.small_cell_payload_persist_bytes
            .fetch_add(packed_payload_persist_bytes, Ordering::Relaxed);
        Ok(results)
    }

    /// Establish one durable recovery cut for every lifecycle transition
    /// currently visible in this authority. The state-log delta is computed
    /// from the last durable state, so an arbitrary number of deferred
    /// publications collapse into one append and one persistence barrier.
    pub fn persist_deferred_state(&self) -> Result<u64, Error> {
        // Capture V while holding the state lock, then release it before the
        // expensive provider operation. Ordinary publications may continue
        // into a newer volatile suffix while this dependency-closed prefix is
        // being made durable. `durability_cut` serializes captured prefixes.
        let capture_lock_started = Instant::now();
        let state = self.lock_state()?;
        self.deferred_state_capture_lock_wait_ns.fetch_add(
            u64::try_from(capture_lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let _cut = self.durability_cut.lock().map_err(|_| Error::Io)?;
        let capture_started = Instant::now();
        let captured = self.capture_state_cut_locked(&state)?;
        self.deferred_state_delta_capture_ns.fetch_add(
            u64::try_from(capture_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let layout_epoch = captured.layout_epoch;
        let dependencies = self.pending_payloads_through(layout_epoch)?;
        drop(state);

        let dependency_started = Instant::now();
        self.close_payload_dependencies(&dependencies)?;
        let dependency_ns =
            u64::try_from(dependency_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.deferred_state_dependency_close_ns
            .fetch_add(dependency_ns, Ordering::Relaxed);
        if matches!(
            self.payload_persistence_owner,
            PayloadPersistenceOwner::WriterReceipt | PayloadPersistenceOwner::PlacementRouted
        ) {
            self.deferred_state_receipt_wait_ns
                .fetch_add(dependency_ns, Ordering::Relaxed);
        }
        let append_started = Instant::now();
        self.append_captured_state_cut(captured)?;
        self.deferred_state_append_ns.fetch_add(
            u64::try_from(append_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.complete_payloads_through(layout_epoch)?;
        *self
            .pending_deferred_state_cut
            .lock()
            .map_err(|_| Error::Io)? = None;
        Ok(layout_epoch)
    }

    /// Try to close the oldest captured authority prefix without waiting for
    /// a writer receipt.  The first miss retains both the exact state delta
    /// and its matching visibility sequence.  A later retry therefore cannot
    /// mistake a newer V suffix for part of the already requested durable
    /// prefix.  Missing evidence returns `Ok(None)`; it is never converted to
    /// success by a timeout.
    pub fn persist_ready_deferred_state(
        &self,
        visible_sequence: u64,
    ) -> Result<Option<u64>, Error> {
        if visible_sequence == 0 || !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Invalid);
        }

        let capture_lock_started = Instant::now();
        let state = self.lock_state()?;
        self.deferred_state_capture_lock_wait_ns.fetch_add(
            u64::try_from(capture_lock_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let _cut = self.durability_cut.lock().map_err(|_| Error::Io)?;
        let mut pending_cut = self
            .pending_deferred_state_cut
            .lock()
            .map_err(|_| Error::Io)?;
        let resumed_cut = pending_cut.is_some();
        if pending_cut.is_none() {
            let capture_started = Instant::now();
            let cut = self.capture_state_cut_locked(&state)?;
            self.deferred_state_delta_capture_ns.fetch_add(
                u64::try_from(capture_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            *pending_cut = Some(PendingDeferredStateCut {
                visible_sequence,
                dependencies: self.pending_payloads_through(cut.layout_epoch)?,
                cut,
            });
        }
        if pending_cut
            .as_ref()
            .is_some_and(|cut| cut.visible_sequence > visible_sequence)
        {
            self.healthy.store(false, Ordering::Release);
            return Err(Error::Invalid);
        }
        let layout_epoch = pending_cut
            .as_ref()
            .map(|pending| pending.cut.layout_epoch)
            .ok_or(Error::Io)?;
        let dependencies = &pending_cut.as_ref().ok_or(Error::Io)?.dependencies;
        drop(state);

        if !self.payload_dependencies_ready(&dependencies)? {
            let occurrence = self
                .deferred_state_not_ready_cuts
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            // A not-ready cut is normally short lived. Sample powers of two
            // so a genuine progress failure exposes the exact missing proof
            // without turning a retry loop into an unbounded logging path.
            if occurrence.is_power_of_two() {
                let ledger = self.host_persist_receipts.lock().map_err(|_| Error::Io)?;
                let writer_dependencies = dependencies
                    .iter()
                    .filter(|dependency| {
                        self.payload_persistence_owner
                            .uses_writer_receipt_for(dependency.physical)
                    })
                    .collect::<Vec<_>>();
                let missing = writer_dependencies
                    .iter()
                    .filter(|dependency| {
                        !ledger
                            .by_dependency
                            .get(&dependency.dependency_id())
                            .is_some_and(|receipt| dependency.matches(*receipt))
                    })
                    .copied()
                    .collect::<Vec<_>>();
                if let Some(first) = missing.first() {
                    eprintln!(
                        "LEGOFS_DURABLE_CUT_PENDING reason=writer-receipt occurrence={} cut_visible={} layout_epoch={} dependencies={} writer_dependencies={} missing={} ledger_entries={} first_file={} first_publication={:?} first_op={} first_extent={} first_extent_generation={} first_writer_domain={} first_mapping_offset={} first_mapping_length={} first_range_count={} first_range_bytes={} first_physical={:?}",
                        occurrence,
                        pending_cut
                            .as_ref()
                            .map(|cut| cut.visible_sequence)
                            .unwrap_or(visible_sequence),
                        layout_epoch,
                        dependencies.len(),
                        writer_dependencies.len(),
                        missing.len(),
                        ledger.by_dependency.len(),
                        first.file_id,
                        first.publication_identity,
                        first.op_id,
                        first.extent_id,
                        first.extent_generation,
                        first.writer_domain_id,
                        first.mapping_offset,
                        first.mapping_length,
                        first.range_count,
                        first.range_bytes,
                        first.physical,
                    );
                } else {
                    eprintln!(
                        "LEGOFS_DURABLE_CUT_PENDING reason=unknown occurrence={} cut_visible={} layout_epoch={} dependencies={} writer_dependencies={} missing=0 ledger_entries={}",
                        occurrence,
                        pending_cut
                            .as_ref()
                            .map(|cut| cut.visible_sequence)
                            .unwrap_or(visible_sequence),
                        layout_epoch,
                        dependencies.len(),
                        writer_dependencies.len(),
                        ledger.by_dependency.len(),
                    );
                }
            }
            return Ok(None);
        }

        let authority_dependencies = dependencies
            .iter()
            .filter(|dependency| {
                self.payload_persistence_owner
                    .uses_authority_persist_for(dependency.physical)
            })
            .count();
        let writer_dependencies = dependencies.len().saturating_sub(authority_dependencies);
        let dependency_bytes = dependencies.iter().fold(0u64, |bytes, dependency| {
            bytes.saturating_add(dependency.range_bytes)
        });
        let diagnostic_cut = resumed_cut || dependencies.len() >= 64;
        let cut_started = Instant::now();
        if diagnostic_cut {
            eprintln!(
                "LEGOFS_DURABLE_CUT_BEGIN cut_visible={} layout_epoch={} dependencies={} dependency_bytes={} authority_dependencies={} writer_dependencies={} resumed={}",
                pending_cut
                    .as_ref()
                    .map(|cut| cut.visible_sequence)
                    .unwrap_or(visible_sequence),
                layout_epoch,
                dependencies.len(),
                dependency_bytes,
                authority_dependencies,
                writer_dependencies,
                resumed_cut,
            );
        }
        let pending = pending_cut.take().ok_or(Error::Io)?;
        drop(pending_cut);
        let dependencies = &pending.dependencies;
        let dependency_started = Instant::now();
        self.close_payload_dependencies(&dependencies)?;
        let dependency_ns =
            u64::try_from(dependency_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.deferred_state_dependency_close_ns
            .fetch_add(dependency_ns, Ordering::Relaxed);
        if matches!(
            self.payload_persistence_owner,
            PayloadPersistenceOwner::WriterReceipt | PayloadPersistenceOwner::PlacementRouted
        ) {
            self.deferred_state_receipt_wait_ns
                .fetch_add(dependency_ns, Ordering::Relaxed);
        }
        let append_started = Instant::now();
        self.append_captured_state_cut(pending.cut)?;
        self.deferred_state_append_ns.fetch_add(
            u64::try_from(append_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.complete_payloads_through(layout_epoch)?;
        if resumed_cut {
            self.deferred_state_resumed_cuts
                .fetch_add(1, Ordering::Relaxed);
        }
        if diagnostic_cut {
            eprintln!(
                "LEGOFS_DURABLE_CUT_COMPLETE cut_visible={} layout_epoch={} dependencies={} dependency_bytes={} dependency_ns={} total_ns={}",
                pending.visible_sequence,
                layout_epoch,
                dependencies.len(),
                dependency_bytes,
                dependency_ns,
                cut_started.elapsed().as_nanos(),
            );
        }
        Ok(Some(pending.visible_sequence))
    }

    /// Gracefully return arena slots that the client never published. The
    /// client attests that no writable mapping remains; acquiring each granted
    /// range supplies the coherence fence. Dense slots return to the free list;
    /// packed cells retire under their durable segment claim and still require
    /// segment sanitization before physical reuse.
    pub fn release_direct_write_arena(
        &self,
        owner: u64,
        leases: &[LifecycleLease],
    ) -> Result<usize, Error> {
        self.release_direct_write_arena_with_recovery(owner, leases, false)
    }

    /// Return only exact unused grants, without joining unrelated visible
    /// writes. The caller attests that all supplied mappings are gone.
    pub fn release_direct_write_arena_independent(
        &self,
        owner: u64,
        leases: &[LifecycleLease],
    ) -> Result<usize, Error> {
        self.release_direct_write_arena_with_recovery(owner, leases, true)
    }

    fn release_direct_write_arena_with_recovery(
        &self,
        owner: u64,
        leases: &[LifecycleLease],
        independent: bool,
    ) -> Result<usize, Error> {
        if owner == 0 || leases.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize {
            return Err(Error::Invalid);
        }
        if leases.is_empty() {
            return Ok(0);
        }
        let mut state = self.lock_state()?;
        let mut validated = Vec::with_capacity(leases.len());
        let mut packed = Vec::new();
        let mut seen = HashSet::new();
        for lease in leases {
            if lease.owner != owner
                || lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                || !seen.insert(lease.op_id)
            {
                return Err(Error::Invalid);
            }
            let record = self
                .direct_grants
                .lock()
                .map_err(|_| Error::Io)?
                .get(&Self::direct_grant_key(*lease))
                .copied();
            if let Some(record) = record {
                if let LifecyclePhysicalRef::SmallCell(reference) = record.placement.physical {
                    let segment = state
                        .small_segments
                        .get(&reference.segment_id)
                        .ok_or(Error::Invalid)?;
                    if record.lease != *lease
                        || state.operations.contains_key(&lease.op_id)
                        || lease.lease_epoch != state.server_epoch
                        || lease.extent_generation != reference.cell_generation
                        || lease.range.length != record.placement.data_length
                        || Some(lease.range.start)
                            != lease
                                .op_id
                                .checked_mul(u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES))
                        || segment.owner != owner
                        || segment.generation != reference.segment_generation
                        || !matches!(
                            segment.state,
                            SmallSegmentState::ActiveAppend | SmallSegmentState::SealedLive
                        )
                        || record
                            .placement
                            .validate(self.backend.map_alignment(), self.backend.device_size())
                            .is_err()
                    {
                        return Err(Error::Invalid);
                    }
                    packed.push((record, reference));
                    continue;
                }
            }
            let operation = state
                .operations
                .get(&lease.op_id)
                .cloned()
                .ok_or(Error::NotFound)?;
            let old = state
                .extents
                .get(&lease.extent_id)
                .cloned()
                .ok_or(Error::NotFound)?;
            if !Self::operation_matches_lease(&operation, *lease)
                || operation.status.is_terminal()
                || !Self::candidate_matches(&old, *lease)
                || old.state != ExtentLifecycleState::Prepared
                || !old.live_lease
                || !old.direct_mapped
            {
                return Err(Error::Invalid);
            }
            validated.push((*lease, old));
        }
        let ownership_ranges = validated
            .iter()
            .map(|(lease, _)| (*lease, 0, lease.range.length))
            .collect::<Vec<_>>();
        if !ownership_ranges.is_empty() {
            self.acquire_direct_dirty_ranges(&ownership_ranges)?;
        }

        if !packed.is_empty() {
            let ranges = packed
                .iter()
                .map(|(record, reference)| BackendSmallRange {
                    reference: *reference,
                    offset: 0,
                    length: record.placement.data_length as usize,
                })
                .collect::<Vec<_>>();
            self.backend.acquire_packed_small_ranges(&ranges)?;
            self.coherent_acquire_ops
                .fetch_add(ranges.len() as u64, Ordering::Relaxed);
            self.coherent_acquire_bytes.fetch_add(
                ranges.iter().map(|range| range.length as u64).sum(),
                Ordering::Relaxed,
            );
            self.small_segment_pool
                .lock()
                .map_err(|_| Error::Io)?
                .as_mut()
                .ok_or(Error::Io)?
                .retire_unpublished_batch(
                    owner,
                    &packed
                        .iter()
                        .map(|(_, reference)| *reference)
                        .collect::<Vec<_>>(),
                )
                .map_err(|_| Error::Invalid)?;
        }

        let mut transitions = Vec::with_capacity(validated.len());
        for (lease, old) in validated {
            let free = ExtentRecord::free(old.generation, old.lease_epoch, old.physical);
            state.extents.insert(lease.extent_id, free.clone());
            self.add_reusable_locked(&mut state, lease.extent_id)?;
            let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
            result.status = LifecycleOperationStatus::Success;
            if independent {
                // Returning an unpublished arena has no data publication epoch.
                // Its prepare-time V may still be outside the durable prefix;
                // do not falsely certify that unrelated epoch as durable.
                result.layout_epoch = 0;
            }
            result.error.clear();
            self.forget_direct_grant(lease)?;
            transitions.push((lease.extent_id, old, free));
        }
        if !transitions.is_empty() {
            if independent {
                let mut write_set = LifecycleWriteSet::default();
                for (id, old, _) in &transitions {
                    write_set
                        .extents
                        .insert(*id, *state.extents.dirty.get(id).ok_or(Error::Io)?);
                    write_set.operations.insert(
                        old.op_id,
                        *state.operations.dirty.get(&old.op_id).ok_or(Error::Io)?,
                    );
                    write_set
                        .reusable
                        .insert(*id, *state.reusable.dirty.get(id).ok_or(Error::Io)?);
                }
                self.persist_independent_recovery_delta_locked(write_set, |delta| {
                    for (id, old, free) in &transitions {
                        delta.extents.insert(*id, Some(free.clone()));
                        delta.operations.insert(
                            old.op_id,
                            Some(state.operations.get(&old.op_id).ok_or(Error::Io)?.clone()),
                        );
                        delta.reusable.insert(*id, true);
                    }
                    Ok(())
                })?;
            } else {
                self.persist_locked(&mut state)?;
            }
        }
        // Runtime-only cells retain their durable segment claim. Retirement
        // is not sanitization or permission to reuse the physical segment.
        for (record, _) in packed {
            self.forget_direct_grant(record.lease)?;
        }
        drop(state);
        for (extent_id, old, free) in transitions {
            self.emit_transition(
                "arena_release",
                &old,
                &free,
                extent_id,
                "",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        Ok(leases.len())
    }

    /// Complete a clean process teardown in one server operation. Every live
    /// write candidate must be an unused owner-private arena slot and every
    /// read mapping must already have been released by the client. Anything
    /// else is an uncertain teardown and must fall back to `owner_died`, which
    /// quarantines rather than reuses storage.
    pub fn release_owner_gracefully(&self, owner: u64) -> Result<usize, Error> {
        self.release_owner_gracefully_with_unmapped(owner, &[])
    }

    /// `never_mapped_arena_leases` is a trusted graceful-shutdown attestation:
    /// these grants never left the client's refill pool, so no CPU can retain
    /// their lines. Every supplied lease is checked against authoritative live
    /// state. Omitted candidates still receive the normal hardware revoke.
    pub fn release_owner_gracefully_with_unmapped(
        &self,
        owner: u64,
        never_mapped_arena_leases: &[LifecycleLease],
    ) -> Result<usize, Error> {
        let attestations = never_mapped_arena_leases
            .iter()
            .map(|lease| (lease.op_id, Some(*lease)))
            .collect::<Vec<_>>();
        self.release_owner_gracefully_with_unmapped_attestations(owner, &attestations)
    }

    /// Compact form used by the fixed-size CXL serving ABI. Legacy extent
    /// operation IDs resolve through durable state. Packed runtime-only cell
    /// grants resolve through the current ServingGate's private grant table;
    /// restart discards that table and therefore cannot accept a stale compact
    /// attestation.
    pub fn release_owner_gracefully_with_unmapped_op_ids(
        &self,
        owner: u64,
        never_mapped_arena_op_ids: &[u64],
    ) -> Result<usize, Error> {
        let attestations = never_mapped_arena_op_ids
            .iter()
            .map(|op_id| (*op_id, None))
            .collect::<Vec<_>>();
        self.release_owner_gracefully_with_unmapped_attestations(owner, &attestations)
    }

    fn release_owner_gracefully_with_unmapped_attestations(
        &self,
        owner: u64,
        never_mapped_arena_attestations: &[(u64, Option<LifecycleLease>)],
    ) -> Result<usize, Error> {
        if owner == 0 {
            return Err(Error::Invalid);
        }
        let mut supplied_op_ids = HashSet::with_capacity(never_mapped_arena_attestations.len());
        for (op_id, _) in never_mapped_arena_attestations {
            if *op_id == 0 || !supplied_op_ids.insert(*op_id) {
                return Err(Error::Invalid);
            }
        }
        let mut state = self.lock_state()?;
        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        if registry.active.values().any(|lease| lease.owner == owner)
            || registry
                .active_snapshots
                .values()
                .any(|snapshot| snapshot.lease.owner == owner)
        {
            return Err(Error::Invalid);
        }

        let packed_grants = {
            let direct_grants = self.direct_grants.lock().map_err(|_| Error::Io)?;
            direct_grants
                .values()
                .filter(|record| {
                    record.lease.owner == owner
                        && matches!(
                            record.placement.physical,
                            LifecyclePhysicalRef::SmallCell(_)
                        )
                })
                .copied()
                .collect::<Vec<_>>()
        };
        let mut packed_by_op_id = BTreeMap::new();
        for record in &packed_grants {
            if packed_by_op_id
                .insert(record.lease.op_id, *record)
                .is_some()
            {
                return Err(Error::Io);
            }
            let lease = record.lease;
            let LifecyclePhysicalRef::SmallCell(reference) = record.placement.physical else {
                return Err(Error::Io);
            };
            let expected_start = lease
                .op_id
                .checked_mul(u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOT_BYTES))
                .ok_or(Error::Invalid)?;
            let segment = state
                .small_segments
                .get(&reference.segment_id)
                .ok_or(Error::Io)?;
            if state.operations.contains_key(&lease.op_id)
                || lease.owner != owner
                || lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                || lease.range.start != expected_start
                || lease.range.length != record.placement.data_length
                || lease.extent_generation != reference.cell_generation
                || lease.lease_epoch != state.server_epoch
                || segment.owner != owner
                || segment.generation != reference.segment_generation
                || !matches!(
                    segment.state,
                    SmallSegmentState::ActiveAppend | SmallSegmentState::SealedLive
                )
                || record
                    .placement
                    .validate(self.backend.map_alignment(), self.backend.device_size())
                    .is_err()
            {
                return Err(Error::Io);
            }
        }

        let mut never_mapped = HashMap::with_capacity(never_mapped_arena_attestations.len());
        for (op_id, supplied_lease) in never_mapped_arena_attestations {
            if *op_id == 0 || never_mapped.contains_key(op_id) {
                return Err(Error::Invalid);
            }
            let lease = if let Some(operation) = state.operations.get(op_id) {
                let lease = operation.lease().ok_or(Error::Invalid)?;
                if supplied_lease.is_some_and(|supplied| supplied != lease)
                    || lease.owner != owner
                    || lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                {
                    return Err(Error::Invalid);
                }
                let old = state.extents.get(&lease.extent_id).ok_or(Error::NotFound)?;
                if operation.status.is_terminal()
                    || !Self::operation_matches_lease(operation, lease)
                    || !Self::candidate_matches(old, lease)
                    || old.state != ExtentLifecycleState::Prepared
                    || !old.live_lease
                    || !old.direct_mapped
                    || old.fenced
                {
                    return Err(Error::Invalid);
                }
                lease
            } else {
                let record = packed_by_op_id.get(op_id).ok_or(Error::NotFound)?;
                let lease = record.lease;
                let LifecyclePhysicalRef::SmallCell(reference) = record.placement.physical else {
                    return Err(Error::Io);
                };
                let segment = state
                    .small_segments
                    .get(&reference.segment_id)
                    .ok_or(Error::NotFound)?;
                if supplied_lease.is_some_and(|supplied| supplied != lease)
                    || lease.owner != owner
                    || lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                    || lease.op_id != *op_id
                    || lease.extent_generation != reference.cell_generation
                    || lease.lease_epoch != state.server_epoch
                    || lease.range.length != record.placement.data_length
                    || segment.owner != owner
                    || segment.generation != reference.segment_generation
                    || !matches!(
                        segment.state,
                        SmallSegmentState::ActiveAppend | SmallSegmentState::SealedLive
                    )
                    || record
                        .placement
                        .validate(self.backend.map_alignment(), self.backend.device_size())
                        .is_err()
                {
                    return Err(Error::Invalid);
                }
                lease
            };
            never_mapped.insert(*op_id, lease);
        }

        let mut validated = Vec::new();
        for old in state
            .extents
            .values()
            .filter(|extent| extent.owner == owner && extent.state.is_candidate())
            .cloned()
        {
            let operation = state.operations.get(&old.op_id).cloned().ok_or(Error::Io)?;
            let lease = operation.lease().ok_or(Error::Io)?;
            if operation.status.is_terminal()
                || lease.file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID
                || !Self::operation_matches_lease(&operation, lease)
                || !Self::candidate_matches(&old, lease)
                || old.state != ExtentLifecycleState::Prepared
                || !old.live_lease
                || !old.direct_mapped
                || old.fenced
            {
                return Err(Error::Invalid);
            }
            validated.push((lease, old));
        }

        let ownership_ranges = validated
            .iter()
            .filter(|(lease, _)| !never_mapped.contains_key(&lease.op_id))
            .map(|(lease, _)| (*lease, 0, lease.range.length))
            .collect::<Vec<_>>();
        self.acquire_direct_dirty_ranges(&ownership_ranges)?;

        let packed_ownership_ranges = packed_grants
            .iter()
            .filter(|record| !never_mapped.contains_key(&record.lease.op_id))
            .map(|record| {
                let LifecyclePhysicalRef::SmallCell(reference) = record.placement.physical else {
                    return Err(Error::Io);
                };
                Ok(BackendSmallRange {
                    reference,
                    offset: 0,
                    length: record.lease.range.length as usize,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        if !packed_ownership_ranges.is_empty() {
            self.backend
                .acquire_packed_small_ranges(&packed_ownership_ranges)?;
            self.coherent_acquire_ops
                .fetch_add(packed_ownership_ranges.len() as u64, Ordering::Relaxed);
            self.coherent_acquire_bytes.fetch_add(
                packed_ownership_ranges
                    .iter()
                    .map(|range| range.length as u64)
                    .sum(),
                Ordering::Relaxed,
            );
        }

        let sealed_segments = {
            let mut pool = self.small_segment_pool.lock().map_err(|_| Error::Io)?;
            let mut staged = pool.clone();
            let sealed = match staged.as_mut() {
                Some(staged) => {
                    for record in &packed_grants {
                        let LifecyclePhysicalRef::SmallCell(reference) = record.placement.physical
                        else {
                            return Err(Error::Io);
                        };
                        staged
                            .retire_unpublished(owner, reference)
                            .map_err(|_| Error::Invalid)?;
                    }
                    staged.seal_owner(owner).map_err(|_| Error::Invalid)?
                }
                None if packed_grants.is_empty() => Vec::new(),
                None => return Err(Error::Io),
            };
            // Install while the clone's source is still locked. A concurrent
            // cut may complete other owners' cells once this lock is dropped;
            // never overwrite those completions after persist_locked.
            *pool = staged;
            sealed
        };

        let mut transitions = Vec::with_capacity(validated.len());
        for (lease, old) in validated {
            let free = ExtentRecord::free(old.generation, old.lease_epoch, old.physical);
            state.extents.insert(lease.extent_id, free.clone());
            self.add_reusable_locked(&mut state, lease.extent_id)?;
            let operation = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
            operation.status = LifecycleOperationStatus::Success;
            operation.error.clear();
            transitions.push((lease.extent_id, old, free));
        }
        let mut segment_state_changed = false;
        for (segment_id, segment_state) in sealed_segments {
            let segment = state.small_segments.get_mut(&segment_id).ok_or(Error::Io)?;
            if segment.owner != owner {
                return Err(Error::Io);
            }
            if segment.state != segment_state {
                segment.state = segment_state;
                segment_state_changed = true;
            }
        }

        // ReleaseOwner is the protocol retirement point for this owner. The
        // client has already closed its direct-mutation dependencies and will
        // issue no further mutation or status replay on this identity. Keep
        // every nonterminal record fail-closed; only terminal idempotency
        // history can be forgotten.
        let owner_operation_ids = state
            .operations
            .iter()
            .filter_map(|(op_id, operation)| {
                (operation.owner == owner).then_some((*op_id, operation.status))
            })
            .collect::<Vec<_>>();
        if owner_operation_ids
            .iter()
            .any(|(_, status)| !status.is_terminal())
        {
            return Err(Error::Invalid);
        }
        for (op_id, _) in &owner_operation_ids {
            state.operations.remove(op_id).ok_or(Error::Io)?;
        }
        if !transitions.is_empty() || segment_state_changed || !owner_operation_ids.is_empty() {
            self.compact_state_locked(&mut state)?;
            self.clean_owner_history_compactions
                .fetch_add(1, Ordering::Relaxed);
            self.clean_owner_operations_pruned.fetch_add(
                u64::try_from(owner_operation_ids.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        self.forget_owner_direct_grants(owner)?;
        registry
            .released
            .retain(|_, released| released.lease.owner != owner);
        registry
            .released_snapshots
            .retain(|_, released| released.lease.owner != owner);
        registry.released_snapshot_range_count = registry
            .released_snapshots
            .values()
            .map(|released| released.generations.len() + released.mapped_ranges.len())
            .sum();
        drop(registry);
        drop(state);

        for (extent_id, old, free) in &transitions {
            self.emit_transition(
                "arena_release",
                old,
                free,
                *extent_id,
                "owner_release",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        Ok(transitions.len().saturating_add(packed_grants.len()))
    }

    /// Seal a client-mapped candidate after the trusted client has dropped its
    /// exact mapping. The server acquires only the cache lines intersecting the
    /// dirty range so BI returns modified data before persistence. The checksum
    /// argument is an optional caller-side observation tag, not a coherence or
    /// commit condition derived by rescanning the payload.
    pub fn store_direct(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        expected_full_checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        self.store_direct_with_barrier(
            lease,
            dirty_offset,
            dirty_length,
            expected_full_checksum,
            failpoint,
            true,
        )
    }

    fn store_direct_with_barrier(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        expected_full_checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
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
            if old.checksum != expected_full_checksum {
                return Err(Error::Invalid);
            }
            self.emit_transition_with_physical_range(
                "store_direct_begin",
                &old,
                &old,
                lease.extent_id,
                "duplicate_request",
                LifecycleOperationStatus::Pending,
                "",
                failpoint.as_ref(),
                mapping,
                trace_layout_epoch,
            )?;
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
                "duplicate_request",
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
            "dirty_range_ownership",
            LifecycleOperationStatus::Pending,
            "",
            failpoint.as_ref(),
            mapping,
            trace_layout_epoch,
        )?;
        self.acquire_direct_dirty_range(lease, dirty_offset, dirty_length)?;

        let mut new = old.clone();
        new.state = ExtentLifecycleState::Writing;
        new.live_lease = false;
        new.fenced = true;
        new.checksum = expected_full_checksum;
        state.extents.insert(lease.extent_id, new.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.checksum = expected_full_checksum;
        let result = result.clone();
        self.persist_locked_with_barrier(&mut state, durable_success)?;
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
            "dirty_range_ownership",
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
        self.store_blob_with_barrier(lease, dirty_offset, data, failpoint, true, true)
    }

    fn store_blob_with_barrier(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        data: &[u8],
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
        checksum_payload: bool,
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
        let checksum = if checksum_payload {
            self.candidate_checksum(lease)?
        } else {
            LIFECYCLE_NO_PAYLOAD_CHECKSUM
        };
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Writing;
        new.checksum = checksum;
        state.extents.insert(lease.extent_id, new.clone());
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.checksum = checksum;
        let result = result.clone();
        self.persist_locked_with_barrier(&mut state, durable_success)?;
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

    /// Complete a server-owned partial-range Blob update with one externally
    /// durable lifecycle cut. Unlike direct writes, no candidate mapping is
    /// exposed, so reserve/prepare/store/commit may remain non-durable until
    /// the payload has reached its persistence domain and `publish` records
    /// the new generation. Recovery either retains the old layout or observes
    /// the complete new one; a backend allocation not referenced by a durable
    /// lifecycle frame is reclaimed as an orphan.
    pub fn write_blob_atomic(
        &self,
        request: LifecycleReserveRequest,
        dirty_offset: u32,
        data: &[u8],
    ) -> Result<LifecycleOperationResult, Error> {
        self.write_blob_atomic_with_barrier(request, dirty_offset, data, true)
    }

    fn write_blob_atomic_with_barrier(
        &self,
        request: LifecycleReserveRequest,
        dirty_offset: u32,
        data: &[u8],
        durable_success: bool,
    ) -> Result<LifecycleOperationResult, Error> {
        if request.failpoint.is_some() || data.is_empty() {
            return Err(Error::Invalid);
        }
        let mut result = self.reserve_with_barrier(request, false)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        let lease = result.lease().ok_or(Error::Io)?;
        result = self.prepare_with_barrier(lease, None, false)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.store_blob_with_barrier(lease, dirty_offset, data, None, false, false)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.persist_with_barrier(lease, None, false)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = self.commit_with_barrier(lease, result.checksum, None, false)?;
        if result.status.is_terminal() {
            return Ok(result);
        }
        self.publish_with_barrier(lease, None, durable_success)
    }

    pub fn persist(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
    ) -> Result<LifecycleOperationResult, Error> {
        self.persist_with_barrier(lease, failpoint, true)
    }

    fn persist_with_barrier(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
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
            self.persist_locked(&mut state)?;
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
            self.persist_locked(&mut state)?;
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
        self.payload_persist_ops.fetch_add(1, Ordering::Relaxed);
        self.payload_persist_bytes
            .fetch_add(u64::from(lease.range.length), Ordering::Relaxed);
        let mut new = old.clone();
        new.persisted = true;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked_with_barrier(&mut state, durable_success)?;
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
        self.commit_with_barrier(lease, expected_checksum, failpoint, true)
    }

    fn commit_with_barrier(
        &self,
        lease: LifecycleLease,
        expected_checksum: u64,
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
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
            return Ok(operation);
        }
        if old.state != ExtentLifecycleState::Writing || old.checksum != expected_checksum {
            return Err(Error::Invalid);
        }
        let mut new = old.clone();
        new.state = ExtentLifecycleState::Committed;
        new.committed = true;
        state.extents.insert(lease.extent_id, new.clone());
        self.persist_locked_with_barrier(&mut state, durable_success)?;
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
        self.publish_with_barrier(lease, failpoint, true)
    }

    fn publish_with_barrier(
        &self,
        lease: LifecycleLease,
        failpoint: Option<LifecycleFailpointSpec>,
        durable_success: bool,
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
            self.persist_locked_with_barrier(&mut state, durable_success)?;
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
        let mut recycled = None;
        let revoke_in_flight = failpoint
            .as_ref()
            .is_some_and(|spec| spec.point == LifecycleFailpoint::RevokeInFlight);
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
            if !durable_success {
                self.defer_retirement_locked(DeferredRetirement {
                    layout_epoch: state.layout_epoch.checked_add(1).ok_or(Error::NoSpace)?,
                    extent_id: *retired_id,
                    generation: retired_old.generation,
                })?;
            } else if !revoke_in_flight {
                recycled = self.auto_recycle_unmapped_locked(&mut state, *retired_id)?;
            }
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
                physical: published.physical,
            },
        );
        let result = state.operations.get_mut(&lease.op_id).ok_or(Error::Io)?;
        result.status = LifecycleOperationStatus::Success;
        result.layout_epoch = publish_epoch;
        result.error.clear();
        let result = result.clone();
        self.persist_locked_with_barrier(&mut state, durable_success)?;
        // Durable authority is established first. A new generation is armed
        // lazily by its first read grant; only an old extent that was actually
        // mapped can have cached readers and therefore needs invalidation
        // before the success reply/close boundary escapes the server.
        if let Some((retired_id, _)) = &retired {
            self.sync_publication_locked(&state, *retired_id)?;
        }
        self.forget_direct_grant(lease)?;
        let revoke_fault = self.arm_failpoint(
            &mut state,
            lease.op_id,
            LifecycleFailpoint::RevokeInFlight,
            failpoint.as_ref(),
        )?;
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
        if let Some(spec) = revoke_fault {
            self.execute_fault(spec, lease.op_id, lease.file_id, lease.range)?;
        }
        if let Some((recycled_id, retired, free)) = recycled {
            self.emit_transition(
                "recycle_unmapped",
                &retired,
                &free,
                recycled_id,
                "logical_reuse",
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

    /// Seal, persist and publish a production direct write with one final
    /// durability barrier. A crash before the barrier recovers the earlier
    /// prepared grant and quarantines it; a crash after it recovers Success.
    /// The failpoint path intentionally keeps using the public staged methods
    /// so every historical crash cut remains independently testable.
    pub fn finish_direct_write(
        &self,
        lease: LifecycleLease,
        dirty_offset: u32,
        dirty_length: u32,
        checksum: u64,
    ) -> Result<LifecycleOperationResult, Error> {
        let mut result = match self.store_direct_with_barrier(
            lease,
            dirty_offset,
            dirty_length,
            checksum,
            None,
            false,
        ) {
            Ok(result) => result,
            Err(_) => return self.fail_direct_finish(lease, "direct_store_failed"),
        };
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = match self.persist_with_barrier(lease, None, false) {
            Ok(result) => result,
            Err(_) => return self.fail_direct_finish(lease, "direct_persist_failed"),
        };
        if result.status.is_terminal() {
            return Ok(result);
        }
        result = match self.commit_with_barrier(lease, result.checksum, None, false) {
            Ok(result) => result,
            Err(_) => return self.fail_direct_finish(lease, "direct_commit_failed"),
        };
        if result.status.is_terminal() {
            return Ok(result);
        }
        self.publish(lease, None)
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
        let data = self.read_physical_range(layout.physical, 0, range.length as usize)?;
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
    /// generation. The in-memory `direct_mapped` guard is set before return
    /// without a per-read durability barrier. A later state barrier carries
    /// it naturally; restart conservatively guards every recovered published
    /// extent, so a lost release remains fail-closed for physical reuse.
    pub fn acquire_read(
        &self,
        owner: u64,
        file_id: u64,
        range: LogicalRange,
        region_id: FabricRegionId,
    ) -> Result<LifecycleReadGrant, Error> {
        self.acquire_reads(owner, file_id, &[range], region_id)?
            .pop()
            .flatten()
            .ok_or(Error::NotFound)
    }

    /// Acquire every published generation needed by one application read in
    /// one control-plane operation. Missing logical ranges are holes and are
    /// returned as `None`; all present generations are validated and armed
    /// before any lease becomes visible to the caller.
    pub fn acquire_reads(
        &self,
        owner: u64,
        file_id: u64,
        ranges: &[LogicalRange],
        region_id: FabricRegionId,
    ) -> Result<Vec<Option<LifecycleReadGrant>>, Error> {
        if owner == 0 || ranges.is_empty() || ranges.len() > LIFECYCLE_READ_BATCH_MAX {
            return Err(Error::Invalid);
        }
        let mut unique = BTreeSet::new();
        for range in ranges {
            range.validate()?;
            if !unique.insert(*range) {
                return Err(Error::Invalid);
            }
        }
        let state = self.lock_state()?;
        self.acquire_reads_locked(owner, file_id, ranges, region_id, state)
    }

    /// Plan at most `max_ranges` from an application byte read and acquire its
    /// immutable generations before releasing the EOF/layout state lock.
    pub fn acquire_byte_read(
        &self,
        owner: u64,
        file_id: u64,
        offset: u64,
        requested_length: u64,
        max_ranges: usize,
        region_id: FabricRegionId,
    ) -> Result<LifecycleByteReadPlan, Error> {
        if owner == 0 || max_ranges == 0 || max_ranges > LIFECYCLE_READ_BATCH_MAX {
            return Err(Error::Invalid);
        }
        offset.checked_add(requested_length).ok_or(Error::Invalid)?;
        let state = self.lock_state()?;
        let file = state
            .files
            .get(&file_id)
            .filter(|file| file.exists)
            .ok_or(Error::NotFound)?;
        let size = file
            .attributes
            .map(|attributes| attributes.size)
            .unwrap_or(0);
        let range_length = file.range_length;
        let mut length = requested_length.min(size.saturating_sub(offset));
        if length == 0 || range_length == 0 {
            return Ok(LifecycleByteReadPlan {
                offset,
                length,
                range_length,
                grants: Vec::new(),
            });
        }
        let granularity = u64::from(range_length);
        let within = offset % granularity;
        let capacity = granularity
            .checked_mul(max_ranges as u64)
            .and_then(|bytes| bytes.checked_sub(within))
            .ok_or(Error::Invalid)?;
        length = length.min(capacity);
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        let mut position = offset - within;
        let mut ranges = Vec::with_capacity(max_ranges);
        while position < end {
            ranges.push(LogicalRange::new(position, range_length)?);
            position = position.checked_add(granularity).ok_or(Error::Invalid)?;
        }
        let grants = self.acquire_reads_locked(owner, file_id, &ranges, region_id, state)?;
        Ok(LifecycleByteReadPlan {
            offset,
            length,
            range_length,
            grants,
        })
    }

    fn acquire_reads_locked(
        &self,
        owner: u64,
        file_id: u64,
        ranges: &[LogicalRange],
        region_id: FabricRegionId,
        mut state: MutexGuard<'_, LifecycleDurableState>,
    ) -> Result<Vec<Option<LifecycleReadGrant>>, Error> {
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let mut prepared = Vec::with_capacity(ranges.len());
        for range in ranges {
            let Some(layout) = state.layouts.get(&(file_id, *range)).cloned() else {
                prepared.push(None);
                continue;
            };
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
            let placement = self.mapping_placement_for(layout.physical, range.length)?;
            let publication = self
                .publication_mapping_for(layout.extent_id, layout.physical)
                .map(|publication| {
                    let control = publication.mapping;
                    let control_end = control
                        .offset
                        .checked_add(control.length)
                        .ok_or(Error::Io)?;
                    let descriptor_end = publication
                        .descriptor_offset
                        .checked_add(CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
                        .ok_or(Error::Io)?;
                    if control.length == 0
                        || self.backend.map_alignment() == 0
                        || !control.offset.is_multiple_of(self.backend.map_alignment())
                        || !control.length.is_multiple_of(self.backend.map_alignment())
                        || control_end > self.backend.device_size()
                        || publication.descriptor_offset < control.offset
                        || descriptor_end > control_end
                    {
                        return Err(Error::Io);
                    }
                    Ok(LifecyclePublicationGrant {
                        mapping_offset: control.offset,
                        mapping_length: control.length,
                        descriptor_offset: publication.descriptor_offset,
                    })
                })
                .transpose()?;
            prepared.push(Some((layout, old, placement, publication)));
        }
        let grant_count = prepared.iter().filter(|entry| entry.is_some()).count() as u64;
        let first_read_lease_id = if grant_count == 0 {
            0
        } else {
            self.next_read_lease_id
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    current.checked_add(grant_count).filter(|next| *next != 0)
                })
                .map_err(|_| Error::NoSpace)?
        };
        if grant_count != 0 && first_read_lease_id == 0 {
            return Err(Error::NoSpace);
        }
        let mut next_read_lease_id = first_read_lease_id;
        let mut grants = Vec::with_capacity(ranges.len());
        let mut transitions = Vec::with_capacity(grant_count as usize);
        for (range, prepared) in ranges.iter().zip(prepared) {
            let Some((layout, old, placement, publication)) = prepared else {
                grants.push(None);
                continue;
            };
            let lease = LifecycleReadLease {
                read_lease_id: next_read_lease_id,
                owner,
                server_epoch: state.server_epoch,
                file_id,
                range: *range,
                extent_id: layout.extent_id,
                extent_generation: layout.generation,
                layout_epoch: layout.layout_epoch,
            };
            next_read_lease_id = next_read_lease_id.checked_add(1).ok_or(Error::NoSpace)?;
            let mut new = old.clone();
            if !old.direct_mapped {
                new.direct_mapped = true;
                state.extents.insert(layout.extent_id, new.clone());
            }
            transitions.push((old.clone(), new, lease));
            grants.push(Some(LifecycleReadGrant {
                lease,
                region_id,
                mapping_offset: placement.mapping_offset,
                mapping_length: placement.mapping_length,
                data_length: range.length,
                data_offset: placement.data_offset,
                physical: layout.physical,
                checksum: old.checksum,
                publication,
            }));
        }
        for (_, _, lease) in &transitions {
            self.sync_publication_locked(&state, lease.extent_id)?;
        }
        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        for (_, _, lease) in &transitions {
            registry.insert_active(*lease)?;
        }
        let active_read_lease_ids = if self.trace.enabled() {
            registry.active.keys().copied().collect()
        } else {
            Vec::new()
        };
        drop(registry);
        drop(state);
        for (old, new, lease) in transitions {
            self.emit_read_transition(
                "grant_direct_read",
                &old,
                &new,
                lease,
                "read_only",
                LifecycleTraceConcurrencySnapshot {
                    active_candidate_op_ids: Vec::new(),
                    active_read_lease_ids: active_read_lease_ids.clone(),
                },
            )?;
        }
        Ok(grants)
    }

    /// Single-range read hot path. Larger batches and tracing retain the
    /// ordinary worker implementation. None installs no lease and changes no
    /// lifecycle/publication state (a reserved lease ID may be skipped).
    pub fn try_acquire_reads(
        &self,
        owner: u64,
        file_id: u64,
        ranges: &[LogicalRange],
        region_id: FabricRegionId,
    ) -> Result<Option<Vec<Option<LifecycleReadGrant>>>, Error> {
        if owner == 0 || ranges.is_empty() || ranges.len() > LIFECYCLE_READ_BATCH_MAX {
            return Err(Error::Invalid);
        }
        if ranges.len() != 1 || self.trace.enabled() {
            return Ok(None);
        }
        let range = ranges[0];
        range.validate()?;
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let mut state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        let mut registry = match self.read_leases.try_lock() {
            Ok(registry) => registry,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        if !state.files.get(&file_id).is_some_and(|file| file.exists) {
            return Err(Error::NotFound);
        }
        let Some(layout) = state.layouts.get(&(file_id, range)).cloned() else {
            return Ok(Some(vec![None]));
        };
        let old = state.extents.get(&layout.extent_id).ok_or(Error::Io)?;
        if old.state != ExtentLifecycleState::Published
            || !old.committed
            || !old.persisted
            || !old.published
            || old.generation != layout.generation
        {
            return Err(Error::Io);
        }
        let checksum = old.checksum;
        let descriptor = Self::publication_descriptor_locked(&state, layout.extent_id)?;
        let location = match layout.physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => BackendReadLocation::Window {
                window_id,
                block_index: block_index as usize,
            },
            LifecyclePhysicalRef::SmallCell(reference) => BackendReadLocation::SmallCell(reference),
        };
        // Reserve before descriptor mutation. IDs are unique across the normal
        // path too; a busy backend may consume an ID but never creates a lease.
        let read_lease_id = self
            .next_read_lease_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current
                    .checked_add(1)
                    .filter(|next| current != 0 && *next != 0)
            })
            .map_err(|_| Error::NoSpace)?;
        if registry.active.contains_key(&read_lease_id) {
            return Err(Error::Io);
        }
        let Some(armed) = self.backend.try_arm_read(location, descriptor)? else {
            return Ok(None);
        };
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
        let mut extent = state
            .extents
            .get(&layout.extent_id)
            .expect("validated extent under lock")
            .clone();
        if !extent.direct_mapped {
            extent.direct_mapped = true;
            state.extents.insert(layout.extent_id, extent);
        }
        registry.insert_active(lease)?;
        Ok(Some(vec![Some(LifecycleReadGrant {
            lease,
            region_id,
            mapping_offset: armed.data.offset,
            mapping_length: armed.data.length,
            data_length: range.length,
            data_offset: armed.data_offset,
            physical: layout.physical,
            checksum,
            publication: Some(LifecyclePublicationGrant {
                mapping_offset: armed.publication.mapping.offset,
                mapping_length: armed.publication.mapping.length,
                descriptor_offset: armed.publication.descriptor_offset,
            }),
        })]))
    }

    /// Collect at most one overflow entry, in logical-range order. Both
    /// snapshot callers hold the lifecycle lock: their work must depend on
    /// this file's bounded view, never the size of unrelated namespaces or an
    /// oversized target file. The extra entry preserves fail-closed rejection.
    fn bounded_file_layouts(
        state: &LifecycleDurableState,
        file_id: u64,
        maximum: usize,
    ) -> Vec<(LogicalRange, LayoutRecord)> {
        state
            .layouts
            .range((
                Bound::Included((
                    file_id,
                    LogicalRange {
                        start: 0,
                        length: 0,
                    },
                )),
                Bound::Included((
                    file_id,
                    LogicalRange {
                        start: u64::MAX,
                        length: u32::MAX,
                    },
                )),
            ))
            .take(maximum.saturating_add(1))
            .map(|((_, range), layout)| (*range, layout.clone()))
            .collect()
    }

    /// Reconstruct one immutable runtime layout directly from the durable
    /// current state. Every exposed generation receives the same conservative
    /// mapping guard used by server-issued snapshots; the command-free pilot
    /// deliberately never clears that guard during this server lifetime.
    fn direct_runtime_layout_snapshot(
        &self,
        file: crate::serving_transport::internal::FileId,
        expected: &crate::metadata::metadata::Metadata,
    ) -> Result<Option<DirectFileLayoutSnapshot>, Error> {
        let file_id = file.local_ino;
        let mut state = self.lock_state()?;
        let Some(file_record) = state.files.get(&file_id).cloned() else {
            return Ok(None);
        };
        if !file_record.exists {
            return Ok(None);
        }
        if let Some(attributes) = file_record.attributes {
            if usize::try_from(attributes.size).ok() != Some(expected.size)
                || attributes.mtime != expected.mtime
                || attributes.ctime != expected.ctime
            {
                // Metadata projection and lifecycle publication briefly have
                // separate runtime steps. An unmatched view falls back to the
                // CXL command instead of publishing a mixed version.
                return Ok(None);
            }
        } else if expected.size != 0 || file_record.range_length != 0 {
            return Ok(None);
        }

        let layouts = Self::bounded_file_layouts(&state, file_id, DIRECT_FILE_LAYOUT_MAX_RANGES);
        if layouts.len() > DIRECT_FILE_LAYOUT_MAX_RANGES {
            return Ok(None);
        }
        if (layouts.is_empty()) != (file_record.range_length == 0) {
            return Ok(None);
        }

        let mut entries = Vec::with_capacity(layouts.len());
        for (range, layout) in layouts {
            let old = state
                .extents
                .get(&layout.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            if old.state != ExtentLifecycleState::Published
                || !old.committed
                || !old.persisted
                || !old.published
                || old.file_id != file_id
                || old.range != range
                || old.generation != layout.generation
            {
                return Ok(None);
            }
            if !old.direct_mapped {
                let mut guarded = old.clone();
                guarded.direct_mapped = true;
                state.extents.insert(layout.extent_id, guarded);
            }
            self.sync_publication_locked(&state, layout.extent_id)?;
            let placement = match self.mapping_placement_for(layout.physical, range.length) {
                Ok(placement) => placement,
                Err(Error::NotSupported) => return Ok(None),
                Err(error) => return Err(error),
            };
            let publication = match self.publication_mapping_for(layout.extent_id, layout.physical)
            {
                Some(publication) => publication,
                None => return Ok(None),
            };
            let descriptor_end = publication
                .descriptor_offset
                .checked_add(CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
                .ok_or(Error::Io)?;
            let publication_end = publication
                .mapping
                .offset
                .checked_add(publication.mapping.length)
                .ok_or(Error::Io)?;
            if publication.mapping.length == 0
                || publication.descriptor_offset < publication.mapping.offset
                || descriptor_end > publication_end
            {
                return Err(Error::Io);
            }
            entries.push(LifecycleReadSnapshotEntry {
                range,
                extent_id: layout.extent_id,
                extent_generation: layout.generation,
                layout_epoch: layout.layout_epoch,
                mapping_offset: placement.mapping_offset,
                mapping_length: placement.mapping_length,
                data_length: placement.data_length,
                data_offset: placement.data_offset,
                physical: layout.physical,
                checksum: old.checksum,
                publication: Some(LifecyclePublicationGrant {
                    mapping_offset: publication.mapping.offset,
                    mapping_length: publication.mapping.length,
                    descriptor_offset: publication.descriptor_offset,
                }),
            });
        }
        Ok(Some(DirectFileLayoutSnapshot {
            file_id: file,
            server_epoch: state.server_epoch,
            layout_epoch: state.layout_epoch,
            range_length: file_record.range_length,
            entries,
        }))
    }

    /// Capture the complete current layout of a bounded file under one
    /// lifetime. Entries remain immutable and mapped generations cannot be
    /// recycled until release. A concurrent publish invalidates the old
    /// coherent descriptor, causing the client to discard and reacquire the
    /// snapshot before using that logical range again.
    pub fn acquire_read_snapshot(
        &self,
        owner: u64,
        file_id: u64,
        region_id: FabricRegionId,
    ) -> Result<LifecycleReadSnapshotGrant, Error> {
        self.acquire_read_snapshot_bounded(
            owner,
            file_id,
            region_id,
            LIFECYCLE_READ_SNAPSHOT_MAX_RANGES,
        )
    }

    /// Namespace shared indexes carry their entries outside the fixed SQ/CQ
    /// response. The caller supplies its bounded index capacity explicitly.
    pub(crate) fn acquire_read_snapshot_bounded(
        &self,
        owner: u64,
        file_id: u64,
        region_id: FabricRegionId,
        maximum: usize,
    ) -> Result<LifecycleReadSnapshotGrant, Error> {
        if owner == 0 || file_id == 0 {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        if !state
            .files
            .get(&file_id)
            .map(|file| file.exists)
            .unwrap_or(false)
        {
            return Err(Error::NotFound);
        }
        let layouts = Self::bounded_file_layouts(&state, file_id, maximum);
        if layouts.len() > maximum {
            return Err(Error::NotSupported);
        }

        let mut prepared = Vec::with_capacity(layouts.len());
        for (range, layout) in layouts {
            let old = state
                .extents
                .get(&layout.extent_id)
                .cloned()
                .ok_or(Error::Io)?;
            if old.state != ExtentLifecycleState::Published
                || !old.committed
                || !old.persisted
                || !old.published
                || old.file_id != file_id
                || old.range != range
                || old.generation != layout.generation
            {
                return Err(Error::Io);
            }
            let placement = self.mapping_placement_for(layout.physical, range.length)?;
            let publication = self
                .publication_mapping_for(layout.extent_id, layout.physical)
                .map(|publication| {
                    let control = publication.mapping;
                    let control_end = control
                        .offset
                        .checked_add(control.length)
                        .ok_or(Error::Io)?;
                    let descriptor_end = publication
                        .descriptor_offset
                        .checked_add(CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
                        .ok_or(Error::Io)?;
                    if control.length == 0
                        || self.backend.map_alignment() == 0
                        || !control.offset.is_multiple_of(self.backend.map_alignment())
                        || !control.length.is_multiple_of(self.backend.map_alignment())
                        || control_end > self.backend.device_size()
                        || publication.descriptor_offset < control.offset
                        || descriptor_end > control_end
                    {
                        return Err(Error::Io);
                    }
                    Ok(LifecyclePublicationGrant {
                        mapping_offset: control.offset,
                        mapping_length: control.length,
                        descriptor_offset: publication.descriptor_offset,
                    })
                })
                .transpose()?
                .ok_or(Error::NotSupported)?;
            prepared.push((range, layout, old, placement, publication));
        }

        let read_snapshot_id = self
            .next_read_lease_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1).filter(|next| *next != 0)
            })
            .map_err(|_| Error::NoSpace)?;
        if read_snapshot_id == 0 {
            return Err(Error::NoSpace);
        }
        let lease = LifecycleReadSnapshotLease {
            read_snapshot_id,
            owner,
            server_epoch: state.server_epoch,
            file_id,
            layout_epoch: state.layout_epoch,
        };

        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        let mut entries = Vec::with_capacity(prepared.len());
        let mut generations = Vec::with_capacity(prepared.len());
        let mut snapshot_ranges = Vec::with_capacity(prepared.len());
        let mut newly_armed = Vec::new();
        for (range, layout, old, placement, publication) in prepared {
            let generation = (layout.extent_id, layout.generation);
            let descriptor_already_armed = registry.active_generations.contains_key(&generation);
            if !old.direct_mapped {
                let mut mapped = old.clone();
                mapped.direct_mapped = true;
                state.extents.insert(layout.extent_id, mapped);
            }
            if !old.direct_mapped || !descriptor_already_armed {
                newly_armed.push(layout.extent_id);
            }
            generations.push(generation);
            snapshot_ranges.push(range);
            entries.push(LifecycleReadSnapshotEntry {
                range,
                extent_id: layout.extent_id,
                extent_generation: layout.generation,
                layout_epoch: layout.layout_epoch,
                mapping_offset: placement.mapping_offset,
                mapping_length: placement.mapping_length,
                data_length: range.length,
                data_offset: placement.data_offset,
                physical: layout.physical,
                checksum: old.checksum,
                publication: Some(publication),
            });
        }
        for extent_id in newly_armed {
            self.sync_publication_locked(&state, extent_id)?;
        }
        registry.insert_snapshot(ActiveReadSnapshot {
            lease,
            generations,
            ranges: snapshot_ranges,
        })?;
        Ok(LifecycleReadSnapshotGrant {
            lease,
            region_id,
            entries,
        })
    }

    /// Release is idempotent and clears mapping guards only after every
    /// range mapping owned by the snapshot has been destroyed by the trusted
    /// client. A failed acknowledgement poisons the captured generations.
    pub fn release_read_snapshot(
        &self,
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: &[LogicalRange],
        completed: bool,
    ) -> Result<LifecycleReadSnapshotRelease, Error> {
        self.release_read_snapshot_bounded(
            lease,
            mapped_ranges,
            completed,
            LIFECYCLE_READ_SNAPSHOT_MAX_RANGES,
        )
    }

    pub(crate) fn release_read_snapshot_bounded(
        &self,
        lease: LifecycleReadSnapshotLease,
        mapped_ranges: &[LogicalRange],
        completed: bool,
        maximum: usize,
    ) -> Result<LifecycleReadSnapshotRelease, Error> {
        if lease.read_snapshot_id == 0 || lease.owner == 0 || lease.file_id == 0 {
            return Err(Error::Invalid);
        }
        if mapped_ranges.len() > maximum {
            return Err(Error::Invalid);
        }
        let mapped_range_count = mapped_ranges.len();
        let mapped_ranges = mapped_ranges.iter().copied().collect::<BTreeSet<_>>();
        if mapped_ranges.len() != mapped_range_count {
            return Err(Error::Invalid);
        }
        let mapped_ranges = mapped_ranges.into_iter().collect::<Vec<_>>();
        let mapped_bytes = mapped_ranges.iter().try_fold(0_u64, |total, range| {
            total.checked_add(u64::from(range.length))
        });
        let mapped_bytes = mapped_bytes.ok_or(Error::Invalid)?;
        let mut state = self.lock_state()?;
        let mut registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        if lease.server_epoch != state.server_epoch {
            return Err(Error::Invalid);
        }
        if let Some(released) = registry.released_snapshots.get(&lease.read_snapshot_id) {
            if released.lease != lease
                || released.completed != completed
                || released.mapped_ranges != mapped_ranges
            {
                return Err(Error::Invalid);
            }
            return Ok(LifecycleReadSnapshotRelease {
                lease,
                first_release: false,
                completed,
                range_count: released.generations.len() as u32,
                mapped_range_count: released.mapped_ranges.len() as u32,
                mapped_bytes,
            });
        }
        let captured_ranges = registry
            .active_snapshots
            .get(&lease.read_snapshot_id)
            .filter(|snapshot| snapshot.lease == lease)
            .map(|snapshot| snapshot.ranges.iter().copied().collect::<BTreeSet<_>>())
            .ok_or(Error::Invalid)?;
        if mapped_ranges
            .iter()
            .any(|range| !captured_ranges.contains(range))
        {
            return Err(Error::Invalid);
        }
        let snapshot = registry.remove_snapshot(lease)?;
        // File indexes may capture far more than the legacy 64 entries.
        // Bound replay evidence by retained range count as well as token count.
        let retained = snapshot.generations.len() + mapped_ranges.len();
        const MAX_SNAPSHOT_TOMBSTONE_RANGES: usize =
            4 * crate::namespace::NAMESPACE_FILE_READ_MAX_RANGES;
        while registry.released_snapshots.len() >= MAX_READ_RELEASE_TOMBSTONES
            || registry.released_snapshot_range_count + retained > MAX_SNAPSHOT_TOMBSTONE_RANGES
        {
            let Some((_, oldest)) = registry.released_snapshots.pop_first() else {
                break;
            };
            registry.released_snapshot_range_count -=
                oldest.generations.len() + oldest.mapped_ranges.len();
        }
        registry.released_snapshot_range_count += retained;
        registry.released_snapshots.insert(
            lease.read_snapshot_id,
            ReleasedReadSnapshot {
                lease,
                completed,
                generations: snapshot.generations.clone(),
                mapped_ranges: mapped_ranges.clone(),
            },
        );
        if !completed {
            registry
                .unsafe_generations
                .extend(snapshot.generations.iter().copied());
        }

        if completed {
            for (extent_id, generation) in &snapshot.generations {
                let generation_key = (*extent_id, *generation);
                if registry.active_generations.contains_key(&generation_key)
                    || registry.unsafe_generations.contains(&generation_key)
                {
                    continue;
                }
                let old = state.extents.get(extent_id).cloned().ok_or(Error::Io)?;
                if old.generation != *generation || !old.direct_mapped {
                    continue;
                }
                let mut unmapped = old;
                unmapped.direct_mapped = false;
                state.extents.insert(*extent_id, unmapped);
                let _ = self.auto_recycle_unmapped_locked(&mut state, *extent_id)?;
            }
            debug_assert!(Self::validate_state(&state).is_ok());
        }
        Ok(LifecycleReadSnapshotRelease {
            lease,
            first_release: true,
            completed,
            range_count: snapshot.generations.len() as u32,
            mapped_range_count: mapped_ranges.len() as u32,
            mapped_bytes,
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
            .map(|released| released.lease)
            == Some(lease)
        {
            LifecycleReadLeaseStatus::Released
        } else {
            LifecycleReadLeaseStatus::Stale
        };
        Ok(LifecycleReadValidation { lease, status })
    }

    /// Release is idempotent. A completed release arrives only after the
    /// trusted client has destroyed its read-only DAX mapping. The last such
    /// release clears this server epoch's transient mapping guard; any missing
    /// or failed acknowledgement keeps that physical generation fail-closed.
    pub fn release_read(
        &self,
        lease: LifecycleReadLease,
        completed: bool,
    ) -> Result<LifecycleReadRelease, Error> {
        let mut releases = self.release_reads(&[lease], completed)?;
        releases.pop().ok_or(Error::Io)
    }

    fn validate_read_release_batch(leases: &[LifecycleReadLease]) -> Result<(), Error> {
        if leases.is_empty() || leases.len() > LIFECYCLE_READ_RELEASE_MAX {
            return Err(Error::Invalid);
        }
        let mut lease_ids = BTreeSet::new();
        if leases.iter().any(|lease| {
            lease.read_lease_id == 0 || lease.owner == 0 || !lease_ids.insert(lease.read_lease_id)
        }) {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Complete a bounded release without parking a storage-worker command.
    /// None means no mutation occurred and the caller must use release_reads.
    /// Published extents cannot enter reclamation, and tracing must be off so
    /// the shared transition cannot perform I/O or acquire any further locks.
    /// Unrelated dirty-set cleanup and retirement reaping remain on the normal
    /// lifecycle path; neither is a prerequisite for unmapping a live extent.
    pub fn try_release_reads(
        &self,
        leases: &[LifecycleReadLease],
        completed: bool,
    ) -> Result<Option<Vec<LifecycleReadRelease>>, Error> {
        Self::validate_read_release_batch(leases)?;
        if self.trace.enabled() {
            return Ok(None);
        }
        if !self.healthy.load(Ordering::Acquire) {
            return Err(Error::Io);
        }
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        let registry = match self.read_leases.try_lock() {
            Ok(registry) => registry,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        if leases.iter().any(|lease| {
            !state
                .extents
                .get(&lease.extent_id)
                .is_some_and(|extent| extent.state == ExtentLifecycleState::Published)
        }) {
            return Ok(None);
        }
        let releases = self.release_reads_locked(leases, completed, state, registry)?;
        self.read_release_inline_calls
            .fetch_add(1, Ordering::Relaxed);
        Ok(Some(releases))
    }

    /// Release several already-unmapped read leases with one control-plane
    /// operation. The registry transition is all-or-nothing: every lease is
    /// validated before any active entry is removed. This keeps physical
    /// mapping lifetime semantics identical to `release_read` while allowing
    /// close(2) to acknowledge all ranges of an fd without one TCP round trip
    /// per extent. Clearing the guard is barrier-free: restart conservatively
    /// guards recovered published generations, while a later durable reserve
    /// necessarily carries any safe retired-to-free transition before reuse.
    pub fn release_reads(
        &self,
        leases: &[LifecycleReadLease],
        completed: bool,
    ) -> Result<Vec<LifecycleReadRelease>, Error> {
        Self::validate_read_release_batch(leases)?;
        let state = self.lock_state()?;
        let registry = self.read_leases.lock().map_err(|_| Error::Io)?;
        self.release_reads_locked(leases, completed, state, registry)
    }

    fn release_reads_locked(
        &self,
        leases: &[LifecycleReadLease],
        completed: bool,
        mut state: MutexGuard<'_, LifecycleDurableState>,
        mut registry: MutexGuard<'_, ReadLeaseRegistry>,
    ) -> Result<Vec<LifecycleReadRelease>, Error> {
        let mut extents = Vec::with_capacity(leases.len());
        let mut active_releases = Vec::with_capacity(leases.len());
        for lease in leases {
            if lease.server_epoch != state.server_epoch {
                return Err(Error::Invalid);
            }
            match registry.active.get(&lease.read_lease_id) {
                Some(active) if *active == *lease => {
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
                    extents.push(extent);
                    active_releases.push(true);
                }
                Some(_) => return Err(Error::Invalid),
                None => match registry.released.get(&lease.read_lease_id) {
                    Some(released)
                        if released.lease == *lease && released.completed == completed =>
                    {
                        extents.push(released.extent.clone());
                        active_releases.push(false);
                    }
                    _ => return Err(Error::Invalid),
                },
            }
        }
        let mut releases = Vec::with_capacity(leases.len());
        let mut completed_generations = BTreeSet::new();
        for ((lease, extent), was_active) in leases.iter().zip(&extents).zip(active_releases) {
            let first_release = if was_active {
                registry.remove_active(*lease)?;
                let generation = (lease.extent_id, lease.extent_generation);
                if registry.released.len() >= MAX_READ_RELEASE_TOMBSTONES {
                    if let Some(oldest) = registry.released.keys().next().copied() {
                        registry.released.remove(&oldest);
                    }
                }
                registry.released.insert(
                    lease.read_lease_id,
                    ReleasedReadLease {
                        lease: *lease,
                        completed,
                        extent: extent.clone(),
                    },
                );
                if completed {
                    completed_generations.insert(generation);
                } else {
                    registry.unsafe_generations.insert(generation);
                }
                true
            } else {
                false
            };
            releases.push(LifecycleReadRelease {
                lease: *lease,
                first_release,
                completed,
                data_length: lease.range.length,
            });
        }

        let completed_generation_count = completed_generations.len();
        let mut recycled = Vec::new();
        for (extent_id, generation) in completed_generations {
            let generation_key = (extent_id, generation);
            let still_active = registry.active_generations.contains_key(&generation_key);
            if still_active || registry.unsafe_generations.contains(&generation_key) {
                continue;
            }
            let old = state.extents.get(&extent_id).cloned().ok_or(Error::Io)?;
            if old.generation != generation || !old.direct_mapped {
                continue;
            }
            let mut unmapped = old;
            unmapped.direct_mapped = false;
            state.extents.insert(extent_id, unmapped);
            if let Some(transition) = self.auto_recycle_unmapped_locked(&mut state, extent_id)? {
                recycled.push(transition);
            }
        }
        if completed_generation_count != 0 {
            // Read-unmap state is epoch-transient: restart deliberately
            // recovers the older fail-closed `direct_mapped` guard. Every
            // touched generation was checked above, so a production release
            // must not rescan all files, extents, layouts, and operations.
            // The next real durability point validates the complete state;
            // debug tests retain that invariant check here as well.
            debug_assert!(Self::validate_state(&state).is_ok());
        }
        drop(registry);
        drop(state);
        for ((lease, extent), release) in leases.iter().zip(extents).zip(&releases) {
            self.emit_read_transition(
                if release.first_release {
                    "release_direct_read"
                } else {
                    "replay_release_direct_read"
                },
                &extent,
                &extent,
                *lease,
                if completed {
                    "trusted_unmap_complete"
                } else {
                    "unmap_incomplete_guarded"
                },
                LifecycleTraceConcurrencySnapshot::default(),
            )?;
        }
        for (extent_id, retired, free) in recycled {
            self.emit_transition(
                "recycle_unmapped",
                &retired,
                &free,
                extent_id,
                "last_reader_unmapped",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        Ok(releases)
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
        self.persist_locked(&mut state)?;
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
        self.persist_locked(&mut state)?;
        let mut read_leases = self.read_leases.lock().map_err(|_| Error::Io)?;
        let dead_read_leases: Vec<(u64, LifecycleReadLease)> = read_leases
            .active
            .iter()
            .filter_map(|(id, lease)| (lease.owner == owner).then_some((*id, *lease)))
            .collect();
        for (read_lease_id, lease) in &dead_read_leases {
            // Do not move these to `released`: disconnect leaves the physical
            // mapping uncertain. The durable direct-mapped bit already keeps
            // the extent out of reuse after this registry entry is forgotten.
            debug_assert_eq!(read_leases.active.get(read_lease_id), Some(lease));
            read_leases.remove_active(*lease)?;
            read_leases
                .unsafe_generations
                .insert((lease.extent_id, lease.extent_generation));
        }
        read_leases
            .released
            .retain(|_, released| released.lease.owner != owner);
        let dead_snapshots = read_leases
            .active_snapshots
            .values()
            .filter(|snapshot| snapshot.lease.owner == owner)
            .map(|snapshot| snapshot.lease)
            .collect::<Vec<_>>();
        for lease in &dead_snapshots {
            let snapshot = read_leases.remove_snapshot(*lease)?;
            // A disconnected process may retain any mapping described by the
            // snapshot. Keep every captured generation permanently guarded
            // until an explicit fencing/recovery mechanism proves otherwise.
            read_leases
                .unsafe_generations
                .extend(snapshot.generations.iter().copied());
        }
        read_leases
            .released_snapshots
            .retain(|_, released| released.lease.owner != owner);
        read_leases.released_snapshot_range_count = read_leases
            .released_snapshots
            .values()
            .map(|released| released.generations.len() + released.mapped_ranges.len())
            .sum();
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
        Ok(ids
            .len()
            .saturating_add(dead_read_leases.len())
            .saturating_add(dead_snapshots.len()))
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

    fn quarantine_file_candidates(
        &self,
        file_id: u64,
        reason: &str,
        durable_state: bool,
    ) -> Result<(), Error> {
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
            self.persist_locked_with_barrier(&mut state, durable_state)?;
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

    fn retire_layouts_at_or_after(
        &self,
        file_id: u64,
        start: u64,
        durable_state: bool,
    ) -> Result<(), Error> {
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
            if !durable_state {
                self.defer_retirement_locked(DeferredRetirement {
                    layout_epoch: state.layout_epoch.checked_add(1).ok_or(Error::NoSpace)?,
                    extent_id: layout.extent_id,
                    generation: old.generation,
                })?;
            }
            events.push((layout.extent_id, old, new));
        }
        if !events.is_empty() {
            state.layout_epoch = state.layout_epoch.saturating_add(1);
            self.persist_locked_with_barrier(&mut state, durable_state)?;
            for (extent_id, _, _) in &events {
                self.sync_publication_locked(&state, *extent_id)?;
            }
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

    fn truncate_file_inner(
        &self,
        file_id: u64,
        new_size: u64,
        durable_state: bool,
    ) -> Result<(), Error> {
        let range_length = {
            let state = self.lock_state()?;
            let established = state
                .files
                .get(&file_id)
                .ok_or(Error::NotFound)?
                .range_length;
            if established == 0 {
                BLOCK_SIZE as u32
            } else {
                established
            }
        };
        self.quarantine_file_candidates(file_id, "truncate_in_progress", durable_state)?;
        let block_size = u64::from(range_length);
        let tail_offset = new_size % block_size;
        if tail_offset != 0 {
            let range_start = new_size - tail_offset;
            let range = LogicalRange::new(range_start, range_length)?;
            let generation = self.range_generation(file_id, range)?;
            if generation != 0 {
                let mut data = self.read(file_id, range)?.data;
                if data[tail_offset as usize..].iter().any(|byte| *byte != 0) {
                    data[tail_offset as usize..].fill(0);
                    let operation_id = self
                        .grant_operation_ids_with_barrier(
                            LIFECYCLE_RECOVERY_OWNER,
                            1,
                            durable_state,
                        )?
                        .first;
                    let request = LifecycleReserveRequest {
                        op_id: operation_id,
                        owner: LIFECYCLE_RECOVERY_OWNER,
                        file_id,
                        range,
                        precondition: LifecycleWritePrecondition::RangeGeneration(generation),
                        failpoint: None,
                    };
                    let result = if durable_state {
                        self.write_blob(request, &data)?
                    } else {
                        // The authority persists the copied tail bytes now;
                        // only the metadata/state cut remains WAL-backed.
                        self.write_blob_atomic_with_barrier(request, 0, &data, false)?
                    };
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
        self.retire_layouts_at_or_after(file_id, first_removed_range, durable_state)?;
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
        let result = self.truncate_file_inner(file_id, new_size, true);
        let finish = self.finish_destructive_transition(file_id);
        match (result, finish) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    /// Replay or execute an explicit truncate whose namespace WAL is already
    /// durable. The data/layout transition completes first; exact inode
    /// attributes and the replay watermark then share one lifecycle frame.
    /// A crash between the two replays the still-ahead metadata WAL record.
    pub fn truncate_file_at_metadata_lsn(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.truncate_file_at_metadata_lsn_inner(file_id, attributes, metadata_lsn, true)
    }

    fn truncate_file_at_metadata_lsn_inner(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
        durable_tail: bool,
    ) -> Result<(), Error> {
        if metadata_lsn == 0 || attributes.size > usize::MAX as u64 {
            return Err(Error::Invalid);
        }
        self.begin_destructive_transition(file_id)?;
        let result = (|| {
            self.truncate_file_inner(file_id, attributes.size, durable_tail)?;
            #[cfg(test)]
            if self
                .fail_truncate_after_layout
                .swap(false, Ordering::Relaxed)
            {
                return Err(Error::Io);
            }
            let mut state = self.lock_state()?;
            let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
            if !file.exists {
                return Err(Error::NotFound);
            }
            file.attributes = Some(attributes);
            state.metadata_lsn = state.metadata_lsn.max(metadata_lsn);
            self.persist_locked_with_barrier(&mut state, durable_tail)
        })();
        let finish = self.finish_destructive_transition(file_id);
        match (result, finish) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    /// Runtime V-before-D tail after an already durable namespace WAL record.
    /// Quarantine, layout retirement and the final attributes+replay cursor
    /// defer their state frames to a real cut or idempotent WAL replay. Copied
    /// tail payload is persisted before publication; retired physical storage
    /// remains protected until real D covers its retirement. No substep may
    /// join an unrelated writer's future receipt. Checkpoint must call
    /// `persist_metadata_tail` before discarding the corresponding WAL.
    pub fn truncate_file_at_metadata_lsn_deferred(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.truncate_file_at_metadata_lsn_inner(file_id, attributes, metadata_lsn, false)
    }

    /// Seal deferred attributes and their cursor before namespace snapshot /
    /// WAL compaction. Checkpoint callers must already exclude publications
    /// and close the V=D cut. The O(1) comparison avoids a redundant frame
    /// when an ordinary data/layout commit has already carried this tail.
    pub fn persist_metadata_tail(&self) -> Result<u64, Error> {
        let mut state = self.lock_state()?;
        let persisted_lsn = self
            .state_log
            .lock()
            .map_err(|_| Error::Io)?
            .durable_state
            .metadata_lsn;
        if persisted_lsn < state.metadata_lsn {
            self.persist_locked(&mut state)?;
        }
        Ok(state.metadata_lsn)
    }

    pub fn checked_metadata_lsn(&self) -> Result<u64, Error> {
        Ok(self.lock_state()?.metadata_lsn)
    }

    pub fn metadata_lsn(&self) -> u64 {
        let lsn = self
            .state
            .lock()
            .map(|state| state.metadata_lsn)
            .unwrap_or(0);
        self.publish_metadata_lsn_hint(lsn);
        lsn
    }

    pub fn metadata_lsn_hint(&self) -> u64 {
        self.metadata_lsn_hint.load(Ordering::Acquire)
    }

    fn publish_metadata_lsn_hint(&self, lsn: u64) {
        self.metadata_lsn_hint.fetch_max(lsn, Ordering::Release);
    }

    pub fn advance_metadata_lsn(&self, lsn: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        if lsn <= state.metadata_lsn {
            return Ok(());
        }
        state.metadata_lsn = lsn;
        self.persist_locked(&mut state)
    }

    /// Carry a metadata WAL after-image and its replay watermark in the same
    /// lifecycle frame. This keeps data-derived size/times from overwriting a
    /// later chmod/chown/utimens update during restart, without introducing a
    /// third recovery authority.
    pub fn update_file_attributes_at_metadata_lsn(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.update_file_attributes_at_metadata_lsn_inner(file_id, attributes, metadata_lsn, true)
    }

    /// Apply an online V-before-D attribute after-image already backed by the
    /// namespace WAL, without joining unrelated writers' pending payloads.
    /// The caller serializes namespace publications. A later real lifecycle
    /// cut carries attributes and cursor together; restart replays the retained
    /// WAL through the durable API. Checkpoint must persist_metadata_tail before
    /// discarding that WAL. This method does not establish a durability cut.
    pub fn update_file_attributes_at_metadata_lsn_deferred(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.update_file_attributes_at_metadata_lsn_inner(file_id, attributes, metadata_lsn, false)
    }

    fn update_file_attributes_at_metadata_lsn_inner(
        &self,
        file_id: u64,
        attributes: LifecycleFileAttributes,
        metadata_lsn: u64,
        durable: bool,
    ) -> Result<(), Error> {
        if file_id == 0
            || file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID
            || metadata_lsn == 0
            || attributes.size > usize::MAX as u64
        {
            return Err(Error::Invalid);
        }
        let mut state = self.lock_state()?;
        let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
        if !file.exists {
            return Err(Error::NotFound);
        }
        file.attributes = Some(attributes);
        state.metadata_lsn = state.metadata_lsn.max(metadata_lsn);
        self.persist_locked_with_barrier(&mut state, durable)
    }

    /// Advance the recovery cursor without manufacturing a new durability
    /// boundary. Callers may use this only after both the referenced metadata
    /// WAL record and the lifecycle data/layout it describes are durable.
    /// The next real lifecycle commit carries the cursor; a crash before then
    /// leaves an older cursor and startup reconciliation safely replays it.
    pub fn advance_metadata_lsn_deferred(&self, lsn: u64) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        if lsn <= state.metadata_lsn {
            return Ok(());
        }
        state.metadata_lsn = lsn;
        self.persist_locked_with_barrier(&mut state, false)
    }

    pub fn reconcile_namespace(
        &self,
        entries: &[LifecycleNamespaceEntry],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        let mut authoritative = BTreeMap::<u64, &LifecycleNamespaceEntry>::new();
        for entry in entries {
            if entry.file_id == 0 || entry.file_id == LIFECYCLE_DIRECT_ARENA_FILE_ID {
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
        let lifecycle_files: Vec<(u64, bool, u32)> = {
            let state = self.lock_state()?;
            state
                .files
                .iter()
                .filter(|(file_id, _)| **file_id != LIFECYCLE_DIRECT_ARENA_FILE_ID)
                .map(|(file_id, file)| (*file_id, file.exists, file.range_length))
                .collect()
        };
        let known_file_ids = lifecycle_files
            .iter()
            .map(|(file_id, _, _)| *file_id)
            .collect::<BTreeSet<_>>();
        for (file_id, exists, range_length) in lifecycle_files {
            match authoritative.get(&file_id) {
                Some(entry) => {
                    let attributes = {
                        let mut state = self.lock_state()?;
                        let changed = {
                            let file = state.files.get_mut(&file_id).ok_or(Error::Io)?;
                            let changed = !file.exists || file.name != entry.name;
                            if changed {
                                file.exists = true;
                                file.name = entry.name.clone();
                            }
                            changed
                        };
                        if changed {
                            state.namespace_epoch = state.namespace_epoch.saturating_add(1);
                            self.persist_locked(&mut state)?;
                        }
                        state.files.get(&file_id).and_then(|file| file.attributes)
                    };
                    // Once data/layout and EOF have shared a lifecycle commit,
                    // a metadata snapshot can legitimately lag that commit.
                    // Only legacy files without an authoritative attribute
                    // record adopt the recovered metadata size here.
                    if attributes.is_none() {
                        self.truncate_file(file_id, entry.size)?;
                    }
                }
                // Namespace absence is deletion evidence only for an empty
                // identity whose deferred lifecycle update may have been lost
                // in a crash. A data-bearing inode can legitimately have no
                // local name after a cross-authority rename: inode identity
                // remains owned by this lifecycle store while every name is
                // published by remote name shards. Retiring such an inode
                // requires an explicit durable final-unlink record; a negative
                // local namespace snapshot is never sufficient proof.
                //
                // Marked remote data shards follow the same explicit-unlink
                // rule regardless of whether they have allocated a range.
                None if exists
                    && range_length == 0
                    && lifecycle_remote_shard_identity(file_id).is_none() =>
                {
                    self.unlink_file(file_id)?
                }
                None => {}
            }
        }
        let missing = authoritative
            .iter()
            .filter(|(file_id, _)| !known_file_ids.contains(file_id))
            .map(|(file_id, entry)| (*file_id, entry.name.clone()))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            self.ensure_files_at_metadata_lsn(&missing, metadata_lsn)?;
        }
        let mut state = self.lock_state()?;
        let mut changed = false;
        for (file_id, entry) in authoritative {
            let file = state.files.get_mut(&file_id).ok_or(Error::Io)?;
            if file.exists && file.attributes.is_none() {
                file.attributes = Some(LifecycleFileAttributes {
                    size: entry.size,
                    mtime: entry.mtime,
                    ctime: entry.ctime,
                });
                changed = true;
            }
        }
        if metadata_lsn > state.metadata_lsn {
            state.metadata_lsn = metadata_lsn;
            changed = true;
        }
        if changed {
            self.persist_locked(&mut state)
        } else {
            Ok(())
        }
    }

    pub fn rename_file(&self, file_id: u64, new_name: impl Into<String>) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        let file = state.files.get_mut(&file_id).ok_or(Error::NotFound)?;
        if !file.exists {
            return Err(Error::NotFound);
        }
        file.name = new_name.into();
        state.namespace_epoch = state.namespace_epoch.saturating_add(1);
        self.persist_locked(&mut state)?;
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
        self.persist_locked(&mut state)?;
        for (_, extent_id, _, _) in &events {
            self.sync_publication_locked(&state, *extent_id)?;
        }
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

    fn unlink_file_with_metadata_lsn(
        &self,
        file_id: u64,
        metadata_lsn: Option<u64>,
        durability: LifecycleUnlinkDurability,
    ) -> Result<(), Error> {
        self.unlink_files_with_metadata_lsn(&[file_id], metadata_lsn, durability)
    }

    pub fn unlink_file(&self, file_id: u64) -> Result<(), Error> {
        self.unlink_file_with_metadata_lsn(file_id, None, LifecycleUnlinkDurability::Durable)
    }

    /// Publish an ordinary final unlink without closing the current durable
    /// payload prefix. Namespace and layout visibility are removed before
    /// this call returns, while formerly published extents remain `Retired`
    /// and unavailable for reuse until a later explicit durability/reclaim
    /// transition. This is valid only when the namespace log is already the
    /// recovery authority for the unlink.
    pub fn unlink_file_deferred(&self, file_id: u64) -> Result<(), Error> {
        self.unlink_file_with_metadata_lsn(file_id, None, LifecycleUnlinkDurability::Deferred)
    }

    pub fn unlink_files(&self, file_ids: &[u64]) -> Result<(), Error> {
        self.unlink_files_with_metadata_lsn(file_ids, None, LifecycleUnlinkDurability::Durable)
    }

    /// Publish a group unlink without closing the lifecycle durability
    /// prefix. Retired data extents remain unavailable for physical reuse
    /// until a later durable state cut.
    pub fn unlink_files_deferred(&self, file_ids: &[u64]) -> Result<(), Error> {
        self.unlink_files_with_metadata_lsn(file_ids, None, LifecycleUnlinkDurability::Deferred)
    }

    /// Apply an immediate metadata-WAL unlink and its replay watermark in one
    /// durable lifecycle frame. `unlink_file_at_metadata_lsn_deferred` is the
    /// explicit V-before-D counterpart.
    pub fn unlink_file_at_metadata_lsn(
        &self,
        file_id: u64,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        self.unlink_file_with_metadata_lsn(
            file_id,
            Some(metadata_lsn),
            LifecycleUnlinkDurability::Durable,
        )
    }

    /// Publish a final unlink and its metadata-WAL recovery watermark without
    /// closing the current lifecycle durability prefix. The metadata WAL must
    /// already be durable; startup reconciliation remains responsible if a
    /// crash restores the older lifecycle state before a later D cut.
    pub fn unlink_file_at_metadata_lsn_deferred(
        &self,
        file_id: u64,
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        if metadata_lsn == 0 {
            return Err(Error::Invalid);
        }
        self.unlink_file_with_metadata_lsn(
            file_id,
            Some(metadata_lsn),
            LifecycleUnlinkDurability::Deferred,
        )
    }

    /// Retire several independent files and advance a metadata-WAL recovery
    /// watermark in one lifecycle durability cut. An empty file list is
    /// valid: directory or surviving-hardlink removals still need the shared
    /// WAL watermark.
    pub fn unlink_files_at_metadata_lsn(
        &self,
        file_ids: &[u64],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        if metadata_lsn == 0 {
            return Err(Error::Invalid);
        }
        self.unlink_files_with_metadata_lsn(
            file_ids,
            Some(metadata_lsn),
            LifecycleUnlinkDurability::Durable,
        )
    }

    /// Publish several final unlinks and their metadata-WAL watermark as one
    /// volatile lifecycle transition. This is the grouped V-before-D form of
    /// `unlink_files_at_metadata_lsn`; it never permits immediate extent reuse.
    pub fn unlink_files_at_metadata_lsn_deferred(
        &self,
        file_ids: &[u64],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        if metadata_lsn == 0 {
            return Err(Error::Invalid);
        }
        self.unlink_files_with_metadata_lsn(
            file_ids,
            Some(metadata_lsn),
            LifecycleUnlinkDurability::Deferred,
        )
    }

    /// Remove namespace-only file identities without a second durability
    /// boundary. This is valid only when none of the files has a published or
    /// candidate data range. The metadata remove WAL is already durable; a
    /// crash before a later lifecycle commit leaves an older identity that
    /// startup reconciliation removes before serving requests.
    pub fn unlink_empty_files_at_metadata_lsn_deferred(
        &self,
        file_ids: &[u64],
        metadata_lsn: u64,
    ) -> Result<(), Error> {
        if metadata_lsn == 0
            || file_ids.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize
            || file_ids.iter().any(|file_id| *file_id == 0)
            || file_ids.iter().copied().collect::<BTreeSet<_>>().len() != file_ids.len()
        {
            return Err(Error::Invalid);
        }
        let mut begun = Vec::with_capacity(file_ids.len());
        for file_id in file_ids {
            if let Err(error) = self.begin_destructive_transition(*file_id) {
                for begun_file in begun {
                    let _ = self.finish_destructive_transition(begun_file);
                }
                return Err(error);
            }
            begun.push(*file_id);
        }
        let result = (|| -> Result<Vec<u64>, Error> {
            let mut state = self.lock_state()?;
            for file_id in file_ids {
                let file = state.files.get(file_id).ok_or(Error::NotFound)?;
                if file.range_length != 0 {
                    return Err(Error::Invalid);
                }
            }
            let mut changed = Vec::new();
            for file_id in file_ids {
                let file = state.files.get_mut(file_id).ok_or(Error::NotFound)?;
                if file.exists {
                    file.exists = false;
                    changed.push(*file_id);
                }
            }
            if !changed.is_empty() {
                state.layout_epoch = state.layout_epoch.saturating_add(1);
                state.namespace_epoch = state.namespace_epoch.saturating_add(1);
            }
            let previous_lsn = state.metadata_lsn;
            state.metadata_lsn = state.metadata_lsn.max(metadata_lsn);
            if !changed.is_empty() || state.metadata_lsn != previous_lsn {
                self.persist_locked_with_barrier(&mut state, false)?;
            }
            Ok(changed)
        })();
        let mut finish_error = None;
        for file_id in begun {
            if let Err(error) = self.finish_destructive_transition(file_id) {
                finish_error.get_or_insert(error);
            }
        }
        let changed = match (result, finish_error) {
            (Err(error), _) => return Err(error),
            (Ok(_), Some(error)) => return Err(error),
            (Ok(changed), None) => changed,
        };
        for file_id in changed {
            self.emit_anchor(
                0,
                file_id,
                LogicalRange {
                    start: 0,
                    length: 1,
                },
                "unlink",
                "namespace_only_deferred",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        Ok(())
    }

    fn unlink_files_with_metadata_lsn(
        &self,
        file_ids: &[u64],
        metadata_lsn: Option<u64>,
        durability: LifecycleUnlinkDurability,
    ) -> Result<(), Error> {
        if file_ids.len() > LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize
            || file_ids.iter().any(|file_id| *file_id == 0)
            || file_ids.iter().copied().collect::<BTreeSet<_>>().len() != file_ids.len()
        {
            return Err(Error::Invalid);
        }
        let mut begun = Vec::with_capacity(file_ids.len());
        for file_id in file_ids {
            if let Err(error) = self.begin_destructive_transition(*file_id) {
                for begun_file in begun {
                    let _ = self.finish_destructive_transition(begun_file);
                }
                return Err(error);
            }
            begun.push(*file_id);
        }
        let result = self.unlink_files_inner(file_ids, metadata_lsn, durability);
        let mut finish_error = None;
        for file_id in begun {
            if let Err(error) = self.finish_destructive_transition(file_id) {
                finish_error.get_or_insert(error);
            }
        }
        match (result, finish_error) {
            (Err(error), _) => Err(error),
            (Ok(()), Some(error)) => Err(error),
            (Ok(()), None) => Ok(()),
        }
    }

    fn unlink_files_inner(
        &self,
        file_ids: &[u64],
        metadata_lsn: Option<u64>,
        durability: LifecycleUnlinkDurability,
    ) -> Result<(), Error> {
        let mut state = self.lock_state()?;
        for file_id in file_ids {
            if !state.files.contains_key(file_id) {
                return Err(Error::NotFound);
            }
        }
        let mut events = Vec::new();
        let mut recycled = Vec::new();
        let mut changed_files = Vec::new();
        for file_id in file_ids {
            let file = state.files.get_mut(file_id).ok_or(Error::NotFound)?;
            if !file.exists {
                continue;
            }
            file.exists = false;
            changed_files.push(*file_id);
        }

        // Select the whole unlink batch in one pass over each global table.
        // The old per-file filters made a batch of F files with E extents
        // O(F * E), even though metadata group commit had already handed us
        // the complete set.  A transient reverse index would duplicate
        // durable lifecycle state and every extent transition.  Batch
        // selection has the same O(E) candidate bound without another
        // consistency structure. Published layouts are already ordered by
        // (file, range), so select them directly in O(F log L + matches).
        let changed_file_ids = changed_files.iter().copied().collect::<BTreeSet<_>>();
        let mut layout_keys = Vec::new();
        for file_id in &changed_files {
            let first = (
                *file_id,
                LogicalRange {
                    start: 0,
                    length: 0,
                },
            );
            let last = (
                *file_id,
                LogicalRange {
                    start: u64::MAX,
                    length: u32::MAX,
                },
            );
            layout_keys.extend(
                state
                    .layouts
                    .range((
                        std::ops::Bound::Included(first),
                        std::ops::Bound::Included(last),
                    ))
                    .map(|(key, _)| *key),
            );
        }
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
            if !durability.permits_immediate_reuse() {
                self.defer_retirement_locked(DeferredRetirement {
                    layout_epoch: state.layout_epoch.checked_add(1).ok_or(Error::NoSpace)?,
                    extent_id: layout.extent_id,
                    generation: old.generation,
                })?;
            }
            events.push(("unlink_retire", layout.extent_id, old, new));
            if durability.permits_immediate_reuse() {
                if let Some(reuse) =
                    self.auto_recycle_unmapped_locked(&mut state, layout.extent_id)?
                {
                    recycled.push(reuse);
                }
            }
        }
        // A normal close-before-delete workload has no candidate already bound
        // to a namespace file. Owner-private arena slots are unrelated and the
        // destructive admission gate rejects any later bind to this file.
        // Prove the common case in O(1); retain the conservative scan only for
        // legacy/blob candidates that are already file-bound.
        let candidates = if state.extents.file_candidate_count() == 0 {
            Vec::new()
        } else {
            state
                .extents
                .iter()
                .filter_map(|(extent_id, extent)| {
                    (changed_file_ids.contains(&extent.file_id) && extent.state.is_candidate())
                        .then_some(*extent_id)
                })
                .collect::<Vec<_>>()
        };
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
        if !changed_files.is_empty() {
            state.layout_epoch = state.layout_epoch.saturating_add(1);
            state.namespace_epoch = state.namespace_epoch.saturating_add(1);
        }
        let previous_metadata_lsn = state.metadata_lsn;
        if let Some(lsn) = metadata_lsn {
            state.metadata_lsn = state.metadata_lsn.max(lsn);
        }
        if changed_files.is_empty() && state.metadata_lsn == previous_metadata_lsn {
            return Ok(());
        }
        self.persist_locked_with_barrier(&mut state, durability.durable_state())?;
        for (_, extent_id, _, _) in &events {
            self.sync_publication_locked(&state, *extent_id)?;
        }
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
        for (extent_id, retired, free) in recycled {
            self.emit_transition(
                "recycle_unmapped",
                &retired,
                &free,
                extent_id,
                "logical_reuse",
                LifecycleOperationStatus::Success,
                "",
                None,
            )?;
        }
        for file_id in changed_files {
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
            )?;
        }
        Ok(())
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
        self.persist_locked(&mut state)?;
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
        self.sync_publication_locked(&state, extent_id)?;
        self.backend.release_checked(extent_id)?;
        let new = ExtentRecord::free(old.generation, old.lease_epoch, old.physical);
        state.extents.insert(extent_id, new.clone());
        self.add_reusable_locked(&mut state, extent_id)?;
        self.persist_locked(&mut state)?;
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
    use crate::backend::{
        CxlDaxBackend, CxlFreshPoolAuthorization, CxlPoolGeometry, CxlPoolOpenIntent,
        MmapFileBackend,
    };
    #[cfg(target_os = "linux")]
    use crate::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use crate::range_persist::{
        MappedPersistRegion, RangePersistError, RangePersistProvider, RangePersistPurpose,
        RangePersistReceipt, RangePersistRequest,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    #[test]
    fn payload_persistence_owner_matrix_is_explicit_and_fail_closed() {
        assert_eq!(
            PayloadPersistenceOwner::default_for(
                LifecycleDurabilityProfile::CoherentSealNoWriteback
            ),
            PayloadPersistenceOwner::PlacementRouted
        );
        assert!(PayloadPersistenceOwner::AuthorityBiAcquire
            .validate_for(LifecycleDurabilityProfile::CoherentSealNoWriteback)
            .is_ok());
        assert!(PayloadPersistenceOwner::WriterReceipt
            .validate_for(LifecycleDurabilityProfile::CoherentSealNoWriteback)
            .is_ok());
        assert!(PayloadPersistenceOwner::PlacementRouted
            .validate_for(LifecycleDurabilityProfile::CoherentSealNoWriteback)
            .is_ok());
        assert!(PayloadPersistenceOwner::WriterBeforeVisibility
            .validate_for(LifecycleDurabilityProfile::CoherentSealNoWriteback)
            .is_err());
        assert!(PayloadPersistenceOwner::AuthorityBiAcquire
            .validate_for(LifecycleDurabilityProfile::DBeforeV)
            .is_err());
        assert_eq!(
            PayloadPersistenceOwner::parse("authority-bi-acquire").unwrap(),
            PayloadPersistenceOwner::AuthorityBiAcquire
        );
        assert_eq!(
            PayloadPersistenceOwner::parse("placement-routed").unwrap(),
            PayloadPersistenceOwner::PlacementRouted
        );
        assert!(PayloadPersistenceOwner::parse("unknown-owner").is_err());
        let legacy = LifecyclePhysicalRef::LegacyWindow {
            window_id: 1,
            block_index: 0,
        };
        let small = LifecyclePhysicalRef::SmallCell(SmallCellRef {
            segment_id: 1,
            segment_generation: 1,
            cell_index: 0,
            cell_generation: 1,
        });
        assert!(PayloadPersistenceOwner::PlacementRouted.uses_writer_receipt_for(legacy));
        assert!(!PayloadPersistenceOwner::PlacementRouted.uses_authority_persist_for(legacy));
        assert!(!PayloadPersistenceOwner::PlacementRouted.uses_writer_receipt_for(small));
        assert!(PayloadPersistenceOwner::PlacementRouted.uses_authority_persist_for(small));
    }

    #[test]
    fn host_persist_receipt_is_exact_idempotent_and_session_bound() {
        let ranges = [(0u32, 4096u32), (8192, 4096)];
        let (range_set_digest, range_bytes) =
            payload_persist_range_set_digest(16_384, &ranges).unwrap();
        assert_ne!(range_set_digest, [0; 32]);
        assert_eq!(range_bytes, 8192);
        assert!(payload_persist_range_set_digest(16_384, &[(8192, 4096), (0, 4096)]).is_err());

        let ticket = PayloadPersistTicket {
            authority_id: 3,
            region_id: FabricRegionId::from_u128(0x5152),
            allocation_generation: 7,
            writer_domain_id: 11,
            writer_session_generation: 13,
            file_id: 17,
            publication_identity: PayloadPublicationIdentity::LayoutEpoch(19),
            op_id: 23,
            extent_id: 29,
            extent_generation: 31,
            mapping_offset: 4096,
            mapping_length: 16_384,
            data_offset: 0,
            data_length: 16_384,
            range_count: ranges.len() as u32,
            range_bytes,
            range_set_digest,
        };
        let receipt = HostPersistReceipt::new(ticket, 37, 41).unwrap();
        receipt.validate().unwrap();
        let fixture = Fixture::new("host-persist-receipt-ledger");
        let store = fixture.open("host-persist-receipt-ledger");
        assert!(matches!(
            store.record_host_persist_receipt(3, 13, receipt),
            Ok(true)
        ));
        assert!(matches!(
            store.record_host_persist_receipt(3, 13, receipt),
            Ok(false)
        ));

        let conflict = HostPersistReceipt::new(ticket, 43, 47).unwrap();
        assert!(matches!(
            store.record_host_persist_receipt(3, 13, conflict),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            store.record_host_persist_receipt(3, 99, receipt),
            Err(Error::Invalid)
        ));
        let audit = store.audit().unwrap();
        assert_eq!(audit.host_persist_receipts_accepted, 1);
        assert_eq!(audit.host_persist_receipts_duplicate, 1);
        assert_eq!(audit.host_persist_receipts_rejected, 2);

        let second_ticket = PayloadPersistTicket {
            file_id: 18,
            publication_identity: PayloadPublicationIdentity::DirectMutation {
                lane_id: 2,
                lane_generation: 5,
                record_sequence: 7,
            },
            op_id: 24,
            extent_id: 30,
            ..ticket
        };
        let second = HostPersistReceipt::new(second_ticket, 37, 42).unwrap();
        let conflicting = HostPersistReceipt::new(second_ticket, 43, 47).unwrap();
        assert!(matches!(
            store.record_host_persist_receipts(3, 13, &[second, conflicting]),
            Err(Error::Invalid)
        ));
        // Atomic rejection left no prefix of the failed batch installed.
        assert!(store.record_host_persist_receipt(3, 13, second).unwrap());
        // Check collisions against both existing state and this batch, with
        // a valid new receipt first so rejection must roll back staged work.
        let third_ticket = PayloadPersistTicket {
            file_id: 19,
            op_id: 25,
            extent_id: 32,
            ..second_ticket
        };
        let third = HostPersistReceipt::new(third_ticket, 37, 43).unwrap();
        let reused_sequence = HostPersistReceipt::new(third_ticket, 37, 42).unwrap();
        let fourth_ticket = PayloadPersistTicket {
            file_id: 20,
            op_id: 26,
            extent_id: 33,
            ..third_ticket
        };
        let fourth = HostPersistReceipt::new(fourth_ticket, 37, 43).unwrap();
        for batch in [
            &[third, conflict][..],
            &[third, reused_sequence][..],
            &[fourth, reused_sequence][..],
            &[third, fourth][..],
        ] {
            assert!(matches!(
                store.record_host_persist_receipts(3, 13, batch),
                Err(Error::Invalid)
            ));
            let ledger = store.host_persist_receipts.lock().unwrap();
            assert_eq!(ledger.by_dependency.len(), 2);
            assert_eq!(ledger.by_sequence.len(), 2);
        }
        assert_eq!(
            store
                .record_host_persist_receipts(3, 13, &[receipt, third, third, second])
                .unwrap(),
            1
        );
        let ledger = store.host_persist_receipts.lock().unwrap();
        assert_eq!(ledger.by_dependency.len(), 3);
        assert_eq!(ledger.by_sequence.len(), 3);
    }

    #[test]
    fn direct_arena_accepts_supported_physical_size_classes() {
        assert!(lifecycle_direct_arena_slot_length_valid(4_096));
        assert!(lifecycle_direct_arena_slot_length_valid(64 * 1024));
        assert!(lifecycle_direct_arena_slot_length_valid(2 * 1024 * 1024));
        assert!(!lifecycle_direct_arena_slot_length_valid(3_901));
        assert!(!lifecycle_direct_arena_slot_length_valid(47_008));
        assert!(lifecycle_direct_semantic_range_length_valid(47_008));
        assert!(!lifecycle_direct_arena_slot_length_valid(
            2 * 1024 * 1024 + 1
        ));
    }

    #[test]
    fn data_placement_keeps_small_file_home_and_rotates_backing_stripes() {
        let home = 1usize;
        let inode = 77u64;
        let first = LogicalRange::new(0, 16 * 1024).unwrap();
        let second = LogicalRange::new(BLOCK_SIZE as u64, 16 * 1024).unwrap();
        let third = LogicalRange::new(2 * BLOCK_SIZE as u64, 16 * 1024).unwrap();

        assert_eq!(
            lifecycle_data_placement(2, home, inode, first).unwrap(),
            (1, inode)
        );
        let (second_server, second_file) =
            lifecycle_data_placement(2, home, inode, second).unwrap();
        assert_eq!(second_server, 0);
        assert_eq!(
            lifecycle_remote_shard_identity(second_file),
            Some((home, inode))
        );
        assert_eq!(
            lifecycle_data_placement(2, home, inode, third).unwrap(),
            (1, inode)
        );

        let crossing = LogicalRange::new(BLOCK_SIZE as u64 - 4096, 8192).unwrap();
        assert!(matches!(
            lifecycle_data_placement(2, home, inode, crossing),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            lifecycle_data_placement(0, home, inode, first),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn data_placement_groups_non_divisor_ranges_by_ordinal() {
        let home = 0usize;
        let inode = 91u64;
        let range_length = 47_008u32;
        let ranges_per_stripe = LIFECYCLE_DATA_PLACEMENT_STRIPE_BYTES / u64::from(range_length);
        assert_eq!(ranges_per_stripe, 22);

        let last_home = LogicalRange::new(
            (ranges_per_stripe - 1) * u64::from(range_length),
            range_length,
        )
        .unwrap();
        let first_remote =
            LogicalRange::new(ranges_per_stripe * u64::from(range_length), range_length).unwrap();
        assert!(
            first_remote.start < LIFECYCLE_DATA_PLACEMENT_STRIPE_BYTES
                && first_remote.start + u64::from(first_remote.length)
                    > LIFECYCLE_DATA_PLACEMENT_STRIPE_BYTES
        );

        assert_eq!(
            lifecycle_data_placement(2, home, inode, last_home).unwrap(),
            (home, inode)
        );
        let (remote_server, remote_file) =
            lifecycle_data_placement(2, home, inode, first_remote).unwrap();
        assert_eq!(remote_server, 1);
        assert_eq!(
            lifecycle_remote_shard_identity(remote_file),
            Some((home, inode))
        );
    }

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
                "legofs-lifecycle-{name}-{}-{sequence}",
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

        fn open_coherent(&self, run_id: &str) -> (LifecycleStore, PathBuf) {
            self.open_coherent_aligned(run_id, 8, 4096)
        }

        fn open_coherent_aligned(
            &self,
            run_id: &str,
            max_extents: usize,
            map_alignment: usize,
        ) -> (LifecycleStore, PathBuf) {
            let pool = self.root.join("lifecycle-v5.pool");
            let geometry =
                CxlPoolGeometry::new_coherent_publication_aligned(1, max_extents, map_alignment)
                    .unwrap();
            let backend = Arc::new(
                CxlDaxBackend::open_coherent_publication_aligned(
                    pool.to_str().unwrap(),
                    geometry.required_bytes as u64,
                    1,
                    max_extents,
                    map_alignment,
                    Arc::new(crate::range_persist::MsyncRangePersistProvider::new(
                        None,
                        u64::try_from(map_alignment).unwrap(),
                    )),
                )
                .unwrap(),
            );
            let store = LifecycleStore::open_bounded(
                backend,
                self.root.join("coherent-state.bin"),
                self.root.join("coherent-trace.jsonl"),
                run_id,
                false,
                max_extents,
            )
            .unwrap();
            (store, pool)
        }

        fn open_packed(&self, run_id: &str, small_segments: u32) -> (LifecycleStore, PathBuf) {
            self.open_packed_bounded(run_id, small_segments, 128)
        }

        fn open_packed_bounded(
            &self,
            run_id: &str,
            small_segments: u32,
            max_general_extents: usize,
        ) -> (LifecycleStore, PathBuf) {
            let pool = self.root.join("lifecycle-v7.pool");
            let pool_size = 64 * 1024 * 1024u64;
            let map_alignment = 2 * 1024 * 1024usize;
            let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
                pool_size,
                max_general_extents,
                Some(small_segments),
                map_alignment,
            )
            .unwrap();
            let open_intent = if pool.exists() {
                CxlPoolOpenIntent::OpenExisting
            } else {
                CxlPoolOpenIntent::FormatProvisionedFresh(
                    CxlFreshPoolAuthorization::functional_model_only(
                        1, pool_size, 0, pool_size, &geometry,
                    )
                    .unwrap(),
                )
            };
            let backend = Arc::new(
                CxlDaxBackend::open_packed_coherent_publication_at(
                    pool.to_str().unwrap(),
                    pool_size,
                    0,
                    pool_size,
                    max_general_extents,
                    Some(small_segments),
                    map_alignment,
                    open_intent,
                    Arc::new(crate::range_persist::MsyncRangePersistProvider::new(
                        None,
                        map_alignment as u64,
                    )),
                )
                .unwrap(),
            );
            let store = LifecycleStore::open_bounded(
                backend,
                self.root.join("packed-state.bin"),
                self.root.join("packed-trace.jsonl"),
                run_id,
                false,
                max_general_extents,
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

    #[test]
    fn audit_extent_state_pages_use_an_exclusive_bounded_cursor() {
        let fixture = Fixture::new("audit-extent-pages");
        let (store, _pool) = fixture.open_direct_bounded("audit-extent-pages", 8);
        store
            .acquire_direct_write_arena(
                22,
                5,
                LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
                FabricRegionId::from_u128(0x4401),
            )
            .unwrap();
        let expected = store.audit().unwrap().extent_states;
        assert_eq!(expected.len(), 5);

        let mut actual = BTreeMap::new();
        let mut cursor = None;
        loop {
            let page = store.audit_extent_states_page(cursor, 2).unwrap();
            assert_eq!(page.total_extent_states, expected.len());
            assert!(page.extent_states.len() <= 2);
            actual.extend(page.extent_states);
            match page.next_after_extent_id {
                Some(next) => {
                    assert!(cursor.map_or(true, |previous| next > previous));
                    cursor = Some(next);
                }
                None => break,
            }
        }
        assert_eq!(actual, expected);
        assert!(store.audit_extent_states_page(None, 0).is_err());
        assert!(store
            .audit_extent_states_page(None, LIFECYCLE_AUDIT_PAGE_MAX_EXTENTS + 1)
            .is_err());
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

    fn legacy_v4_state_with_published_range(
        file_id: u64,
        range: LogicalRange,
    ) -> LifecycleDurableStateV4 {
        let extent_id = 1;
        let mut state = LifecycleDurableStateV4 {
            server_epoch: 1,
            layout_epoch: 2,
            next_extent_id: 2,
            next_operation_id: 2,
            ..LifecycleDurableStateV4::default()
        };
        state.files.insert(
            file_id,
            FileRecordV4 {
                name: "/legacy-data".to_owned(),
                exists: true,
                attributes: Some(LifecycleFileAttributes {
                    size: u64::from(range.length),
                    mtime: 1,
                    ctime: 1,
                }),
            },
        );
        state.extents.insert(
            extent_id,
            ExtentRecordV5 {
                state: ExtentLifecycleState::Published,
                generation: 1,
                owner: 0,
                lease_epoch: 1,
                file_id,
                range,
                op_id: 1,
                committed: true,
                persisted: true,
                published: true,
                live_lease: false,
                fenced: true,
                direct_mapped: false,
                checksum: LIFECYCLE_NO_PAYLOAD_CHECKSUM,
            },
        );
        state.layouts.insert(
            (file_id, range),
            LayoutRecordV5 {
                extent_id,
                generation: 1,
                layout_epoch: 2,
            },
        );
        state
    }

    fn read_lifecycle_trace(path: &Path) -> Vec<LifecycleTraceEvent> {
        BufReader::new(File::open(path).unwrap())
            .lines()
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .collect()
    }

    #[test]
    fn lifecycle_state_log_recovers_last_complete_frame_and_discards_torn_tail() {
        let fixture = Fixture::new("lifecycle-state-log-torn-tail");
        let range = LogicalRange::new(0, 4).unwrap();
        let store = fixture.open("state-log-first");
        store.ensure_file(1, "/state-log").unwrap();
        let published = publish_value(&store, 1, 7, range, b"data");
        assert_eq!(published.status, LifecycleOperationStatus::Success);
        let audit = store.audit().unwrap();
        assert!(audit.state_log_appends >= 7);
        assert!(audit.state_log_bytes > 0);
        assert_eq!(audit.state_checkpoints, 0);
        drop(store);

        let log_path = LifecycleStateLog::path_for(&fixture.root.join("state.bin"));
        let valid_len = std::fs::metadata(&log_path).unwrap().len();
        let mut log = OpenOptions::new().append(true).open(&log_path).unwrap();
        log.write_all(&[0x20, 0, 0, 0]).unwrap();
        fsync_file(&log).unwrap();
        drop(log);
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), valid_len + 4);

        let recovered = fixture.open("state-log-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, b"data");
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), 0);
    }

    #[test]
    fn lifecycle_state_log_checkpoints_and_preserves_operation_id_floor() {
        let fixture = Fixture::new("lifecycle-state-log-checkpoint");
        let store = fixture.open("state-log-checkpoint-first");
        let first = store.grant_operation_ids(7, 1).unwrap().first;
        {
            let mut log = store.state_log.lock().unwrap();
            log.records_since_checkpoint = LIFECYCLE_STATE_CHECKPOINT_RECORDS - 1;
        }
        store.grant_operation_ids(7, 1).unwrap();
        let audit = store.audit().unwrap();
        assert_eq!(audit.state_log_appends, 2);
        assert_eq!(audit.state_checkpoints, 1);
        drop(store);

        let recovered = fixture.open("state-log-checkpoint-recovered");
        let next = recovered.grant_operation_ids(7, 1).unwrap().first;
        assert_eq!(next, first + 2);
    }

    #[test]
    fn lifecycle_state_log_byte_budget_checkpoints_before_bundle_limit() {
        let fixture = Fixture::new("lifecycle-state-log-byte-checkpoint");
        let store = fixture.open("state-log-byte-checkpoint-first");
        {
            let mut log = store.state_log.lock().unwrap();
            log.bytes_since_checkpoint = LIFECYCLE_STATE_CHECKPOINT_BYTES - 1;
        }
        store.grant_operation_ids(7, 1).unwrap();
        let audit = store.audit().unwrap();
        assert_eq!(audit.state_log_appends, 1);
        assert_eq!(audit.state_checkpoints, 1);
        let log_path = LifecycleStateLog::path_for(&fixture.root.join("state.bin"));
        assert_eq!(std::fs::metadata(log_path).unwrap().len(), 0);
    }

    #[test]
    fn deferred_cut_acknowledges_only_the_captured_write_set() {
        let fixture = Fixture::new("deferred-write-set-retirement");
        let store = fixture.open("deferred-write-set-retirement");
        let files = (1..=64)
            .map(|id| (id, format!("/file-{id}")))
            .collect::<Vec<_>>();
        store.ensure_files_deferred(&files).unwrap();
        assert_eq!(store.persist_ready_deferred_state(1).unwrap(), Some(1));
        assert!(
            store.lock_state().unwrap().files.dirty.is_empty(),
            "committed historical keys must leave the runtime write set"
        );

        // Capture one prefix, then mutate the same key and a different key.
        // A completion for the prefix cannot acknowledge either newer write.
        store.lock_state().unwrap().files.get_mut(&1).unwrap().name = "/captured".into();
        let mut captured = store.lock_state().unwrap().clone();
        store.lock_state().unwrap().files.get_mut(&1).unwrap().name = "/newer".into();
        store.lock_state().unwrap().files.get_mut(&2).unwrap().name = "/second-newer".into();
        {
            let _cut = store.durability_cut.lock().unwrap();
            store.append_state_cut(&mut captured).unwrap();
        }
        {
            let state = store.lock_state().unwrap();
            assert_eq!(state.files.dirty.len(), 2);
            assert_eq!(state.files.get(&1).unwrap().name, "/newer");
        }
        store.persist_deferred_state().unwrap();
        assert!(store.lock_state().unwrap().files.dirty.is_empty());
        drop(store);
        let recovered = fixture.open("deferred-write-set-recovered");
        assert_eq!(
            recovered.lock_state().unwrap().files.get(&1).unwrap().name,
            "/newer"
        );
        assert_eq!(
            recovered.lock_state().unwrap().files.get(&2).unwrap().name,
            "/second-newer"
        );
    }

    #[test]
    fn deferred_cut_capture_is_proportional_to_changed_records() {
        let fixture = Fixture::new("deferred-delta-capture");
        let store = fixture.open("deferred-delta-capture");
        let files = (1..=512)
            .map(|id| (id, format!("/historical-{id}")))
            .collect::<Vec<_>>();
        store.ensure_files_deferred(&files).unwrap();
        assert_eq!(store.persist_ready_deferred_state(1).unwrap(), Some(1));

        store
            .lock_state()
            .unwrap()
            .files
            .get_mut(&257)
            .unwrap()
            .name = "/changed".to_owned();
        let state = store.lock_state().unwrap();
        let durability = store.durability_cut.lock().unwrap();
        let cut = store.capture_state_cut_locked(&state).unwrap();
        assert_eq!(cut.delta.files.len(), 1);
        assert_eq!(cut.delta.files[&257].as_ref().unwrap().name, "/changed");
        assert_eq!(cut.write_set.files.len(), 1);
        assert!(cut.delta.extents.is_empty());
        assert!(cut.delta.layouts.is_empty());
        assert!(cut.delta.operations.is_empty());
        assert!(cut.delta.small_segments.is_empty());
        drop(state);
        store.append_captured_state_cut(cut).unwrap();
        drop(durability);

        let audit = store.audit().unwrap();
        assert_eq!(audit.deferred_state_clone_ns, 0);
        drop(store);
        let recovered = fixture.open("deferred-delta-capture-recovered");
        assert_eq!(
            recovered
                .lock_state()
                .unwrap()
                .files
                .get(&257)
                .unwrap()
                .name,
            "/changed"
        );
        assert_eq!(recovered.lock_state().unwrap().files.len(), 512);
    }

    #[test]
    fn cloned_cut_mutation_cannot_acknowledge_a_different_runtime_write() {
        let fixture = Fixture::new("branched-write-set-retirement");
        let store = fixture.open("branched-write-set-retirement");
        store
            .ensure_files_deferred(&[(1, "/initial".into())])
            .unwrap();
        let mut branch = store.lock_state().unwrap().clone();
        store.lock_state().unwrap().files.get_mut(&1).unwrap().name = "/runtime".into();
        // Arena-grant recovery overlays can mutate a cloned cut independently
        // of runtime. Equal local counters on those branches are not identity.
        branch.files.get_mut(&1).unwrap().name = "/branch".into();
        {
            let _cut = store.durability_cut.lock().unwrap();
            store.append_state_cut(&mut branch).unwrap();
        }
        assert_eq!(store.lock_state().unwrap().files.dirty.len(), 1);
        store.persist_deferred_state().unwrap();
        assert!(store.lock_state().unwrap().files.dirty.is_empty());
        drop(store);
        let recovered = fixture.open("branched-write-set-recovered");
        assert_eq!(
            recovered.lock_state().unwrap().files.get(&1).unwrap().name,
            "/runtime"
        );
    }

    #[test]
    fn lifecycle_state_delta_applies_insert_update_and_remove() {
        let base = LifecycleDurableState::default();
        let mut inserted = base.clone();
        inserted.server_epoch = 3;
        inserted.layout_epoch = 7;
        inserted.next_extent_id = 9;
        inserted.files.insert(
            4,
            FileRecord {
                name: "/delta".to_owned(),
                exists: true,
                attributes: None,
                range_length: 0,
            },
        );
        inserted.reusable.insert(8);
        inserted
            .fault_counters
            .insert("fault".to_owned(), FaultCounter { seen: 1, fired: 0 });
        let mut replayed = base.clone();
        LifecycleStateDelta::between(&base, &inserted).apply(&mut replayed);
        assert_eq!(replayed, inserted);

        let mut updated = inserted.clone();
        updated.files.remove(&4);
        updated.reusable.remove(&8);
        updated.metadata_lsn = 11;
        updated.fault_counters.get_mut("fault").unwrap().fired = 1;
        LifecycleStateDelta::between(&inserted, &updated).apply(&mut replayed);
        assert_eq!(replayed, updated);
    }

    #[test]
    fn lifecycle_state_log_replays_legacy_full_state_frame() {
        let fixture = Fixture::new("lifecycle-state-log-v1-frame");
        let path = LifecycleStateLog::path_for(&fixture.root.join("legacy-state.bin"));
        let base = LifecycleDurableState::default();
        let legacy_base = LifecycleDurableStateV3 {
            layout_epoch: 1,
            namespace_epoch: 1,
            next_extent_id: 1,
            next_operation_id: 1,
            ..LifecycleDurableStateV3::default()
        };
        let mut legacy = legacy_base;
        legacy.server_epoch = 5;
        legacy.metadata_lsn = 17;
        legacy.files.insert(
            3,
            FileRecordV3 {
                name: "/legacy".to_owned(),
                exists: true,
            },
        );
        let expected: LifecycleDurableState = legacy.clone().into();
        let envelope = LifecycleStateLogEnvelopeV1 {
            magic: LIFECYCLE_STATE_LOG_MAGIC,
            version: LIFECYCLE_STATE_LOG_VERSION_V1,
            state_log_epoch: 1,
            sequence: 1,
            state: legacy,
        };
        let encoded = bincode::serialize(&envelope).unwrap();
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.write_all(&(encoded.len() as u32).to_le_bytes())
            .unwrap();
        file.write_all(&crate::persistence::crc32(&encoded).to_le_bytes())
            .unwrap();
        file.write_all(&encoded).unwrap();
        fsync_file(&file).unwrap();
        drop(file);

        let (replayed, valid_len, sequence, records) =
            LifecycleStateLog::replay(&path, base, 1).unwrap();
        assert_eq!(replayed, expected);
        assert_eq!(valid_len, encoded.len() as u64 + 8);
        assert_eq!(sequence, 1);
        assert_eq!(records, 1);
    }

    #[test]
    fn lifecycle_state_log_replays_pre_attribute_delta_frame() {
        let fixture = Fixture::new("lifecycle-state-log-v2-frame");
        let path = LifecycleStateLog::path_for(&fixture.root.join("legacy-state.bin"));
        let mut delta = LifecycleStateDeltaV2::default();
        delta.metadata_lsn = Some(19);
        delta.files.insert(
            4,
            Some(FileRecordV3 {
                name: "/legacy-delta".to_owned(),
                exists: true,
            }),
        );
        let envelope = LifecycleStateLogEnvelopeV2 {
            magic: LIFECYCLE_STATE_LOG_MAGIC,
            version: LIFECYCLE_STATE_LOG_VERSION_V2,
            state_log_epoch: 1,
            sequence: 1,
            delta,
        };
        let encoded = bincode::serialize(&envelope).unwrap();
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.write_all(&(encoded.len() as u32).to_le_bytes())
            .unwrap();
        file.write_all(&crate::persistence::crc32(&encoded).to_le_bytes())
            .unwrap();
        file.write_all(&encoded).unwrap();
        fsync_file(&file).unwrap();
        drop(file);

        let (replayed, _, sequence, records) =
            LifecycleStateLog::replay(&path, LifecycleDurableState::default(), 1).unwrap();
        assert_eq!(sequence, 1);
        assert_eq!(records, 1);
        assert_eq!(replayed.metadata_lsn, 19);
        assert_eq!(replayed.files.get(&4).unwrap().attributes, None);
        assert_eq!(replayed.files.get(&4).unwrap().name, "/legacy-delta");
    }

    #[test]
    fn lifecycle_state_log_v3_restores_persisted_range_length() {
        let fixture = Fixture::new("lifecycle-state-log-v3-range-migration");
        let snapshot_path = fixture.root.join("legacy-state.bin");
        let path = LifecycleStateLog::path_for(&snapshot_path);
        let range = LogicalRange::new(0, 4_096).unwrap();
        let legacy = legacy_v4_state_with_published_range(7, range);
        let delta = LifecycleStateDeltaV3 {
            server_epoch: Some(legacy.server_epoch),
            layout_epoch: Some(legacy.layout_epoch),
            namespace_epoch: Some(legacy.namespace_epoch),
            next_extent_id: Some(legacy.next_extent_id),
            next_operation_id: Some(legacy.next_operation_id),
            metadata_lsn: Some(legacy.metadata_lsn),
            files: legacy
                .files
                .into_iter()
                .map(|(file_id, file)| (file_id, Some(file)))
                .collect(),
            extents: legacy
                .extents
                .into_iter()
                .map(|(extent_id, extent)| (extent_id, Some(extent)))
                .collect(),
            layouts: legacy
                .layouts
                .into_iter()
                .map(|(key, layout)| (key, Some(layout)))
                .collect(),
            operations: BTreeMap::new(),
            reusable: BTreeMap::new(),
            fault_counters: BTreeMap::new(),
        };
        let envelope = LifecycleStateLogEnvelopeV3 {
            magic: LIFECYCLE_STATE_LOG_MAGIC,
            version: LIFECYCLE_STATE_LOG_VERSION_V3,
            state_log_epoch: 1,
            sequence: 1,
            delta,
        };
        let encoded = bincode::serialize(&envelope).unwrap();
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.write_all(&(encoded.len() as u32).to_le_bytes())
            .unwrap();
        file.write_all(&crate::persistence::crc32(&encoded).to_le_bytes())
            .unwrap();
        file.write_all(&encoded).unwrap();
        fsync_file(&file).unwrap();
        drop(file);

        let (_log, replayed) =
            LifecycleStateLog::open(&snapshot_path, LifecycleDurableState::default(), 1).unwrap();
        assert_eq!(replayed.files.get(&7).unwrap().range_length, range.length);
        LifecycleStore::validate_state(&replayed).unwrap();
    }

    #[test]
    fn lifecycle_delta_frame_size_is_independent_of_existing_file_count() {
        let fixture = Fixture::new("lifecycle-state-log-delta-size");
        let store = fixture.open("state-log-delta-size");
        for file_id in 1..=100 {
            store
                .ensure_file(file_id, format!("/file-{file_id}"))
                .unwrap();
        }
        let before = store.audit().unwrap();
        store.ensure_file(101, "/last").unwrap();
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_appends, before.state_log_appends + 1);
        assert!(after.state_log_bytes - before.state_log_bytes < 1024);
    }

    #[test]
    fn metadata_create_and_unlink_share_their_watermark_frame() {
        let fixture = Fixture::new("lifecycle-metadata-watermark-frame");
        let store = fixture.open("metadata-watermark-first");
        let before = store.audit().unwrap();

        store
            .ensure_file_at_metadata_lsn(7, "/combined", 41)
            .unwrap();
        let created = store.audit().unwrap();
        assert_eq!(created.metadata_lsn, 41);
        assert_eq!(created.state_log_appends, before.state_log_appends + 1);
        assert_eq!(created.state_log_barriers, before.state_log_barriers + 1);
        assert!(store.file_info(7).unwrap().exists);

        store.unlink_file_at_metadata_lsn(7, 42).unwrap();
        let unlinked = store.audit().unwrap();
        assert_eq!(unlinked.metadata_lsn, 42);
        assert_eq!(unlinked.state_log_appends, created.state_log_appends + 1);
        assert_eq!(unlinked.state_log_barriers, created.state_log_barriers + 1);
        assert!(!store.file_info(7).unwrap().exists);
        drop(store);

        let recovered = fixture.open("metadata-watermark-recovered");
        assert_eq!(recovered.metadata_lsn(), 42);
        assert!(!recovered.file_info(7).unwrap().exists);
    }

    #[test]
    fn metadata_create_group_publishes_files_in_one_watermark_frame() {
        let fixture = Fixture::new("lifecycle-metadata-create-group");
        let store = fixture.open("metadata-create-group-first");
        let before = store.audit().unwrap();
        store
            .ensure_files_at_metadata_lsn(&[(7, "/a".to_owned()), (8, "/b".to_owned())], 42)
            .unwrap();
        let after = store.audit().unwrap();
        assert_eq!(after.metadata_lsn, 42);
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert!(store.file_info(7).unwrap().exists);
        assert!(store.file_info(8).unwrap().exists);
        drop(store);

        let recovered = fixture.open("metadata-create-group-recovered");
        assert_eq!(recovered.metadata_lsn(), 42);
        assert!(recovered.file_info(7).unwrap().exists);
        assert!(recovered.file_info(8).unwrap().exists);
    }

    #[test]
    fn deferred_metadata_watermark_piggybacks_or_reconciles_after_crash() {
        let fixture = Fixture::new("lifecycle-deferred-metadata-watermark");
        {
            let store = fixture.open("deferred-watermark-piggyback");
            store.ensure_file_at_metadata_lsn(7, "/a", 10).unwrap();
            let before = store.audit().unwrap();
            store.advance_metadata_lsn_deferred(20).unwrap();
            let deferred = store.audit().unwrap();
            assert_eq!(deferred.metadata_lsn, 20);
            assert_eq!(deferred.state_log_barriers, before.state_log_barriers);
            store.ensure_file(8, "/b").unwrap();
        }
        {
            let recovered = fixture.open("deferred-watermark-piggyback-recovered");
            assert_eq!(recovered.metadata_lsn(), 20);
            assert!(recovered.file_info(7).unwrap().exists);
            assert!(recovered.file_info(8).unwrap().exists);
        }

        let crash_fixture = Fixture::new("lifecycle-deferred-metadata-watermark-crash");
        {
            let store = crash_fixture.open("deferred-watermark-before-crash");
            store.ensure_file_at_metadata_lsn(7, "/a", 10).unwrap();
            store.advance_metadata_lsn_deferred(20).unwrap();
        }
        let recovered = crash_fixture.open("deferred-watermark-after-crash");
        assert_eq!(recovered.metadata_lsn(), 10);
        recovered
            .reconcile_namespace(
                &[LifecycleNamespaceEntry {
                    file_id: 7,
                    name: "/a".to_owned(),
                    size: 0,
                    mtime: 0,
                    ctime: 0,
                }],
                20,
            )
            .unwrap();
        assert_eq!(recovered.metadata_lsn(), 20);
        assert!(recovered.file_info(7).unwrap().exists);
    }

    #[test]
    fn metadata_lsn_hint_is_monotonic_and_lock_free() {
        let fixture = Fixture::new("lifecycle-metadata-lsn-hint");
        {
            let store = fixture.open("metadata-lsn-hint-first");
            store.ensure_file_at_metadata_lsn(7, "/a", 10).unwrap();
            assert_eq!(store.durable_metadata_lsn_hint.load(Ordering::Acquire), 10);
            store.advance_metadata_lsn_deferred(20).unwrap();

            let state = store.state.lock().unwrap();
            assert_eq!(state.metadata_lsn, 20);
            assert_eq!(store.metadata_lsn_hint(), 20);
            assert_eq!(store.durable_metadata_lsn_hint.load(Ordering::Acquire), 10);
            drop(state);

            store.ensure_file(8, "/b").unwrap();
            assert_eq!(store.metadata_lsn_hint(), 20);
            assert_eq!(store.durable_metadata_lsn_hint.load(Ordering::Acquire), 20);
        }

        let recovered = fixture.open("metadata-lsn-hint-recovered");
        assert_eq!(recovered.metadata_lsn_hint(), recovered.metadata_lsn());
        assert_eq!(recovered.metadata_lsn_hint(), 20);
        assert_eq!(
            recovered.durable_metadata_lsn_hint.load(Ordering::Acquire),
            20
        );
    }

    #[test]
    fn indexed_file_overlap_checks_preserve_conflicts() {
        let mut state = LifecycleDurableState::default();
        let target = LogicalRange::new(0, 4).unwrap();
        let adjacent = LogicalRange::new(4, 4).unwrap();
        for file_id in 1_000..11_000 {
            state.layouts.insert(
                (file_id, target),
                LayoutRecord {
                    extent_id: file_id,
                    generation: 1,
                    layout_epoch: 1,
                    physical: LifecyclePhysicalRef::legacy(file_id),
                },
            );
        }
        for (range, extent_id) in [(target, 42), (adjacent, 43)] {
            state.layouts.insert(
                (42, range),
                LayoutRecord {
                    extent_id,
                    generation: 1,
                    layout_epoch: 1,
                    physical: LifecyclePhysicalRef::legacy(extent_id),
                },
            );
        }
        assert!(!state.has_incompatible_layout_overlap(42, target));

        let overlapping = LogicalRange::new(2, 4).unwrap();
        assert!(state.has_incompatible_layout_overlap(42, overlapping));
        state.layouts.insert(
            (42, overlapping),
            LayoutRecord {
                extent_id: 44,
                generation: 1,
                layout_epoch: 1,
                physical: LifecyclePhysicalRef::legacy(44),
            },
        );
        assert!(state.has_incompatible_layout_overlap(42, target));
        assert!(state.derived_range_lengths().is_err());
        state.layouts.remove(&(42, overlapping));
        assert!(state.derived_range_lengths().is_ok());

        state.extents.insert(
            45,
            ExtentRecord {
                state: ExtentLifecycleState::Reserved,
                generation: 1,
                owner: 9,
                lease_epoch: 1,
                file_id: 42,
                range: target,
                op_id: 1,
                committed: false,
                persisted: false,
                published: false,
                live_lease: true,
                fenced: false,
                direct_mapped: false,
                checksum: 0,
                physical: LifecyclePhysicalRef::legacy(45),
            },
        );
        assert!(state.has_file_candidate_overlap(42, target));
        state.extents.remove(&45);
        assert!(!state.has_file_candidate_overlap(42, target));
    }

    #[test]
    fn deferred_empty_file_identities_rebuild_from_namespace_after_crash() {
        let fixture = Fixture::new("lifecycle-deferred-empty-identities");
        {
            let store = fixture.open("deferred-empty-before-crash");
            let before = store.audit().unwrap();
            store
                .ensure_files_at_metadata_lsn_deferred(
                    &[(7, "/a".to_owned()), (8, "/b".to_owned())],
                    42,
                )
                .unwrap();
            let after = store.audit().unwrap();
            assert_eq!(after.state_log_barriers, before.state_log_barriers);
            assert_eq!(
                after.state_deferred_updates,
                before.state_deferred_updates + 1
            );
            assert_eq!(after.state_validation_ops, before.state_validation_ops);
            assert!(store.file_info(7).unwrap().exists);
            assert!(store.file_info(8).unwrap().exists);
        }

        let recovered = fixture.open("deferred-empty-after-crash");
        assert!(matches!(recovered.file_info(7), Err(Error::NotFound)));
        recovered
            .reconcile_namespace(
                &[
                    LifecycleNamespaceEntry {
                        file_id: 7,
                        name: "/a".to_owned(),
                        size: 0,
                        mtime: 0,
                        ctime: 0,
                    },
                    LifecycleNamespaceEntry {
                        file_id: 8,
                        name: "/b".to_owned(),
                        size: 0,
                        mtime: 0,
                        ctime: 0,
                    },
                ],
                42,
            )
            .unwrap();
        assert_eq!(recovered.metadata_lsn(), 42);
        assert!(recovered.file_info(7).unwrap().exists);
        assert!(recovered.file_info(8).unwrap().exists);
    }

    #[test]
    fn metadata_unlink_group_retires_files_in_one_watermark_frame() {
        let fixture = Fixture::new("lifecycle-metadata-unlink-group");
        let store = fixture.open("metadata-unlink-group-first");
        store.ensure_file_at_metadata_lsn(7, "/a", 41).unwrap();
        store.ensure_file_at_metadata_lsn(8, "/b", 42).unwrap();
        let before = store.audit().unwrap();
        store.unlink_files_at_metadata_lsn(&[7, 8], 43).unwrap();
        let after = store.audit().unwrap();
        assert_eq!(after.metadata_lsn, 43);
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert!(!store.file_info(7).unwrap().exists);
        assert!(!store.file_info(8).unwrap().exists);

        store.unlink_files_at_metadata_lsn(&[], 44).unwrap();
        assert_eq!(store.audit().unwrap().metadata_lsn, 44);
        drop(store);
        let recovered = fixture.open("metadata-unlink-group-recovered");
        assert_eq!(recovered.metadata_lsn(), 44);
        assert!(!recovered.file_info(7).unwrap().exists);
        assert!(!recovered.file_info(8).unwrap().exists);
    }

    #[test]
    fn metadata_unlink_group_retires_only_selected_data_files() {
        let fixture = Fixture::new("lifecycle-metadata-data-unlink-group");
        let store = fixture.open("metadata-data-unlink-group-first");
        store
            .ensure_files_at_metadata_lsn(
                &[
                    (7, "/a".to_owned()),
                    (8, "/b".to_owned()),
                    (9, "/c".to_owned()),
                ],
                41,
            )
            .unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        for (file_id, payload) in [(7, b"aaaa"), (8, b"bbbb"), (9, b"cccc")] {
            let mut write = request(&store, file_id, 10, range);
            write.file_id = file_id;
            store.write_blob(write, payload).unwrap();
        }
        let before = store.audit().unwrap();
        assert_eq!(before.published_ranges, 3);

        store.unlink_files_at_metadata_lsn(&[7, 9], 42).unwrap();

        let after = store.audit().unwrap();
        assert_eq!(after.metadata_lsn, 42);
        assert_eq!(after.published_ranges, 1);
        assert_eq!(after.reusable_extents, before.reusable_extents + 2);
        assert!(!store.file_info(7).unwrap().exists);
        assert!(store.file_info(8).unwrap().exists);
        assert!(!store.file_info(9).unwrap().exists);
        assert_eq!(store.read(8, range).unwrap().data, b"bbbb");

        drop(store);
        let recovered = fixture.open("metadata-data-unlink-group-recovered");
        assert_eq!(recovered.audit().unwrap().published_ranges, 1);
        assert!(!recovered.file_info(7).unwrap().exists);
        assert_eq!(recovered.read(8, range).unwrap().data, b"bbbb");
        assert!(!recovered.file_info(9).unwrap().exists);
    }

    #[test]
    fn deferred_metadata_unlink_group_hides_data_without_reusing_extents() {
        let fixture = Fixture::new("lifecycle-deferred-data-unlink-group");
        let store = fixture.open("deferred-data-unlink-group-first");
        store
            .ensure_files_at_metadata_lsn(&[(7, "/a".to_owned()), (8, "/b".to_owned())], 41)
            .unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        for (file_id, payload) in [(7, b"aaaa"), (8, b"bbbb")] {
            let mut write = request(&store, file_id, 10, range);
            write.file_id = file_id;
            store.write_blob(write, payload).unwrap();
        }
        let before = store.audit().unwrap();

        store
            .unlink_files_at_metadata_lsn_deferred(&[7, 8], 42)
            .unwrap();

        let after = store.audit().unwrap();
        assert_eq!(after.metadata_lsn, 42);
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert_eq!(after.published_ranges, before.published_ranges - 2);
        assert_eq!(after.reusable_extents, before.reusable_extents);
        assert!(!store.file_info(7).unwrap().exists);
        assert!(!store.file_info(8).unwrap().exists);
        assert!(matches!(store.read(7, range), Err(Error::NotFound)));
        assert!(matches!(store.read(8, range), Err(Error::NotFound)));
    }

    #[test]
    fn namespace_only_unlink_defers_cut_and_reconciles_after_crash() {
        let fixture = Fixture::new("lifecycle-deferred-empty-unlink");
        {
            let store = fixture.open("deferred-empty-unlink-before-crash");
            store
                .ensure_files_at_metadata_lsn(&[(7, "/a".to_owned()), (8, "/b".to_owned())], 41)
                .unwrap();
            let before = store.audit().unwrap();
            store
                .unlink_empty_files_at_metadata_lsn_deferred(&[7, 8], 42)
                .unwrap();
            let after = store.audit().unwrap();
            assert_eq!(after.state_log_barriers, before.state_log_barriers);
            assert_eq!(
                after.state_deferred_updates,
                before.state_deferred_updates + 1
            );
            assert_eq!(after.state_validation_ops, before.state_validation_ops);
            assert!(!store.file_info(7).unwrap().exists);
            assert!(!store.file_info(8).unwrap().exists);
        }

        let recovered = fixture.open("deferred-empty-unlink-after-crash");
        assert!(recovered.file_info(7).unwrap().exists);
        assert!(recovered.file_info(8).unwrap().exists);
        recovered.reconcile_namespace(&[], 42).unwrap();
        assert_eq!(recovered.metadata_lsn(), 42);
        assert!(!recovered.file_info(7).unwrap().exists);
        assert!(!recovered.file_info(8).unwrap().exists);
    }

    #[test]
    fn remote_data_shard_survives_local_namespace_reconcile_until_explicit_unlink() {
        let fixture = Fixture::new("lifecycle-remote-data-shard-reconcile");
        let file_id = lifecycle_remote_shard_file_id(0, 7).unwrap();
        let range = LogicalRange::new(0, 4).unwrap();
        {
            let store = fixture.open("remote-data-shard-before-restart");
            store
                .ensure_file(file_id, "\0legofs-data-shard/0/7")
                .unwrap();
            let mut write = request(&store, 7, 9, range);
            write.file_id = file_id;
            store.write_blob(write, b"data").unwrap();
        }

        {
            let recovered = fixture.open("remote-data-shard-after-restart");
            recovered.reconcile_namespace(&[], 42).unwrap();
            assert!(recovered.file_info(file_id).unwrap().exists);
            assert_eq!(recovered.read(file_id, range).unwrap().data, b"data");
            recovered.unlink_file(file_id).unwrap();
        }

        let recovered = fixture.open("remote-data-shard-after-unlink");
        assert!(!recovered.file_info(file_id).unwrap().exists);
    }

    #[test]
    fn data_bearing_inode_home_survives_absent_local_name_until_explicit_unlink() {
        let fixture = Fixture::new("lifecycle-inode-home-with-remote-name");
        let file_id = 7;
        let range = LogicalRange::new(0, 4).unwrap();
        {
            let store = fixture.open("inode-home-before-name-migration");
            store.ensure_file(file_id, "/local-name").unwrap();
            let mut write = request(&store, file_id, 9, range);
            write.file_id = file_id;
            store.write_blob(write, b"data").unwrap();

            // A cross-authority rename removes the last local name while the
            // inode and its layout remain owned by this authority. Namespace
            // reconciliation must not manufacture a final unlink.
            store.reconcile_namespace(&[], 42).unwrap();
            assert!(store.file_info(file_id).unwrap().exists);
            assert_eq!(store.read(file_id, range).unwrap().data, b"data");
        }

        let recovered = fixture.open("inode-home-after-name-migration");
        recovered.reconcile_namespace(&[], 43).unwrap();
        assert!(recovered.file_info(file_id).unwrap().exists);
        assert_eq!(recovered.read(file_id, range).unwrap().data, b"data");

        recovered.unlink_file(file_id).unwrap();
        assert!(!recovered.file_info(file_id).unwrap().exists);
    }

    #[test]
    fn namespace_only_unlink_rejects_a_file_with_published_data() {
        let fixture = Fixture::new("lifecycle-deferred-data-unlink-rejected");
        let store = fixture.open("deferred-data-unlink-rejected");
        let range = LogicalRange::new(0, 4).unwrap();
        store.ensure_file_at_metadata_lsn(7, "/data", 41).unwrap();
        let mut write = request(&store, 7, 9, range);
        write.file_id = 7;
        store.write_blob(write, b"data").unwrap();
        let error = store
            .unlink_empty_files_at_metadata_lsn_deferred(&[7], 42)
            .unwrap_err();
        assert_eq!(error.to_errno(), libc::EINVAL, "{error:?}");
        assert!(store.file_info(7).unwrap().exists);
        assert_eq!(store.read(7, range).unwrap().data, b"data");
    }

    #[test]
    fn persisted_range_length_keeps_namespace_only_unlink_safe_after_restart() {
        let fixture = Fixture::new("lifecycle-persisted-range-length");
        let range = LogicalRange::new(0, 4).unwrap();
        {
            let store = fixture.open("persisted-range-before-restart");
            store
                .ensure_files_at_metadata_lsn(
                    &[
                        (7, "/data".to_owned()),
                        (8, "/empty-a".to_owned()),
                        (9, "/empty-b".to_owned()),
                    ],
                    41,
                )
                .unwrap();
            let mut write = request(&store, 7, 9, range);
            write.file_id = 7;
            store.write_blob(write, b"data").unwrap();
            assert!(!store.files_are_namespace_only(&[7]).unwrap());
            assert!(!store.files_are_namespace_only(&[8, 7, 9]).unwrap());
            assert!(store.files_are_namespace_only(&[8, 9]).unwrap());
        }

        let recovered = fixture.open("persisted-range-after-restart");
        assert_eq!(recovered.file_info(7).unwrap().range_length, 4);
        assert!(!recovered.files_are_namespace_only(&[7]).unwrap());
        assert!(recovered.files_are_namespace_only(&[8, 9]).unwrap());
        recovered
            .unlink_empty_files_at_metadata_lsn_deferred(&[8, 9], 42)
            .unwrap();
        assert!(!recovered.file_info(8).unwrap().exists);
        assert!(!recovered.file_info(9).unwrap().exists);
        let error = recovered
            .unlink_empty_files_at_metadata_lsn_deferred(&[7], 43)
            .unwrap_err();
        assert_eq!(error.to_errno(), libc::EINVAL, "{error:?}");
        assert!(recovered.file_info(7).unwrap().exists);
    }

    #[test]
    fn newer_checkpoint_epoch_ignores_stale_log_prefix_after_crash() {
        let fixture = Fixture::new("lifecycle-state-log-stale-prefix");
        let range = LogicalRange::new(0, 4).unwrap();
        let store = fixture.open("state-log-stale-prefix-first");
        store.ensure_file(1, "/state-log").unwrap();
        publish_value(&store, 1, 7, range, b"data");

        let snapshot_state = store.state.lock().unwrap().clone();
        let old_epoch = store.state_log.lock().unwrap().epoch;
        LifecycleStore::persist_state_path(
            &fixture.root.join("state.bin"),
            &snapshot_state,
            old_epoch + 1,
        )
        .unwrap();
        drop(store);

        // Model a crash while clearing the old-epoch log: only its first,
        // stale but otherwise valid frame remains.
        let log_path = LifecycleStateLog::path_for(&fixture.root.join("state.bin"));
        let mut header = [0u8; 8];
        File::open(&log_path)
            .unwrap()
            .read_exact(&mut header)
            .unwrap();
        let first_length =
            u32::from_le_bytes(header[0..4].try_into().unwrap()) as u64 + header.len() as u64;
        let log = OpenOptions::new().write(true).open(&log_path).unwrap();
        log.set_len(first_length).unwrap();
        fsync_file(&log).unwrap();
        drop(log);

        let recovered = fixture.open("state-log-stale-prefix-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, b"data");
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

        let trace = LifecycleTrace::open(&trace_path, "new-run".to_owned(), true).unwrap();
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
            schema_version: "legofs.lifecycle.v1".to_owned(),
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
            dependency_range_index: 0,
            dependency_range_count: 0,
            dependency_range_bytes: 0,
            dependency_range_set_digest: String::new(),
            event: name.to_owned(),
        };
        trace.emit(event("store_direct_begin")).unwrap();
        trace.emit(event("store_direct_success")).unwrap();
        assert!(trace.durable);
        assert_eq!(trace.event_count(), 2);
        assert_eq!(trace.barrier_count(), 2);

        let ordering_path = fixture.root.join("ordering.jsonl");
        let ordering = LifecycleTrace::open_with_options(
            &ordering_path,
            "ordering-run".to_owned(),
            false,
            false,
            true,
            true,
        )
        .unwrap();
        ordering.emit(event("reserve")).unwrap();
        ordering.emit(event("store_direct_begin")).unwrap();
        ordering.emit(event("store_direct_success")).unwrap();
        ordering.emit(event("arena_release")).unwrap();
        let mut retirement = event("unlink_retire");
        retirement.error = "file_unlinked".to_owned();
        ordering.emit(retirement).unwrap();
        ordering.flush().unwrap();
        assert_eq!(ordering.event_count(), 2);
        assert_eq!(read_lifecycle_trace(&ordering_path).len(), 2);
        drop(trace);

        let events = read_lifecycle_trace(&trace_path);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event, "store_direct_begin");
        assert_eq!(events[1].event, "store_direct_success");
        assert!(events
            .iter()
            .all(|event| event.mapping_offset == 0x4000 && event.mapping_length == 0x1000));

        let buffered_path = fixture.root.join("buffered-trace.jsonl");
        let buffered =
            LifecycleTrace::open(&buffered_path, "buffered-range-run".to_owned(), false).unwrap();
        buffered.emit(event("store_direct")).unwrap();
        assert!(!buffered.durable);
        assert_eq!(buffered.event_count(), 1);
        assert_eq!(buffered.barrier_count(), 0);
        drop(buffered);
        assert_eq!(read_lifecycle_trace(&buffered_path).len(), 1);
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
    fn direct_read_batch_grants_present_ranges_and_preserves_holes() {
        let fixture = Fixture::new("direct-read-batch");
        let (store, _pool) = fixture.open_direct("direct-read-batch");
        let first_range = LogicalRange::new(0, 4).unwrap();
        let hole_range = LogicalRange::new(4, 4).unwrap();
        let second_range = LogicalRange::new(8, 4).unwrap();
        let region = FabricRegionId::from_u128(0xb47c);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, first_range, b"aaaa");
        publish_value(&store, 2, 12, second_range, b"bbbb");

        let before = store.audit().unwrap();
        let grants = store
            .acquire_reads(101, 1, &[first_range, hole_range, second_range], region)
            .unwrap();
        assert_eq!(grants.len(), 3);
        assert_eq!(grants[0].unwrap().lease.range, first_range);
        assert!(grants[1].is_none());
        assert_eq!(grants[2].unwrap().lease.range, second_range);
        assert_eq!(
            grants[2].unwrap().lease.read_lease_id,
            grants[0].unwrap().lease.read_lease_id + 1
        );
        let after = store.audit().unwrap();
        assert_eq!(after.active_read_leases, 2);
        assert_eq!(after.state_log_barriers, before.state_log_barriers);

        let leases = grants
            .iter()
            .flatten()
            .map(|grant| grant.lease)
            .collect::<Vec<_>>();
        let releases = store.release_reads(&leases, true).unwrap();
        assert_eq!(releases.len(), 2);
        assert_eq!(store.audit().unwrap().active_read_leases, 0);
        assert!(matches!(
            store.acquire_reads(101, 1, &[first_range, first_range], region),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn bounded_snapshot_layouts_exclude_neighbors_and_keep_overflow_evidence() {
        let mut state = LifecycleDurableState::default();
        for file in [1, 2, u64::MAX] {
            for index in 0..70 {
                state.layouts.insert(
                    (file, LogicalRange::new(index * 4, 4).unwrap()),
                    LayoutRecord {
                        extent_id: index + 1,
                        generation: file,
                        layout_epoch: 1,
                        physical: LifecyclePhysicalRef::legacy(index + 1),
                    },
                );
            }
        }
        for file in [1, 2, u64::MAX] {
            let layouts = LifecycleStore::bounded_file_layouts(&state, file, 64);
            assert_eq!(layouts.len(), 65, "retain exactly one overflow witness");
            assert!(layouts
                .iter()
                .enumerate()
                .all(|(i, (range, record))| range.start == i as u64 * 4
                    && record.extent_id == i as u64 + 1
                    && record.generation == file));
            let complete = LifecycleStore::bounded_file_layouts(&state, file, 70);
            assert_eq!(complete.len(), 70);
        }
        assert!(LifecycleStore::bounded_file_layouts(&state, 3, 64).is_empty());
    }

    #[test]
    #[ignore = "local snapshot selection performance diagnostic"]
    fn benchmark_bounded_snapshot_layout_selection() {
        let mut state = LifecycleDurableState::default();
        for file in 1..=200_000 {
            state.layouts.insert(
                (file, LogicalRange::new(0, 4).unwrap()),
                LayoutRecord {
                    extent_id: file,
                    generation: 1,
                    layout_epoch: 1,
                    physical: LifecyclePhysicalRef::legacy(file),
                },
            );
        }
        let start = Instant::now();
        for _ in 0..100 {
            let legacy = state
                .layouts
                .iter()
                .filter_map(|((file, range), layout)| {
                    (*file == 100_000).then_some((*range, layout.clone()))
                })
                .collect::<Vec<_>>();
            assert_eq!(std::hint::black_box(legacy).len(), 1);
        }
        let legacy_ns = start.elapsed().as_nanos();
        let start = Instant::now();
        for _ in 0..100 {
            assert_eq!(
                std::hint::black_box(LifecycleStore::bounded_file_layouts(&state, 100_000, 64))
                    .len(),
                1
            );
        }
        eprintln!("SNAPSHOT_SELECTION_BENCH unrelated_files=199999 queries=100 legacy_ns={} bounded_ns={}",
            legacy_ns, start.elapsed().as_nanos());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn oversized_read_snapshot_rejects_without_leases_or_publication_changes() {
        let fixture = Fixture::new("oversized-read-snapshot");
        let (store, _) = fixture.open_coherent_aligned(
            "oversized-read-snapshot",
            LIFECYCLE_READ_SNAPSHOT_MAX_RANGES + 1,
            4096,
        );
        store.ensure_file(1, "/file").unwrap();
        for index in 0..=LIFECYCLE_READ_SNAPSHOT_MAX_RANGES {
            publish_value(
                &store,
                index as u64 + 1,
                11,
                LogicalRange::new(index as u64 * 4, 4).unwrap(),
                b"data",
            );
        }
        let before = store.audit().unwrap();
        assert!(matches!(
            store.acquire_read_snapshot(101, 1, FabricRegionId::from_u128(0x5a50)),
            Err(Error::NotSupported)
        ));
        let after = store.audit().unwrap();
        assert_eq!(after.active_read_leases, before.active_read_leases);
        assert_eq!(after.direct_mapped_extents, before.direct_mapped_extents);
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        // The namespace index can pin this same complete file without changing
        // the legacy wire limit. Its release closes every captured generation.
        let grant = store
            .acquire_read_snapshot_bounded(
                102,
                1,
                FabricRegionId::from_u128(0x5a50),
                crate::namespace::NAMESPACE_FILE_READ_MAX_RANGES,
            )
            .unwrap();
        assert_eq!(grant.entries.len(), LIFECYCLE_READ_SNAPSHOT_MAX_RANGES + 1);
        let ranges = grant
            .entries
            .iter()
            .map(|entry| entry.range)
            .collect::<Vec<_>>();
        assert!(matches!(
            store.release_read_snapshot(grant.lease, &ranges, true),
            Err(Error::Invalid)
        ));
        store
            .release_read_snapshot_bounded(
                grant.lease,
                &ranges,
                true,
                crate::namespace::NAMESPACE_FILE_READ_MAX_RANGES,
            )
            .unwrap();
        assert_eq!(
            store.audit().unwrap().active_read_leases,
            before.active_read_leases
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn byte_read_plan_bounds_unaligned_ranges_and_preserves_generations() {
        let fixture = Fixture::new("byte-read-plan");
        let (store, pool) = fixture.open_coherent("byte-read-plan");
        let region = FabricRegionId::from_u128(0x5a4f);
        store.ensure_file(1, "/file").unwrap();
        let first_range = LogicalRange::new(0, 4).unwrap();
        let first = publish_value(&store, 1, 11, first_range, b"old!");
        publish_value(&store, 2, 12, LogicalRange::new(8, 4).unwrap(), b"tail");
        store
            .update_file_attributes_at_metadata_lsn(
                1,
                LifecycleFileAttributes {
                    size: 11,
                    mtime: 1,
                    ctime: 1,
                },
                1,
            )
            .unwrap();

        let plan = store.acquire_byte_read(101, 1, 1, 100, 2, region).unwrap();
        assert_eq!((plan.offset, plan.length, plan.range_length), (1, 7, 4));
        assert_eq!(plan.grants.len(), 2);
        assert!(
            plan.grants[1].is_none(),
            "sparse middle range is zero filled"
        );
        let old = plan.grants[0].unwrap();
        assert_eq!(old.lease.extent_id, first.extent_id);
        let mapping = FabricRegionMapping::open(
            &pool,
            old.mapping_offset,
            old.mapping_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        publish_value(&store, 3, 22, first_range, b"new!");
        assert_eq!(
            mapping
                .read(old.mapping_offset + u64::from(old.data_offset), 4)
                .unwrap(),
            b"old!"
        );
        mapping.unmap().unwrap();
        store.release_reads(&[old.lease], true).unwrap();

        let tail = store.acquire_byte_read(101, 1, 8, 100, 2, region).unwrap();
        assert_eq!(tail.length, 3, "plan clips its final extent to EOF");
        assert_eq!(tail.grants.len(), 1);
        store
            .release_reads(&[tail.grants[0].unwrap().lease], false)
            .unwrap();
        let eof = store.acquire_byte_read(101, 1, 11, 100, 2, region).unwrap();
        assert_eq!(eof.length, 0);
        assert!(eof.grants.is_empty());
        assert_eq!(store.audit().unwrap().active_read_leases, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn byte_read_plan_handles_empty_sparse_and_invalid_requests() {
        let fixture = Fixture::new("byte-read-plan-sparse");
        let (store, _pool) = fixture.open_coherent("byte-read-plan-sparse");
        let region = FabricRegionId::from_u128(0x5a4f);
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(
            store
                .acquire_byte_read(1, 1, 0, 100, 2, region)
                .unwrap()
                .length,
            0
        );
        store
            .truncate_file_at_metadata_lsn(
                1,
                LifecycleFileAttributes {
                    size: 100,
                    mtime: 1,
                    ctime: 1,
                },
                1,
            )
            .unwrap();
        let sparse = store.acquire_byte_read(1, 1, 3, 200, 2, region).unwrap();
        assert_eq!((sparse.length, sparse.range_length), (97, 0));
        assert!(sparse.grants.is_empty());
        assert!(sparse.matches_request(3, 200, 2));
        store.select_file_range_length(1, 4096).unwrap();
        let selected = store.acquire_byte_read(1, 1, 3, 200, 2, region).unwrap();
        assert_eq!((selected.length, selected.range_length), (97, 4096));
        assert_eq!(selected.grants, vec![None]);
        assert!(selected.matches_request(3, 200, 2));
        assert!(!selected.matches_request(3, 200, 0));
        assert!(!selected.matches_request(4, 200, 2));
        assert!(!selected.matches_request(3, 96, 2));
        let mut malformed = selected.clone();
        malformed.grants.clear();
        assert!(!malformed.matches_request(3, 200, 2));
        for (owner, offset, length, count) in [
            (0, 0, 1, 1),
            (1, 0, 1, 0),
            (1, 0, 1, LIFECYCLE_READ_BATCH_MAX + 1),
            (1, u64::MAX, 1, 1),
        ] {
            assert!(matches!(
                store.acquire_byte_read(owner, 1, offset, length, count, region),
                Err(Error::Invalid)
            ));
        }
        assert!(matches!(
            store.acquire_byte_read(1, 99, 0, 1, 1, region),
            Err(Error::NotFound)
        ));
        assert_eq!(store.audit().unwrap().active_read_leases, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn try_file_info_observes_current_state_without_waiting() {
        let fixture = Fixture::new("try-file-info");
        let (store, _pool) = fixture.open_coherent("try-file-info");
        store.ensure_file(1, "/file").unwrap();
        let held = store.state.lock().unwrap();
        assert!(store.try_file_info(1).unwrap().is_none());
        drop(held);
        store
            .update_file_attributes_at_metadata_lsn(
                1,
                LifecycleFileAttributes {
                    size: 73,
                    mtime: 2,
                    ctime: 3,
                },
                1,
            )
            .unwrap();
        let info = store.try_file_info(1).unwrap().unwrap();
        assert!(info.exists);
        assert_eq!(info.attributes.unwrap().size, 73);
        assert!(matches!(store.try_file_info(99), Err(Error::NotFound)));
        store.healthy.store(false, Ordering::Release);
        assert!(matches!(store.try_file_info(1), Err(Error::Io)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn file_read_snapshot_uses_one_lifetime_and_preserves_replaced_generation() {
        let fixture = Fixture::new("direct-read-file-snapshot");
        let (store, pool) = fixture.open_coherent("direct-read-file-snapshot");
        let first_range = LogicalRange::new(0, 4).unwrap();
        let second_range = LogicalRange::new(8, 4).unwrap();
        let region = FabricRegionId::from_u128(0x5a4f);
        store.ensure_file(1, "/file").unwrap();
        let first = publish_value(&store, 1, 11, first_range, b"old!");
        publish_value(&store, 2, 12, second_range, b"tail");

        let before = store.audit().unwrap();
        let snapshot = store.acquire_read_snapshot(101, 1, region).unwrap();
        assert_eq!(snapshot.entries.len(), 2);
        assert_eq!(store.audit().unwrap().active_read_leases, 1);
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before.state_log_barriers
        );
        let old = snapshot
            .entries
            .iter()
            .find(|entry| entry.range == first_range)
            .copied()
            .unwrap();
        assert_eq!(old.extent_id, first.extent_id);
        let mapping = FabricRegionMapping::open(
            &pool,
            old.mapping_offset,
            old.mapping_length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();
        assert_eq!(
            mapping
                .read(old.mapping_offset, old.data_length as usize)
                .unwrap(),
            b"old!"
        );

        let replacement = publish_value(&store, 3, 22, first_range, b"new!");
        assert_ne!(replacement.extent_id, first.extent_id);
        assert_eq!(
            mapping
                .read(old.mapping_offset, old.data_length as usize)
                .unwrap(),
            b"old!",
            "snapshot lifetime must keep the retired generation stable"
        );
        mapping.unmap().unwrap();
        let released = store
            .release_read_snapshot(snapshot.lease, &[first_range], true)
            .unwrap();
        assert!(released.first_release);
        assert_eq!(released.range_count, 2);
        assert_eq!(released.mapped_range_count, 1);
        assert_eq!(released.mapped_bytes, 4);
        assert!(
            !store
                .release_read_snapshot(snapshot.lease, &[first_range], true)
                .unwrap()
                .first_release
        );
        assert!(matches!(
            store.release_read_snapshot(snapshot.lease, &[second_range], true),
            Err(Error::Invalid)
        ));
        let audit = store.audit().unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.reusable_extents, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn file_read_snapshot_negative_completion_cannot_be_overruled_by_other_readers() {
        let fixture = Fixture::new("snapshot-negative-proof");
        let (store, _) = fixture.open_coherent("snapshot-negative-proof");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0x5a51);
        store.ensure_file(1, "/file").unwrap();
        let old = publish_value(&store, 1, 11, range, b"old!");
        let uncertain = store.acquire_read_snapshot(101, 1, region).unwrap();
        let confirmed = store.acquire_read_snapshot(102, 1, region).unwrap();
        publish_value(&store, 2, 22, range, b"new!");
        store
            .release_read_snapshot(uncertain.lease, &[range], false)
            .unwrap();
        store
            .release_read_snapshot(confirmed.lease, &[range], true)
            .unwrap();
        assert!(store
            .read_leases
            .lock()
            .unwrap()
            .unsafe_generations
            .contains(&(old.extent_id, old.extent_generation)));
        assert!(
            store
                .lock_state()
                .unwrap()
                .extents
                .get(&old.extent_id)
                .unwrap()
                .direct_mapped
        );
        assert_eq!(store.audit().unwrap().reusable_extents, 0);
        assert!(matches!(
            store.release_read_snapshot(uncertain.lease, &[range], true),
            Err(Error::Invalid)
        ));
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

        let before_first_map = store.audit().unwrap();
        let first = store.acquire_read(101, 1, range, region).unwrap().lease;
        let after_first_map = store.audit().unwrap();
        assert_eq!(
            after_first_map.state_log_barriers, before_first_map.state_log_barriers,
            "a read grant must not manufacture a persistence boundary"
        );
        let second = store.acquire_read(202, 1, range, region).unwrap().lease;
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            after_first_map.state_log_barriers
        );
        assert_ne!(first.read_lease_id, second.read_lease_id);
        assert_eq!(
            store
                .read_leases
                .lock()
                .unwrap()
                .active_generations
                .get(&(first.extent_id, first.extent_generation)),
            Some(&2)
        );
        let batched = store.release_reads(&[first, second], true).unwrap();
        assert_eq!(batched.len(), 2);
        assert!(batched.iter().all(|release| release.first_release));
        assert!(store
            .read_leases
            .lock()
            .unwrap()
            .active_generations
            .is_empty());
        assert!(!store.release_read(first, true).unwrap().first_release);
        let third = store.acquire_read(303, 1, range, region).unwrap().lease;
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            after_first_map.state_log_barriers
        );
        assert!(store.release_read(third, true).unwrap().first_release);
        assert!(store
            .read_leases
            .lock()
            .unwrap()
            .active_generations
            .is_empty());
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
    fn mapped_write(path: &Path, grant: LifecycleDirectGrant, dirty_offset: u32, data: &[u8]) {
        let mapping = FabricRegionMapping::open(
            path,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping
            .write(
                grant.mapping_offset + u64::from(grant.data_offset) + u64::from(dirty_offset),
                data,
            )
            .unwrap();
        drop(mapping);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn packed_arena_partial_no_space_preserves_remaining_cells_and_durable_state() {
        let fixture = Fixture::new("packed-arena-atomic-capacity");
        let (store, _pool) = fixture.open_packed("packed-arena-atomic-capacity", 1);
        let region = FabricRegionId::from_u128(0x7701);
        for _ in 0..7 {
            store
                .acquire_direct_write_arena(22, 64, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap();
        }
        store
            .acquire_direct_write_arena(22, 63, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        let before_pool = store.small_segment_pool.lock().unwrap().clone();
        let before_segments = store.state.lock().unwrap().small_segments.clone();
        let before_grants = store.direct_grants.lock().unwrap().len();
        assert!(matches!(
            store.acquire_direct_write_arena(22, 2, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region),
            Err(Error::NoSpace)
        ));
        assert_eq!(*store.small_segment_pool.lock().unwrap(), before_pool);
        assert_eq!(store.state.lock().unwrap().small_segments, before_segments);
        assert_eq!(store.direct_grants.lock().unwrap().len(), before_grants);
        let grant = store
            .acquire_direct_write_arena(22, 1, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        assert!(matches!(
            grant[0].physical,
            LifecyclePhysicalRef::SmallCell(SmallCellRef {
                cell_index: 511,
                ..
            })
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn packed_arena_amortizes_one_claim_over_512_cells_and_keeps_large_legacy() {
        let fixture = Fixture::new("packed-arena-claims");
        let (store, _pool) = fixture.open_packed("packed-arena-claims", 2);
        let region = FabricRegionId::from_u128(0x7701);
        let before = store.audit().unwrap();
        let mut grants = Vec::new();
        for _ in 0..8 {
            grants.extend(
                store
                    .acquire_direct_write_arena(22, 64, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                    .unwrap(),
            );
        }
        assert_eq!(grants.len(), 512);
        assert!(grants.iter().all(|grant| matches!(
            grant.physical,
            LifecyclePhysicalRef::SmallCell(SmallCellRef { segment_id: 0, .. })
        )));
        assert!(grants
            .windows(2)
            .all(|pair| pair[0].mapping_offset == pair[1].mapping_offset));
        assert_eq!(
            store.audit().unwrap().state_log_appends,
            before.state_log_appends + 1
        );
        let first_segment = store.audit().unwrap();
        assert_eq!(
            first_segment.small_segment_claims,
            before.small_segment_claims + 1
        );
        assert_eq!(
            first_segment.small_cell_grants,
            before.small_cell_grants + 512
        );
        assert_eq!(first_segment.small_cell_allocator_persist_barriers, 0);
        assert_eq!(first_segment.legacy_small_arena_reserve_calls, 0);
        assert_eq!(first_segment.legacy_small_arena_reserve_ns, 0);
        assert_eq!(store.backend.live_window_ids().len(), 0);

        let rollover = store
            .acquire_direct_write_arena(22, 1, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        assert!(matches!(
            rollover[0].physical,
            LifecyclePhysicalRef::SmallCell(SmallCellRef { segment_id: 1, .. })
        ));
        assert_eq!(
            store.audit().unwrap().state_log_appends,
            before.state_log_appends + 2
        );
        let rolled_over = store.audit().unwrap();
        assert_eq!(
            rolled_over.small_segment_claims,
            before.small_segment_claims + 2
        );
        assert_eq!(
            rolled_over.small_cell_grants,
            before.small_cell_grants + 513
        );
        assert!(rolled_over.small_segment_claim_persist_ns > 0);
        assert_eq!(store.state.lock().unwrap().small_segments.len(), 2);

        let legacy = store
            .acquire_direct_write_arena(33, 1, 8 * 1024, region)
            .unwrap();
        assert!(matches!(
            legacy[0].physical,
            LifecyclePhysicalRef::LegacyWindow { .. }
        ));
        assert_eq!(store.backend.live_window_ids().len(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn packed_cell_records_do_not_consume_the_general_extent_limit() {
        let fixture = Fixture::new("packed-cell-general-limit");
        let (store, pool) = fixture.open_packed_bounded("packed-cell-general-limit", 1, 1);
        let region = FabricRegionId::from_u128(0x7705);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/packed").unwrap();
        let packed = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()[0];
        mapped_write(&pool, packed, 0, b"cell");
        assert_eq!(
            store
                .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                    arena_lease: packed.lease,
                    request: LifecycleReserveRequest {
                        op_id: packed.lease.op_id,
                        owner: packed.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 4,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }])
                .unwrap()[0]
                .status,
            LifecycleOperationStatus::Success
        );
        {
            let state = store.state.lock().unwrap();
            assert_eq!(state.extents.len(), 1);
            assert_eq!(state.extents.legacy_window_count(), 0);
        }

        let general = store
            .acquire_direct_write_arena(33, 1, 2 * range.length, region)
            .unwrap();
        assert!(matches!(
            general[0].physical,
            LifecyclePhysicalRef::LegacyWindow { .. }
        ));
        assert_eq!(store.state.lock().unwrap().extents.legacy_window_count(), 1);
        assert!(matches!(
            store.acquire_direct_write_arena(33, 1, 4 * range.length, region),
            Err(Error::NoSpace)
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn exact_arena_return_handles_mixed_grants_without_retiring_session() {
        let fixture = Fixture::new("exact-mixed-arena-return");
        let (store, _pool) = fixture.open_packed("exact-mixed-arena-return", 2);
        let owner = 22;
        let region = FabricRegionId::from_u128(0x7705);
        let packed = store
            .acquire_direct_write_arena(owner, 3, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        let legacy = store
            .acquire_direct_write_arena(owner, 1, 2 * LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        let mut forged = legacy[0].lease;
        forged.extent_generation += 1;
        assert!(store
            .release_direct_write_arena(owner, &[packed[0].lease, forged])
            .is_err());
        assert!(store
            .release_direct_write_arena(owner, &[packed[0].lease, packed[0].lease])
            .is_err());
        let before = store.audit().unwrap();
        assert_eq!(
            store
                .release_direct_write_arena(owner, &[packed[0].lease])
                .unwrap(),
            1
        );
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before.state_log_barriers
        );
        assert!(store
            .direct_grant_placement(packed[0].lease)
            .unwrap()
            .is_none());
        assert!(store
            .direct_grant_placement(packed[1].lease)
            .unwrap()
            .is_some());
        assert!(store
            .direct_grant_placement(legacy[0].lease)
            .unwrap()
            .is_some());
        assert_eq!(
            store
                .release_direct_write_arena(owner, &[packed[1].lease, legacy[0].lease])
                .unwrap(),
            2
        );
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before.state_log_barriers + 1
        );
        assert!(store
            .direct_grant_placement(packed[2].lease)
            .unwrap()
            .is_some());
        assert_eq!(
            store
                .small_segment_pool
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .segment_state(0),
            Some(SmallSegmentState::ActiveAppend)
        );
        assert_eq!(
            store
                .release_direct_write_arena(owner, &[packed[2].lease])
                .unwrap(),
            1
        );
        assert!(store
            .release_direct_write_arena(owner, &[packed[2].lease])
            .is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn compact_owner_release_resolves_packed_runtime_and_legacy_durable_grants() {
        let fixture = Fixture::new("packed-compact-owner-release");
        let region = FabricRegionId::from_u128(0x7704);
        let owner = 22;
        {
            let (store, _pool) = fixture.open_packed("packed-compact-owner-release-first", 2);
            let packed = store
                .acquire_direct_write_arena(owner, 3, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap();
            let legacy = store
                .acquire_direct_write_arena(owner, 2, 2 * LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap();
            let op_ids = packed
                .iter()
                .chain(&legacy)
                .map(|grant| grant.lease.op_id)
                .collect::<Vec<_>>();
            assert_eq!(store.audit().unwrap().pending_arena_slots, 2);

            assert_eq!(
                store
                    .release_owner_gracefully_with_unmapped_op_ids(owner, &op_ids)
                    .unwrap(),
                5
            );
            let audit = store.audit().unwrap();
            assert_eq!(audit.pending_operations, 0);
            assert_eq!(audit.pending_arena_slots, 0);
            assert_eq!(audit.reusable_extents, 2);
            assert_eq!(
                store
                    .state
                    .lock()
                    .unwrap()
                    .small_segments
                    .get(&0)
                    .unwrap()
                    .state,
                SmallSegmentState::Retired
            );
            assert_eq!(store.release_owner_gracefully(owner).unwrap(), 0);
        }

        let (recovered, _pool) = fixture.open_packed("packed-compact-owner-release-restart", 2);
        assert_eq!(recovered.audit().unwrap().pending_operations, 0);
        assert_eq!(
            recovered
                .state
                .lock()
                .unwrap()
                .small_segments
                .get(&0)
                .unwrap()
                .state,
            SmallSegmentState::Retired
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn packed_arena_trace_records_each_grant_identity_before_return() {
        let fixture = Fixture::new("packed-arena-trace");
        let (store, _) = fixture.open_packed("packed-arena-trace", 2);
        let grants = store
            .acquire_direct_write_arena(
                22,
                2,
                LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
                FabricRegionId::from_u128(7),
            )
            .unwrap();
        assert!(store.audit().unwrap().trace_events >= grants.len() as u64);
        drop(store); // Flush buffered trace output; issuance preceded return.
        let events = read_lifecycle_trace(&fixture.root.join("packed-trace.jsonl"));
        let issued = events
            .iter()
            .filter(|event| event.event == "grant_small_cell")
            .collect::<Vec<_>>();
        assert_eq!(issued.len(), grants.len());
        for (event, grant) in issued.iter().zip(&grants) {
            assert_eq!(event.op_id, grant.lease.op_id);
            assert_eq!(event.owner, grant.lease.owner);
            assert_eq!(event.extent_id, grant.lease.extent_id);
            assert_eq!(event.extent_generation, grant.lease.extent_generation);
            assert_eq!(event.lease_epoch, grant.lease.lease_epoch);
            assert_eq!(event.mapping_offset, grant.mapping_offset);
            assert_eq!(event.mapping_length, grant.mapping_length);
        }
    }

    #[test]
    fn packed_cell_commit_read_and_restart_preserve_composite_identity() {
        let fixture = Fixture::new("packed-cell-commit");
        let region = FabricRegionId::from_u128(0x7702);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let payload = vec![0x5au8; 3_901];
        let mut expected = vec![0u8; range.length as usize];
        expected[..payload.len()].copy_from_slice(&payload);
        {
            let (mut store, pool) = fixture.open_packed("packed-cell-commit-first", 2);
            let startup = store.audit().unwrap();
            assert_eq!(startup.backend_fresh_format_scan_bytes, 0);
            assert_eq!(startup.backend_publication_slots_reset, 0);
            assert_eq!(startup.startup_small_runtime_segments, 0);
            assert_eq!(startup.startup_small_runtime_cells, 0);
            store.ensure_file(1, "/packed").unwrap();
            let grant = store
                .acquire_direct_write_arena(22, 1, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap()[0];
            mapped_write(&pool, grant, 0, &payload);
            let result = store
                .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: LifecycleReserveRequest {
                        op_id: grant.lease.op_id,
                        owner: grant.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: payload.len() as u32,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }])
                .unwrap();
            assert_eq!(result[0].status, LifecycleOperationStatus::Success);
            let audit = store.audit().unwrap();
            assert_eq!(audit.small_segment_claims, 1);
            assert_eq!(audit.small_cell_grants, 1);
            assert_eq!(audit.small_cell_commits, 1);
            assert_eq!(audit.small_cell_payload_bytes, u64::from(range.length));
            assert_eq!(
                audit.small_cell_payload_persist_bytes,
                u64::from(range.length)
            );
            assert_eq!(audit.small_cell_allocator_persist_barriers, 0);
            assert_eq!(store.read(1, range).unwrap().data, expected);
            store.trace.enabled = false;
            let read = store
                .try_acquire_reads(44, 1, &[range], region)
                .unwrap()
                .unwrap()[0]
                .unwrap();
            store.trace.enabled = true;
            assert_eq!(read.data_offset, grant.data_offset);
            assert_eq!(read.physical, grant.physical);
        }

        let (recovered, _pool) = fixture.open_packed("packed-cell-commit-restart", 2);
        let recovered_startup = recovered.audit().unwrap();
        assert_eq!(recovered_startup.backend_fresh_format_scan_bytes, 0);
        assert_eq!(recovered_startup.backend_publication_slots_reset, 1);
        assert_eq!(recovered_startup.startup_small_runtime_segments, 1);
        assert_eq!(
            recovered_startup.startup_small_runtime_cells,
            recovered
                .backend
                .packed_small_geometry()
                .unwrap()
                .cells_per_segment as u64
        );
        assert_eq!(recovered.read(1, range).unwrap().data, expected);
        assert_eq!(
            recovered
                .state
                .lock()
                .unwrap()
                .small_segments
                .get(&0)
                .unwrap()
                .state,
            SmallSegmentState::Quarantined
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deferred_direct_publication_recovers_only_after_durable_prefix_cut() {
        fn publish_deferred(
            fixture: &Fixture,
            run_id: &str,
            payload: &[u8],
        ) -> (LifecycleStore, LogicalRange) {
            let (store, pool) = fixture.open_packed(run_id, 2);
            let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
            store.ensure_file(1, "/vd-file").unwrap();
            let region = FabricRegionId::from_u128(0x77d0);
            let grant = store
                .acquire_direct_write_arena(22, 1, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap()[0];
            mapped_write(&pool, grant, 0, payload);
            let before = store.audit().unwrap().state_log_barriers;
            let results = store
                .commit_direct_write_arena_batch_with_attributes_durability(
                    &[LifecycleDirectWriteBatchItem {
                        arena_lease: grant.lease,
                        request: LifecycleReserveRequest {
                            op_id: grant.lease.op_id,
                            owner: grant.lease.owner,
                            file_id: 1,
                            range,
                            precondition: LifecycleWritePrecondition::CurrentRange,
                            failpoint: None,
                        },
                        dirty_spans: vec![LifecycleDirtySpan {
                            offset: 0,
                            length: payload.len() as u32,
                        }],
                        writer_persisted: false,
                        zero_initialized: true,
                    }],
                    &[],
                    false,
                )
                .unwrap();
            assert_eq!(results[0].status, LifecycleOperationStatus::Success);
            assert_eq!(store.audit().unwrap().state_log_barriers, before);
            assert_eq!(
                &store.read(1, range).unwrap().data[..payload.len()],
                payload
            );
            (store, range)
        }

        let volatile_fixture = Fixture::new("vd-volatile-prefix");
        let payload = vec![0x5au8; 3_901];
        let (volatile, range) = publish_deferred(&volatile_fixture, "vd-volatile", &payload);
        drop(volatile);
        let (recovered_volatile, _) = volatile_fixture.open_packed("vd-volatile-restart", 2);
        assert!(recovered_volatile.read(1, range).is_err());

        let durable_fixture = Fixture::new("vd-durable-prefix");
        let (durable, range) = publish_deferred(&durable_fixture, "vd-durable", &payload);
        let before_flush = durable.audit().unwrap().state_log_barriers;
        durable.persist_deferred_state().unwrap();
        assert_eq!(
            durable.audit().unwrap().state_log_barriers,
            before_flush + 1
        );
        drop(durable);
        let (recovered_durable, _) = durable_fixture.open_packed("vd-durable-restart", 2);
        assert_eq!(
            &recovered_durable.read(1, range).unwrap().data[..payload.len()],
            payload
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn coherent_seal_defers_payload_and_state_until_one_dependency_closed_cut() {
        fn publish_visible(
            fixture: &Fixture,
            run_id: &str,
            payload: &[u8],
            publication_identity: Option<PayloadPublicationIdentity>,
        ) -> (
            LifecycleStore,
            LogicalRange,
            LifecycleDirectGrant,
            LifecycleOperationResult,
            u64,
        ) {
            let (store, pool) = fixture.open_direct(run_id);
            let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
            store.ensure_file(1, "/vd-payload-file").unwrap();
            let region = FabricRegionId::from_u128(0x77d1);
            let grant = store
                .acquire_direct_write_arena(22, 1, BLOCK_SIZE as u32, region)
                .unwrap()[0];
            mapped_write(&pool, grant, 0, payload);
            let before = store.audit().unwrap();
            let identities = publication_identity
                .map(|identity| vec![(grant.lease.op_id, identity)])
                .unwrap_or_default();
            let results = store
                .commit_direct_write_arena_batch_with_attributes_publication_identities(
                    &[LifecycleDirectWriteBatchItem {
                        arena_lease: grant.lease,
                        request: LifecycleReserveRequest {
                            op_id: grant.lease.op_id,
                            owner: grant.lease.owner,
                            file_id: 1,
                            range,
                            precondition: LifecycleWritePrecondition::CurrentRange,
                            failpoint: None,
                        },
                        dirty_spans: vec![LifecycleDirtySpan {
                            offset: 0,
                            length: payload.len() as u32,
                        }],
                        // In the NO_WRITEBACK provider profile this means
                        // coherently sealed but not yet persistent.
                        writer_persisted: false,
                        zero_initialized: true,
                    }],
                    &[],
                    LifecyclePublicationMode::DeferredPayloadAndState,
                    &identities,
                )
                .unwrap();
            assert_eq!(results[0].status, LifecycleOperationStatus::Success);
            let visible = store.audit().unwrap();
            assert_eq!(visible.state_log_barriers, before.state_log_barriers);
            assert_eq!(visible.payload_persist_ops, before.payload_persist_ops);
            assert_eq!(visible.pending_payload_dependencies, 1);
            assert_eq!(visible.pending_payload_bytes, BLOCK_SIZE as u64);
            assert_eq!(visible.deferred_payload_dependencies_created, 1);
            assert_eq!(visible.deferred_payload_dependencies_completed, 0);
            assert_eq!(
                &store.read(1, range).unwrap().data[..payload.len()],
                payload
            );
            let allocation_generation = grant.lease.lease_epoch;
            (
                store,
                range,
                grant,
                results[0].clone(),
                allocation_generation,
            )
        }

        let payload = vec![0x6bu8; 3_901];
        let volatile_fixture = Fixture::new("vd-payload-volatile-prefix");
        let (volatile, range, _, _, _) =
            publish_visible(&volatile_fixture, "vd-payload-volatile", &payload, None);
        drop(volatile);
        let (recovered_volatile, _) = volatile_fixture.open_direct("vd-payload-volatile-restart");
        assert!(recovered_volatile.read(1, range).is_err());

        let durable_fixture = Fixture::new("vd-payload-durable-prefix");
        let direct_identity = PayloadPublicationIdentity::DirectMutation {
            lane_id: 5,
            lane_generation: 7,
            record_sequence: 11,
        };
        let (durable, range, grant, result, allocation_generation) = publish_visible(
            &durable_fixture,
            "vd-payload-durable",
            &payload,
            Some(direct_identity),
        );
        let before_flush = durable.audit().unwrap();
        assert_eq!(durable.persist_ready_deferred_state(7).unwrap(), None);
        assert_eq!(
            durable.audit().unwrap().state_log_barriers,
            before_flush.state_log_barriers
        );
        assert_eq!(durable.audit().unwrap().deferred_state_not_ready_cuts, 1);
        let captured_ranges = {
            let cut = durable.pending_deferred_state_cut.lock().unwrap();
            cut.as_ref().unwrap().dependencies[0]
                .persist_ranges
                .as_ptr()
        };
        assert_eq!(durable.persist_ready_deferred_state(8).unwrap(), None);
        {
            let cut = durable.pending_deferred_state_cut.lock().unwrap();
            let cut = cut.as_ref().unwrap();
            assert_eq!(cut.visible_sequence, 7);
            assert_eq!(cut.dependencies[0].persist_ranges.as_ptr(), captured_ranges);
        }

        let ranges = [(grant.data_offset, range.length)];
        let (range_set_digest, range_bytes) =
            payload_persist_range_set_digest(grant.mapping_length, &ranges).unwrap();
        let receipt = HostPersistReceipt::new(
            PayloadPersistTicket {
                authority_id: 0,
                region_id: grant.region_id,
                allocation_generation,
                writer_domain_id: grant.lease.owner,
                writer_session_generation: 13,
                file_id: result.file_id,
                publication_identity: direct_identity,
                op_id: result.op_id,
                extent_id: result.extent_id,
                extent_generation: result.extent_generation,
                mapping_offset: grant.mapping_offset,
                mapping_length: grant.mapping_length,
                data_offset: grant.data_offset,
                data_length: grant.data_length,
                range_count: ranges.len() as u32,
                range_bytes,
                range_set_digest,
            },
            17,
            1,
        )
        .unwrap();
        assert!(durable
            .record_direct_mutation_write_proof(
                0,
                13,
                grant.lease.owner,
                result.file_id,
                direct_identity,
                result.op_id,
                receipt.provider_generation,
                receipt.completion_sequence,
                receipt.evidence_digest,
            )
            .unwrap());
        assert_eq!(durable.persist_ready_deferred_state(9).unwrap(), Some(7));
        let after_flush = durable.audit().unwrap();
        assert_eq!(
            after_flush.state_log_barriers,
            before_flush.state_log_barriers + 1
        );
        assert_eq!(
            after_flush.payload_persist_ops,
            before_flush.payload_persist_ops
        );
        assert_eq!(after_flush.pending_payload_dependencies, 0);
        assert_eq!(after_flush.pending_payload_bytes, 0);
        assert_eq!(
            after_flush.deferred_payload_persist_batches,
            before_flush.deferred_payload_persist_batches
        );
        assert_eq!(after_flush.host_persist_receipts_accepted, 1);
        assert_eq!(after_flush.deferred_payload_dependencies_created, 1);
        assert_eq!(after_flush.deferred_payload_dependencies_completed, 1);
        assert_eq!(after_flush.authority_payload_dependencies_completed, 0);
        assert_eq!(after_flush.writer_payload_dependencies_completed, 1);
        assert_eq!(after_flush.deferred_state_resumed_cuts, 1);
        drop(durable);
        let (recovered_durable, _) = durable_fixture.open_direct("vd-payload-durable-restart");
        assert_eq!(
            &recovered_durable.read(1, range).unwrap().data[..payload.len()],
            payload
        );

        let authority_fixture = Fixture::new("vd-payload-authority-prefix");
        let (mut authority, range, _, _, _) =
            publish_visible(&authority_fixture, "vd-payload-authority", &payload, None);
        authority.set_payload_persistence_owner(PayloadPersistenceOwner::AuthorityBiAcquire);
        let before_authority = authority.audit().unwrap();
        authority.persist_deferred_state().unwrap();
        let after_authority = authority.audit().unwrap();
        assert_eq!(
            after_authority.coherent_acquire_bytes,
            before_authority.coherent_acquire_bytes + BLOCK_SIZE as u64
        );
        assert_eq!(
            after_authority.payload_persist_bytes,
            before_authority.payload_persist_bytes + BLOCK_SIZE as u64
        );
        assert_eq!(after_authority.deferred_payload_persist_batches, 1);
        assert_eq!(after_authority.authority_coherent_acquire_jobs, 1);
        assert_eq!(after_authority.authority_coherent_acquire_ranges, 1);
        assert_eq!(
            after_authority.authority_coherent_acquire_bytes,
            BLOCK_SIZE as u64
        );
        assert_eq!(after_authority.authority_payload_persist_jobs, 1);
        assert_eq!(after_authority.authority_payload_persist_ranges, 1);
        assert_eq!(
            after_authority.authority_payload_persist_bytes,
            BLOCK_SIZE as u64
        );
        assert_eq!(after_authority.host_persist_receipts_accepted, 0);
        assert_eq!(after_authority.pending_payload_dependencies, 0);
        assert_eq!(after_authority.deferred_payload_dependencies_created, 1);
        assert_eq!(after_authority.deferred_payload_dependencies_completed, 1);
        assert_eq!(after_authority.authority_payload_dependencies_completed, 1);
        assert_eq!(after_authority.writer_payload_dependencies_completed, 0);
        drop(authority);
        let (recovered_authority, _) =
            authority_fixture.open_direct("vd-payload-authority-restart");
        assert_eq!(
            &recovered_authority.read(1, range).unwrap().data[..payload.len()],
            payload
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn independent_arena_grant_does_not_join_an_open_payload_cut() {
        exercise_independent_grant_refill(true, false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn independent_id_reservation_survives_restart_without_payload_receipt() {
        exercise_independent_grant_refill(false, false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn independent_arena_return_survives_old_cut_completion() {
        exercise_independent_grant_refill(true, true);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn independent_arena_return_survives_restart_without_receipt() {
        exercise_independent_grant_refill(false, true);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn concurrent_first_writers_select_one_recoverable_geometry() {
        let fixture = Fixture::new("concurrent-file-geometry");
        let (store, _) = fixture.open_direct_bounded("concurrent-file-geometry", 4);
        store.ensure_file(1, "/geometry").unwrap();
        let store = std::sync::Arc::new(store);
        let start = std::sync::Arc::new(std::sync::Barrier::new(3));
        let before = store.audit().unwrap().state_log_barriers;
        let workers: Vec<_> = [4096, 47008]
            .iter()
            .copied()
            .map(|preferred| {
                let store = store.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    store.select_file_range_length(1, preferred).unwrap()
                })
            })
            .collect();
        start.wait();
        let choices: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        assert_eq!(choices[0], choices[1]);
        assert!([4096, 47008].contains(&choices[0]));
        assert_eq!(store.audit().unwrap().state_log_barriers, before + 1);
        assert!(store.select_file_range_length(1, 0).is_err());
        assert!(store.select_file_range_length(77, 4096).is_err());
        drop(store);
        let (recovered, _) = fixture.open_direct_bounded("concurrent-file-geometry-recovered", 4);
        assert_eq!(
            recovered.select_file_range_length(1, 65536).unwrap(),
            choices[0]
        );
    }

    #[cfg(target_os = "linux")]
    fn exercise_independent_grant_refill(close_payload: bool, return_arena: bool) {
        let fixture = Fixture::new("independent-arena-grant-cut");
        let (store, pool) = fixture.open_direct_bounded("independent-arena-grant-cut", 4);
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let region = FabricRegionId::from_u128(0x77d6);
        let payload = vec![0x5cu8; 3_901];
        store.ensure_file(1, "/independent-grant").unwrap();

        let first = store
            .acquire_direct_write_arena_independent(22, 1, range.length, region)
            .unwrap()[0];
        mapped_write(&pool, first, 0, &payload);
        let published = store
            .commit_direct_write_arena_batch_with_attributes_publication(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: first.lease,
                    request: LifecycleReserveRequest {
                        op_id: first.lease.op_id,
                        owner: first.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: payload.len() as u32,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
            )
            .unwrap()
            .remove(0);
        assert_eq!(store.persist_ready_deferred_state(41).unwrap(), None);
        // A separately WAL-authorized empty identity can select its geometry
        // while the first file's payload proof is still missing.
        store
            .ensure_files_deferred(&[(2, "/geometry".to_owned())])
            .unwrap();
        let before_grant = store.audit().unwrap();
        assert_eq!(before_grant.pending_payload_dependencies, 1);

        // This is the concrete 10-client cycle: an arena request arrives
        // while an earlier V prefix lacks its writer receipt. Grant recovery
        // persistence must complete without consuming or waiting for it.
        let (complete, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let acquired =
                store.acquire_direct_write_arena_independent(33, 1, range.length, region);
            let ids = store.grant_operation_ids_independent(33, 65536);
            assert_eq!(store.select_file_range_length(2, 47008).unwrap(), 47008);
            assert_eq!(store.select_file_range_length(2, 4096).unwrap(), 47008);
            if return_arena {
                let lease = acquired.as_ref().unwrap()[0].lease;
                assert_eq!(
                    store
                        .release_direct_write_arena_independent(33, &[lease])
                        .unwrap(),
                    1
                );
                assert!(store
                    .release_direct_write_arena_independent(33, &[lease])
                    .is_err());
            }
            complete.send((store, acquired, ids)).unwrap();
        });
        let (store, acquired, ids) = result
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("arena grant joined an open payload durability cut");
        let second = acquired.unwrap()[0];
        let ids = ids.unwrap();
        let after_grant = store.audit().unwrap();
        assert_eq!(after_grant.pending_payload_dependencies, 1);
        assert_eq!(
            after_grant.state_log_barriers,
            before_grant.state_log_barriers + 3 + u64::from(return_arena)
        );

        let persist_ranges = [(first.data_offset, range.length)];
        let (range_set_digest, range_bytes) =
            payload_persist_range_set_digest(first.mapping_length, &persist_ranges).unwrap();
        let receipt = HostPersistReceipt::new(
            PayloadPersistTicket {
                authority_id: 0,
                region_id: first.region_id,
                allocation_generation: first.lease.lease_epoch,
                writer_domain_id: first.lease.owner,
                writer_session_generation: 13,
                file_id: published.file_id,
                publication_identity: PayloadPublicationIdentity::LayoutEpoch(
                    published.layout_epoch,
                ),
                op_id: published.op_id,
                extent_id: published.extent_id,
                extent_generation: published.extent_generation,
                mapping_offset: first.mapping_offset,
                mapping_length: first.mapping_length,
                data_offset: first.data_offset,
                data_length: first.data_length,
                range_count: 1,
                range_bytes,
                range_set_digest,
            },
            17,
            1,
        )
        .unwrap();
        let publication = PayloadPublicationIdentity::LayoutEpoch(published.layout_epoch);
        let issued = store
            .pending_host_persist_ticket(
                0,
                13,
                first.lease.owner,
                published.file_id,
                publication,
                published.op_id,
            )
            .unwrap();
        assert_eq!(issued, receipt.ticket);
        assert!(store
            .pending_host_persist_ticket(
                0,
                13,
                first.lease.owner + 1,
                published.file_id,
                publication,
                published.op_id
            )
            .is_err());
        assert!(store
            .pending_host_persist_ticket(
                0,
                13,
                first.lease.owner,
                published.file_id + 1,
                publication,
                published.op_id
            )
            .is_err());
        assert!(store
            .pending_host_persist_ticket(
                0,
                13,
                first.lease.owner,
                published.file_id,
                PayloadPublicationIdentity::LayoutEpoch(published.layout_epoch + 1),
                published.op_id
            )
            .is_err());
        let mut changed = issued;
        changed.mapping_offset += 4096;
        let forged = HostPersistReceipt::new(changed, 17, 2).unwrap();
        assert!(store
            .record_pending_host_persist_receipts(0, 13, first.lease.owner, &[receipt, forged])
            .is_err());
        assert!(store
            .host_persist_receipts
            .lock()
            .unwrap()
            .by_dependency
            .is_empty());
        assert!(store
            .record_pending_host_persist_receipts(1, 13, first.lease.owner, &[receipt])
            .is_err());
        assert!(store
            .record_pending_host_persist_receipts(0, 14, first.lease.owner, &[receipt])
            .is_err());
        assert!(store
            .host_persist_receipts
            .lock()
            .unwrap()
            .by_dependency
            .is_empty());
        if close_payload {
            assert_eq!(
                store
                    .record_pending_host_persist_receipts(0, 13, first.lease.owner, &[receipt])
                    .unwrap(),
                1
            );
            assert_eq!(
                store
                    .record_pending_host_persist_receipts(0, 13, first.lease.owner, &[receipt])
                    .unwrap(),
                0
            );
            assert_eq!(store.persist_ready_deferred_state(42).unwrap(), Some(41));
            assert_eq!(store.audit().unwrap().pending_payload_dependencies, 0);
            assert!(store
                .record_pending_host_persist_receipts(0, 13, first.lease.owner, &[receipt])
                .is_err());
            assert!(store
                .host_persist_receipts
                .lock()
                .unwrap()
                .by_dependency
                .is_empty());
        }
        drop(store);

        let (recovered, _) =
            fixture.open_direct_bounded("independent-arena-grant-cut-recovered", 4);
        assert_eq!(recovered.file_info(2).unwrap().range_length, 47008);
        assert_eq!(recovered.select_file_range_length(2, 65536).unwrap(), 47008);
        let next = recovered.grant_operation_ids_independent(33, 1).unwrap();
        assert!(next.first >= ids.first + u64::from(ids.count));
        if close_payload {
            assert_eq!(
                &recovered.read(1, range).unwrap().data[..payload.len()],
                payload
            );
        } else {
            assert!(recovered.read(1, range).is_err());
        }
        assert_eq!(
            recovered
                .audit()
                .unwrap()
                .extent_states
                .get(&second.lease.extent_id),
            Some(&if return_arena {
                ExtentLifecycleState::Free
            } else {
                ExtentLifecycleState::Quarantined
            })
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deferred_final_unlink_is_visible_without_receipt_and_does_not_reuse_extent() {
        let fixture = Fixture::new("deferred-final-unlink-missing-receipt");
        let (store, pool) = fixture.open_direct("deferred-final-unlink-missing-receipt");
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        store
            .ensure_file_at_metadata_lsn(1, "/deferred-final-unlink", 41)
            .unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x77d5))
            .unwrap()[0];
        mapped_write(&pool, grant, 0, b"visible-before-durable");
        let published = store
            .commit_direct_write_arena_batch_with_attributes_publication(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: LifecycleReserveRequest {
                        op_id: grant.lease.op_id,
                        owner: grant.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 22,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
            )
            .unwrap()
            .remove(0);
        assert_eq!(published.status, LifecycleOperationStatus::Success);
        let reader = store
            .acquire_read(33, 1, range, FabricRegionId::from_u128(0x77d5))
            .unwrap();
        let before = store.audit().unwrap();
        assert_eq!(before.pending_payload_dependencies, 1);
        assert_eq!(before.published_ranges, 1);
        assert_eq!(before.metadata_lsn, 41);
        assert!(matches!(
            store.unlink_file_at_metadata_lsn_deferred(1, 0),
            Err(Error::Invalid)
        ));

        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let result = store.unlink_file_at_metadata_lsn_deferred(1, 42);
            finished_tx.send((store, result)).unwrap();
        });
        let (store, result) = finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("deferred final unlink waited for a missing writer receipt");
        result.unwrap();

        store.release_read(reader.lease, true).unwrap();
        let after = store.audit().unwrap();
        assert_eq!(after.pending_payload_dependencies, 1);
        assert_eq!(after.published_ranges, 0);
        assert_eq!(after.metadata_lsn, 42);
        assert_eq!(after.reusable_extents, before.reusable_extents);
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert_eq!(
            after.state_deferred_updates,
            before.state_deferred_updates + 1
        );
        assert_eq!(
            after.extent_states.get(&published.extent_id),
            Some(&ExtentLifecycleState::Retired)
        );
        assert!(!store.file_info(1).unwrap().exists);
        assert!(matches!(store.read(1, range), Err(Error::NotFound)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retirement_reaping_is_bounded_and_old_cut_cannot_release_new_tail() {
        let fixture = Fixture::new("bounded-retirement-reap");
        let store = fixture.open("bounded-retirement-reap");
        let count = LIFECYCLE_RETIREMENT_REAP_BUDGET as u64 + 3;
        // Exercise the software free-list transition in isolation: it retains
        // backend storage and issues no physical release or mapping operation.
        let mut state = store.state.lock().unwrap();
        for id in 1..=count {
            let mut extent = ExtentRecord::free(
                1,
                1,
                LifecyclePhysicalRef::LegacyWindow {
                    window_id: id,
                    block_index: 0,
                },
            );
            extent.state = ExtentLifecycleState::Retired;
            extent.range = LogicalRange::new(0, 4).unwrap();
            state.extents.insert(id, extent);
            store
                .defer_retirement_locked(DeferredRetirement {
                    layout_epoch: if id == count { 3 } else { 2 },
                    extent_id: id,
                    generation: 1,
                })
                .unwrap();
        }
        store.completed_layout_epoch.store(1, Ordering::Release);
        store.reap_retirements_locked(&mut state).unwrap();
        assert_eq!(state.reusable.len(), 0);
        store.completed_layout_epoch.store(2, Ordering::Release);
        store.reap_retirements_locked(&mut state).unwrap();
        assert_eq!(state.reusable.len(), LIFECYCLE_RETIREMENT_REAP_BUDGET);
        store.reap_retirements_locked(&mut state).unwrap();
        assert_eq!(state.reusable.len() as u64, count - 1);
        assert!(store
            .auto_recycle_unmapped_locked(&mut state, count)
            .unwrap()
            .is_none());
        assert_eq!(store.deferred_retirements.lock().unwrap().ordered.len(), 1);
        store.completed_layout_epoch.store(3, Ordering::Release);
        store.reap_retirements_locked(&mut state).unwrap();
        assert_eq!(state.reusable.len() as u64, count);
        let pending = store.deferred_retirements.lock().unwrap();
        assert!(pending.ordered.is_empty() && pending.generations.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn wal_truncate_tail_does_not_join_an_unrelated_writer_receipt() {
        exercise_wal_truncate_unrelated_receipt(0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn wal_partial_truncate_does_not_join_an_unrelated_writer_receipt() {
        exercise_wal_truncate_unrelated_receipt(17);
    }

    #[cfg(target_os = "linux")]
    fn exercise_wal_truncate_unrelated_receipt(new_size: u64) {
        let fixture = Fixture::new("wal-truncate-unrelated-receipt");
        let (store, pool_path) = fixture.open_coherent("wal-truncate-unrelated-receipt");
        let store = Arc::new(store);
        store
            .ensure_files_at_metadata_lsn(
                &[(1, "/peer".to_owned()), (2, "/result.csv".to_owned())],
                10,
            )
            .unwrap();
        let target_range = LogicalRange::new(0, 4096).unwrap();
        let target_op = store.grant_operation_ids(44, 1).unwrap().first;
        let target = store
            .write_blob(
                LifecycleReserveRequest {
                    op_id: target_op,
                    owner: 44,
                    file_id: 2,
                    range: target_range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                &[0x5a; 4096],
            )
            .unwrap();
        assert_eq!(target.status, LifecycleOperationStatus::Success);
        let candidate_op = store.grant_operation_ids(44, 1).unwrap().first;
        let candidate = store
            .reserve(LifecycleReserveRequest {
                op_id: candidate_op,
                owner: 44,
                file_id: 2,
                range: LogicalRange::new(4096, 4096).unwrap(),
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            })
            .unwrap();
        assert_eq!(candidate.status, LifecycleOperationStatus::Pending);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x77d6))
            .unwrap()[0];
        mapped_write(&pool_path, grant, 0, b"peer");
        store
            .commit_direct_write_arena_batch_outcomes(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: LifecycleReserveRequest {
                        op_id: grant.lease.op_id,
                        owner: grant.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 4,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
                &[],
            )
            .unwrap();
        let dep = store
            .pending_payloads
            .lock()
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .clone();
        let receipt = HostPersistReceipt::new(
            PayloadPersistTicket {
                authority_id: 0,
                region_id: dep.region_id,
                allocation_generation: dep.allocation_generation,
                writer_domain_id: dep.writer_domain_id,
                writer_session_generation: 13,
                file_id: dep.file_id,
                publication_identity: dep.publication_identity,
                op_id: dep.op_id,
                extent_id: dep.extent_id,
                extent_generation: dep.extent_generation,
                mapping_offset: dep.mapping_offset,
                mapping_length: dep.mapping_length,
                data_offset: dep.data_offset,
                data_length: dep.data_length,
                range_count: dep.range_count,
                range_bytes: dep.range_bytes,
                range_set_digest: dep.range_set_digest,
            },
            17,
            1,
        )
        .unwrap();
        let before = store.audit().unwrap();
        let attributes = LifecycleFileAttributes {
            size: new_size,
            mtime: 201,
            ctime: 202,
        };
        let other = Arc::clone(&store);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            tx.send(other.truncate_file_at_metadata_lsn_deferred(2, attributes, 20))
                .unwrap();
        });
        let early = rx.recv_timeout(std::time::Duration::from_secs(1));
        if early.is_err() {
            store.record_host_persist_receipt(0, 13, receipt).unwrap();
            rx.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                .unwrap();
            worker.join().unwrap();
            panic!("WAL-backed nonempty truncate joined an unrelated peer's missing receipt");
        }
        early.unwrap().unwrap();
        worker.join().unwrap();
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert_eq!(after.reusable_extents, before.reusable_extents);
        assert_eq!(
            after.extent_states.get(&target.extent_id),
            Some(&ExtentLifecycleState::Retired)
        );
        assert!(store
            .deferred_retirements
            .lock()
            .unwrap()
            .generations
            .contains(&(target.extent_id, target.extent_generation)));
        assert_eq!(after.metadata_lsn, 20);
        assert_eq!(
            after.extent_states.get(&candidate.extent_id),
            Some(&ExtentLifecycleState::Quarantined)
        );
        if new_size == 0 {
            assert!(matches!(store.read(2, target_range), Err(Error::NotFound)));
        } else {
            let contents = store.read(2, target_range).unwrap().data;
            assert!(contents[..new_size as usize]
                .iter()
                .all(|byte| *byte == 0x5a));
            assert!(contents[new_size as usize..].iter().all(|byte| *byte == 0));
        }
        assert_eq!(
            store
                .state
                .lock()
                .unwrap()
                .files
                .get(&2)
                .unwrap()
                .attributes,
            Some(attributes)
        );
        assert_eq!(
            store
                .pending_payloads
                .lock()
                .unwrap()
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec![dep]
        );
        assert_eq!(store.persist_ready_deferred_state(1).unwrap(), None);
        store.record_host_persist_receipt(0, 13, receipt).unwrap();
        assert!(store.persist_ready_deferred_state(1).unwrap().is_some());
    }

    #[test]
    fn wal_attribute_tail_replays_piggybacks_or_checkpoints_attributes_and_cursor_together() {
        for completion in ["replay", "piggyback", "checkpoint"] {
            let fixture = Fixture::new("wal-attribute-tail-recovery");
            let old = LifecycleFileAttributes { size: 17, mtime: 101, ctime: 102 };
            let new = LifecycleFileAttributes { size: 3901, mtime: 201, ctime: 202 };
            {
                let store = fixture.open("wal-attribute-tail-first");
                store.ensure_file_at_metadata_lsn(2, "/attributes", 10).unwrap();
                let op_id = store.grant_operation_ids(44, 1).unwrap().first;
                store.write_blob(
                    LifecycleReserveRequest {
                        op_id, owner: 44, file_id: 2,
                        range: LogicalRange::new(0, 4096).unwrap(),
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    &[0x5a; 4096],
                ).unwrap();
                store.update_file_attributes_at_metadata_lsn(2, old, 10).unwrap();
                let before = store.audit().unwrap();
                for (file, lsn, error) in [(0, 20, Error::Invalid), (2, 0, Error::Invalid),
                                           (99, 20, Error::NotFound)] {
                    assert_eq!(store.update_file_attributes_at_metadata_lsn_deferred(file, new, lsn), Err(error));
                }
                assert_eq!(store.metadata_lsn(), 10);
                store.update_file_attributes_at_metadata_lsn_deferred(2, new, 20).unwrap();
                assert_eq!(store.file_info(2).unwrap().attributes, Some(new));
                assert_eq!(store.metadata_lsn_hint(), 20);
                assert_eq!(store.durable_metadata_lsn_hint.load(Ordering::Acquire), 10);
                assert_eq!(store.audit().unwrap().state_log_barriers, before.state_log_barriers);
                match completion {
                    "replay" => {}
                    "piggyback" => store.ensure_file(3, "/real-cut").unwrap(),
                    "checkpoint" => {
                        assert_eq!(store.persist_metadata_tail().unwrap(), 20);
                        assert_eq!(store.audit().unwrap().state_log_barriers, before.state_log_barriers + 1);
                        assert_eq!(store.persist_metadata_tail().unwrap(), 20);
                        assert_eq!(store.audit().unwrap().state_log_barriers, before.state_log_barriers + 1);
                    }
                    _ => unreachable!(),
                }
            }
            {
                let recovered = fixture.open("wal-attribute-tail-recovered");
                if completion == "replay" {
                    assert_eq!(recovered.metadata_lsn(), 10);
                    assert_eq!(recovered.file_info(2).unwrap().attributes, Some(old));
                    recovered.update_file_attributes_at_metadata_lsn(2, new, 20).unwrap();
                }
                assert_eq!(recovered.metadata_lsn(), 20);
                assert_eq!(recovered.file_info(2).unwrap().attributes, Some(new));
                assert_eq!(recovered.read(2, LogicalRange::new(0, 4096).unwrap()).unwrap().data, vec![0x5a; 4096]);
            }
            let reopened = fixture.open("wal-attribute-tail-second-reopen");
            assert_eq!(reopened.metadata_lsn(), 20);
            assert_eq!(reopened.file_info(2).unwrap().attributes, Some(new));
        }
    }

    #[test]
    fn wal_truncate_tail_recovers_by_replay_or_piggyback_without_mixed_attributes() {
        for (piggyback, new_size) in [(false, 0), (true, 0), (false, 17), (true, 17)] {
            let fixture = Fixture::new("wal-truncate-tail-recovery");
            let attributes = LifecycleFileAttributes {
                size: new_size,
                mtime: 201,
                ctime: 202,
            };
            {
                let store = fixture.open("wal-truncate-tail-first");
                store
                    .ensure_file_at_metadata_lsn(2, "/result.csv", 10)
                    .unwrap();
                let op_id = store.grant_operation_ids(44, 1).unwrap().first;
                let written = store
                    .write_blob(
                        LifecycleReserveRequest {
                            op_id,
                            owner: 44,
                            file_id: 2,
                            range: LogicalRange::new(0, 4096).unwrap(),
                            precondition: LifecycleWritePrecondition::CurrentRange,
                            failpoint: None,
                        },
                        &[0x5a; 4096],
                    )
                    .unwrap();
                assert_eq!(written.status, LifecycleOperationStatus::Success);
                let before = store.audit().unwrap();
                store
                    .truncate_file_at_metadata_lsn_deferred(2, attributes, 20)
                    .unwrap();
                assert_eq!(
                    store.audit().unwrap().state_log_barriers,
                    before.state_log_barriers
                );
                if piggyback {
                    store.ensure_file(3, "/next-real-cut").unwrap();
                }
            }
            let recovered = fixture.open("wal-truncate-tail-recovered");
            assert_eq!(recovered.metadata_lsn(), if piggyback { 20 } else { 10 });
            if !piggyback {
                // Startup replays the still-ahead durable namespace WAL using
                // the existing synchronous API. This is not a timer proof.
                recovered
                    .truncate_file_at_metadata_lsn(2, attributes, 20)
                    .unwrap();
            }
            assert_eq!(
                recovered
                    .state
                    .lock()
                    .unwrap()
                    .files
                    .get(&2)
                    .unwrap()
                    .attributes,
                Some(attributes)
            );
            assert_eq!(recovered.metadata_lsn(), 20);
            let range = LogicalRange::new(0, 4096).unwrap();
            if new_size == 0 {
                assert!(matches!(recovered.read(2, range), Err(Error::NotFound)));
            } else {
                let contents = recovered.read(2, range).unwrap().data;
                assert!(contents[..new_size as usize]
                    .iter()
                    .all(|byte| *byte == 0x5a));
                assert!(contents[new_size as usize..].iter().all(|byte| *byte == 0));
            }
        }
    }

    #[test]
    fn wal_truncate_tail_checkpoint_seals_once_before_wal_can_be_trimmed() {
        let fixture = Fixture::new("wal-truncate-tail-checkpoint");
        let attributes = LifecycleFileAttributes {
            size: 0,
            mtime: 301,
            ctime: 302,
        };
        {
            let store = fixture.open("wal-truncate-tail-checkpoint-first");
            store
                .ensure_file_at_metadata_lsn(2, "/result.csv", 10)
                .unwrap();
            store
                .truncate_file_at_metadata_lsn_deferred(2, attributes, 20)
                .unwrap();
            let before = store.audit().unwrap();
            assert_eq!(store.persist_metadata_tail().unwrap(), 20);
            assert_eq!(
                store.audit().unwrap().state_log_barriers,
                before.state_log_barriers + 1
            );
            assert_eq!(store.persist_metadata_tail().unwrap(), 20);
            assert_eq!(
                store.audit().unwrap().state_log_barriers,
                before.state_log_barriers + 1
            );
        }
        let recovered = fixture.open("wal-truncate-tail-checkpoint-recovered");
        assert_eq!(recovered.metadata_lsn(), 20);
        assert_eq!(recovered.file_info(2).unwrap().attributes, Some(attributes));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cow_pending_receipt_keeps_legacy_generation_until_retirement_cut() {
        for grace_first in [false, true] {
            check_cow_pending_receipt_retirement(false, grace_first);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cow_pending_receipt_keeps_packed_generation_until_retirement_cut() {
        for grace_first in [false, true] {
            check_cow_pending_receipt_retirement(true, grace_first);
        }
    }

    #[cfg(target_os = "linux")]
    fn check_cow_pending_receipt_retirement(packed: bool, grace_first: bool) {
        let fixture = Fixture::new("cow-pending-receipt-retirement");
        let (store, pool_path) = if packed {
            fixture.open_packed("cow-pending-receipt-retirement", 2)
        } else {
            fixture.open_coherent("cow-pending-receipt-retirement")
        };
        let store = Arc::new(store);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let region = FabricRegionId::from_u128(0x77d6);
        store.ensure_file(1, "/cow-retirement").unwrap();
        let grants = store
            .acquire_direct_write_arena(22, 2, range.length, region)
            .unwrap();
        let item = |grant: LifecycleDirectGrant| LifecycleDirectWriteBatchItem {
            arena_lease: grant.lease,
            request: LifecycleReserveRequest {
                op_id: grant.lease.op_id,
                owner: grant.lease.owner,
                file_id: 1,
                range,
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            },
            dirty_spans: vec![LifecycleDirtySpan {
                offset: 0,
                length: 4,
            }],
            writer_persisted: false,
            zero_initialized: true,
        };
        mapped_write(&pool_path, grants[0], 0, b"old!tail");
        let mut first_item = item(grants[0]);
        first_item.dirty_spans[0].length = 8;
        let first = store
            .commit_direct_write_arena_batch_outcomes(
                std::slice::from_ref(&first_item),
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
                &[],
            )
            .unwrap()
            .remove(0);
        assert!(first.writer_receipt_required().unwrap());
        assert!(store
            .commit_direct_write_arena_batch_outcomes(
                std::slice::from_ref(&first_item),
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
                &[],
            )
            .unwrap()[0]
            .writer_receipt_required()
            .unwrap());
        assert_eq!(store.persist_ready_deferred_state(1).unwrap(), None);
        let reader = store.acquire_read(77, 1, range, region).unwrap();
        let dep = store
            .pending_payloads
            .lock()
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .clone();
        let receipt = HostPersistReceipt::new(
            PayloadPersistTicket {
                authority_id: 0,
                region_id: dep.region_id,
                allocation_generation: dep.allocation_generation,
                writer_domain_id: dep.writer_domain_id,
                writer_session_generation: 13,
                file_id: dep.file_id,
                publication_identity: dep.publication_identity,
                op_id: dep.op_id,
                extent_id: dep.extent_id,
                extent_generation: dep.extent_generation,
                mapping_offset: dep.mapping_offset,
                mapping_length: dep.mapping_length,
                data_offset: dep.data_offset,
                data_length: dep.data_length,
                range_count: dep.range_count,
                range_bytes: dep.range_bytes,
                range_set_digest: dep.range_set_digest,
            },
            17,
            1,
        )
        .unwrap();
        mapped_write(&pool_path, grants[1], 0, b"new!");
        let second_item = item(grants[1]);
        let worker_store = Arc::clone(&store);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = worker_store.commit_direct_write_arena_batch_outcomes(
                &[second_item],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
                &[],
            );
            tx.send(result).unwrap();
        });
        let early = rx.recv_timeout(std::time::Duration::from_secs(1));
        if early.is_err() {
            // Unblock and join even on the original bug: no leaked waiter or
            // timing-based permission to reclaim a real generation.
            store.record_host_persist_receipt(0, 13, receipt).unwrap();
            let _ = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
            worker.join().unwrap();
            panic!(
                "COW waited for the old receipt that its caller can flush only after COW replies"
            );
        }
        let second = early.unwrap().unwrap().remove(0);
        assert!(!second.writer_receipt_required().unwrap());
        let encoded =
            crate::fs_ops::encode_response(&crate::fs_ops::FsResponse::DirectWriteOutcomesResult(
                Ok(vec![first.clone(), second.clone()]),
            ))
            .unwrap();
        assert!(matches!(crate::fs_ops::decode_response(&encoded).unwrap(),
            crate::fs_ops::FsResponse::DirectWriteOutcomesResult(Ok(outcomes))
                if outcomes == vec![first.clone(), second]));
        worker.join().unwrap();
        assert_eq!(&store.read(1, range).unwrap().data[..8], b"new!tail");
        assert_eq!(
            store
                .pending_payloads
                .lock()
                .unwrap()
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec![dep]
        );
        let held = || {
            let audit = store.audit().unwrap();
            assert_eq!(
                audit.extent_states[&first.extent_id],
                ExtentLifecycleState::Retired
            );
            assert!(!store
                .state
                .lock()
                .unwrap()
                .reusable
                .contains(&first.extent_id));
            if let LifecyclePhysicalRef::SmallCell(reference) = grants[0].physical {
                assert_ne!(
                    store
                        .small_segment_pool
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .cell_state(reference)
                        .unwrap(),
                    SmallCellState::Retired
                );
            }
        };
        if grace_first {
            store.release_read(reader.lease, true).unwrap();
        }
        held();
        store.record_host_persist_receipt(0, 13, receipt).unwrap();
        assert_eq!(store.persist_ready_deferred_state(2).unwrap(), Some(1));
        held(); // D of old publication does not include the later retirement.
        assert_eq!(store.persist_ready_deferred_state(2).unwrap(), Some(2));
        if !grace_first {
            held(); // D without reader grace still cannot retire the physical cell.
            store.release_read(reader.lease, true).unwrap();
        }
        let audit = store.audit().unwrap();
        if let LifecyclePhysicalRef::SmallCell(reference) = grants[0].physical {
            assert_eq!(
                store
                    .small_segment_pool
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .cell_state(reference)
                    .unwrap(),
                SmallCellState::Retired
            );
        } else {
            assert_eq!(
                audit.extent_states[&first.extent_id],
                ExtentLifecycleState::Free
            );
        }
        assert_eq!(audit.pending_payload_dependencies, 0);
        assert!(!store
            .commit_direct_write_arena_batch_outcomes(
                &[first_item],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
                &[],
            )
            .unwrap()[0]
            .writer_receipt_required()
            .unwrap());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ready_deferred_cut_does_not_absorb_a_newer_missing_receipt() {
        let fixture = Fixture::new("ready-deferred-prefix");
        let (store, pool) = fixture.open_direct("ready-deferred-prefix");
        let range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        let region = FabricRegionId::from_u128(0x77d4);
        store.ensure_file(1, "/ready-first").unwrap();
        store.ensure_file(2, "/ready-second").unwrap();
        let grants = store
            .acquire_direct_write_arena(22, 2, range.length, region)
            .unwrap();

        let publish =
            |file_id: u64, fill: u8, completion_sequence: u64, grant: LifecycleDirectGrant| {
                let payload = vec![fill; 3_901];
                mapped_write(&pool, grant, 0, &payload);
                let result = store
                    .commit_direct_write_arena_batch_with_attributes_publication(
                        &[LifecycleDirectWriteBatchItem {
                            arena_lease: grant.lease,
                            request: LifecycleReserveRequest {
                                op_id: grant.lease.op_id,
                                owner: grant.lease.owner,
                                file_id,
                                range,
                                precondition: LifecycleWritePrecondition::CurrentRange,
                                failpoint: None,
                            },
                            dirty_spans: vec![LifecycleDirtySpan {
                                offset: 0,
                                length: payload.len() as u32,
                            }],
                            writer_persisted: false,
                            zero_initialized: true,
                        }],
                        &[],
                        LifecyclePublicationMode::DeferredPayloadAndState,
                    )
                    .unwrap()
                    .remove(0);
                let persist_ranges = [(grant.data_offset, range.length)];
                let (range_set_digest, range_bytes) =
                    payload_persist_range_set_digest(grant.mapping_length, &persist_ranges)
                        .unwrap();
                let receipt = HostPersistReceipt::new(
                    PayloadPersistTicket {
                        authority_id: 0,
                        region_id: grant.region_id,
                        allocation_generation: grant.lease.lease_epoch,
                        writer_domain_id: grant.lease.owner,
                        writer_session_generation: 13,
                        file_id,
                        publication_identity: PayloadPublicationIdentity::LayoutEpoch(
                            result.layout_epoch,
                        ),
                        op_id: result.op_id,
                        extent_id: result.extent_id,
                        extent_generation: result.extent_generation,
                        mapping_offset: grant.mapping_offset,
                        mapping_length: grant.mapping_length,
                        data_offset: grant.data_offset,
                        data_length: grant.data_length,
                        range_count: 1,
                        range_bytes,
                        range_set_digest,
                    },
                    17,
                    completion_sequence,
                )
                .unwrap();
                (payload, receipt)
            };

        let (first_payload, first_receipt) = publish(1, 0x41, 1, grants[0]);
        assert_eq!(store.persist_ready_deferred_state(41).unwrap(), None);
        let (_second_payload, _) = publish(2, 0x42, 2, grants[1]);
        assert!(store
            .record_host_persist_receipt(0, 13, first_receipt)
            .unwrap());
        assert_eq!(store.persist_ready_deferred_state(42).unwrap(), Some(41));
        let audit = store.audit().unwrap();
        assert_eq!(audit.pending_payload_dependencies, 1);
        assert_eq!(audit.deferred_state_not_ready_cuts, 1);
        assert_eq!(audit.deferred_state_resumed_cuts, 1);
        drop(store);

        let (recovered, _) = fixture.open_direct("ready-deferred-prefix-restart");
        assert_eq!(
            &recovered.read(1, range).unwrap().data[..first_payload.len()],
            first_payload
        );
        assert!(recovered.read(2, range).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn placement_routed_closes_small_cell_by_authority_and_legacy_by_receipt() {
        let fixture = Fixture::new("vd-placement-routed-prefix");
        let (mut store, pool) = fixture.open_packed("vd-placement-routed", 2);
        store.set_payload_persistence_owner(PayloadPersistenceOwner::PlacementRouted);
        let region = FabricRegionId::from_u128(0x77d3);
        let small_range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let legacy_range = LogicalRange::new(0, BLOCK_SIZE as u32).unwrap();
        store.ensure_file(1, "/vd-placement-small").unwrap();
        store.ensure_file(2, "/vd-placement-legacy").unwrap();
        let small_grant = store
            .acquire_direct_write_arena(22, 1, small_range.length, region)
            .unwrap()[0];
        let legacy_grant = store
            .acquire_direct_write_arena(22, 1, legacy_range.length, region)
            .unwrap()[0];
        assert!(matches!(
            small_grant.physical,
            LifecyclePhysicalRef::SmallCell(_)
        ));
        assert!(matches!(
            legacy_grant.physical,
            LifecyclePhysicalRef::LegacyWindow { .. }
        ));
        let small_payload = vec![0x31u8; 3_901];
        let legacy_payload = vec![0x62u8; BLOCK_SIZE];
        mapped_write(&pool, small_grant, 0, &small_payload);
        mapped_write(&pool, legacy_grant, 0, &legacy_payload);

        let commit = |store: &LifecycleStore,
                      file_id: u64,
                      range: LogicalRange,
                      grant: LifecycleDirectGrant,
                      dirty_length: u32| {
            store
                .commit_direct_write_arena_batch_with_attributes_publication(
                    &[LifecycleDirectWriteBatchItem {
                        arena_lease: grant.lease,
                        request: LifecycleReserveRequest {
                            op_id: grant.lease.op_id,
                            owner: grant.lease.owner,
                            file_id,
                            range,
                            precondition: LifecycleWritePrecondition::CurrentRange,
                            failpoint: None,
                        },
                        dirty_spans: vec![LifecycleDirtySpan {
                            offset: 0,
                            length: dirty_length,
                        }],
                        writer_persisted: false,
                        zero_initialized: true,
                    }],
                    &[],
                    LifecyclePublicationMode::DeferredPayloadAndState,
                )
                .unwrap()
                .remove(0)
        };
        let small_result = commit(
            &store,
            1,
            small_range,
            small_grant,
            small_payload.len() as u32,
        );
        let legacy_result = commit(
            &store,
            2,
            legacy_range,
            legacy_grant,
            legacy_payload.len() as u32,
        );
        assert_eq!(small_result.status, LifecycleOperationStatus::Success);
        assert_eq!(legacy_result.status, LifecycleOperationStatus::Success);

        let receipt = |grant: LifecycleDirectGrant,
                       result: &LifecycleOperationResult,
                       range: LogicalRange,
                       completion_sequence: u64| {
            let ranges = [(grant.data_offset, range.length)];
            let (range_set_digest, range_bytes) =
                payload_persist_range_set_digest(grant.mapping_length, &ranges).unwrap();
            HostPersistReceipt::new(
                PayloadPersistTicket {
                    authority_id: 0,
                    region_id: grant.region_id,
                    allocation_generation: grant.lease.lease_epoch,
                    writer_domain_id: grant.lease.owner,
                    writer_session_generation: 13,
                    file_id: result.file_id,
                    publication_identity: PayloadPublicationIdentity::LayoutEpoch(
                        result.layout_epoch,
                    ),
                    op_id: result.op_id,
                    extent_id: result.extent_id,
                    extent_generation: result.extent_generation,
                    mapping_offset: grant.mapping_offset,
                    mapping_length: grant.mapping_length,
                    data_offset: grant.data_offset,
                    data_length: grant.data_length,
                    range_count: ranges.len() as u32,
                    range_bytes,
                    range_set_digest,
                },
                17,
                completion_sequence,
            )
            .unwrap()
        };
        let legacy_receipt = receipt(legacy_grant, &legacy_result, legacy_range, 1);
        assert!(store
            .record_host_persist_receipt(0, 13, legacy_receipt)
            .unwrap());

        store.persist_deferred_state().unwrap();
        let durable = store.audit().unwrap();
        assert_eq!(durable.pending_payload_dependencies, 0);
        assert_eq!(durable.host_persist_receipts_accepted, 1);
        assert_eq!(durable.deferred_payload_dependencies_created, 2);
        assert_eq!(durable.deferred_payload_dependencies_completed, 2);
        assert_eq!(durable.authority_payload_dependencies_completed, 1);
        assert_eq!(durable.writer_payload_dependencies_completed, 1);
        assert_eq!(durable.authority_coherent_acquire_jobs, 1);
        assert_eq!(durable.authority_coherent_acquire_ranges, 1);
        assert_eq!(
            durable.authority_coherent_acquire_bytes,
            u64::from(small_range.length)
        );
        assert_eq!(durable.authority_payload_persist_jobs, 1);
        assert_eq!(durable.authority_payload_persist_ranges, 1);
        assert_eq!(
            durable.authority_payload_persist_bytes,
            u64::from(small_range.length)
        );
        drop(store);

        let (recovered, _) = fixture.open_packed("vd-placement-routed-restart", 2);
        assert_eq!(
            &recovered.read(1, small_range).unwrap().data[..small_payload.len()],
            small_payload
        );
        assert_eq!(
            &recovered.read(2, legacy_range).unwrap().data[..legacy_payload.len()],
            legacy_payload
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn coherent_seal_defers_packed_cell_to_one_authority_dependency_cut() {
        let fixture = Fixture::new("vd-packed-authority-prefix");
        let (mut store, pool) = fixture.open_packed("vd-packed-authority", 2);
        store.set_payload_persistence_owner(PayloadPersistenceOwner::AuthorityBiAcquire);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/vd-packed-file").unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x77d2))
            .unwrap()[0];
        assert!(matches!(grant.physical, LifecyclePhysicalRef::SmallCell(_)));
        let payload = vec![0x5du8; 3_901];
        mapped_write(&pool, grant, 0, &payload);

        let before = store.audit().unwrap();
        let results = store
            .commit_direct_write_arena_batch_with_attributes_publication(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: LifecycleReserveRequest {
                        op_id: grant.lease.op_id,
                        owner: grant.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: payload.len() as u32,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
            )
            .unwrap();
        assert_eq!(results[0].status, LifecycleOperationStatus::Success);
        let visible = store.audit().unwrap();
        assert_eq!(visible.state_log_barriers, before.state_log_barriers);
        assert_eq!(visible.payload_persist_ops, before.payload_persist_ops);
        assert_eq!(visible.pending_payload_dependencies, 1);
        assert_eq!(visible.pending_payload_bytes, u64::from(range.length));
        assert_eq!(
            &store.read(1, range).unwrap().data[..payload.len()],
            payload
        );

        store.persist_deferred_state().unwrap();
        let durable = store.audit().unwrap();
        assert_eq!(durable.pending_payload_dependencies, 0);
        assert_eq!(durable.authority_coherent_acquire_jobs, 1);
        assert_eq!(durable.authority_coherent_acquire_ranges, 1);
        assert_eq!(durable.authority_payload_persist_jobs, 1);
        assert_eq!(durable.authority_payload_persist_ranges, 1);
        assert_eq!(
            durable.small_cell_payload_persist_bytes,
            u64::from(range.length)
        );
        let dependency_events = read_lifecycle_trace(&fixture.root.join("packed-trace.jsonl"));
        let acquired = dependency_events
            .iter()
            .find(|event| {
                event.event == "payload_dependency_acquired" && event.op_id == grant.lease.op_id
            })
            .unwrap();
        let persisted = dependency_events
            .iter()
            .find(|event| {
                event.event == "payload_dependency_persisted" && event.op_id == grant.lease.op_id
            })
            .unwrap();
        let dependency_ranges = [(grant.data_offset, range.length)];
        let (expected_digest, expected_bytes) =
            payload_persist_range_set_digest(grant.mapping_length, &dependency_ranges).unwrap();
        let expected_digest = expected_digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        for event in [acquired, persisted] {
            assert_eq!(
                event.mapping_offset,
                grant.mapping_offset + u64::from(grant.data_offset)
            );
            assert_eq!(event.mapping_length, u64::from(range.length));
            assert_eq!(event.dependency_range_index, 0);
            assert_eq!(event.dependency_range_count, 1);
            assert_eq!(event.dependency_range_bytes, expected_bytes);
            assert_eq!(event.dependency_range_set_digest, expected_digest);
        }
        assert_eq!(acquired.persist_state, "not_persisted");
        assert_eq!(persisted.persist_state, "persisted");
        drop(store);

        let (recovered, _) = fixture.open_packed("vd-packed-authority-restart", 2);
        assert_eq!(
            &recovered.read(1, range).unwrap().data[..payload.len()],
            payload
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn packed_cell_partial_truncate_cows_by_physical_ref_and_survives_restart() {
        let fixture = Fixture::new("packed-cell-truncate");
        let region = FabricRegionId::from_u128(0x7703);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let original = vec![0x5au8; range.length as usize];
        {
            let (store, pool) = fixture.open_packed("packed-cell-truncate-first", 2);
            store.ensure_file(1, "/packed-truncate").unwrap();
            let grant = store
                .acquire_direct_write_arena(22, 1, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
                .unwrap()[0];
            mapped_write(&pool, grant, 0, &original);
            let result = store
                .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                    arena_lease: grant.lease,
                    request: LifecycleReserveRequest {
                        op_id: grant.lease.op_id,
                        owner: grant.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: range.length,
                    }],
                    writer_persisted: false,
                    zero_initialized: true,
                }])
                .unwrap();
            assert_eq!(result[0].status, LifecycleOperationStatus::Success);

            store.truncate_file(1, 2_048).unwrap();
            let truncated = store.read(1, range).unwrap().data;
            assert!(truncated[..2_048].iter().all(|byte| *byte == 0x5a));
            assert!(truncated[2_048..].iter().all(|byte| *byte == 0));
            assert!(matches!(
                store
                    .state
                    .lock()
                    .unwrap()
                    .layouts
                    .get(&(1, range))
                    .unwrap()
                    .physical,
                LifecyclePhysicalRef::LegacyWindow { .. }
            ));
        }

        let (recovered, _pool) = fixture.open_packed("packed-cell-truncate-restart", 2);
        let truncated = recovered.read(1, range).unwrap().data;
        assert!(truncated[..2_048].iter().all(|byte| *byte == 0x5a));
        assert!(truncated[2_048..].iter().all(|byte| *byte == 0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_candidate_maps_only_its_v2_extent_and_is_invisible_until_publish() {
        let fixture = Fixture::new("direct-candidate");
        let (store, pool) = fixture.open_direct("direct-candidate");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0x1234);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        assert!(matches!(
            store.store_direct(lease, 0, 4, fabric_checksum(b"old!"), None),
            Err(Error::Invalid)
        ));
        let grant = store.direct_grant(lease, region).unwrap();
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

        let before_read_map = store.audit().unwrap();
        let read_lease = store.acquire_read(33, 1, range, region).unwrap().lease;
        assert!(store.release_read(read_lease, true).unwrap().first_release);
        let after_read_map = store.audit().unwrap();
        assert_eq!(
            after_read_map.state_log_barriers,
            before_read_map.state_log_barriers
        );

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
    fn two_barrier_direct_prepare_recovers_as_unpublished_quarantine() {
        let fixture = Fixture::new("two-barrier-direct-prepare-recovery");
        let (store, _pool) = fixture.open_direct("two-barrier-prepare-first");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0x2201);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let before = store.audit().unwrap();
        let prepared = store
            .prepare_direct_write(request(&store, 2, 22, range), region)
            .unwrap();
        assert_eq!(prepared.operation.status, LifecycleOperationStatus::Pending);
        assert!(prepared.grant.is_some());
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_appends, before.state_log_appends + 1);
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(store.read(1, range).unwrap().data, b"old!");
        drop(store);

        let (recovered, _pool) = fixture.open_direct("two-barrier-prepare-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, b"old!");
        let status = recovered.status(2).unwrap();
        assert_eq!(status.status, LifecycleOperationStatus::Eio);
        assert_eq!(status.error, "uncertain_after_restart");
        assert_eq!(recovered.audit().unwrap().quarantined_extents, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn two_barrier_direct_finish_is_durable_and_idempotent() {
        let fixture = Fixture::new("two-barrier-direct-finish");
        let (store, pool) = fixture.open_direct("two-barrier-finish-first");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0x2202);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let before = store.audit().unwrap();
        let prepared = store
            .prepare_direct_write(request(&store, 2, 22, range), region)
            .unwrap();
        let grant = prepared.grant.unwrap();
        mapped_write(&pool, grant, 0, b"new!");
        let finished = store
            .finish_direct_write(grant.lease, 0, 4, LIFECYCLE_NO_PAYLOAD_CHECKSUM)
            .unwrap();
        assert_eq!(finished.status, LifecycleOperationStatus::Success);
        assert_eq!(store.read(1, range).unwrap().data, b"new!");
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_appends, before.state_log_appends + 2);
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 2);
        assert_eq!(
            after.coherent_acquire_bytes,
            before.coherent_acquire_bytes + 4
        );
        assert_eq!(after.payload_checksum_bytes, before.payload_checksum_bytes);
        assert_eq!(
            store
                .finish_direct_write(grant.lease, 0, 4, LIFECYCLE_NO_PAYLOAD_CHECKSUM)
                .unwrap(),
            finished
        );
        drop(store);

        let (recovered, _pool) = fixture.open_direct("two-barrier-finish-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, b"new!");
        assert_eq!(recovered.status(2).unwrap(), finished);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_direct_arena_batches_reservation_and_publishes_without_payload_rpc() {
        let fixture = Fixture::new("owner-direct-arena");
        let (store, pool) = fixture.open_direct("owner-direct-arena-first");
        let region = FabricRegionId::from_u128(0x3301);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/new-file").unwrap();
        store.ensure_file(2, "/existing-file").unwrap();
        publish_value(&store, 1, 77, range, &vec![b'o'; range.length as usize]);
        assert_ne!(store.range_generation(1, range).unwrap(), 0);

        let before = store.audit().unwrap();
        let grants = store
            .acquire_direct_write_arena(22, 2, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        assert_eq!(grants.len(), 2);
        let reserved = store.audit().unwrap();
        assert_eq!(reserved.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(reserved.pending_operations, before.pending_operations + 2);
        assert_eq!(reserved.pending_arena_slots, before.pending_arena_slots + 2);
        assert_eq!(reserved.arena_acquire_calls, before.arena_acquire_calls + 1);
        assert_eq!(reserved.arena_acquire_slots, before.arena_acquire_slots + 2);
        assert!(reserved.arena_acquire_total_ns > before.arena_acquire_total_ns);
        assert!(
            reserved.arena_acquire_total_ns
                >= reserved
                    .arena_acquire_backend_reserve_ns
                    .saturating_add(reserved.arena_acquire_state_persist_ns)
                    .saturating_add(reserved.arena_acquire_trace_ns)
        );

        let mut first_slot = vec![0u8; LIFECYCLE_DIRECT_ARENA_SLOT_BYTES as usize];
        first_slot[..3_901].fill(b'n');
        mapped_write(&pool, grants[0], 0, &first_slot);
        let arena_op_id = grants[0].lease.op_id;
        let existing_request = LifecycleReserveRequest {
            op_id: arena_op_id,
            owner: 22,
            file_id: 1,
            range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        let stale = store
            .commit_direct_write_arena_slot(grants[0].lease, existing_request)
            .unwrap();
        assert_eq!(stale.status, LifecycleOperationStatus::Stale);
        // A failed unused-range precondition does not consume the private
        // slot. Re-zeroing and publishing it elsewhere needs no new grant.
        mapped_write(&pool, grants[0], 0, &first_slot);
        let request = LifecycleReserveRequest {
            op_id: arena_op_id,
            owner: 22,
            file_id: 2,
            range,
            precondition: LifecycleWritePrecondition::RangeGeneration(0),
            failpoint: None,
        };
        let published = store
            .commit_direct_write_arena_slot(grants[0].lease, request.clone())
            .unwrap();
        assert_eq!(published.status, LifecycleOperationStatus::Success);
        assert_eq!(
            store
                .commit_direct_write_arena_slot(grants[0].lease, request)
                .unwrap(),
            published
        );
        assert_eq!(store.read(2, range).unwrap().data, first_slot);
        let committed = store.audit().unwrap();
        assert_eq!(
            committed.payload_checksum_scans,
            before.payload_checksum_scans
        );
        assert_eq!(
            committed.coherent_acquire_bytes,
            before.coherent_acquire_bytes + u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
        );
        assert_eq!(
            committed.state_log_barriers,
            reserved.state_log_barriers + 1
        );

        assert_eq!(
            store
                .release_direct_write_arena(22, &[grants[1].lease])
                .unwrap(),
            1
        );
        let released = store.audit().unwrap();
        assert_eq!(released.pending_operations, before.pending_operations);
        assert_eq!(released.pending_arena_slots, before.pending_arena_slots);
        assert_eq!(
            released.direct_mapped_extents,
            before.direct_mapped_extents + 1
        );
        assert_eq!(released.reusable_extents, before.reusable_extents + 1);
        drop(store);

        let (recovered, _pool) = fixture.open_direct("owner-direct-arena-recovered");
        assert_eq!(recovered.read(2, range).unwrap().data, first_slot);
        assert_eq!(recovered.status(arena_op_id).unwrap(), published);
        assert_eq!(recovered.audit().unwrap().pending_operations, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn graceful_owner_release_recycles_all_arena_classes_with_one_barrier() {
        let fixture = Fixture::new("graceful-owner-arena-release");
        let (store, _pool) = fixture.open_direct("graceful-owner-arena-release-first");
        let owner = 44;
        let region = FabricRegionId::from_u128(0x3304);
        store
            .acquire_direct_write_arena(owner, 2, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        store
            .acquire_direct_write_arena(owner, 3, 2 * LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        let before = store.audit().unwrap();
        assert_eq!(before.pending_arena_slots, 5);

        assert_eq!(store.release_owner_gracefully(owner).unwrap(), 5);
        let released = store.audit().unwrap();
        assert_eq!(released.pending_operations, 0);
        assert_eq!(released.pending_arena_slots, 0);
        assert_eq!(released.quarantined_extents, 0);
        assert_eq!(released.reusable_extents, 5);
        assert_eq!(released.direct_mapped_extents, 0);
        assert_eq!(released.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(
            released.coherent_acquire_bytes,
            before.coherent_acquire_bytes
                + 2 * u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
                + 3 * u64::from(2 * LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
        );

        assert_eq!(store.release_owner_gracefully(owner).unwrap(), 0);
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            released.state_log_barriers
        );
        drop(store);

        let (recovered, _pool) = fixture.open_direct("graceful-owner-arena-release-recovered");
        let audit = recovered.audit().unwrap();
        assert_eq!(audit.pending_operations, 0);
        assert_eq!(audit.quarantined_extents, 0);
        assert_eq!(audit.reusable_extents, 5);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn graceful_owner_release_prunes_only_its_terminal_history_with_atomic_checkpoint() {
        let fixture = Fixture::new("graceful-owner-history-compaction");
        let (store, _pool) = fixture.open_direct("graceful-owner-history-compaction-first");
        let retired_owner = 440;
        let live_owner = 550;
        let first_range = LogicalRange::new(0, 4).unwrap();
        let second_range = LogicalRange::new(4, 4).unwrap();
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(
            publish_value(&store, 1, retired_owner, first_range, b"old!").status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(
            publish_value(&store, 2, live_owner, second_range, b"live").status,
            LifecycleOperationStatus::Success
        );
        let before = store.audit().unwrap();
        assert_eq!(before.retained_operations, 2);

        assert_eq!(store.release_owner_gracefully(retired_owner).unwrap(), 0);
        let compacted = store.audit().unwrap();
        assert_eq!(compacted.retained_operations, 1);
        assert_eq!(compacted.clean_owner_history_compactions, 1);
        assert_eq!(compacted.clean_owner_operations_pruned, 1);
        assert_eq!(compacted.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(compacted.state_checkpoints, before.state_checkpoints + 1);
        assert!(matches!(store.status(1), Err(Error::NotFound)));
        assert_eq!(
            store.status(2).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(
            std::fs::metadata(LifecycleStateLog::path_for(
                &fixture.root.join("direct-state.bin"),
            ))
            .unwrap()
            .len(),
            0
        );

        drop(store);
        let (recovered, _pool) = fixture.open_direct("graceful-owner-history-compaction-recovered");
        assert!(matches!(recovered.status(1), Err(Error::NotFound)));
        assert_eq!(
            recovered.status(2).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(recovered.audit().unwrap().retained_operations, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn compact_graceful_owner_release_resolves_authoritative_leases() {
        let fixture = Fixture::new("compact-graceful-owner-release");
        let (store, _pool) = fixture.open_direct("compact-graceful-owner-release-first");
        let owner = 45;
        let region = FabricRegionId::from_u128(0x3305);
        let grants = store
            .acquire_direct_write_arena(owner, 3, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES, region)
            .unwrap();
        let op_ids = grants
            .iter()
            .map(|grant| grant.lease.op_id)
            .collect::<Vec<_>>();
        let before = store.audit().unwrap();

        assert_eq!(
            store
                .release_owner_gracefully_with_unmapped_op_ids(owner, &op_ids)
                .unwrap(),
            3
        );
        let released = store.audit().unwrap();
        assert_eq!(released.pending_operations, 0);
        assert_eq!(released.pending_arena_slots, 0);
        assert_eq!(released.quarantined_extents, 0);
        assert_eq!(released.reusable_extents, 3);
        assert_eq!(released.state_log_barriers, before.state_log_barriers + 1);

        assert!(matches!(
            store.release_owner_gracefully_with_unmapped_op_ids(owner, &[op_ids[0], op_ids[0]]),
            Err(Error::Invalid)
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arena_reuse_matches_logical_size_not_dax_mapping_envelope() {
        let fixture = Fixture::new("arena-reuse-logical-size-class");
        let (store, _pool) =
            fixture.open_coherent_aligned("arena-reuse-logical-size-class", 4, 2 * 1024 * 1024);
        let owner = 46;
        let region = FabricRegionId::from_u128(0x330a);

        let small = store
            .acquire_direct_write_arena(owner, 1, 4 * 1024, region)
            .unwrap()
            .pop()
            .unwrap();
        store
            .release_direct_write_arena(owner, &[small.lease])
            .unwrap();

        // Both extents have a 2 MiB mapping envelope. The 4 KiB backend
        // descriptor must nevertheless not back a 16 KiB semantic slot.
        let large = store
            .acquire_direct_write_arena(owner, 1, 16 * 1024, region)
            .unwrap()
            .pop()
            .unwrap();
        assert_ne!(large.lease.extent_id, small.lease.extent_id);
        store
            .release_direct_write_arena(owner, &[large.lease])
            .unwrap();

        let hard = store
            .acquire_direct_write_arena(owner, 1, 65536, region)
            .unwrap()[0];
        assert_ne!(hard.lease.extent_id, small.lease.extent_id);
        assert_ne!(hard.lease.extent_id, large.lease.extent_id);
        store
            .release_direct_write_arena(owner, &[hard.lease])
            .unwrap();
        let hard_again = store
            .acquire_direct_write_arena(owner, 1, 65536, region)
            .unwrap()[0];
        assert_eq!(hard_again.lease.extent_id, hard.lease.extent_id);

        let small_again = store
            .acquire_direct_write_arena(owner, 1, 4 * 1024, region)
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(small_again.lease.extent_id, small.lease.extent_id);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arena_reuse_index_tracks_other_reservations_and_recovery() {
        let fixture = Fixture::new("arena-reuse-derived-index");
        let (store, _) = fixture.open_direct("arena-reuse-derived-index");
        let region = FabricRegionId::from_u128(0x330b);
        store.ensure_file(1, "/indexed").unwrap();
        let small = store
            .acquire_direct_write_arena(11, 1, 4096, region)
            .unwrap()[0];
        store
            .release_direct_write_arena(11, &[small.lease])
            .unwrap();
        let medium = store
            .acquire_direct_write_arena(12, 1, 65536, region)
            .unwrap()[0];
        store
            .release_direct_write_arena(12, &[medium.lease])
            .unwrap();
        {
            let state = store.lock_state().unwrap();
            assert_eq!(
                store.reusable_arena_candidates(&state, 64, 4096).unwrap(),
                vec![small.lease.extent_id]
            );
            assert_eq!(
                store.reusable_arena_candidates(&state, 64, 65536).unwrap(),
                vec![medium.lease.extent_id]
            );
        }
        let reserved = store
            .reserve(LifecycleReserveRequest {
                op_id: 9000,
                owner: 13,
                file_id: 1,
                range: LogicalRange::new(0, 4096).unwrap(),
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            })
            .unwrap();
        assert_eq!(reserved.extent_id, small.lease.extent_id);
        {
            let state = store.lock_state().unwrap();
            assert!(store
                .reusable_arena_candidates(&state, 64, 4096)
                .unwrap()
                .is_empty());
            assert_eq!(
                store.reusable_arena_candidates(&state, 64, 65536).unwrap(),
                vec![medium.lease.extent_id]
            );
        }
        drop(store);
        let (recovered, _) = fixture.open_direct("arena-reuse-derived-index-recovery");
        let state = recovered.lock_state().unwrap();
        for length in [4096, 65536] {
            let expected = state
                .reusable
                .iter()
                .copied()
                .filter(|&id| {
                    LifecycleStore::arena_reuse_class(recovered.backend.as_ref(), id)
                        == Some(length as usize)
                })
                .collect::<Vec<_>>();
            assert_eq!(
                recovered
                    .reusable_arena_candidates(&state, 64, length)
                    .unwrap(),
                expected
            );
        }
        assert!(!state.reusable.contains(&reserved.extent_id));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arena_reuse_index_follows_backend_resize_before_failed_reserve() {
        let fixture = Fixture::new("arena-reuse-failed-resize");
        let (store, _) =
            fixture.open_coherent_aligned("arena-reuse-failed-resize", 4, 2 * 1024 * 1024);
        let region = FabricRegionId::from_u128(0x330d);
        store.ensure_file(1, "/resized").unwrap();
        let small = store
            .acquire_direct_write_arena(11, 1, 4096, region)
            .unwrap()[0];
        store
            .release_direct_write_arena(11, &[small.lease])
            .unwrap();
        let failed = store.reserve(LifecycleReserveRequest {
            op_id: 9001,
            owner: 12,
            file_id: 1,
            range: LogicalRange::new(0, 65536).unwrap(),
            precondition: LifecycleWritePrecondition::CurrentRange,
            failpoint: Some(LifecycleFailpointSpec::eio(
                LifecycleFailpoint::AfterAllocateBeforeReserveRecord,
                7,
            )),
        });
        assert!(matches!(failed, Err(Error::Io)));
        {
            let state = store.lock_state().unwrap();
            assert!(store
                .reusable_arena_candidates(&state, 64, 4096)
                .unwrap()
                .is_empty());
            assert_eq!(
                store.reusable_arena_candidates(&state, 64, 65536).unwrap(),
                vec![small.lease.extent_id]
            );
        }
        let resized = store
            .acquire_direct_write_arena(13, 1, 65536, region)
            .unwrap()[0];
        assert_eq!(resized.lease.extent_id, small.lease.extent_id);
        assert!(resized.lease.extent_generation > small.lease.extent_generation);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arena_reuse_index_rejects_wrong_size_without_issuing_a_grant() {
        let fixture = Fixture::new("arena-reuse-index-mismatch");
        let (store, _) = fixture.open_direct("arena-reuse-index-mismatch");
        let region = FabricRegionId::from_u128(0x330c);
        let grant = store
            .acquire_direct_write_arena(11, 1, 4096, region)
            .unwrap()[0];
        store
            .release_direct_write_arena(11, &[grant.lease])
            .unwrap();
        let before = store.audit().unwrap();
        {
            let _state = store.lock_state().unwrap();
            store
                .reusable_arena
                .lock()
                .unwrap()
                .update(grant.lease.extent_id, Some(65536));
        }
        assert!(matches!(
            store.acquire_direct_write_arena(12, 1, 65536, region),
            Err(Error::Io)
        ));
        let after = store.audit().unwrap();
        assert_eq!(after.pending_arena_slots, before.pending_arena_slots);
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn graceful_owner_release_revokes_only_slots_that_may_have_been_mapped() {
        let fixture = Fixture::new("graceful-owner-selective-revoke");
        let (store, _pool) = fixture.open_direct("graceful-owner-selective-revoke-first");
        let owner = 45;
        let grants = store
            .acquire_direct_write_arena(
                owner,
                2,
                LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
                FabricRegionId::from_u128(0x3305),
            )
            .unwrap();
        let before = store.audit().unwrap();

        assert_eq!(
            store
                .release_owner_gracefully_with_unmapped(owner, &[grants[0].lease])
                .unwrap(),
            2
        );
        let released = store.audit().unwrap();
        assert_eq!(released.pending_arena_slots, 0);
        assert_eq!(released.reusable_extents, 2);
        assert_eq!(released.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(
            released.coherent_acquire_bytes,
            before.coherent_acquire_bytes + u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_dax_window_merges_cow_and_publishes_many_ranges_in_one_barrier() {
        let fixture = Fixture::new("owner-dax-window-batch");
        let (store, pool) = fixture.open_direct("owner-dax-window-batch-first");
        let region = FabricRegionId::from_u128(0x3302);
        let first = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        let second = LogicalRange::new(
            u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES),
            LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
        )
        .unwrap();
        store.ensure_file(1, "/window").unwrap();
        let old = vec![b'o'; first.length as usize];
        publish_value(&store, 1, 7, first, &old);

        let grants = store
            .acquire_direct_write_arena(22, 2, first.length, region)
            .unwrap();
        mapped_write(&pool, grants[0], 100, b"new!");
        mapped_write(&pool, grants[1], 0, b"tail");
        let before_commit = store.audit().unwrap();
        let items = vec![
            LifecycleDirectWriteBatchItem {
                arena_lease: grants[0].lease,
                request: LifecycleReserveRequest {
                    op_id: grants[0].lease.op_id,
                    owner: 22,
                    file_id: 1,
                    range: first,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 100,
                    length: 4,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
            LifecycleDirectWriteBatchItem {
                arena_lease: grants[1].lease,
                request: LifecycleReserveRequest {
                    op_id: grants[1].lease.op_id,
                    owner: 22,
                    file_id: 1,
                    range: second,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: 4,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
        ];
        let outcomes = store
            .commit_direct_write_arena_batch_outcomes(
                &items,
                &[],
                LifecyclePublicationMode::Durable,
                &[],
            )
            .unwrap();
        assert!(outcomes.iter().zip(&items).all(|(outcome, item)| {
            !outcome
                .writer_receipt_for(&item.request, item.arena_lease)
                .unwrap()
        }));
        let results = outcomes
            .into_iter()
            .map(|outcome| outcome.operation)
            .collect::<Vec<_>>();
        assert!(results
            .iter()
            .all(|result| result.status == LifecycleOperationStatus::Success));
        assert_eq!(store.audit().unwrap().direct_mapped_extents, 0);
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before_commit.state_log_barriers + 1
        );
        assert_eq!(
            store.commit_direct_write_arena_batch(&items).unwrap(),
            results
        );
        let mut expected_first = old;
        expected_first[100..104].copy_from_slice(b"new!");
        assert_eq!(store.read(1, first).unwrap().data, expected_first);
        let mut expected_second = vec![0u8; second.length as usize];
        expected_second[..4].copy_from_slice(b"tail");
        assert_eq!(store.read(1, second).unwrap().data, expected_second);
        drop(store);

        let events = read_lifecycle_trace(&fixture.root.join("direct-trace.jsonl"));
        for op_id in [grants[0].lease.op_id, grants[1].lease.op_id] {
            let sequence = events
                .iter()
                .filter(|event| event.op_id == op_id)
                .map(|event| event.event.as_str())
                .filter(|event| {
                    matches!(
                        *event,
                        "reserve"
                            | "prepare"
                            | "grant_direct"
                            | "store_direct"
                            | "persist"
                            | "commit"
                            | "publish"
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                sequence,
                vec![
                    "reserve",
                    "prepare",
                    "grant_direct",
                    "store_direct",
                    "persist",
                    "commit",
                    "publish"
                ]
            );
        }

        let (recovered, _pool) = fixture.open_direct("owner-dax-window-batch-recovered");
        assert_eq!(recovered.read(1, first).unwrap().data, expected_first);
        assert_eq!(recovered.read(1, second).unwrap().data, expected_second);
        assert_eq!(recovered.audit().unwrap().pending_operations, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn padded_arena_slot_publishes_exact_non_power_of_two_semantic_range() {
        let fixture = Fixture::new("padded-arena-semantic-range");
        let (store, pool) = fixture.open_direct("padded-arena-semantic-range-first");
        let region = FabricRegionId::from_u128(0x47008);
        let range = LogicalRange::new(0, 47_008).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, 64 * 1024, region)
            .unwrap()[0];
        let payload = vec![0x5a; range.length as usize];
        mapped_write(&pool, grant, 0, &payload);
        let result = store
            .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: grant.lease.op_id,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: range.length,
                }],
                writer_persisted: false,
                zero_initialized: false,
            }])
            .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].range, range);
        assert_eq!(store.read(1, range).unwrap().data, payload);
        assert_eq!(store.audit().unwrap().pending_operations, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_dax_window_accepts_the_maximum_batch_for_a_large_inode_number() {
        let fixture = Fixture::new("owner-dax-maximum-window");
        let (store, pool) = fixture.open_direct_bounded("owner-dax-maximum-window-first", 600);
        let owner = 22;
        let file_id = 235_481;
        let range_length = 64 * 1024;
        let region = FabricRegionId::from_u128(0x3310);
        store.ensure_file(file_id, "/shared-file").unwrap();
        let grants = store
            .acquire_direct_write_arena(
                owner,
                LIFECYCLE_DIRECT_ARENA_MAX_SLOTS,
                range_length,
                region,
            )
            .unwrap();
        assert_eq!(grants.len(), LIFECYCLE_DIRECT_ARENA_MAX_SLOTS as usize);

        let mut items = Vec::with_capacity(grants.len());
        for (index, grant) in grants.iter().copied().enumerate() {
            mapped_write(&pool, grant, 0, &[index as u8]);
            let range =
                LogicalRange::new(index as u64 * u64::from(range_length), range_length).unwrap();
            items.push(LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: grant.lease.op_id,
                    owner,
                    file_id,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: 1,
                }],
                writer_persisted: false,
                zero_initialized: false,
            });
        }

        let before = store.audit().unwrap();
        let results = store
            .commit_direct_write_arena_batch_with_attributes(
                &items,
                &[(
                    file_id,
                    LifecycleFileAttributes {
                        size: u64::from(range_length) * u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOTS),
                        mtime: 101,
                        ctime: 101,
                    },
                )],
            )
            .unwrap();
        let after = store.audit().unwrap();
        assert_eq!(results.len(), items.len());
        assert!(results
            .iter()
            .all(|result| result.status == LifecycleOperationStatus::Success));
        assert_eq!(after.published_ranges, before.published_ranges + 256);
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(store.file_info(file_id).unwrap().range_length, range_length);

        // A second host can commit its owner-private candidates after the
        // first host published the same canonical ranges. This is the
        // serialized shape produced when an IO500 shared-file window reaches
        // the server just behind another rank's window.
        let second_owner = 23;
        let second_grants = store
            .acquire_direct_write_arena(
                second_owner,
                LIFECYCLE_DIRECT_ARENA_MAX_SLOTS,
                range_length,
                region,
            )
            .unwrap();
        let mut second_items = Vec::with_capacity(second_grants.len());
        for (index, grant) in second_grants.iter().copied().enumerate() {
            mapped_write(&pool, grant, 1, &[index as u8]);
            let range =
                LogicalRange::new(index as u64 * u64::from(range_length), range_length).unwrap();
            second_items.push(LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: grant.lease.op_id,
                    owner: second_owner,
                    file_id,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 1,
                    length: 1,
                }],
                writer_persisted: false,
                zero_initialized: false,
            });
        }
        let second_results = store
            .commit_direct_write_arena_batch_with_attributes(
                &second_items,
                &[(
                    file_id,
                    LifecycleFileAttributes {
                        size: u64::from(range_length) * u64::from(LIFECYCLE_DIRECT_ARENA_MAX_SLOTS),
                        mtime: 102,
                        ctime: 102,
                    },
                )],
            )
            .unwrap();
        let second_after = store.audit().unwrap();
        assert_eq!(second_results.len(), second_items.len());
        assert_eq!(second_after.published_ranges, after.published_ranges);
        assert_eq!(
            second_after.state_log_barriers,
            after.state_log_barriers + 2
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_dax_group_rejects_an_existing_candidate_range() {
        let fixture = Fixture::new("owner-dax-existing-candidate");
        let (store, pool) = fixture.open_direct("owner-dax-existing-candidate-first");
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/candidate").unwrap();
        let pending = store.reserve(request(&store, 1, 11, range)).unwrap();
        assert_eq!(pending.status, LifecycleOperationStatus::Pending);

        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x3306))
            .unwrap()
            .remove(0);
        mapped_write(&pool, grant, 0, b"new!");
        let before = store.audit().unwrap();
        let result = store.commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
            arena_lease: grant.lease,
            request: LifecycleReserveRequest {
                op_id: 100,
                owner: 22,
                file_id: 1,
                range,
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            },
            dirty_spans: vec![LifecycleDirtySpan {
                offset: 0,
                length: 4,
            }],
            writer_persisted: false,
            zero_initialized: false,
        }]);
        assert!(matches!(result, Err(Error::Invalid)));
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_barriers, before.state_log_barriers);
        assert_eq!(after.pending_arena_slots, before.pending_arena_slots);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn writer_persisted_complete_page_publishes_without_server_payload_pass() {
        let fixture = Fixture::new("writer-persisted-direct-publish");
        let (store, pool) = fixture.open_direct("writer-persisted-direct-publish-first");
        let region = FabricRegionId::from_u128(0x3305);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/direct-publish").unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()
            .remove(0);
        let payload = vec![b'p'; range.length as usize];
        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping.write(grant.mapping_offset, &payload).unwrap();
        mapping.persist_local_ranges(&[(0, range.length)]).unwrap();
        mapping.unmap().unwrap();

        let before = store.audit().unwrap();
        let result = store
            .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: 102,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: range.length,
                }],
                writer_persisted: true,
                zero_initialized: false,
            }])
            .unwrap()
            .remove(0);
        assert_eq!(result.status, LifecycleOperationStatus::Success);
        let after = store.audit().unwrap();
        assert_eq!(after.coherent_acquire_ops, before.coherent_acquire_ops);
        assert_eq!(after.coherent_acquire_bytes, before.coherent_acquire_bytes);
        assert_eq!(after.payload_persist_ops, before.payload_persist_ops);
        assert_eq!(after.payload_persist_bytes, before.payload_persist_bytes);
        assert_eq!(
            after.writer_persisted_direct_items,
            before.writer_persisted_direct_items + 1
        );
        assert_eq!(
            after.writer_persisted_direct_bytes,
            before.writer_persisted_direct_bytes + u64::from(range.length)
        );
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(store.read(1, range).unwrap().data, payload);
        drop(store);

        let (recovered, _pool) = fixture.open_direct("writer-persisted-direct-publish-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, payload);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn writer_persisted_zero_initialized_partial_page_publishes_directly() {
        let fixture = Fixture::new("writer-zero-initialized-direct-publish");
        let (store, pool) = fixture.open_direct("writer-zero-initialized-first");
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/zero-initialized").unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x3307))
            .unwrap()
            .remove(0);
        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping
            .zero(grant.mapping_offset, range.length as usize)
            .unwrap();
        mapping.write(grant.mapping_offset + 100, b"new!").unwrap();
        mapping.persist_all().unwrap();
        mapping.unmap().unwrap();

        let before = store.audit().unwrap();
        let result = store
            .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: 103,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 100,
                    length: 4,
                }],
                writer_persisted: true,
                zero_initialized: true,
            }])
            .unwrap()
            .remove(0);
        assert_eq!(result.status, LifecycleOperationStatus::Success);
        let after = store.audit().unwrap();
        assert_eq!(after.coherent_acquire_ops, before.coherent_acquire_ops);
        assert_eq!(after.coherent_acquire_bytes, before.coherent_acquire_bytes);
        assert_eq!(after.payload_persist_ops, before.payload_persist_ops);
        assert_eq!(after.payload_persist_bytes, before.payload_persist_bytes);
        assert_eq!(
            after.writer_persisted_direct_items,
            before.writer_persisted_direct_items + 1
        );
        assert_eq!(
            after.writer_persisted_direct_bytes,
            before.writer_persisted_direct_bytes + u64::from(range.length)
        );
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        let mut expected = vec![0u8; range.length as usize];
        expected[100..104].copy_from_slice(b"new!");
        assert_eq!(store.read(1, range).unwrap().data, expected);
        drop(store);

        let (recovered, _pool) = fixture.open_direct("writer-zero-initialized-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn writer_persisted_deferred_state_never_waits_for_a_host_receipt() {
        let fixture = Fixture::new("writer-persisted-deferred-state");
        let (store, pool) = fixture.open_packed("writer-persisted-deferred-state-first", 2);
        let region = FabricRegionId::from_u128(0x330a);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/writer-persisted-deferred").unwrap();

        let first = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()
            .remove(0);
        let first_payload = b"cxl-control";
        let first_mapping = FabricRegionMapping::open(
            &pool,
            first.mapping_offset,
            first.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        first_mapping
            .zero(first.mapping_offset, range.length as usize)
            .unwrap();
        first_mapping
            .write(
                first.mapping_offset + u64::from(first.data_offset),
                first_payload,
            )
            .unwrap();
        first_mapping
            .persist_local_ranges(&[(first.data_offset, range.length)])
            .unwrap();
        first_mapping.unmap().unwrap();

        let before = store.audit().unwrap();
        let first_result = store
            .commit_direct_write_arena_batch_with_attributes_publication(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: first.lease,
                    request: LifecycleReserveRequest {
                        op_id: first.lease.op_id,
                        owner: first.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: first_payload.len() as u32,
                    }],
                    writer_persisted: true,
                    zero_initialized: true,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
            )
            .unwrap();
        assert_eq!(first_result[0].status, LifecycleOperationStatus::Success);
        let visible = store.audit().unwrap();
        assert_eq!(visible.state_log_barriers, before.state_log_barriers);
        assert_eq!(visible.pending_payload_dependencies, 0);
        assert_eq!(visible.pending_payload_bytes, 0);

        // Close only the deferred state prefix. No receipt exists or is
        // required because the writer completed payload persistence before V.
        store.persist_deferred_state().unwrap();

        // Match the syscall-matrix regression exactly: partially overwrite
        // the already published range. This must COW the old generation and
        // return, rather than waiting for an impossible first-generation
        // receipt while attempting reuse.
        let second = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()
            .remove(0);
        let second_mapping = FabricRegionMapping::open(
            &pool,
            second.mapping_offset,
            second.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        second_mapping
            .write(second.mapping_offset + u64::from(second.data_offset), b"CX")
            .unwrap();
        second_mapping
            .persist_local_ranges(&[(second.data_offset, 2)])
            .unwrap();
        second_mapping.unmap().unwrap();
        let second_result = store
            .commit_direct_write_arena_batch_with_attributes_publication(
                &[LifecycleDirectWriteBatchItem {
                    arena_lease: second.lease,
                    request: LifecycleReserveRequest {
                        op_id: second.lease.op_id,
                        owner: second.lease.owner,
                        file_id: 1,
                        range,
                        precondition: LifecycleWritePrecondition::CurrentRange,
                        failpoint: None,
                    },
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 2,
                    }],
                    writer_persisted: true,
                    zero_initialized: false,
                }],
                &[],
                LifecyclePublicationMode::DeferredPayloadAndState,
            )
            .unwrap();
        assert_eq!(second_result[0].status, LifecycleOperationStatus::Success);
        let data = store.read(1, range).unwrap().data;
        assert_eq!(&data[..2], b"CX");
        assert_eq!(&data[2..first_payload.len()], &first_payload[2..]);
        assert_eq!(store.audit().unwrap().pending_payload_dependencies, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn zero_initialized_hint_never_replaces_an_existing_cow_base() {
        let fixture = Fixture::new("zero-hint-existing-base");
        let (store, pool) = fixture.open_direct("zero-hint-existing-base-first");
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/existing-base").unwrap();
        let old = vec![b'o'; range.length as usize];
        publish_value(&store, 1, 11, range, &old);
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x3308))
            .unwrap()
            .remove(0);
        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping
            .zero(grant.mapping_offset, range.length as usize)
            .unwrap();
        mapping.write(grant.mapping_offset + 100, b"new!").unwrap();
        mapping.persist_all().unwrap();
        mapping.unmap().unwrap();

        let before = store.audit().unwrap();
        let result = store
            .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: 104,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 100,
                    length: 4,
                }],
                writer_persisted: true,
                zero_initialized: true,
            }])
            .unwrap()
            .remove(0);
        assert_eq!(result.status, LifecycleOperationStatus::Success);
        let after = store.audit().unwrap();
        assert_eq!(after.coherent_acquire_ops, before.coherent_acquire_ops);
        assert_eq!(after.coherent_acquire_bytes, before.coherent_acquire_bytes);
        assert_eq!(after.payload_persist_ops, before.payload_persist_ops + 1);
        assert_eq!(
            after.payload_persist_bytes,
            before.payload_persist_bytes + u64::from(range.length)
        );
        assert_eq!(after.cow_copy_ops, before.cow_copy_ops + 1);
        assert_eq!(
            after.cow_copy_bytes,
            before.cow_copy_bytes + u64::from(range.length - 4)
        );
        let mut expected = old;
        expected[100..104].copy_from_slice(b"new!");
        assert_eq!(store.read(1, range).unwrap().data, expected);
        drop(store);

        let (recovered, _pool) = fixture.open_direct("zero-hint-existing-base-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn zero_initialized_hint_without_writer_fence_is_ignored() {
        let fixture = Fixture::new("zero-hint-without-fence");
        let (store, pool) = fixture.open_direct("zero-hint-without-fence-first");
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/unfenced-zero-hint").unwrap();
        let grant = store
            .acquire_direct_write_arena(22, 1, range.length, FabricRegionId::from_u128(0x3309))
            .unwrap()
            .remove(0);
        let mapping = FabricRegionMapping::open(
            &pool,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();
        mapping
            .write(grant.mapping_offset, &vec![b'x'; range.length as usize])
            .unwrap();
        mapping.write(grant.mapping_offset + 100, b"new!").unwrap();
        mapping.unmap().unwrap();

        let result = store
            .commit_direct_write_arena_batch(&[LifecycleDirectWriteBatchItem {
                arena_lease: grant.lease,
                request: LifecycleReserveRequest {
                    op_id: 105,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 100,
                    length: 4,
                }],
                writer_persisted: false,
                zero_initialized: true,
            }])
            .unwrap()
            .remove(0);
        assert_eq!(result.status, LifecycleOperationStatus::Success);
        let mut expected = vec![0u8; range.length as usize];
        expected[100..104].copy_from_slice(b"new!");
        assert_eq!(store.read(1, range).unwrap().data, expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_dax_group_publishes_disjoint_files_in_one_barrier() {
        let fixture = Fixture::new("owner-dax-multifile-group");
        let (store, pool) = fixture.open_direct("owner-dax-multifile-group-first");
        let region = FabricRegionId::from_u128(0x3303);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(2, "/first").unwrap();
        store.ensure_file(3, "/second").unwrap();
        let first = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()
            .remove(0);
        let second = store
            .acquire_direct_write_arena(23, 1, range.length, region)
            .unwrap()
            .remove(0);
        mapped_write(&pool, first, 0, b"first");
        mapped_write(&pool, second, 0, b"second");
        let items = vec![
            LifecycleDirectWriteBatchItem {
                arena_lease: first.lease,
                request: LifecycleReserveRequest {
                    op_id: 200,
                    owner: 22,
                    file_id: 2,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: 5,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
            LifecycleDirectWriteBatchItem {
                arena_lease: second.lease,
                request: LifecycleReserveRequest {
                    op_id: 201,
                    owner: 23,
                    file_id: 3,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: 6,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
        ];
        let before = store.audit().unwrap();
        let attributes = vec![
            (
                2,
                LifecycleFileAttributes {
                    size: 5,
                    mtime: 101,
                    ctime: 101,
                },
            ),
            (
                3,
                LifecycleFileAttributes {
                    size: 6,
                    mtime: 102,
                    ctime: 102,
                },
            ),
        ];
        let results = store
            .commit_direct_write_arena_batch_with_attributes(&items, &attributes)
            .unwrap();
        assert!(results
            .iter()
            .all(|result| result.status == LifecycleOperationStatus::Success));
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before.state_log_barriers + 1
        );
        assert_eq!(&store.read(2, range).unwrap().data[..5], b"first");
        assert_eq!(&store.read(3, range).unwrap().data[..6], b"second");
        assert_eq!(
            store.file_info(2).unwrap().attributes,
            Some(attributes[0].1)
        );
        assert_eq!(
            store.file_info(3).unwrap().attributes,
            Some(attributes[1].1)
        );
        drop(store);

        let (recovered, _pool) = fixture.open_direct("owner-dax-multifile-group-recovered");
        assert_eq!(&recovered.read(2, range).unwrap().data[..5], b"first");
        assert_eq!(&recovered.read(3, range).unwrap().data[..6], b"second");
        assert_eq!(
            recovered.file_info(2).unwrap().attributes,
            Some(attributes[0].1)
        );
        assert_eq!(
            recovered.file_info(3).unwrap().attributes,
            Some(attributes[1].1)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owner_dax_group_merges_same_backing_range_deltas_once() {
        let fixture = Fixture::new("owner-dax-same-range-group");
        let (store, pool) = fixture.open_direct("owner-dax-same-range-group-first");
        let region = FabricRegionId::from_u128(0x3304);
        let range = LogicalRange::new(0, LIFECYCLE_DIRECT_ARENA_SLOT_BYTES).unwrap();
        store.ensure_file(1, "/shared-range").unwrap();
        let old = vec![b'o'; range.length as usize];
        publish_value(&store, 4, 30, range, &old);

        let first = store
            .acquire_direct_write_arena(22, 1, range.length, region)
            .unwrap()
            .remove(0);
        let second = store
            .acquire_direct_write_arena(23, 1, range.length, region)
            .unwrap()
            .remove(0);
        mapped_write(&pool, first, 0, b"left");
        mapped_write(&pool, second, 8, b"right");
        let items = vec![
            LifecycleDirectWriteBatchItem {
                arena_lease: first.lease,
                request: LifecycleReserveRequest {
                    op_id: 300,
                    owner: 22,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 0,
                    length: 4,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
            LifecycleDirectWriteBatchItem {
                arena_lease: second.lease,
                request: LifecycleReserveRequest {
                    op_id: 301,
                    owner: 23,
                    file_id: 1,
                    range,
                    precondition: LifecycleWritePrecondition::CurrentRange,
                    failpoint: None,
                },
                dirty_spans: vec![LifecycleDirtySpan {
                    offset: 8,
                    length: 5,
                }],
                writer_persisted: false,
                zero_initialized: false,
            },
        ];

        let before = store.audit().unwrap();
        let outcomes = store
            .commit_direct_write_arena_batch_outcomes(
                &items,
                &[],
                LifecyclePublicationMode::Durable,
                &[],
            )
            .unwrap();
        assert!(outcomes.iter().zip(&items).all(|(outcome, item)| {
            !outcome
                .writer_receipt_for(&item.request, item.arena_lease)
                .unwrap()
        }));
        let results = outcomes
            .into_iter()
            .map(|outcome| outcome.operation)
            .collect::<Vec<_>>();
        assert_eq!(results.len(), 2);
        assert!(results
            .iter()
            .all(|result| result.status == LifecycleOperationStatus::Success));
        assert_eq!(results[0].extent_id, results[1].extent_id);
        assert_eq!(results[0].layout_epoch, results[1].layout_epoch);
        let after = store.audit().unwrap();
        assert_eq!(after.state_log_barriers, before.state_log_barriers + 1);
        assert_eq!(after.payload_persist_ops, before.payload_persist_ops + 1);
        assert_eq!(after.direct_write_merged_ranges, 1);
        assert_eq!(after.direct_write_merged_items, 2);
        assert_eq!(after.direct_write_merged_dirty_bytes, 9);
        assert_eq!(
            after.cow_copy_bytes,
            before.cow_copy_bytes + u64::from(range.length - 9)
        );
        let mut expected = old;
        expected[..4].copy_from_slice(b"left");
        expected[8..13].copy_from_slice(b"right");
        assert_eq!(store.read(1, range).unwrap().data, expected);
        assert_eq!(store.status(300).unwrap(), results[0]);
        assert_eq!(store.status(301).unwrap(), results[1]);
        drop(store);

        let (recovered, _pool) = fixture.open_direct("owner-dax-same-range-group-recovered");
        assert_eq!(recovered.read(1, range).unwrap().data, expected);
        assert_eq!(recovered.status(300).unwrap(), results[0]);
        assert_eq!(recovered.status(301).unwrap(), results[1]);
        assert_eq!(recovered.audit().unwrap().pending_operations, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_read_lease_preserves_cow_generation_and_recycles_after_last_unmap() {
        let fixture = Fixture::new("direct-read-cow");
        let (store, pool) = fixture.open_direct("direct-read-cow");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xfeed);
        store.ensure_file(1, "/file").unwrap();
        let first = publish_value(&store, 1, 11, range, b"old!");

        let before_first_read = store.audit().unwrap();
        let old = store.acquire_read(101, 1, range, region).unwrap();
        assert_eq!(
            store.audit().unwrap().state_log_barriers,
            before_first_read.state_log_barriers
        );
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

        let before_release_barriers = store.audit().unwrap().state_log_barriers;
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

        let audit = store.audit().unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 0);
        assert_eq!(audit.reusable_extents, 1);
        assert_eq!(
            audit.state_log_barriers, before_release_barriers,
            "read acquire/release must not add a durability barrier"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn published_read_acquire_try_path_arms_first_reader_and_preserves_retirement() {
        use crate::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
        let fixture = Fixture::new("read-acquire-inline");
        let (mut store, pool) = fixture.open_coherent("read-acquire-inline");
        store.trace.enabled = false;
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xf00d);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");
        {
            let state = store.state.lock().unwrap();
            assert!(store
                .try_acquire_reads(101, 1, &[range], region)
                .unwrap()
                .is_none());
            assert!(state.extents.values().all(|extent| !extent.direct_mapped));
        }
        {
            let registry = store.read_leases.lock().unwrap();
            assert!(store
                .try_acquire_reads(101, 1, &[range], region)
                .unwrap()
                .is_none());
            assert!(registry.active.is_empty());
        }
        assert!(store
            .try_acquire_reads(101, 1, &[range, range], region)
            .unwrap()
            .is_none());
        assert!(matches!(
            store.acquire_reads(101, 1, &[range, range], region),
            Err(Error::Invalid)
        ));
        assert!(store.read_leases.lock().unwrap().active.is_empty());
        let hole = LogicalRange::new(4096, 4).unwrap();
        assert_eq!(
            store.try_acquire_reads(101, 1, &[hole], region).unwrap(),
            Some(vec![None])
        );
        let barriers = store.audit().unwrap().state_log_barriers;
        let first = {
            let _dirty = store.completed_write_sets.lock().unwrap();
            let _retired = store.deferred_retirements.lock().unwrap();
            store
                .try_acquire_reads(101, 1, &[range], region)
                .unwrap()
                .unwrap()[0]
                .unwrap()
        };
        assert_eq!(store.audit().unwrap().state_log_barriers, barriers);
        assert_eq!(store.audit().unwrap().active_read_leases, 1);
        let publication = first.publication.unwrap();
        let control = FabricRegionMapping::open_aligned(
            &pool,
            publication.mapping_offset,
            publication.mapping_length,
            FabricMapAccess::ReadOnly,
            4096,
        )
        .unwrap();
        let descriptor = control
            .read_lifecycle_publication_descriptor(publication.descriptor_offset)
            .unwrap();
        assert!(descriptor.published);
        assert_eq!(descriptor.extent_generation, first.lease.extent_generation);
        assert_eq!(descriptor.extent_id, first.lease.extent_id);
        let mut ordinary = store.acquire_read(101, 1, range, region).unwrap();
        let ordinary_lease = ordinary.lease;
        ordinary.lease.read_lease_id = first.lease.read_lease_id;
        assert_eq!(ordinary, first);
        store.release_read(ordinary_lease, true).unwrap();
        publish_value(&store, 2, 22, range, b"new!");
        assert!(store
            .try_release_reads(&[first.lease], true)
            .unwrap()
            .is_none());
        assert!(store
            .read_leases
            .lock()
            .unwrap()
            .active
            .contains_key(&first.lease.read_lease_id));
        let next = store
            .try_acquire_reads(101, 1, &[range], region)
            .unwrap()
            .unwrap()[0]
            .unwrap();
        assert_ne!(first.lease.extent_id, next.lease.extent_id);
        store.release_read(first.lease, true).unwrap();
        store.release_read(next.lease, false).unwrap();
        assert_eq!(store.audit().unwrap().active_read_leases, 0);
        assert_eq!(
            store.audit().unwrap().direct_mapped_extents,
            1,
            "lost release stays guarded"
        );
        store.trace.enabled = true;
        assert!(store
            .try_acquire_reads(101, 1, &[range], region)
            .unwrap()
            .is_none());
        let fallback_fixture = Fixture::new("read-acquire-unsupported");
        let (mut fallback, _) = fallback_fixture.open_direct("read-acquire-unsupported");
        fallback.trace.enabled = false;
        fallback.ensure_file(1, "/file").unwrap();
        publish_value(&fallback, 1, 11, range, b"data");
        assert!(fallback
            .try_acquire_reads(101, 1, &[range], region)
            .unwrap()
            .is_none());
        assert_eq!(fallback.audit().unwrap().active_read_leases, 0);
        assert_eq!(fallback.audit().unwrap().direct_mapped_extents, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn published_read_release_try_path_never_waits_or_partially_releases() {
        let fixture = Fixture::new("read-release-inline");
        let (mut store, _pool) = fixture.open_direct("read-release-inline");
        store.trace.enabled = false;
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xf00d);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"data");
        let first = store.acquire_read(101, 1, range, region).unwrap().lease;
        let second = store.acquire_read(102, 1, range, region).unwrap().lease;
        {
            let _state = store.state.lock().unwrap();
            assert!(store.try_release_reads(&[first], true).unwrap().is_none());
        }
        {
            let registry = store.read_leases.lock().unwrap();
            assert!(store.try_release_reads(&[first], true).unwrap().is_none());
            assert_eq!(registry.active.len(), 2);
        }
        let mut forged = second;
        forged.owner += 1;
        assert!(matches!(
            store.try_release_reads(&[first, forged], true),
            Err(Error::Invalid)
        ));
        assert_eq!(store.read_leases.lock().unwrap().active.len(), 2);
        assert!(matches!(
            store.try_release_reads(&[first, first], true),
            Err(Error::Invalid)
        ));
        // Unrelated housekeeping locks must not enter a published unmap's
        // hot path, and no storage/persistence barrier may be introduced.
        let barriers = store.audit().unwrap().state_log_barriers;
        {
            let _dirty = store.completed_write_sets.lock().unwrap();
            let _retired = store.deferred_retirements.lock().unwrap();
            let released = store
                .try_release_reads(&[first, second], true)
                .unwrap()
                .unwrap();
            assert!(released.iter().all(|release| release.first_release));
        }
        assert!(store
            .try_release_reads(&[first], true)
            .unwrap()
            .unwrap()
            .iter()
            .all(|release| !release.first_release));
        assert!(matches!(
            store.try_release_reads(&[first], false),
            Err(Error::Invalid)
        ));
        let audit = store.audit().unwrap();
        assert_eq!(audit.active_read_leases, 0);
        assert_eq!(audit.direct_mapped_extents, 0);
        assert_eq!(audit.state_log_barriers, barriers);
        assert_eq!(audit.read_release_inline_calls, 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_release_try_path_preserves_incomplete_guard_and_defers_retirement() {
        let fixture = Fixture::new("read-release-inline-retirement");
        let (mut store, _pool) = fixture.open_direct("read-release-inline-retirement");
        store.trace.enabled = false;
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xf00d);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");
        let first = store.acquire_read(101, 1, range, region).unwrap().lease;
        let second = store.acquire_read(102, 1, range, region).unwrap().lease;
        assert!(store.try_release_reads(&[first], false).unwrap().unwrap()[0].first_release);
        assert!(store.try_release_reads(&[second], true).unwrap().unwrap()[0].first_release);
        assert_eq!(store.audit().unwrap().direct_mapped_extents, 1);
        let old = store.acquire_read(103, 1, range, region).unwrap().lease;
        publish_value(&store, 2, 22, range, b"new!");
        assert!(store.try_release_reads(&[old], true).unwrap().is_none());
        assert!(store
            .read_leases
            .lock()
            .unwrap()
            .active
            .contains_key(&old.read_lease_id));
        store.release_read(old, true).unwrap();
        assert_eq!(store.audit().unwrap().reusable_extents, 0);
        let current = store.acquire_read(104, 1, range, region).unwrap().lease;
        store.trace.enabled = true;
        assert!(store.try_release_reads(&[current], true).unwrap().is_none());
        store.release_read(current, true).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn incomplete_read_release_permanently_guards_that_generation() {
        let fixture = Fixture::new("direct-read-incomplete-release");
        let (store, _pool) = fixture.open_direct("direct-read-incomplete-release");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xf00d);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");

        let uncertain = store.acquire_read(101, 1, range, region).unwrap();
        assert!(
            store
                .release_read(uncertain.lease, false)
                .unwrap()
                .first_release
        );
        let completed = store.acquire_read(202, 1, range, region).unwrap();
        assert!(
            store
                .release_read(completed.lease, true)
                .unwrap()
                .first_release
        );

        assert_eq!(store.audit().unwrap().active_read_leases, 0);
        assert_eq!(store.audit().unwrap().direct_mapped_extents, 1);
        publish_value(&store, 2, 22, range, b"new!");
        assert_eq!(store.audit().unwrap().reusable_extents, 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_owner_death_removes_generation_refcount_and_keeps_reuse_guard() {
        let fixture = Fixture::new("direct-read-owner-death");
        let (store, _pool) = fixture.open_direct("direct-read-owner-death");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xd1ed);
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"data");

        let lease = store.acquire_read(101, 1, range, region).unwrap().lease;
        assert_eq!(
            store
                .read_leases
                .lock()
                .unwrap()
                .active_generations
                .get(&(lease.extent_id, lease.extent_generation)),
            Some(&1)
        );
        assert!(matches!(
            store.release_owner_gracefully(101),
            Err(Error::Invalid)
        ));
        assert_eq!(store.owner_died(101).unwrap(), 1);

        let registry = store.read_leases.lock().unwrap();
        assert!(registry.active.is_empty());
        assert!(registry.active_generations.is_empty());
        assert!(registry
            .unsafe_generations
            .contains(&(lease.extent_id, lease.extent_generation)));
        drop(registry);
        assert_eq!(store.audit().unwrap().direct_mapped_extents, 1);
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
    fn coherent_publication_replaces_old_generation_and_rebuilds_new_epoch() {
        let fixture = Fixture::new("coherent-publication-restart");
        let range = LogicalRange::new(0, 4).unwrap();
        let region = FabricRegionId::from_u128(0xcafe);
        let (store, pool) = fixture.open_coherent("coherent-before-restart");
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, range, b"old!");
        let old = store.acquire_read(101, 1, range, region).unwrap();
        let old_publication = old.publication.expect("v5 publication grant");
        let old_control = FabricRegionMapping::open_aligned(
            &pool,
            old_publication.mapping_offset,
            old_publication.mapping_length,
            FabricMapAccess::ReadOnly,
            CXL_EXTENT_PAGE_SIZE as u64,
        )
        .unwrap();
        let descriptor = old_control
            .read_lifecycle_publication_descriptor(old_publication.descriptor_offset)
            .unwrap();
        assert!(descriptor.published);
        assert_eq!(descriptor.server_epoch, old.lease.server_epoch);
        assert_eq!(descriptor.extent_id, old.lease.extent_id);
        assert_eq!(descriptor.extent_generation, old.lease.extent_generation);

        publish_value(&store, 2, 22, range, b"new!");
        assert!(
            !old_control
                .read_lifecycle_publication_descriptor(old_publication.descriptor_offset)
                .unwrap()
                .published
        );
        let new = store.acquire_read(202, 1, range, region).unwrap();
        let new_publication = new.publication.expect("replacement publication grant");
        let new_control = FabricRegionMapping::open_aligned(
            &pool,
            new_publication.mapping_offset,
            new_publication.mapping_length,
            FabricMapAccess::ReadOnly,
            CXL_EXTENT_PAGE_SIZE as u64,
        )
        .unwrap();
        let before_restart = new_control
            .read_lifecycle_publication_descriptor(new_publication.descriptor_offset)
            .unwrap();
        assert!(before_restart.published);
        assert_eq!(before_restart.extent_id, new.lease.extent_id);
        drop(store);

        let (recovered, _) = fixture.open_coherent("coherent-after-restart");
        let recovered_grant = recovered.acquire_read(303, 1, range, region).unwrap();
        assert!(recovered_grant.lease.server_epoch > new.lease.server_epoch);
        let after_restart = new_control
            .read_lifecycle_publication_descriptor(new_publication.descriptor_offset)
            .unwrap();
        assert!(after_restart.published);
        assert_eq!(
            after_restart.server_epoch,
            recovered_grant.lease.server_epoch
        );
        assert_eq!(after_restart.extent_id, recovered_grant.lease.extent_id);
        assert_eq!(
            after_restart.extent_generation,
            recovered_grant.lease.extent_generation
        );
        assert!(
            !old_control
                .read_lifecycle_publication_descriptor(old_publication.descriptor_offset)
                .unwrap()
                .published
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_store_acquires_only_dirty_range_without_payload_checksum_scans() {
        let fixture = Fixture::new("direct-no-checksum");
        let (store, pool) = fixture.open_direct("direct-no-checksum");
        let region = FabricRegionId::from_u128(0x5678);
        let range = LogicalRange::new(0, 64).unwrap();
        store.ensure_file(1, "/file").unwrap();
        let initial = vec![b'o'; range.length as usize];
        publish_value(&store, 1, 11, range, &initial);
        let before = store.audit().unwrap();

        let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
        let lease = reserved.lease().unwrap();
        store.prepare(lease, None).unwrap();
        let grant = store.direct_grant(lease, region).unwrap();
        mapped_write(&pool, grant, 17, b"new!");
        store
            .store_direct(lease, 17, 4, LIFECYCLE_NO_PAYLOAD_CHECKSUM, None)
            .unwrap();
        let sealed = store.audit().unwrap();
        assert_eq!(sealed.payload_checksum_scans, before.payload_checksum_scans);
        assert_eq!(sealed.payload_checksum_bytes, before.payload_checksum_bytes);
        assert_eq!(sealed.coherent_acquire_ops, before.coherent_acquire_ops + 1);
        assert_eq!(
            sealed.coherent_acquire_bytes,
            before.coherent_acquire_bytes + 4
        );

        store.persist(lease, None).unwrap();
        store
            .commit(lease, LIFECYCLE_NO_PAYLOAD_CHECKSUM, None)
            .unwrap();
        let published = store.publish(lease, None).unwrap();
        assert_eq!(published.status, LifecycleOperationStatus::Success);
        assert_eq!(published.checksum, LIFECYCLE_NO_PAYLOAD_CHECKSUM);
        let data = store.read(1, range).unwrap().data;
        assert_eq!(&data[17..21], b"new!");
        let after = store.audit().unwrap();
        assert_eq!(after.payload_checksum_scans, before.payload_checksum_scans);
        assert_eq!(after.payload_checksum_bytes, before.payload_checksum_bytes);
        assert_eq!(after.quarantined_extents, 0);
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
        assert!(matches!(
            store.release_owner_gracefully(11),
            Err(Error::Invalid)
        ));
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
        let range = LogicalRange::new(0, 8192).unwrap();
        let old_value = vec![b'o'; range.length as usize];
        let new_value = vec![b'n'; range.length as usize];
        let first_extent;
        {
            let store = fixture.open("happy-reopen");
            store.ensure_file(1, "/file").unwrap();
            let first = publish_value(&store, 1, 11, range, &old_value);
            assert_eq!(first.status, LifecycleOperationStatus::Success);
            first_extent = first.extent_id;
            assert_eq!(store.read(1, range).unwrap().data, old_value);
            let reserved = store.reserve(request(&store, 2, 22, range)).unwrap();
            let lease = reserved.lease().unwrap();
            store.prepare(lease, None).unwrap();
            store.store_blob(lease, 0, &new_value, None).unwrap();
            store.persist(lease, None).unwrap();
            let checksum = store.status(2).unwrap().checksum;
            store.commit(lease, checksum, None).unwrap();
            assert_eq!(store.read(1, range).unwrap().data, old_value);
            assert_eq!(
                store.publish(lease, None).unwrap().status,
                LifecycleOperationStatus::Success
            );
            assert_eq!(store.read(1, range).unwrap().data, new_value);
        }

        let store = fixture.open("happy-reopen");
        assert_eq!(
            store.status(2).unwrap().status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.read(1, range).unwrap().data, new_value);
        assert!(!store
            .retired_or_quarantined_extents()
            .unwrap()
            .contains(&first_extent));
        assert_eq!(store.audit().unwrap().reusable_extents, 1);

        let second_range = LogicalRange::new(u64::from(range.length), range.length).unwrap();
        let more_value = vec![b'm'; second_range.length as usize];
        let reused = publish_value(&store, 3, 33, second_range, &more_value);
        assert_eq!(reused.extent_id, first_extent);
        assert_eq!(reused.extent_generation, 2);
    }

    #[test]
    fn atomic_small_blob_recycles_only_unmapped_generation_without_checksum_scan() {
        let fixture = Fixture::new("atomic-small-blob-recycle");
        let range = LogicalRange::new(0, 4096).unwrap();
        let first_extent;
        {
            let store = fixture.open("atomic-small-blob-recycle-before-restart");
            store.ensure_file(1, "/one").unwrap();

            let first = store
                .write_blob_atomic(request(&store, 1, 11, range), 0, b"old")
                .unwrap();
            assert_eq!(first.status, LifecycleOperationStatus::Success);
            assert_eq!(first.checksum, LIFECYCLE_NO_PAYLOAD_CHECKSUM);
            first_extent = first.extent_id;

            let second = store
                .write_blob_atomic(request(&store, 2, 11, range), 0, b"new")
                .unwrap();
            assert_eq!(second.status, LifecycleOperationStatus::Success);
            assert_ne!(second.extent_id, first_extent);
            assert_eq!(store.audit().unwrap().reusable_extents, 1);
        }

        // Restart recovery may release the warm backend allocation as an
        // orphan, but the durable Free generation must remain reusable. A new
        // partial write must allocate it again and observe zeroes everywhere
        // outside the newly written bytes.
        let store = fixture.open("atomic-small-blob-recycle-after-restart");
        assert_eq!(store.audit().unwrap().reusable_extents, 1);
        assert_eq!(&store.read(1, range).unwrap().data[..3], b"new");

        store.ensure_file(2, "/two").unwrap();
        let mut third_request = request(&store, 3, 22, range);
        third_request.file_id = 2;
        let reused = store
            .write_blob_atomic(third_request, 100, b"data")
            .unwrap();
        assert_eq!(reused.extent_id, first_extent);
        assert_eq!(reused.extent_generation, 2);
        let data = store.read(2, range).unwrap().data;
        assert!(data[..100].iter().all(|byte| *byte == 0));
        assert_eq!(&data[100..104], b"data");
        assert!(data[104..].iter().all(|byte| *byte == 0));
        let audit = store.audit().unwrap();
        assert_eq!(audit.payload_checksum_scans, 0);
        assert_eq!(audit.payload_checksum_bytes, 0);
        // Restart conservatively guards every recovered published extent:
        // read-map grants are barrier-free, so absence of a durable bit is
        // not proof that an old client cannot still hold that mapping. The
        // reused Blob generation itself remains unmapped.
        assert_eq!(audit.direct_mapped_extents, 1);
        assert_eq!(audit.reusable_extents, 0);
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
    fn fixed_granularity_rejects_incompatible_published_overlap() {
        let fixture = Fixture::new("published-overlap");
        let store = fixture.open("published-overlap");
        let published_range = LogicalRange::new(0, 8).unwrap();
        store.ensure_file(1, "/file").unwrap();
        publish_value(&store, 1, 11, published_range, b"12345678");

        let overlap = LogicalRange::new(4, 4).unwrap();
        let result = store.reserve(request(&store, 2, 22, overlap)).unwrap();
        assert_eq!(result.status, LifecycleOperationStatus::Conflict);
        assert_eq!(result.error, "range_granularity_conflict");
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
    fn first_range_fixes_file_granularity_and_truncate_uses_it() {
        let fixture = Fixture::new("adaptive-range-granularity");
        let store = fixture.open("adaptive-range-granularity");
        let small_range = LogicalRange::new(0, 4_096).unwrap();
        store.ensure_file(1, "/file").unwrap();
        assert_eq!(
            store
                .write_blob(request(&store, 1, 11, small_range), &vec![0x5a; 4_096])
                .unwrap()
                .status,
            LifecycleOperationStatus::Success
        );
        assert_eq!(store.file_info(1).unwrap().range_length, 4_096);

        let incompatible = LogicalRange::new(0, 65_536).unwrap();
        let conflict = store
            .write_blob(request(&store, 2, 12, incompatible), &vec![0xa5; 65_536])
            .unwrap();
        assert_eq!(conflict.status, LifecycleOperationStatus::Conflict);
        assert_eq!(conflict.error, "range_granularity_conflict");

        store.truncate_file(1, 2_048).unwrap();
        let truncated = store.read(1, small_range).unwrap().data;
        assert!(truncated[..2_048].iter().all(|byte| *byte == 0x5a));
        assert!(truncated[2_048..].iter().all(|byte| *byte == 0));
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

    #[test]
    fn version_two_snapshot_migrates_to_epoch_aware_state_log() {
        let fixture = Fixture::new("lifecycle-v2-log-epoch-migration");
        let old = LifecycleEnvelopeV2 {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION_V2,
            state: LifecycleDurableStateV3::default(),
        };
        std::fs::write(
            fixture.root.join("state.bin"),
            bincode::serialize(&old).unwrap(),
        )
        .unwrap();

        let store = fixture.open("lifecycle-v2-log-epoch-migration");
        drop(store);
        let persisted = std::fs::read(fixture.root.join("state.bin")).unwrap();
        let current: LifecycleEnvelope = bincode::deserialize(&persisted).unwrap();
        assert_eq!(current.version, LIFECYCLE_VERSION);
        assert!(current.state_log_epoch > 1);
    }

    #[test]
    fn version_three_snapshot_migrates_pre_attribute_files() {
        let fixture = Fixture::new("lifecycle-v3-file-attribute-migration");
        let mut state = LifecycleDurableStateV3::default();
        state.files.insert(
            9,
            FileRecordV3 {
                name: "/legacy-file".to_owned(),
                exists: true,
            },
        );
        let old = LifecycleEnvelopeV3 {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION_V3,
            state_log_epoch: 3,
            state,
        };
        std::fs::write(
            fixture.root.join("state.bin"),
            bincode::serialize(&old).unwrap(),
        )
        .unwrap();

        let store = fixture.open("lifecycle-v3-file-attribute-migration");
        let file = store.file_info(9).unwrap();
        assert_eq!(file.name, "/legacy-file");
        assert_eq!(file.attributes, None);
        drop(store);
        let persisted = std::fs::read(fixture.root.join("state.bin")).unwrap();
        let current: LifecycleEnvelope = bincode::deserialize(&persisted).unwrap();
        assert_eq!(current.version, LIFECYCLE_VERSION);
        assert_eq!(current.state.files.get(&9).unwrap().attributes, None);
    }

    #[test]
    fn version_four_snapshot_restores_persisted_range_length() {
        let fixture = Fixture::new("lifecycle-v4-range-migration");
        let range = LogicalRange::new(0, 4_096).unwrap();
        let old = LifecycleEnvelopeV4 {
            magic: LIFECYCLE_MAGIC,
            version: LIFECYCLE_VERSION_V4,
            state_log_epoch: 3,
            state: legacy_v4_state_with_published_range(9, range),
        };
        let snapshot_path = fixture.root.join("state.bin");
        std::fs::write(&snapshot_path, bincode::serialize(&old).unwrap()).unwrap();

        let (base, epoch) = LifecycleStore::load_state(&snapshot_path).unwrap();
        assert_eq!(epoch, 3);
        let (_log, migrated) = LifecycleStateLog::open(&snapshot_path, base, epoch).unwrap();
        assert_eq!(migrated.files.get(&9).unwrap().range_length, range.length);
        LifecycleStore::validate_state(&migrated).unwrap();
    }
}
