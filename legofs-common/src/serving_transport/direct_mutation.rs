//! Fixed CXL ABI and ownership model for command-free file mutation.
//!
//! Client-owned records are immutable after sealing. Visibility, durability,
//! and retirement are represented by independently owned monotonic cursors;
//! the authority never rewrites a client record to advance D or retirement.

use std::convert::{TryFrom, TryInto};
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use sha2::{Digest, Sha256};

use crate::fabric::fabric_checksum;
use crate::fabric_mapping::FabricRegionMapping;
use crate::lifecycle::{
    LifecycleDirectGrant, LifecycleDirectWriteBatchItem, LifecycleDirtySpan, LifecycleLease,
    LifecycleReadSnapshotEntry, LifecycleReserveRequest, LifecycleWritePrecondition, LogicalRange,
    LIFECYCLE_DIRECT_ARENA_SLOT_BYTES,
};
use crate::serving_transport::direct_metadata::{
    dentry_key_digest, DirectFileLayoutEntry, DirectInodeRecord, DirectStatMetadata,
    DIRECT_FILE_LAYOUT_ENTRY_BYTES, DIRECT_METADATA_INODE_BYTES,
};
use crate::serving_transport::gate::{CxlServingGate, ServingGateSnapshot, ServingGateState};
use crate::serving_transport::internal::{
    DentryKey, FileId, MarkerSegmentDescriptor, TxId, TxnRef, MAX_DENTRY_NAME_BYTES,
    TXN_MARKER_BYTES,
};
use crate::serving_transport::layout::{ServingRegionLayout, DIRECT_MUTATION_LANE_MIN_BYTES};

pub const DIRECT_MUTATION_LEASE_BYTES: usize = 256;
pub const DIRECT_MUTATION_RECORD_BYTES: usize = 512;
pub const DIRECT_MUTATION_RECORD_BODY_BYTES: usize = 408;
pub const DIRECT_WRITE_PROOF_BYTES: usize = 128;
/// Maximum authority-unapplied suffix, independent of physical lane capacity.
/// The authority's apply batch must fit inside this window.
pub const DIRECT_MUTATION_APPLY_CREDIT: u64 = 64;
pub const DIRECT_CREATE_BODY_BYTES: usize = 408;
pub const DIRECT_FILE_VERSION_BODY_BYTES: usize = 360;
pub const DIRECT_WRITE_DELTA_BODY_BYTES: usize = 256;
pub const DIRECT_WRITER_RELEASE_BODY_BYTES: usize = 128;
pub const DIRECT_UNLINK_BODY_BYTES: usize = 400;
pub const DIRECT_MUTATION_LANE_CONTROL_BYTES: u64 = 8192;
pub const DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES: u64 = 128;
pub const DIRECT_DIRECTORY_SHARDS: u32 = 64;
pub const DIRECT_DIRECTORY_SHARD_ROOT_BYTES: u64 = 64;
pub const DIRECT_MUTATION_DENTRY_BYTES: u64 = 128;
pub const DIRECT_MUTATION_MARKER_BYTES: u64 = 128;

const LEASE_MAGIC: u32 = 0x314c_4d44; // "DML1"
const LEASE_VERSION: u16 = 2;
const RECORD_MAGIC: u64 = 0x3144_5243_4552_4d44; // "DMRECRD1"
const RECORD_VERSION: u32 = 3;
const WRITE_PROOF_MAGIC: u64 = 0x3150_4652_5057_4d44; // "DMWPRFP1"
const WRITE_DISPOSITION_MAGIC: u64 = 0x3150_5349_4457_4d44; // "DMWDISP1"
const LEASE_DIGEST_OFFSET: usize = 216;
const LEASE_CHECKSUM_OFFSET: usize = 248;
const RECORD_BODY_OFFSET: usize = 96;
const RECORD_CHECKSUM_OFFSET: usize = 504;
const TXN_REF_BYTES: usize = 72;
const DIRECTORY_CATALOG_MAGIC: u64 = 0x3154_4143_5249_4444; // "DDIRCAT1"
const DIRECTORY_CATALOG_VERSION: u32 = 1;
const DIRECTORY_CATALOG_MAX_PROBES: u64 = 64;
const BAKERY_CHOOSING_BASE: u64 = 64;
const BAKERY_TICKET_BASE: u64 = BAKERY_CHOOSING_BASE + DIRECT_DIRECTORY_SHARDS as u64 * 8;
// Busy observations are not evidence of an invalid holder. Keep Lamport's
// ticket/priority across bounded cooperative checkpoints instead of aborting
// a valid close when a slow peer has not yet left its critical section.
const BAKERY_WAIT_QUANTUM: usize = 256;
const BAKERY_CONTENTION_REPORT_OBSERVATIONS: usize = 256;
const DIRECT_DENTRY_MAGIC: u64 = 0x3159_5254_4e45_4444; // "DDENTRY1"
const DIRECT_DENTRY_VERSION: u32 = 1;
const DIRECT_MARKER_MAGIC: u64 = 0x3152_4b52_414d_4d44; // "DMMARKR1"
const DIRECT_MARKER_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectMutationError {
    Malformed,
    InvalidIdentity,
    InvalidRange,
    OverlappingRange,
    GateMismatch,
    MembershipChanging,
    /// A valid publisher changed the observed seqlock; no after-image was applied.
    SnapshotChanging,
    InvalidBody,
    InvalidTransition,
    Unauthorized,
    Capacity,
    /// No record was prepared. Drop all read/shard admission before retrying.
    ApplyBackpressure {
        lane_id: u32,
        visible: u64,
        applied: u64,
    },
}

fn validate_apply_credit(
    lane_id: u32,
    visible: u64,
    applied: u64,
) -> Result<(), DirectMutationError> {
    let lag = visible
        .checked_sub(applied)
        .ok_or(DirectMutationError::InvalidTransition)?;
    if lag >= DIRECT_MUTATION_APPLY_CREDIT {
        return Err(DirectMutationError::ApplyBackpressure {
            lane_id,
            visible,
            applied,
        });
    }
    Ok(())
}

impl fmt::Display for DirectMutationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "direct mutation error: {:?}", self)
    }
}

impl std::error::Error for DirectMutationError {}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationRange {
    pub offset: u64,
    pub length: u64,
}

impl DirectMutationRange {
    pub fn end(self) -> Result<u64, DirectMutationError> {
        self.offset
            .checked_add(self.length)
            .ok_or(DirectMutationError::InvalidRange)
    }

    pub fn contains(self, offset: u64, length: u64) -> bool {
        let Some(end) = offset.checked_add(length) else {
            return false;
        };
        let Ok(range_end) = self.end() else {
            return false;
        };
        length != 0 && offset >= self.offset && end <= range_end
    }

    fn validate(self, alignment: u64) -> Result<(), DirectMutationError> {
        if self.length == 0
            || alignment == 0
            || !alignment.is_power_of_two()
            || self.offset % alignment != 0
            || self.length % alignment != 0
        {
            return Err(DirectMutationError::InvalidRange);
        }
        self.end()?;
        Ok(())
    }

    fn overlaps(self, other: Self) -> Result<bool, DirectMutationError> {
        Ok(self.offset < other.end()? && other.offset < self.end()?)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationLaneGeometry {
    pub lane_id: u32,
    pub lane: DirectMutationRange,
    pub visible_cursor_offset: u64,
    pub records: DirectMutationRange,
    pub markers: DirectMutationRange,
    pub metadata: DirectMutationRange,
    pub layouts: DirectMutationRange,
    pub proofs: DirectMutationRange,
    pub durable_cursor_offset: u64,
    pub retired_cursor_offset: u64,
    pub applied_cursor_offset: u64,
    pub persisted_cursor_offset: u64,
}

impl DirectMutationLaneGeometry {
    pub fn capacity(self) -> u64 {
        self.records.length / DIRECT_MUTATION_RECORD_BYTES as u64
    }
}

/// Deterministic subdivision of the serving layout. Mutation arenas are a
/// bounded PGAS pool independent of transport lanes; authority-owned cursors
/// live elsewhere.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationGeometry {
    pub directory_catalog: DirectMutationRange,
    pub arena: DirectMutationRange,
    pub durable_cursors: DirectMutationRange,
    pub lane_count: u32,
    pub lane_stride: u64,
}

impl DirectMutationGeometry {
    pub fn new(layout: ServingRegionLayout) -> Result<Self, DirectMutationError> {
        let lane_stride = DIRECT_MUTATION_LANE_MIN_BYTES.max(layout.protection_granularity);
        let lane_count = u32::try_from(layout.direct_mutation_arena_length / lane_stride)
            .map_err(|_| DirectMutationError::InvalidRange)?;
        if lane_count == 0
            || layout.protection_granularity < 4096
            || layout.direct_directory_catalog_offset
                != layout
                    .metadata_anchor_offset
                    .checked_add(layout.metadata_anchor_length)
                    .ok_or(DirectMutationError::InvalidRange)?
            || layout.direct_mutation_arena_offset
                != layout
                    .direct_directory_catalog_offset
                    .checked_add(layout.direct_directory_catalog_length)
                    .ok_or(DirectMutationError::InvalidRange)?
            || layout.direct_durable_cursor_offset
                != layout
                    .direct_mutation_arena_offset
                    .checked_add(layout.direct_mutation_arena_length)
                    .ok_or(DirectMutationError::InvalidRange)?
            || layout.direct_write_ring_offset
                != layout
                    .direct_durable_cursor_offset
                    .checked_add(layout.direct_durable_cursor_length)
                    .ok_or(DirectMutationError::InvalidRange)?
            || layout.metadata_dentry_offset
                != layout
                    .direct_write_ring_offset
                    .checked_add(layout.direct_write_ring_length)
                    .ok_or(DirectMutationError::InvalidRange)?
            || layout.direct_mutation_arena_length % lane_stride != 0
        {
            return Err(DirectMutationError::InvalidRange);
        }
        if lane_stride < DIRECT_MUTATION_LANE_MIN_BYTES
            || lane_stride % layout.protection_granularity != 0
            || lane_stride <= DIRECT_MUTATION_LANE_CONTROL_BYTES
            || layout.direct_durable_cursor_length < u64::from(lane_count) * 64
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let result = Self {
            directory_catalog: DirectMutationRange {
                offset: layout.direct_directory_catalog_offset,
                length: layout.direct_directory_catalog_length,
            },
            arena: DirectMutationRange {
                offset: layout.direct_mutation_arena_offset,
                length: layout.direct_mutation_arena_length,
            },
            durable_cursors: DirectMutationRange {
                offset: layout.direct_durable_cursor_offset,
                length: layout.direct_durable_cursor_length,
            },
            lane_count,
            lane_stride,
        };
        result
            .directory_catalog
            .validate(layout.protection_granularity)?;
        result.arena.validate(layout.protection_granularity)?;
        result
            .durable_cursors
            .validate(layout.protection_granularity)?;
        Ok(result)
    }

    pub fn lane(self, lane_id: u32) -> Result<DirectMutationLaneGeometry, DirectMutationError> {
        if lane_id >= self.lane_count {
            return Err(DirectMutationError::InvalidRange);
        }
        let lane_offset = self
            .arena
            .offset
            .checked_add(
                u64::from(lane_id)
                    .checked_mul(self.lane_stride)
                    .ok_or(DirectMutationError::InvalidRange)?,
            )
            .ok_or(DirectMutationError::InvalidRange)?;
        let usable = self
            .lane_stride
            .checked_sub(DIRECT_MUTATION_LANE_CONTROL_BYTES)
            .ok_or(DirectMutationError::InvalidRange)?;
        // One mutation may consume one 512-byte record, one 128-byte marker,
        // two 128-byte metadata after-images, one 256-byte layout record and
        // one later-published 128-byte writer proof. Derive one common slot
        // capacity so no subrange can wrap first.
        const SLOT_FOOTPRINT: u64 = 512 + 128 + 256 + 256 + 128;
        let capacity = usable / SLOT_FOOTPRINT;
        let records_length = capacity * 512;
        let markers_length = capacity * 128;
        let metadata_length = capacity * 256;
        let layouts_length = capacity * 256;
        let proofs_length = capacity * DIRECT_WRITE_PROOF_BYTES as u64;
        if capacity == 0 {
            return Err(DirectMutationError::InvalidRange);
        }
        let records_offset = lane_offset + DIRECT_MUTATION_LANE_CONTROL_BYTES;
        let markers_offset = records_offset + records_length;
        let metadata_offset = markers_offset
            .checked_add(markers_length)
            .and_then(|offset| offset.checked_add(255))
            .map(|offset| offset & !255)
            .ok_or(DirectMutationError::InvalidRange)?;
        let layouts_offset = metadata_offset + metadata_length;
        let proofs_offset = layouts_offset + layouts_length;
        let durable_cursor_offset = self
            .durable_cursors
            .offset
            .checked_add(u64::from(lane_id) * 64)
            .ok_or(DirectMutationError::InvalidRange)?;
        let result = DirectMutationLaneGeometry {
            lane_id,
            lane: DirectMutationRange {
                offset: lane_offset,
                length: self.lane_stride,
            },
            visible_cursor_offset: lane_offset,
            records: DirectMutationRange {
                offset: records_offset,
                length: records_length,
            },
            markers: DirectMutationRange {
                offset: markers_offset,
                length: markers_length,
            },
            metadata: DirectMutationRange {
                offset: metadata_offset,
                length: metadata_length,
            },
            layouts: DirectMutationRange {
                offset: layouts_offset,
                length: layouts_length,
            },
            proofs: DirectMutationRange {
                offset: proofs_offset,
                length: proofs_length,
            },
            durable_cursor_offset,
            retired_cursor_offset: durable_cursor_offset + 8,
            applied_cursor_offset: durable_cursor_offset + 16,
            persisted_cursor_offset: durable_cursor_offset + 24,
        };
        let capacities = [
            result.records.length / DIRECT_MUTATION_RECORD_BYTES as u64,
            result.markers.length / TXN_MARKER_BYTES,
            result.metadata.length / 256,
            result.layouts.length / 256,
            result.proofs.length / DIRECT_WRITE_PROOF_BYTES as u64,
        ];
        if capacities.iter().any(|capacity| *capacity == 0)
            || capacities.iter().any(|capacity| *capacity != capacities[0])
            || result.proofs.end()? > result.lane.end()?
            || !self
                .durable_cursors
                .contains(result.durable_cursor_offset, 32)
        {
            return Err(DirectMutationError::InvalidRange);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectDirectoryCatalogEntry {
    pub publication_sequence: u64,
    pub authority_id: u32,
    pub format_generation: u32,
    pub lane_id: u32,
    pub segment_generation: u64,
    pub lease_generation: u64,
    pub directory_incarnation: u64,
    pub grace_sequence: u64,
    pub parent: FileId,
    pub root_vector_offset: u64,
    pub shard_mask: u64,
}

impl DirectDirectoryCatalogEntry {
    pub fn from_lease(
        lease: DirectMutationLease,
        root_vector_offset: u64,
        grace_sequence: u64,
        publication_sequence: u64,
    ) -> Result<Self, DirectMutationError> {
        lease.validate()?;
        let result = Self {
            publication_sequence,
            authority_id: lease.authority_id,
            format_generation: lease.format_generation,
            lane_id: lease.lane_id,
            segment_generation: lease.lease_generation,
            lease_generation: lease.lease_generation,
            directory_incarnation: lease.directory_incarnation,
            grace_sequence,
            parent: lease.parent,
            root_vector_offset,
            shard_mask: lease.shard_mask,
        };
        result.validate()?;
        Ok(result)
    }

    pub fn validate(self) -> Result<(), DirectMutationError> {
        self.parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        if self.publication_sequence == 0
            || self.publication_sequence & 1 != 0
            || self.format_generation == 0
            || self.segment_generation == 0
            || self.lease_generation == 0
            || self.directory_incarnation == 0
            || self.grace_sequence == 0
            || self.parent.home_authority != self.authority_id
            || self.root_vector_offset == 0
            || self.root_vector_offset % 4096 != 0
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        Ok(())
    }

    pub const fn is_tombstone(self) -> bool {
        self.shard_mask == 0
    }

    pub fn encode_le(
        self,
    ) -> Result<[u8; DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES as usize], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES as usize];
        put_u64(&mut bytes, 0, self.publication_sequence);
        put_u64(&mut bytes, 8, DIRECTORY_CATALOG_MAGIC);
        put_u32(&mut bytes, 16, DIRECTORY_CATALOG_VERSION);
        put_u32(&mut bytes, 20, self.lane_id);
        put_u32(&mut bytes, 24, self.authority_id);
        put_u32(&mut bytes, 28, self.format_generation);
        put_u64(&mut bytes, 32, self.segment_generation);
        put_u64(&mut bytes, 40, self.lease_generation);
        put_u64(&mut bytes, 48, self.directory_incarnation);
        put_u64(&mut bytes, 56, self.grace_sequence);
        encode_file_id(self.parent, &mut bytes[64..80]);
        put_u64(&mut bytes, 80, self.root_vector_offset);
        put_u64(&mut bytes, 88, self.shard_mask);
        let digest: [u8; 32] = Sha256::digest(&bytes[8..96]).into();
        bytes[96..128].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES as usize
            || read_u64(bytes, 8) != DIRECTORY_CATALOG_MAGIC
            || read_u32(bytes, 16) != DIRECTORY_CATALOG_VERSION
            || Sha256::digest(&bytes[8..96]).as_slice() != &bytes[96..128]
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            publication_sequence: read_u64(bytes, 0),
            lane_id: read_u32(bytes, 20),
            authority_id: read_u32(bytes, 24),
            format_generation: read_u32(bytes, 28),
            segment_generation: read_u64(bytes, 32),
            lease_generation: read_u64(bytes, 40),
            directory_incarnation: read_u64(bytes, 48),
            grace_sequence: read_u64(bytes, 56),
            parent: decode_file_id(&bytes[64..80]),
            root_vector_offset: read_u64(bytes, 80),
            shard_mask: read_u64(bytes, 88),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectDirectoryRetireClaim {
    lease: DirectMutationLease,
    target_offset: u64,
    target: DirectDirectoryCatalogEntry,
    primary_offset: u64,
    primary: DirectDirectoryCatalogEntry,
    members: Vec<(u64, DirectDirectoryCatalogEntry)>,
    member_lane_ids: Vec<u32>,
}

impl DirectDirectoryRetireClaim {
    pub fn member_lane_ids(&self) -> &[u32] {
        &self.member_lane_ids
    }
}

pub struct DirectDirectoryCatalog {
    mapping: Arc<FabricRegionMapping>,
    geometry: DirectMutationGeometry,
}

impl DirectDirectoryCatalog {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
    ) -> Result<Self, DirectMutationError> {
        Ok(Self {
            mapping,
            geometry: DirectMutationGeometry::new(layout)?,
        })
    }

    pub fn publish_lease(
        &self,
        lease: DirectMutationLease,
        grace_sequence: u64,
    ) -> Result<DirectDirectoryCatalogEntry, DirectMutationError> {
        lease.validate()?;
        let lane = self.geometry.lane(lease.lane_id)?;
        if lease.region != lane.lane
            || lease.records != lane.records
            || lease.markers != lane.markers
            || lease.metadata != lane.metadata
            || lease.layouts != lane.layouts
        {
            return Err(DirectMutationError::InvalidRange);
        }
        // This primitive is deliberately first-publication only. Renewal or
        // reassignment must first remove reachability and finish the captured
        // grace protocol in the authority coordinator (Task 3).
        let capacity =
            self.geometry.directory_catalog.length / DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        let start = directory_catalog_hash(lease.parent) % capacity;
        let mut selected = None;
        let mut first_tombstone = None;
        let mut primary = None;
        let mut existing_members = Vec::new();
        for probe in 0..capacity.min(DIRECTORY_CATALOG_MAX_PROBES) {
            let index = (start + probe) % capacity;
            let offset = self.geometry.directory_catalog.offset
                + index * DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
            match load_catalog_entry(&self.mapping, offset)? {
                Some(entry) if entry.is_tombstone() => {
                    first_tombstone.get_or_insert((offset, entry.publication_sequence));
                }
                Some(entry) if entry.parent == lease.parent => {
                    if entry.lane_id == lease.lane_id
                        || entry.directory_incarnation != lease.directory_incarnation
                    {
                        return Err(DirectMutationError::InvalidTransition);
                    }
                    primary.get_or_insert((offset, entry));
                    existing_members.push(entry);
                }
                Some(_) => continue,
                None => {
                    selected = Some(first_tombstone.unwrap_or((offset, 0)));
                    break;
                }
            }
        }
        let (offset, previous_publication_sequence) = selected
            .or(first_tombstone)
            .ok_or(DirectMutationError::Capacity)?;

        // This lane is not catalog-reachable yet. Prepare only its observable
        // control state before closing the published membership. Old payload
        // slots remain unreachable behind empty roots and the new generation,
        // so sweeping the whole protection-sized lane is both unnecessary and
        // catastrophically expensive on coherent CXL.
        self.initialize_unpublished_lane(lane, lease)?;

        let primary_update = match primary {
            Some((primary_offset, primary_entry)) => {
                let odd = primary_entry
                    .publication_sequence
                    .checked_add(1)
                    .ok_or(DirectMutationError::Capacity)?;
                let even = odd.checked_add(1).ok_or(DirectMutationError::Capacity)?;
                self.mapping
                    .store_u64(primary_offset, odd, Ordering::SeqCst)
                    .map_err(|_| DirectMutationError::Malformed)?;
                // Membership is now closed. A writer that already owns a
                // ticket completes against its captured membership; new
                // admission observes the odd primary and retries. Publish the
                // joining member only after every captured ticket is idle.
                let mut wait_observations = 0u64;
                loop {
                    let mut idle = true;
                    for member in &existing_members {
                        let member_lane = self.geometry.lane(member.lane_id)?;
                        for shard in 0..DIRECT_DIRECTORY_SHARDS {
                            if self
                                .mapping
                                .load_u64(
                                    bakery_choosing_offset(member_lane, shard)?,
                                    Ordering::SeqCst,
                                )
                                .map_err(|_| DirectMutationError::Malformed)?
                                != 0
                                || self
                                    .mapping
                                    .load_u64(
                                        bakery_ticket_offset(member_lane, shard)?,
                                        Ordering::SeqCst,
                                    )
                                    .map_err(|_| DirectMutationError::Malformed)?
                                    != 0
                            {
                                idle = false;
                                break;
                            }
                        }
                        if !idle {
                            break;
                        }
                    }
                    if idle {
                        break;
                    }
                    wait_observations = wait_observations.saturating_add(1);
                    if wait_observations == 1_024 {
                        log::warn!(
                            "LEGOFS_DIRECT_MUTATION_STALL stage=catalog_join_tickets authority={} joining_lane={} parent={} members={}",
                            lease.authority_id,
                            lease.lane_id,
                            lease.parent.local_ino,
                            existing_members.len()
                        );
                    }
                    std::thread::yield_now();
                }
                Some((primary_offset, even))
            }
            None => None,
        };

        let odd = previous_publication_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let even = odd.checked_add(1).ok_or(DirectMutationError::Capacity)?;
        let entry = DirectDirectoryCatalogEntry::from_lease(
            lease,
            lane.lane.offset + 4096,
            grace_sequence,
            even,
        )?;
        let encoded = entry.encode_le()?;
        self.mapping
            .store_u64(offset, odd, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(offset + 8, &encoded[8..])
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(offset, even, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        if let Some((primary_offset, even)) = primary_update {
            self.mapping
                .store_u64(primary_offset, even, Ordering::SeqCst)
                .map_err(|_| DirectMutationError::Malformed)?;
        }
        Ok(entry)
    }

    /// Close one directory membership before any grace or reuse decision.
    /// The primary slot's odd publication sequence makes every new lookup
    /// fail closed; the returned claim is the only authority for completing
    /// this exact removal.
    pub fn begin_retire_lease(
        &self,
        lease: DirectMutationLease,
    ) -> Result<DirectDirectoryRetireClaim, DirectMutationError> {
        lease.validate()?;
        let capacity =
            self.geometry.directory_catalog.length / DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        let start = directory_catalog_hash(lease.parent) % capacity;
        let mut target = None;
        let mut members = Vec::new();
        for probe in 0..capacity.min(DIRECTORY_CATALOG_MAX_PROBES) {
            let offset = self.geometry.directory_catalog.offset
                + ((start + probe) % capacity) * DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
            match load_catalog_entry(&self.mapping, offset)? {
                Some(entry) if entry.is_tombstone() => continue,
                Some(entry) if entry.parent == lease.parent => {
                    if entry.authority_id != lease.authority_id
                        || entry.format_generation != lease.format_generation
                        || entry.directory_incarnation != lease.directory_incarnation
                    {
                        return Err(DirectMutationError::InvalidTransition);
                    }
                    if entry.lane_id == lease.lane_id
                        && entry.lease_generation == lease.lease_generation
                    {
                        target = Some((offset, entry));
                    }
                    members.push((offset, entry));
                }
                Some(_) => continue,
                None => break,
            }
        }
        let (target_offset, target) = target.ok_or(DirectMutationError::InvalidTransition)?;
        let (primary_offset, primary) = members
            .first()
            .copied()
            .ok_or(DirectMutationError::InvalidTransition)?;
        let odd = primary
            .publication_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        self.mapping
            .compare_exchange_u64(
                primary_offset,
                primary.publication_sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?
            .map_err(|_| DirectMutationError::MembershipChanging)?;
        Ok(DirectDirectoryRetireClaim {
            lease,
            target_offset,
            target,
            primary_offset,
            primary,
            members: members.clone(),
            member_lane_ids: members.iter().map(|(_, entry)| entry.lane_id).collect(),
        })
    }

    pub fn retire_claim_tickets_idle(
        &self,
        claim: &DirectDirectoryRetireClaim,
    ) -> Result<bool, DirectMutationError> {
        for lane_id in claim.member_lane_ids() {
            let lane = self.geometry.lane(*lane_id)?;
            for shard in 0..DIRECT_DIRECTORY_SHARDS {
                if self
                    .mapping
                    .load_u64(bakery_choosing_offset(lane, shard)?, Ordering::SeqCst)
                    .map_err(|_| DirectMutationError::Malformed)?
                    != 0
                    || self
                        .mapping
                        .load_u64(bakery_ticket_offset(lane, shard)?, Ordering::SeqCst)
                        .map_err(|_| DirectMutationError::Malformed)?
                        != 0
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Reopen an unchanged membership after a post-close check discovers a
    /// live OFD or a newly published record. This is not rollback of reused
    /// storage: no tombstone or lane initialization has occurred yet, and the
    /// publication sequence still advances forward by two.
    pub fn abort_retire_lease(
        &self,
        claim: DirectDirectoryRetireClaim,
    ) -> Result<(), DirectMutationError> {
        let closed = claim
            .primary
            .publication_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let reopened = closed.checked_add(1).ok_or(DirectMutationError::Capacity)?;
        self.mapping
            .compare_exchange_u64(
                claim.primary_offset,
                closed,
                reopened,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| DirectMutationError::Malformed)?
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        Ok(())
    }

    /// Publish the target as a tombstone only after callers have proved every
    /// pre-close ticket and read admission quiescent. A tombstone preserves
    /// the linear-probe chain; its sequence is never reset, so a later lease
    /// publication cannot ABA an overlapping reader.
    pub fn finish_retire_lease(
        &self,
        claim: DirectDirectoryRetireClaim,
    ) -> Result<u64, DirectMutationError> {
        let closed_primary = claim
            .primary
            .publication_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        if self
            .mapping
            .load_u64(claim.primary_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?
            != closed_primary
            || !self.retire_claim_tickets_idle(&claim)?
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let target_even = claim
            .target
            .publication_sequence
            .checked_add(2)
            .ok_or(DirectMutationError::Capacity)?;
        let tombstone = DirectDirectoryCatalogEntry {
            publication_sequence: target_even,
            shard_mask: 0,
            ..claim.target
        };
        let encoded = tombstone.encode_le()?;
        if claim.target_offset != claim.primary_offset {
            let target_odd = claim
                .target
                .publication_sequence
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
            self.mapping
                .store_u64(claim.target_offset, target_odd, Ordering::Release)
                .map_err(|_| DirectMutationError::Malformed)?;
        }
        self.mapping
            .write(claim.target_offset + 8, &encoded[8..])
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(claim.target_offset, target_even, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        if claim.target_offset != claim.primary_offset {
            let reopened = claim
                .primary
                .publication_sequence
                .checked_add(2)
                .ok_or(DirectMutationError::Capacity)?;
            self.mapping
                .store_u64(claim.primary_offset, reopened, Ordering::Release)
                .map_err(|_| DirectMutationError::Malformed)?;
        }
        Ok(target_even)
    }

    /// Remove the complete captured membership while its primary remains
    /// odd. This is used after a fallback namespace mutation has materialized
    /// the captured overlay and changed the authoritative base: reopening any
    /// old member would otherwise resurrect the pre-mutation dentry. Storage
    /// reuse remains a separate D- and grace-closed transition.
    pub fn finish_retire_membership(
        &self,
        claim: DirectDirectoryRetireClaim,
    ) -> Result<Vec<u32>, DirectMutationError> {
        let closed_primary = claim
            .primary
            .publication_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        if self
            .mapping
            .load_u64(claim.primary_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?
            != closed_primary
            || !self.retire_claim_tickets_idle(&claim)?
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        for (offset, member) in &claim.members {
            if member.parent != claim.primary.parent
                || member.directory_incarnation != claim.primary.directory_incarnation
                || member.is_tombstone()
            {
                return Err(DirectMutationError::InvalidTransition);
            }
            if *offset == claim.primary_offset {
                if *member != claim.primary {
                    return Err(DirectMutationError::InvalidTransition);
                }
            } else if load_catalog_entry(&self.mapping, *offset)? != Some(*member) {
                return Err(DirectMutationError::InvalidTransition);
            }
        }

        // Keep the primary odd while every secondary entry becomes an even
        // tombstone. Readers therefore retry instead of observing a partial
        // membership removal. Publish the primary tombstone last.
        for (offset, member) in claim
            .members
            .iter()
            .filter(|(offset, _)| *offset != claim.primary_offset)
        {
            let odd = member
                .publication_sequence
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?;
            let even = odd.checked_add(1).ok_or(DirectMutationError::Capacity)?;
            let tombstone = DirectDirectoryCatalogEntry {
                publication_sequence: even,
                shard_mask: 0,
                ..*member
            };
            let encoded = tombstone.encode_le()?;
            self.mapping
                .store_u64(*offset, odd, Ordering::Release)
                .map_err(|_| DirectMutationError::Malformed)?;
            self.mapping
                .write(*offset + 8, &encoded[8..])
                .map_err(|_| DirectMutationError::Malformed)?;
            self.mapping
                .store_u64(*offset, even, Ordering::Release)
                .map_err(|_| DirectMutationError::Malformed)?;
        }
        let primary_even = closed_primary
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let primary_tombstone = DirectDirectoryCatalogEntry {
            publication_sequence: primary_even,
            shard_mask: 0,
            ..claim.primary
        };
        let encoded = primary_tombstone.encode_le()?;
        self.mapping
            .write(claim.primary_offset + 8, &encoded[8..])
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(claim.primary_offset, primary_even, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(claim.member_lane_ids)
    }

    fn initialize_unpublished_lane(
        &self,
        lane: DirectMutationLaneGeometry,
        lease: DirectMutationLease,
    ) -> Result<(), DirectMutationError> {
        let bakery_end = BAKERY_TICKET_BASE
            .checked_add(u64::from(DIRECT_DIRECTORY_SHARDS) * 8)
            .ok_or(DirectMutationError::InvalidRange)?;
        let bakery_bytes = usize::try_from(bakery_end - BAKERY_CHOOSING_BASE)
            .map_err(|_| DirectMutationError::InvalidRange)?;
        self.mapping
            .zero(lane.lane.offset + BAKERY_CHOOSING_BASE, bakery_bytes)
            .map_err(|_| DirectMutationError::Malformed)?;

        let root_vector_bytes =
            usize::try_from(u64::from(DIRECT_DIRECTORY_SHARDS) * DIRECT_DIRECTORY_SHARD_ROOT_BYTES)
                .map_err(|_| DirectMutationError::InvalidRange)?;
        let mut roots = vec![0u8; root_vector_bytes];
        for shard in 0..DIRECT_DIRECTORY_SHARDS {
            let encoded = DirectDirectoryShardRoot::empty(lease.lease_generation)?.encode_le()?;
            let start = shard as usize * DIRECT_DIRECTORY_SHARD_ROOT_BYTES as usize;
            roots[start..start + encoded.len()].copy_from_slice(&encoded);
        }
        self.mapping
            .write(lane.lane.offset + 4096, &roots)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                lane.durable_cursor_offset,
                lease.start_sequence,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                lane.retired_cursor_offset,
                lease.start_sequence,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                lane.applied_cursor_offset,
                lease.start_sequence,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                lane.persisted_cursor_offset,
                lease.start_sequence,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .store_u64(
                lane.visible_cursor_offset,
                lease.start_sequence,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;

        // Lane control words and overlay roots are runtime visibility state,
        // not recovery authority.  On the command-free production profile,
        // coherent release publication of the catalog entry below is the
        // ownership handoff: a remote reader's acquire loads obtain these
        // initialized cachelines through the platform coherence contract.
        //
        // Do not turn that handoff into an msync/persistence fence.  Besides
        // needlessly draining the complete lane-control envelope, a device
        // fence can race the first remote coherent read of the newly
        // published lane.  Recovery discards this runtime universe, rebuilds
        // it from the dependency-closed durable prefix, and reopens V=D.
        Ok(())
    }

    pub fn lookup(
        &self,
        parent: FileId,
    ) -> Result<Option<DirectDirectoryCatalogEntry>, DirectMutationError> {
        Ok(self.lookup_all(parent)?.into_iter().next())
    }

    /// Return the complete, insertion-ordered producer membership for one
    /// directory. Catalog entries are authority-published with linear probing
    /// and are never removed before grace, so the first empty slot terminates
    /// this generation's membership snapshot.
    pub fn lookup_all(
        &self,
        parent: FileId,
    ) -> Result<Vec<DirectDirectoryCatalogEntry>, DirectMutationError> {
        parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        let capacity =
            self.geometry.directory_catalog.length / DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        let start = directory_catalog_hash(parent) % capacity;
        let mut entries = Vec::new();
        for probe in 0..capacity.min(DIRECTORY_CATALOG_MAX_PROBES) {
            let offset = self.geometry.directory_catalog.offset
                + ((start + probe) % capacity) * DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
            match load_catalog_entry(&self.mapping, offset)? {
                Some(entry) if entry.is_tombstone() => continue,
                Some(entry) if entry.parent == parent => entries.push(entry),
                Some(_) => continue,
                None => return Ok(entries),
            }
        }
        Ok(entries)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectDirectoryShardRoot {
    pub publication_sequence: u64,
    pub head_dentry_offset: u64,
    pub entry_count: u64,
    pub logical_sequence: u64,
    pub lease_generation: u64,
    pub head_record_sequence: u64,
}

impl DirectDirectoryShardRoot {
    fn empty(lease_generation: u64) -> Result<Self, DirectMutationError> {
        let result = Self {
            publication_sequence: 2,
            head_dentry_offset: 0,
            entry_count: 0,
            logical_sequence: 0,
            lease_generation,
            head_record_sequence: 0,
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> Result<(), DirectMutationError> {
        if self.publication_sequence == 0
            || self.publication_sequence & 1 != 0
            || self.lease_generation == 0
            || (self.entry_count == 0)
                != (self.head_dentry_offset == 0
                    && self.logical_sequence == 0
                    && self.head_record_sequence == 0)
            || (self.entry_count != 0
                && (self.head_dentry_offset == 0
                    || self.head_dentry_offset % DIRECT_MUTATION_DENTRY_BYTES != 0
                    || self.logical_sequence == 0))
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        Ok(())
    }

    fn encode_le(
        self,
    ) -> Result<[u8; DIRECT_DIRECTORY_SHARD_ROOT_BYTES as usize], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_DIRECTORY_SHARD_ROOT_BYTES as usize];
        put_u64(&mut bytes, 0, self.publication_sequence);
        put_u64(&mut bytes, 8, self.head_dentry_offset);
        put_u64(&mut bytes, 16, self.entry_count);
        put_u64(&mut bytes, 24, self.logical_sequence);
        put_u64(&mut bytes, 32, self.lease_generation);
        put_u64(&mut bytes, 40, self.head_record_sequence);
        let checksum = fabric_checksum(&bytes[8..48]);
        put_u64(&mut bytes, 48, checksum);
        Ok(bytes)
    }

    fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_DIRECTORY_SHARD_ROOT_BYTES as usize
            || bytes[56..64].iter().any(|byte| *byte != 0)
            || read_u64(bytes, 48) != fabric_checksum(&bytes[8..48])
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            publication_sequence: read_u64(bytes, 0),
            head_dentry_offset: read_u64(bytes, 8),
            entry_count: read_u64(bytes, 16),
            logical_sequence: read_u64(bytes, 24),
            lease_generation: read_u64(bytes, 32),
            head_record_sequence: read_u64(bytes, 40),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct DirectMutationDentryCell {
    state: DirectMutationDentryState,
    lease_generation: u64,
    parent: FileId,
    child: FileId,
    key_digest: [u8; 32],
    previous_offset: u64,
    record_offset: u64,
    inode_offset: u64,
    logical_sequence: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
enum DirectMutationDentryState {
    Present = 1,
    Tombstone = 2,
}

impl DirectMutationDentryState {
    fn decode(value: u32) -> Result<Self, DirectMutationError> {
        match value {
            1 => Ok(Self::Present),
            2 => Ok(Self::Tombstone),
            _ => Err(DirectMutationError::Malformed),
        }
    }
}

impl DirectMutationDentryCell {
    fn encode_le(self) -> Result<[u8; DIRECT_MUTATION_DENTRY_BYTES as usize], DirectMutationError> {
        self.parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.child
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if self.lease_generation == 0
            || self.key_digest == [0; 32]
            || (self.previous_offset != 0
                && self.previous_offset % DIRECT_MUTATION_DENTRY_BYTES != 0)
            || self.record_offset == 0
            || self.record_offset % DIRECT_MUTATION_RECORD_BYTES as u64 != 0
            || self.inode_offset == 0
            || self.inode_offset % DIRECT_METADATA_INODE_BYTES != 0
            || self.logical_sequence == 0
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let mut bytes = [0u8; DIRECT_MUTATION_DENTRY_BYTES as usize];
        put_u64(&mut bytes, 0, DIRECT_DENTRY_MAGIC);
        put_u32(&mut bytes, 8, DIRECT_DENTRY_VERSION);
        put_u32(&mut bytes, 12, self.state as u32);
        put_u64(&mut bytes, 16, self.lease_generation);
        encode_file_id(self.parent, &mut bytes[24..40]);
        encode_file_id(self.child, &mut bytes[40..56]);
        bytes[56..88].copy_from_slice(&self.key_digest);
        put_u64(&mut bytes, 88, self.previous_offset);
        put_u64(&mut bytes, 96, self.record_offset);
        put_u64(&mut bytes, 104, self.inode_offset);
        put_u64(&mut bytes, 112, self.logical_sequence);
        let checksum = fabric_checksum(&bytes[..120]);
        put_u64(&mut bytes, 120, checksum);
        Ok(bytes)
    }

    fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_MUTATION_DENTRY_BYTES as usize
            || read_u64(bytes, 0) != DIRECT_DENTRY_MAGIC
            || read_u32(bytes, 8) != DIRECT_DENTRY_VERSION
            || read_u64(bytes, 120) != fabric_checksum(&bytes[..120])
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            state: DirectMutationDentryState::decode(read_u32(bytes, 12))?,
            lease_generation: read_u64(bytes, 16),
            parent: decode_file_id(&bytes[24..40]),
            child: decode_file_id(&bytes[40..56]),
            key_digest: bytes[56..88].try_into().unwrap(),
            previous_offset: read_u64(bytes, 88),
            record_offset: read_u64(bytes, 96),
            inode_offset: read_u64(bytes, 104),
            logical_sequence: read_u64(bytes, 112),
        };
        result.encode_le()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct DirectMutationMarker {
    authority_id: u32,
    format_generation: u32,
    segment_generation: u64,
    lease_generation: u64,
    txid: TxId,
    record_sequence: u64,
    record_offset: u64,
    txn_digest: [u8; 32],
    record_checksum: u64,
}

impl DirectMutationMarker {
    fn encode_le(self) -> Result<[u8; DIRECT_MUTATION_MARKER_BYTES as usize], DirectMutationError> {
        self.txid
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if self.format_generation == 0
            || self.segment_generation == 0
            || self.lease_generation == 0
            || self.record_offset == 0
            || self.record_offset % DIRECT_MUTATION_RECORD_BYTES as u64 != 0
            || self.txn_digest == [0; 32]
            || self.record_checksum == 0
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let mut bytes = [0u8; DIRECT_MUTATION_MARKER_BYTES as usize];
        put_u64(&mut bytes, 0, DIRECT_MARKER_MAGIC);
        put_u32(&mut bytes, 8, DIRECT_MARKER_VERSION);
        put_u32(&mut bytes, 12, 1);
        put_u32(&mut bytes, 16, self.authority_id);
        put_u32(&mut bytes, 20, self.format_generation);
        put_u64(&mut bytes, 24, self.segment_generation);
        put_u64(&mut bytes, 32, self.lease_generation);
        put_u32(&mut bytes, 40, self.txid.coordinator_authority);
        put_u32(&mut bytes, 44, self.txid.coordinator_generation);
        put_u64(&mut bytes, 48, self.txid.sequence);
        put_u64(&mut bytes, 56, self.record_sequence);
        put_u64(&mut bytes, 64, self.record_offset);
        bytes[72..104].copy_from_slice(&self.txn_digest);
        put_u64(&mut bytes, 104, self.record_checksum);
        let checksum = fabric_checksum(&bytes[..120]);
        put_u64(&mut bytes, 120, checksum);
        Ok(bytes)
    }

    fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_MUTATION_MARKER_BYTES as usize
            || read_u64(bytes, 0) != DIRECT_MARKER_MAGIC
            || read_u32(bytes, 8) != DIRECT_MARKER_VERSION
            || read_u32(bytes, 12) != 1
            || bytes[112..120].iter().any(|byte| *byte != 0)
            || read_u64(bytes, 120) != fabric_checksum(&bytes[..120])
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            authority_id: read_u32(bytes, 16),
            format_generation: read_u32(bytes, 20),
            segment_generation: read_u64(bytes, 24),
            lease_generation: read_u64(bytes, 32),
            txid: TxId {
                coordinator_authority: read_u32(bytes, 40),
                coordinator_generation: read_u32(bytes, 44),
                sequence: read_u64(bytes, 48),
            },
            record_sequence: read_u64(bytes, 56),
            record_offset: read_u64(bytes, 64),
            txn_digest: bytes[72..104].try_into().unwrap(),
            record_checksum: read_u64(bytes, 104),
        };
        result.encode_le()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedDirectCreate {
    record_offset: u64,
    marker_offset: u64,
    dentry_offset: u64,
    inode_offset: u64,
    shard: u32,
    root_offset: u64,
    root_before: DirectDirectoryShardRoot,
    logical_sequence: u64,
    record: DirectMutationRecord,
    marker: DirectMutationMarker,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SealedDirectCreate(PreparedDirectCreate);

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedDirectUnlink {
    record_offset: u64,
    marker_offset: u64,
    dentry_offset: u64,
    inode_offset: u64,
    shard: u32,
    root_offset: u64,
    root_before: DirectDirectoryShardRoot,
    logical_sequence: u64,
    record: DirectMutationRecord,
    marker: DirectMutationMarker,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SealedDirectUnlink(PreparedDirectUnlink);

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedDirectFileVersion {
    record_offset: u64,
    marker_offset: u64,
    dentry_offset: u64,
    inode_offset: u64,
    layout_offset: u64,
    shard: u32,
    root_offset: u64,
    root_before: DirectDirectoryShardRoot,
    logical_sequence: u64,
    record: DirectMutationRecord,
    marker: DirectMutationMarker,
    layout: DirectFileLayoutEntry,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SealedDirectFileVersion(PreparedDirectFileVersion);

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedDirectWriterRelease {
    record_offset: u64,
    marker_offset: u64,
    shard: u32,
    root_offset: u64,
    root_before: DirectDirectoryShardRoot,
    record: DirectMutationRecord,
    marker: DirectMutationMarker,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SealedDirectWriterRelease(PreparedDirectWriterRelease);

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedDirectWriteDelta {
    record_offset: u64,
    marker_offset: u64,
    record: DirectMutationRecord,
    marker: DirectMutationMarker,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SealedDirectWriteDelta(PreparedDirectWriteDelta);

pub struct DirectMutationWriter {
    mapping: Arc<FabricRegionMapping>,
    gate: CxlServingGate,
    catalog: DirectDirectoryCatalog,
    geometry: DirectMutationGeometry,
    lease: DirectMutationLease,
    lane: DirectMutationLaneGeometry,
    next_sequence: Mutex<u64>,
    next_persisted: Mutex<u64>,
    shard_admission: [Mutex<()>; DIRECT_DIRECTORY_SHARDS as usize],
}

pub struct DirectMutationShardGuard<'a> {
    writer: &'a DirectMutationWriter,
    shard: u32,
    ticket_offset: u64,
    ticket: u64,
    members: Vec<DirectDirectoryCatalogEntry>,
    gate: ServingGateSnapshot,
    _local_admission: std::sync::MutexGuard<'a, ()>,
    active: bool,
}

impl fmt::Debug for DirectMutationShardGuard<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("DirectMutationShardGuard")
            .field("lane_id", &self.writer.lease.lane_id)
            .field("shard", &self.shard)
            .field("ticket", &self.ticket)
            .field("members", &self.members.len())
            .field("active", &self.active)
            .finish()
    }
}

impl DirectMutationShardGuard<'_> {
    fn validate(&self, dentry: &DentryKey) -> Result<(), DirectMutationError> {
        let ticket = self
            .writer
            .mapping
            .load_u64(self.ticket_offset, Ordering::SeqCst)
            .map_err(|_| DirectMutationError::Malformed)?;
        if !self.active
            || dentry.parent != self.writer.lease.parent
            || self.shard != (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32
            || self.writer.validate_gate()? != self.gate
            || ticket != self.ticket
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(())
    }
}

impl Drop for DirectMutationShardGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            // Each lane is the sole writer of its own bakery words. The local
            // mutex prevents two threads in one process from impersonating
            // the same participant, so release is an ordinary aligned store,
            // never a cross-initiator compare-exchange or timeout steal.
            let _ = self
                .writer
                .mapping
                .store_u64(self.ticket_offset, 0, Ordering::SeqCst);
            self.active = false;
        }
    }
}

impl fmt::Debug for DirectMutationWriter {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("DirectMutationWriter")
            .field("lease", &self.lease)
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl DirectMutationWriter {
    pub fn apply_progress(&self) -> Result<(u64, u64), DirectMutationError> {
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = self
            .mapping
            .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied > visible || visible - applied > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok((visible, applied))
    }

    fn check_apply_credit(&self, visible: u64) -> Result<(), DirectMutationError> {
        let applied = self
            .mapping
            .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        validate_apply_credit(self.lane.lane_id, visible, applied)
    }

    fn advance_persisted_prefix(&self) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let mut next = self
            .next_persisted
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let mapped = self
            .mapping
            .load_u64(self.lane.persisted_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if mapped != *next || visible < *next || visible - *next > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let started = *next;
        while *next < visible {
            let slot = *next % self.lane.capacity();
            let record_offset =
                self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
            let record = DirectMutationRecord::decode_le(
                &self
                    .mapping
                    .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                    .map_err(|_| DirectMutationError::Malformed)?,
            )?;
            if record.sequence != *next || record.writer_state != DirectMutationWriterState::Sealed
            {
                return Err(DirectMutationError::InvalidTransition);
            }
            if matches!(
                record.body,
                DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                    writer_persisted: false,
                    ..
                })
            ) {
                let proof_offset = self.lane.proofs.offset + slot * DIRECT_WRITE_PROOF_BYTES as u64;
                let bytes = self
                    .mapping
                    .read(proof_offset, DIRECT_WRITE_PROOF_BYTES)
                    .map_err(|_| DirectMutationError::Malformed)?;
                // A zero or wrapped cell is simply not the proof for this
                // sequence. If the producer has named this sequence, every
                // other malformed field is a protocol failure.
                match read_u64(&bytes, 0) {
                    WRITE_PROOF_MAGIC => {
                        let proof = DirectWriteProofCell::decode_le(&bytes)?;
                        if proof.record_sequence != *next {
                            return Err(DirectMutationError::InvalidTransition);
                        }
                    }
                    WRITE_DISPOSITION_MAGIC => {
                        if DirectWriteDisposition::decode_le(&bytes, *next)?
                            == DirectWriteDisposition::WriterProofRequired
                        {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            *next = next.checked_add(1).ok_or(DirectMutationError::Capacity)?;
        }
        if *next != started {
            self.mapping
                .store_u64(self.lane.persisted_cursor_offset, *next, Ordering::Release)
                .map_err(|_| DirectMutationError::Malformed)?;
        }
        Ok(*next)
    }

    /// Publish one provider-completion proof, then advance only the contiguous
    /// prefix whose write deltas have exact proof cells. Later proofs may be
    /// installed early, but cannot skip an earlier missing sequence.
    pub fn publish_write_proof(
        &self,
        proof: DirectWriteProofCell,
    ) -> Result<u64, DirectMutationError> {
        proof.validate()?;
        self.validate_gate()?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if proof.record_sequence < retired
            || proof.record_sequence >= visible
            || visible - proof.record_sequence > self.lane.capacity()
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let slot = proof.record_sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != proof.record_sequence
            || !matches!(
                record.body,
                DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                    writer_persisted: false,
                    ..
                })
            )
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let proof_offset = self.lane.proofs.offset + slot * DIRECT_WRITE_PROOF_BYTES as u64;
        self.mapping
            .write(proof_offset, &proof.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.advance_persisted_prefix()
    }

    pub fn write_proof_supported(&self, record_sequence: u64) -> Result<bool, DirectMutationError> {
        self.validate_gate()?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if record_sequence < retired
            || record_sequence >= visible
            || visible - record_sequence > self.lane.capacity()
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let record_offset = self.lane.records.offset
            + (record_sequence % self.lane.capacity()) * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != record_sequence
            || record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != self.lease.lease_generation
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(matches!(
            record.body,
            DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                writer_persisted: false,
                ..
            })
        ))
    }

    /// Observe the authority-owned persistence disposition for one applied
    /// WriteDelta. `None` means A has not reached this sequence yet. The
    /// authority publishes the cell before its release-store to A, so an
    /// applied observation makes the disposition immutable and complete.
    pub fn write_disposition_at(
        &self,
        record_sequence: u64,
    ) -> Result<Option<DirectWriteDisposition>, DirectMutationError> {
        self.validate_gate()?;
        if record_sequence < self.lease.start_sequence {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let authority_completed = || {
            self.mapping
                .load_u64(self.lane.durable_cursor_offset, Ordering::Acquire)
                .map(|durable| durable > record_sequence)
                .map_err(|_| DirectMutationError::Malformed)
        };
        // Real D survives the retirement/reuse of this publication's cell.
        // An outstanding host receipt must not consult recycled record bytes.
        if authority_completed()? {
            return Ok(Some(DirectWriteDisposition::ProofNotRequired));
        }
        let disposition = (|| {
            let applied = self
                .mapping
                .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?;
            let visible = self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?;
            if applied > visible
                || record_sequence >= visible
                || visible - record_sequence > self.lane.capacity()
            {
                return Err(DirectMutationError::InvalidTransition);
            }
            if applied <= record_sequence {
                return Ok(None);
            }
            let record_offset = self.lane.records.offset
                + (record_sequence % self.lane.capacity()) * DIRECT_MUTATION_RECORD_BYTES as u64;
            let record = DirectMutationRecord::decode_le(
                &self
                    .mapping
                    .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                    .map_err(|_| DirectMutationError::Malformed)?,
            )?;
            if record.sequence != record_sequence
                || !matches!(
                    record.body,
                    DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                        writer_persisted: false,
                        ..
                    })
                )
            {
                return Err(DirectMutationError::InvalidTransition);
            }
            let proof_offset = self.lane.proofs.offset
                + (record_sequence % self.lane.capacity()) * DIRECT_WRITE_PROOF_BYTES as u64;
            let bytes = self
                .mapping
                .read(proof_offset, DIRECT_WRITE_PROOF_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?;
            Ok(Some(DirectWriteDisposition::decode_le(
                &bytes,
                record_sequence,
            )?))
        })();
        if authority_completed()? {
            return Ok(Some(DirectWriteDisposition::ProofNotRequired));
        }
        disposition
    }

    pub fn acknowledge_proof_not_required(
        &self,
        record_sequence: u64,
    ) -> Result<u64, DirectMutationError> {
        if self.write_disposition_at(record_sequence)?
            != Some(DirectWriteDisposition::ProofNotRequired)
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.advance_persisted_prefix()
    }

    pub const fn lease(&self) -> DirectMutationLease {
        self.lease
    }

    pub fn lease_is_catalog_member(&self) -> Result<bool, DirectMutationError> {
        self.validate_gate()?;
        Ok(self
            .catalog
            .lookup_all(self.lease.parent)?
            .iter()
            .any(|entry| {
                entry.lane_id == self.lease.lane_id
                    && entry.lease_generation == self.lease.lease_generation
                    && entry.directory_incarnation == self.lease.directory_incarnation
            }))
    }

    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        lease: DirectMutationLease,
    ) -> Result<Self, DirectMutationError> {
        let geometry = DirectMutationGeometry::new(layout)?;
        let lane = geometry.lane(lease.lane_id)?;
        if lease.region != lane.lane
            || lease.records != lane.records
            || lease.markers != lane.markers
            || lease.metadata != lane.metadata
            || lease.layouts != lane.layouts
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let gate = CxlServingGate::open(
            Arc::clone(&mapping),
            layout,
            lease.authority_id,
            lease.format_generation,
        )
        .map_err(|_| DirectMutationError::GateMismatch)?;
        lease.validate_runtime(
            gate.current()
                .map_err(|_| DirectMutationError::GateMismatch)?,
            lease.lane_id,
            lease.session_generation,
            lease.lane_generation,
        )?;
        let visible = mapping
            .load_u64(lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let durable = mapping
            .load_u64(lane.durable_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = mapping
            .load_u64(lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = mapping
            .load_u64(lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let persisted = mapping
            .load_u64(lane.persisted_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if visible != lease.start_sequence
            || retired > durable
            || durable > applied
            || applied > visible
            || persisted > visible
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(Self {
            catalog: DirectDirectoryCatalog::open(Arc::clone(&mapping), layout)?,
            mapping,
            gate,
            geometry,
            lease,
            lane,
            next_sequence: Mutex::new(visible),
            next_persisted: Mutex::new(persisted),
            shard_admission: std::array::from_fn(|_| Mutex::new(())),
        })
    }

    /// Acquire one name-shard admission with Lamport bakery words. Every
    /// participant writes only its own choosing/ticket pair and reads its
    /// peers through the platform's coherent shared-memory contract. This
    /// deliberately avoids requiring a cross-initiator compare-exchange.
    ///
    /// A bounded observation failure leaves the current owner untouched and
    /// fails closed. Neither timeout nor loss of the local mapping authorizes
    /// lock stealing, storage reuse, or authority takeover.
    pub fn lock_create<'a>(
        &'a self,
        dentry: &DentryKey,
    ) -> Result<DirectMutationShardGuard<'a>, DirectMutationError> {
        self.lock_create_observed(dentry, |_| {})
    }

    fn lock_create_observed<'a>(
        &'a self,
        dentry: &DentryKey,
        mut observed: impl FnMut(usize),
    ) -> Result<DirectMutationShardGuard<'a>, DirectMutationError> {
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if dentry.parent != self.lease.parent {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let gate = self.validate_gate()?;
        let members = self.catalog.lookup_all(dentry.parent)?;
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if members.is_empty()
            || !members.iter().any(|entry| {
                entry.lane_id == self.lease.lane_id
                    && entry.lease_generation == self.lease.lease_generation
                    && entry.directory_incarnation == self.lease.directory_incarnation
                    && entry.shard_mask & (1u64 << shard) != 0
            })
            || members.iter().any(|entry| {
                entry.parent != dentry.parent
                    || entry.authority_id != self.lease.authority_id
                    || entry.format_generation != self.lease.format_generation
                    || entry.directory_incarnation != self.lease.directory_incarnation
                    || entry.shard_mask & (1u64 << shard) == 0
            })
        {
            return Err(DirectMutationError::InvalidTransition);
        }

        // Lamport's participant identity is the mutation-lane id. Serialize
        // threads sharing that identity before publishing its choosing word.
        let local_admission = self.shard_admission[shard as usize]
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let choosing_offset = bakery_choosing_offset(self.lane, shard)?;
        let ticket_offset = bakery_ticket_offset(self.lane, shard)?;
        self.mapping
            .store_u64(choosing_offset, 1, Ordering::SeqCst)
            .map_err(|_| DirectMutationError::Malformed)?;

        let choose = (|| {
            let mut maximum = 0u64;
            for member in &members {
                let lane = self.geometry.lane(member.lane_id)?;
                maximum = maximum.max(
                    self.mapping
                        .load_u64(bakery_ticket_offset(lane, shard)?, Ordering::SeqCst)
                        .map_err(|_| DirectMutationError::Malformed)?,
                );
            }
            maximum
                .checked_add(1)
                .filter(|ticket| *ticket != 0)
                .ok_or(DirectMutationError::Capacity)
        })();
        let ticket = match choose {
            Ok(ticket) => ticket,
            Err(error) => {
                let _ = self.mapping.store_u64(choosing_offset, 0, Ordering::SeqCst);
                return Err(error);
            }
        };
        if let Err(error) = self
            .mapping
            .store_u64(ticket_offset, ticket, Ordering::SeqCst)
            .map_err(|_| DirectMutationError::Malformed)
        {
            let _ = self.mapping.store_u64(choosing_offset, 0, Ordering::SeqCst);
            return Err(error);
        }
        if self
            .mapping
            .store_u64(choosing_offset, 0, Ordering::SeqCst)
            .is_err()
        {
            let _ = self.mapping.store_u64(ticket_offset, 0, Ordering::SeqCst);
            return Err(DirectMutationError::Malformed);
        }

        let contention_started = Instant::now();
        let admission = (|| {
            let mut observations = 0usize;
            let mut quantum = 0usize;
            let mut checkpoint = || -> Result<(), DirectMutationError> {
                observations = observations.saturating_add(1);
                quantum += 1;
                observed(observations);
                if quantum == BAKERY_WAIT_QUANTUM {
                    quantum = 0;
                    if self.validate_gate()? != gate {
                        return Err(DirectMutationError::GateMismatch);
                    }
                    // No ticket withdrawal or timeout takeover. This waiter
                    // remains behind the same peer and ahead of later ones.
                    std::thread::yield_now();
                }
                Ok(())
            };
            for member in &members {
                if member.lane_id == self.lease.lane_id {
                    continue;
                }
                let lane = self.geometry.lane(member.lane_id)?;
                let peer_choosing = bakery_choosing_offset(lane, shard)?;
                let peer_ticket = bakery_ticket_offset(lane, shard)?;
                while self
                    .mapping
                    .load_u64(peer_choosing, Ordering::SeqCst)
                    .map_err(|_| DirectMutationError::Malformed)?
                    != 0
                {
                    checkpoint()?;
                    std::hint::spin_loop();
                }
                loop {
                    let peer = self
                        .mapping
                        .load_u64(peer_ticket, Ordering::SeqCst)
                        .map_err(|_| DirectMutationError::Malformed)?;
                    if peer == 0 || (ticket, self.lease.lane_id) < (peer, member.lane_id) {
                        break;
                    }
                    checkpoint()?;
                    std::hint::spin_loop();
                }
            }
            if self.validate_gate()? != gate {
                return Err(DirectMutationError::GateMismatch);
            }
            if self.catalog.lookup_all(dentry.parent)? != members {
                return Err(DirectMutationError::MembershipChanging);
            }
            Ok(observations)
        })();

        match admission {
            Ok(observations) => {
                if observations >= BAKERY_CONTENTION_REPORT_OBSERVATIONS {
                    log::info!(
                        "LEGOFS_DIRECT_MUTATION_CONTENTION_RESOLVED authority={} lane={} shard={} observations={} wait_ns={}",
                        self.lease.authority_id,
                        self.lease.lane_id,
                        shard,
                        observations,
                        u64::try_from(contention_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    );
                }
                Ok(DirectMutationShardGuard {
                    writer: self,
                    shard,
                    ticket_offset,
                    ticket,
                    members,
                    gate,
                    _local_admission: local_admission,
                    active: true,
                })
            }
            Err(error) => {
                let _ = self.mapping.store_u64(ticket_offset, 0, Ordering::SeqCst);
                Err(error)
            }
        }
    }

    pub fn prepare_create(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        txid: TxId,
        owner: u64,
        ofd_id: u64,
    ) -> Result<PreparedDirectCreate, DirectMutationError> {
        self.prepare_create_inner(guard, dentry, file, metadata, None, txid, owner, ofd_id)
    }

    /// Recreate a name whose latest jointly validated version is an applied
    /// tombstone from another producer lane. The shard guard serializes every
    /// conflicting writer; the predecessor sequence therefore orders this
    /// publication without scanning unrelated roots in every member lane.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_create_after_applied_tombstone(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        predecessor_logical_sequence: u64,
        txid: TxId,
        owner: u64,
        ofd_id: u64,
    ) -> Result<PreparedDirectCreate, DirectMutationError> {
        if predecessor_logical_sequence == 0 {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.prepare_create_inner(
            guard,
            dentry,
            file,
            metadata,
            Some(predecessor_logical_sequence),
            txid,
            owner,
            ofd_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_create_inner(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        predecessor_logical_sequence: Option<u64>,
        txid: TxId,
        owner: u64,
        ofd_id: u64,
    ) -> Result<PreparedDirectCreate, DirectMutationError> {
        if !std::ptr::eq(guard.writer, self) {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(dentry)?;
        self.validate_gate()?;
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        file.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        txid.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let inode_end = self
            .lease
            .inode_start
            .checked_add(u64::from(self.lease.inode_count))
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if dentry.parent != self.lease.parent
            || file.home_authority != self.lease.authority_id
            || file.home_generation != self.lease.inode_home_generation
            || file.local_ino < self.lease.inode_start
            || file.local_ino >= inode_end
            || metadata.size != 0
            || metadata.blocks != 0
            || metadata.nlink != 1
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if self.lease.shard_mask & (1u64 << shard) == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }

        let next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let capacity = self.lane.capacity();
        if *next != visible
            || visible < retired
            || visible
                .checked_sub(retired)
                .filter(|distance| *distance < capacity)
                .is_none()
        {
            return Err(DirectMutationError::Capacity);
        }
        self.check_apply_credit(visible)?;
        let sequence = *next;
        let slot = sequence % capacity;
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let dentry_offset = self.lane.metadata.offset + slot * 256;
        let inode_offset = dentry_offset + DIRECT_MUTATION_DENTRY_BYTES;
        let root_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, root_offset)?;
        if root_before.lease_generation != self.lease.lease_generation
            || chain_contains_key(
                &self.mapping,
                self.lane,
                root_before,
                dentry,
                self.lease.lease_generation,
            )?
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        // Root publication_sequence prevents root ABA; logical_sequence only
        // orders versions of a conflicting dentry across producer lanes. Keep
        // this lane's root monotonic and, for a cross-lane recreate, advance
        // beyond the jointly validated predecessor. No directory-wide clock
        // or scan of unrelated member roots is needed.
        let mut logical_sequence = root_before
            .logical_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        if let Some(predecessor) = predecessor_logical_sequence {
            logical_sequence = logical_sequence.max(
                predecessor
                    .checked_add(1)
                    .ok_or(DirectMutationError::Capacity)?,
            );
        }
        let txn_digest = direct_create_digest(dentry, file, txid, self.lease.lease_generation);
        let reference = TxnRef {
            authority: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            marker_offset: marker_offset - self.lane.markers.offset,
            txid,
            digest: txn_digest,
        };
        let body = DirectCreateBody::new(
            dentry,
            file,
            dentry_offset,
            inode_offset,
            reference,
            owner,
            ofd_id,
        )?;
        let record = DirectMutationRecord {
            sequence,
            writer_state: DirectMutationWriterState::Writing,
            txid,
            lease_generation: self.lease.lease_generation,
            body: DirectMutationBody::Create(body),
        };
        let encoded_record = record.encode_le()?;
        let inode = DirectInodeRecord {
            file_id: file,
            version: 1,
            metadata,
            file_version_ref: inode_offset + 64,
            layout_root: 0,
        };
        let dentry_cell = DirectMutationDentryCell {
            state: DirectMutationDentryState::Present,
            lease_generation: self.lease.lease_generation,
            parent: dentry.parent,
            child: file,
            key_digest: dentry_key_digest(dentry.parent, &dentry.name)
                .map_err(|_| DirectMutationError::InvalidBody)?,
            previous_offset: root_before.head_dentry_offset,
            record_offset,
            inode_offset,
            logical_sequence,
        };
        let encoded_dentry = dentry_cell.encode_le()?;
        let encoded_inode = inode
            .encode_le()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.mapping
            .write(record_offset, &encoded_record)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(dentry_offset, &encoded_dentry)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(inode_offset, &encoded_inode)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker {
            authority_id: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            lease_generation: self.lease.lease_generation,
            txid,
            record_sequence: sequence,
            record_offset,
            txn_digest,
            record_checksum: read_u64(&encoded_record, RECORD_CHECKSUM_OFFSET),
        };
        drop(next);
        Ok(PreparedDirectCreate {
            record_offset,
            marker_offset,
            dentry_offset,
            inode_offset,
            shard,
            root_offset,
            root_before,
            logical_sequence,
            record,
            marker,
        })
    }

    pub fn seal_create(
        &self,
        mut prepared: PreparedDirectCreate,
    ) -> Result<SealedDirectCreate, DirectMutationError> {
        self.validate_gate()?;
        let current = self
            .mapping
            .read(prepared.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&current)? != prepared.record
            || prepared.record.writer_state != DirectMutationWriterState::Writing
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        prepared.record.writer_state = DirectMutationWriterState::Sealed;
        let encoded = prepared.record.encode_le()?;
        prepared.marker.record_checksum = read_u64(&encoded, RECORD_CHECKSUM_OFFSET);
        let encoded_marker = prepared.marker.encode_le()?;
        self.mapping
            .write(prepared.record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(prepared.marker_offset, &encoded_marker)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(SealedDirectCreate(prepared))
    }

    pub fn publish_create_visible(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        sealed: SealedDirectCreate,
    ) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let sealed = sealed.0;
        let dentry = match &sealed.record.body {
            DirectMutationBody::Create(body) => body.dentry_key()?,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        if !std::ptr::eq(guard.writer, self) {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(&dentry)?;
        if sealed.record.writer_state != DirectMutationWriterState::Sealed {
            return Err(DirectMutationError::InvalidTransition);
        }
        let record_bytes = self
            .mapping
            .read(sealed.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker_bytes = self
            .mapping
            .read(sealed.marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&record_bytes)? != sealed.record
            || DirectMutationMarker::decode_le(&marker_bytes)? != sealed.marker
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let next_root = DirectDirectoryShardRoot {
            publication_sequence: 0,
            head_dentry_offset: sealed.dentry_offset,
            entry_count: sealed
                .root_before
                .entry_count
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?,
            logical_sequence: sealed.logical_sequence,
            lease_generation: self.lease.lease_generation,
            head_record_sequence: sealed.record.sequence,
        };
        publish_shard_root(
            &self.mapping,
            sealed.root_offset,
            sealed.root_before,
            next_root,
        )?;
        let expected_visible = sealed
            .record
            .sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if *next != sealed.record.sequence
            || self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != sealed.record.sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.visible_cursor_offset,
                expected_visible,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = expected_visible;
        guard.validate(&dentry)?;
        Ok(expected_visible)
    }

    /// Prepare a command-free unlink of the current entry in this producer
    /// lane. This variant extends a same-lane overlay entry.
    pub fn prepare_unlink(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        txid: TxId,
        owner: u64,
    ) -> Result<PreparedDirectUnlink, DirectMutationError> {
        self.prepare_unlink_inner(guard, dentry, file, None, txid, owner)
    }

    /// Prepare a tombstone for an entry proven to reside only in the
    /// immutable authority base. The caller must hold the directory-shard
    /// guard while jointly proving overlay absence and reading/revalidating
    /// the base root. Generic authority mutations close catalog membership
    /// and wait for this same guard, so that proof remains valid through
    /// publication without adding an SQE.
    pub fn prepare_unlink_from_base(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        txid: TxId,
        owner: u64,
    ) -> Result<PreparedDirectUnlink, DirectMutationError> {
        self.prepare_unlink_inner(guard, dentry, file, Some((metadata, None)), txid, owner)
    }

    /// Prepare a tombstone for the latest entry already applied from another
    /// direct producer. The caller obtains `source_logical_sequence` from a
    /// jointly revalidated directory lookup. Holding the same shard guard
    /// makes the new version later than the observed source and prevents a
    /// conflicting publisher from crossing the proof.
    pub fn prepare_unlink_from_applied_overlay(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        source_logical_sequence: u64,
        txid: TxId,
        owner: u64,
    ) -> Result<PreparedDirectUnlink, DirectMutationError> {
        if source_logical_sequence == 0 {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.prepare_unlink_inner(
            guard,
            dentry,
            file,
            Some((metadata, Some(source_logical_sequence))),
            txid,
            owner,
        )
    }

    fn prepare_unlink_inner(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        external_current: Option<(DirectStatMetadata, Option<u64>)>,
        txid: TxId,
        owner: u64,
    ) -> Result<PreparedDirectUnlink, DirectMutationError> {
        if !std::ptr::eq(guard.writer, self) {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(dentry)?;
        self.validate_gate()?;
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        file.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        txid.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if owner == 0
            || dentry.parent != self.lease.parent
            || file.home_authority != self.lease.authority_id
            || file.home_generation != self.lease.inode_home_generation
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        let catalog = guard
            .members
            .iter()
            .copied()
            .find(|entry| {
                entry.lane_id == self.lease.lane_id
                    && entry.lease_generation == self.lease.lease_generation
            })
            .ok_or(DirectMutationError::InvalidTransition)?;

        let next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let capacity = self.lane.capacity();
        if *next != visible
            || visible < retired
            || visible
                .checked_sub(retired)
                .filter(|distance| *distance < capacity)
                .is_none()
        {
            return Err(DirectMutationError::Capacity);
        }
        self.check_apply_credit(visible)?;
        let root_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, root_offset)?;
        let mut logical_sequence = root_before
            .logical_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        if let Some((_, Some(source_logical_sequence))) = external_current {
            logical_sequence = logical_sequence.max(
                source_logical_sequence
                    .checked_add(1)
                    .ok_or(DirectMutationError::Capacity)?,
            );
        }
        let resolution = load_chain_hit(
            &self.mapping,
            self.lane,
            root_before,
            dentry,
            catalog.into(),
        )?;
        let local_logical_sequence = match &resolution {
            DirectChainResolution::Present(hit) => hit.logical_sequence,
            DirectChainResolution::Tombstone {
                logical_sequence, ..
            } => *logical_sequence,
            DirectChainResolution::Absent => 0,
        };
        let mut tombstone_inode = match (resolution, external_current) {
            (DirectChainResolution::Present(hit), None)
                if hit.file == file
                    && hit.inode.metadata.nlink == 1
                    && hit.inode.metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32 =>
            {
                hit.inode
            }
            (DirectChainResolution::Absent, Some((metadata, None)))
                if metadata.nlink == 1
                    && metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32 =>
            {
                // The tombstone inode is a validation after-image, not a new
                // FileVersion publication. Its version/layout fields are
                // therefore local proof-carrier values; the authority still
                // compares the captured FileId with the current base entry
                // before applying the removal.
                DirectInodeRecord {
                    file_id: file,
                    version: 1,
                    metadata,
                    file_version_ref: 1,
                    layout_root: 0,
                }
            }
            (_, Some((metadata, Some(source_logical_sequence))))
                if metadata.nlink == 1
                    && metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32
                    && local_logical_sequence < source_logical_sequence
                    && logical_sequence > source_logical_sequence =>
            {
                DirectInodeRecord {
                    file_id: file,
                    version: 1,
                    metadata,
                    file_version_ref: 1,
                    layout_root: 0,
                }
            }
            _ => return Err(DirectMutationError::InvalidTransition),
        };
        if root_before.entry_count >= capacity {
            return Err(DirectMutationError::InvalidTransition);
        }

        let sequence = *next;
        let slot = sequence % capacity;
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let dentry_offset = self.lane.metadata.offset + slot * 256;
        let inode_offset = dentry_offset + DIRECT_MUTATION_DENTRY_BYTES;
        let txn_digest =
            direct_unlink_digest(dentry, file, owner, txid, self.lease.lease_generation);
        let reference = TxnRef {
            authority: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            marker_offset: marker_offset - self.lane.markers.offset,
            txid,
            digest: txn_digest,
        };
        let body =
            DirectUnlinkBody::new(dentry, file, dentry_offset, inode_offset, reference, owner)?;
        let record = DirectMutationRecord {
            sequence,
            writer_state: DirectMutationWriterState::Writing,
            txid,
            lease_generation: self.lease.lease_generation,
            body: DirectMutationBody::Unlink(body),
        };
        let encoded_record = record.encode_le()?;
        let dentry_cell = DirectMutationDentryCell {
            state: DirectMutationDentryState::Tombstone,
            lease_generation: self.lease.lease_generation,
            parent: dentry.parent,
            child: file,
            key_digest: dentry_key_digest(dentry.parent, &dentry.name)
                .map_err(|_| DirectMutationError::InvalidBody)?,
            previous_offset: root_before.head_dentry_offset,
            record_offset,
            inode_offset,
            logical_sequence,
        };
        self.mapping
            .write(record_offset, &encoded_record)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(dentry_offset, &dentry_cell.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        tombstone_inode.file_version_ref = inode_offset + 64;
        self.mapping
            .write(
                inode_offset,
                &tombstone_inode
                    .encode_le()
                    .map_err(|_| DirectMutationError::InvalidBody)?,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker {
            authority_id: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            lease_generation: self.lease.lease_generation,
            txid,
            record_sequence: sequence,
            record_offset,
            txn_digest,
            record_checksum: read_u64(&encoded_record, RECORD_CHECKSUM_OFFSET),
        };
        drop(next);
        Ok(PreparedDirectUnlink {
            record_offset,
            marker_offset,
            dentry_offset,
            inode_offset,
            shard,
            root_offset,
            root_before,
            logical_sequence,
            record,
            marker,
        })
    }

    pub fn seal_unlink(
        &self,
        mut prepared: PreparedDirectUnlink,
    ) -> Result<SealedDirectUnlink, DirectMutationError> {
        self.validate_gate()?;
        let current = self
            .mapping
            .read(prepared.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&current)? != prepared.record
            || prepared.record.writer_state != DirectMutationWriterState::Writing
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        prepared.record.writer_state = DirectMutationWriterState::Sealed;
        let encoded = prepared.record.encode_le()?;
        prepared.marker.record_checksum = read_u64(&encoded, RECORD_CHECKSUM_OFFSET);
        self.mapping
            .write(prepared.record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(prepared.marker_offset, &prepared.marker.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(SealedDirectUnlink(prepared))
    }

    pub fn publish_unlink_visible(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        sealed: SealedDirectUnlink,
    ) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let sealed = sealed.0;
        let dentry = match &sealed.record.body {
            DirectMutationBody::Unlink(body) => body.dentry_key()?,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        if !std::ptr::eq(guard.writer, self) || guard.shard != sealed.shard {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(&dentry)?;
        let record_bytes = self
            .mapping
            .read(sealed.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker_bytes = self
            .mapping
            .read(sealed.marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        let dentry_cell = DirectMutationDentryCell::decode_le(
            &self
                .mapping
                .read(sealed.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if DirectMutationRecord::decode_le(&record_bytes)? != sealed.record
            || DirectMutationMarker::decode_le(&marker_bytes)? != sealed.marker
            || dentry_cell.state != DirectMutationDentryState::Tombstone
            || dentry_cell.record_offset != sealed.record_offset
            || dentry_cell.inode_offset != sealed.inode_offset
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let next_root = DirectDirectoryShardRoot {
            publication_sequence: 0,
            head_dentry_offset: sealed.dentry_offset,
            entry_count: sealed
                .root_before
                .entry_count
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?,
            logical_sequence: sealed.logical_sequence,
            lease_generation: self.lease.lease_generation,
            head_record_sequence: sealed.record.sequence,
        };
        publish_shard_root(
            &self.mapping,
            sealed.root_offset,
            sealed.root_before,
            next_root,
        )?;
        let expected_visible = sealed
            .record
            .sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if *next != sealed.record.sequence
            || self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != sealed.record.sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.visible_cursor_offset,
                expected_visible,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = expected_visible;
        guard.validate(&dentry)?;
        Ok(expected_visible)
    }

    /// Observe the authority-owned apply cursor for one already-published
    /// record. This is a coherence handoff, not durability evidence: a
    /// writer may use it to prove that the authority no longer needs to read
    /// the writer-owned record cachelines before executing a host-local
    /// persistence fence for the record's immutable payload.
    pub fn publication_applied(&self, sequence: u64) -> Result<bool, DirectMutationError> {
        let gate_before = self.validate_gate()?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = self
            .mapping
            .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence >= visible || applied > visible {
            return Err(DirectMutationError::InvalidTransition);
        }
        let gate_after = self.validate_gate()?;
        if gate_after != gate_before {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(applied > sequence)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_file_version_and_release(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        metadata: DirectStatMetadata,
        version: u64,
        txid: TxId,
        owner: u64,
        ofd_id: u64,
        ofd_token: [u8; 32],
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        zero_initialized: bool,
        writer_persisted: bool,
    ) -> Result<PreparedDirectFileVersion, DirectMutationError> {
        if !std::ptr::eq(guard.writer, self) {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(dentry)?;
        self.validate_gate()?;
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        file.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        txid.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if dentry.parent != self.lease.parent
            || file.home_authority != self.lease.authority_id
            || metadata.size == 0
            || metadata.size > u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
            || metadata.blocks != metadata.size.saturating_add(511) / 512
            || grant.lease.owner != owner
            || grant.data_length != LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
            || file_range.start != 0
            || file_range.length != grant.data_length
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        let catalog = guard
            .members
            .iter()
            .copied()
            .find(|entry| {
                entry.lane_id == self.lease.lane_id
                    && entry.lease_generation == self.lease.lease_generation
            })
            .ok_or(DirectMutationError::InvalidTransition)?;

        let next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let capacity = self.lane.capacity();
        if *next != visible
            || visible < retired
            || visible
                .checked_sub(retired)
                .filter(|distance| *distance < capacity)
                .is_none()
        {
            return Err(DirectMutationError::Capacity);
        }
        self.check_apply_credit(visible)?;
        let root_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, root_offset)?;
        let current = match load_chain_hit(
            &self.mapping,
            self.lane,
            root_before,
            dentry,
            catalog.into(),
        )? {
            DirectChainResolution::Present(hit) => hit,
            DirectChainResolution::Tombstone { .. } | DirectChainResolution::Absent => {
                return Err(DirectMutationError::InvalidTransition);
            }
        };
        if current.file != file
            || current.inode.version.checked_add(1) != Some(version)
            || root_before.entry_count >= capacity
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let logical_sequence = root_before
            .logical_sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;

        let sequence = *next;
        let slot = sequence % capacity;
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let dentry_offset = self.lane.metadata.offset + slot * 256;
        let inode_offset = dentry_offset + DIRECT_MUTATION_DENTRY_BYTES;
        let layout_offset = self.lane.layouts.offset + slot * DIRECT_FILE_LAYOUT_ENTRY_BYTES;
        let txn_digest = direct_file_version_digest(
            dentry,
            file,
            version,
            metadata.size,
            grant.lease,
            txid,
            self.lease.lease_generation,
        );
        let reference = TxnRef {
            authority: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            marker_offset: marker_offset - self.lane.markers.offset,
            txid,
            digest: txn_digest,
        };
        let body = DirectFileVersionBody {
            file,
            parent: dentry.parent,
            key_digest: dentry_key_digest(dentry.parent, &dentry.name)
                .map_err(|_| DirectMutationError::InvalidBody)?,
            version,
            size: metadata.size,
            blocks: metadata.blocks,
            mtime: metadata.mtime,
            ctime: metadata.ctime,
            layout_root: layout_offset,
            dentry_offset,
            inode_offset,
            layout_offset,
            marker: reference,
            owner,
            ofd_id,
            ofd_token,
            arena_lease: grant.lease,
            file_range,
            dirty_span,
            zero_initialized,
            writer_persisted,
        };
        body.validate()?;
        let record = DirectMutationRecord {
            sequence,
            writer_state: DirectMutationWriterState::Writing,
            txid,
            lease_generation: self.lease.lease_generation,
            body: DirectMutationBody::FileVersion(body),
        };
        let encoded_record = record.encode_le()?;
        let inode = DirectInodeRecord {
            file_id: file,
            version,
            metadata,
            file_version_ref: inode_offset + 64,
            layout_root: layout_offset,
        };
        let dentry_cell = DirectMutationDentryCell {
            state: DirectMutationDentryState::Present,
            lease_generation: self.lease.lease_generation,
            parent: dentry.parent,
            child: file,
            key_digest: body.key_digest,
            previous_offset: root_before.head_dentry_offset,
            record_offset,
            inode_offset,
            logical_sequence,
        };
        let layout = DirectFileLayoutEntry {
            segment_generation: self.lease.lease_generation,
            layout_generation: version,
            file_id: file,
            entry_index: 0,
            entry_count: 1,
            entry: LifecycleReadSnapshotEntry {
                range: file_range,
                extent_id: grant.lease.extent_id,
                extent_generation: grant.lease.extent_generation,
                layout_epoch: version,
                mapping_offset: grant.mapping_offset,
                mapping_length: grant.mapping_length,
                data_length: grant.data_length,
                data_offset: grant.data_offset,
                physical: grant.physical,
                checksum: 0,
                // Direct-mutation OFD epochs protect this unpublished runtime
                // generation. The authority installs its durable coherent
                // publication descriptor when the background drain closes D.
                publication: None,
            },
        };
        let encoded_dentry = dentry_cell.encode_le()?;
        let encoded_inode = inode
            .encode_le()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let encoded_layout = layout
            .encode_le()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.mapping
            .write(record_offset, &encoded_record)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(dentry_offset, &encoded_dentry)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(inode_offset, &encoded_inode)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(layout_offset, &encoded_layout)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker {
            authority_id: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            lease_generation: self.lease.lease_generation,
            txid,
            record_sequence: sequence,
            record_offset,
            txn_digest,
            record_checksum: read_u64(&encoded_record, RECORD_CHECKSUM_OFFSET),
        };
        drop(next);
        Ok(PreparedDirectFileVersion {
            record_offset,
            marker_offset,
            dentry_offset,
            inode_offset,
            layout_offset,
            shard,
            root_offset,
            root_before,
            logical_sequence,
            record,
            marker,
            layout,
        })
    }

    pub fn seal_file_version(
        &self,
        mut prepared: PreparedDirectFileVersion,
    ) -> Result<SealedDirectFileVersion, DirectMutationError> {
        self.validate_gate()?;
        let current = self
            .mapping
            .read(prepared.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&current)? != prepared.record
            || prepared.record.writer_state != DirectMutationWriterState::Writing
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        prepared.record.writer_state = DirectMutationWriterState::Sealed;
        let encoded = prepared.record.encode_le()?;
        prepared.marker.record_checksum = read_u64(&encoded, RECORD_CHECKSUM_OFFSET);
        self.mapping
            .write(prepared.record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(prepared.marker_offset, &prepared.marker.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(SealedDirectFileVersion(prepared))
    }

    pub fn publish_file_version_visible(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        sealed: SealedDirectFileVersion,
    ) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let sealed = sealed.0;
        let body = match sealed.record.body {
            DirectMutationBody::FileVersion(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        if !std::ptr::eq(guard.writer, self)
            || guard.shard != sealed.shard
            || body.dentry_offset != sealed.dentry_offset
            || body.inode_offset != sealed.inode_offset
            || body.layout_offset != sealed.layout_offset
            || body.parent != dentry.parent
            || body.key_digest
                != dentry_key_digest(dentry.parent, &dentry.name)
                    .map_err(|_| DirectMutationError::InvalidBody)?
        {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(dentry)?;
        let record_bytes = self
            .mapping
            .read(sealed.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker_bytes = self
            .mapping
            .read(sealed.marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        let layout_bytes = self
            .mapping
            .read(
                sealed.layout_offset,
                DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&record_bytes)? != sealed.record
            || DirectMutationMarker::decode_le(&marker_bytes)? != sealed.marker
            || DirectFileLayoutEntry::decode_le(&layout_bytes)
                .map_err(|_| DirectMutationError::InvalidBody)?
                != sealed.layout
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let next_root = DirectDirectoryShardRoot {
            publication_sequence: 0,
            head_dentry_offset: sealed.dentry_offset,
            entry_count: sealed
                .root_before
                .entry_count
                .checked_add(1)
                .ok_or(DirectMutationError::Capacity)?,
            logical_sequence: sealed.logical_sequence,
            lease_generation: self.lease.lease_generation,
            head_record_sequence: sealed.record.sequence,
        };
        publish_shard_root(
            &self.mapping,
            sealed.root_offset,
            sealed.root_before,
            next_root,
        )?;
        let expected_visible = sealed
            .record
            .sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if *next != sealed.record.sequence
            || self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != sealed.record.sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.visible_cursor_offset,
                expected_visible,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = expected_visible;
        guard.validate(dentry)?;
        if body.parent != dentry.parent {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(expected_visible)
    }

    pub fn prepare_writer_release(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        file: FileId,
        published_version: u64,
        txid: TxId,
        ofd_token: [u8; 32],
    ) -> Result<PreparedDirectWriterRelease, DirectMutationError> {
        if !std::ptr::eq(guard.writer, self) {
            return Err(DirectMutationError::Unauthorized);
        }
        guard.validate(dentry)?;
        self.validate_gate()?;
        file.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        txid.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if dentry.parent != self.lease.parent
            || file.home_authority != self.lease.authority_id
            || published_version != 1
            || ofd_token == [0; 32]
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        let catalog = guard
            .members
            .iter()
            .copied()
            .find(|entry| {
                entry.lane_id == self.lease.lane_id
                    && entry.lease_generation == self.lease.lease_generation
            })
            .ok_or(DirectMutationError::InvalidTransition)?;
        let root_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, root_offset)?;
        let current = match load_chain_hit(
            &self.mapping,
            self.lane,
            root_before,
            dentry,
            catalog.into(),
        )? {
            DirectChainResolution::Present(hit) => hit,
            DirectChainResolution::Tombstone { .. } | DirectChainResolution::Absent => {
                return Err(DirectMutationError::InvalidTransition);
            }
        };
        if current.file != file
            || current.inode.version != published_version
            || current.inode.metadata.size != 0
            || current.layout.is_some()
        {
            return Err(DirectMutationError::InvalidTransition);
        }

        let next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let capacity = self.lane.capacity();
        if *next != visible
            || visible < retired
            || visible
                .checked_sub(retired)
                .filter(|distance| *distance < capacity)
                .is_none()
        {
            return Err(DirectMutationError::Capacity);
        }
        self.check_apply_credit(visible)?;
        let sequence = *next;
        let slot = sequence % capacity;
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let txn_digest = direct_writer_release_digest(
            dentry,
            file,
            published_version,
            ofd_token,
            txid,
            self.lease.lease_generation,
        );
        let reference = TxnRef {
            authority: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            marker_offset: marker_offset - self.lane.markers.offset,
            txid,
            digest: txn_digest,
        };
        let body = DirectWriterReleaseBody {
            file,
            ofd_token,
            published_version,
            marker: reference,
        };
        body.validate()?;
        let record = DirectMutationRecord {
            sequence,
            writer_state: DirectMutationWriterState::Writing,
            txid,
            lease_generation: self.lease.lease_generation,
            body: DirectMutationBody::WriterRelease(body),
        };
        let encoded = record.encode_le()?;
        self.mapping
            .write(record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker {
            authority_id: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            lease_generation: self.lease.lease_generation,
            txid,
            record_sequence: sequence,
            record_offset,
            txn_digest,
            record_checksum: read_u64(&encoded, RECORD_CHECKSUM_OFFSET),
        };
        drop(next);
        Ok(PreparedDirectWriterRelease {
            record_offset,
            marker_offset,
            shard,
            root_offset,
            root_before,
            record,
            marker,
        })
    }

    pub fn seal_writer_release(
        &self,
        mut prepared: PreparedDirectWriterRelease,
    ) -> Result<SealedDirectWriterRelease, DirectMutationError> {
        self.validate_gate()?;
        let current = self
            .mapping
            .read(prepared.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&current)? != prepared.record
            || prepared.record.writer_state != DirectMutationWriterState::Writing
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        prepared.record.writer_state = DirectMutationWriterState::Sealed;
        let encoded = prepared.record.encode_le()?;
        prepared.marker.record_checksum = read_u64(&encoded, RECORD_CHECKSUM_OFFSET);
        self.mapping
            .write(prepared.record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(prepared.marker_offset, &prepared.marker.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(SealedDirectWriterRelease(prepared))
    }

    pub fn publish_writer_release_visible(
        &self,
        guard: &DirectMutationShardGuard<'_>,
        dentry: &DentryKey,
        sealed: SealedDirectWriterRelease,
    ) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let sealed = sealed.0;
        let body = match sealed.record.body {
            DirectMutationBody::WriterRelease(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        if !std::ptr::eq(guard.writer, self)
            || guard.shard != sealed.shard
            || load_shard_root(&self.mapping, sealed.root_offset)? != sealed.root_before
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        guard.validate(dentry)?;
        let record_bytes = self
            .mapping
            .read(sealed.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker_bytes = self
            .mapping
            .read(sealed.marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&record_bytes)? != sealed.record
            || DirectMutationMarker::decode_le(&marker_bytes)? != sealed.marker
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let expected_visible = sealed
            .record
            .sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if *next != sealed.record.sequence
            || self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != sealed.record.sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.visible_cursor_offset,
                expected_visible,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = expected_visible;
        guard.validate(dentry)?;
        if load_shard_root(&self.mapping, sealed.root_offset)? != sealed.root_before
            || body.marker.txid != sealed.record.txid
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(expected_visible)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_write_delta(
        &self,
        file: FileId,
        owner: u64,
        ofd_id: u64,
        ofd_token: [u8; 32],
        grant: LifecycleDirectGrant,
        file_range: LogicalRange,
        dirty_span: LifecycleDirtySpan,
        new_file_size: u64,
        zero_initialized: bool,
        writer_persisted: bool,
        txid: TxId,
    ) -> Result<PreparedDirectWriteDelta, DirectMutationError> {
        self.validate_gate()?;
        file.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        txid.validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if file.home_authority != self.lease.authority_id {
            return Err(DirectMutationError::InvalidBody);
        }
        let next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = self
            .mapping
            .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let capacity = self.lane.capacity();
        if *next != visible
            || visible < retired
            || visible
                .checked_sub(retired)
                .filter(|distance| *distance < capacity)
                .is_none()
        {
            return Err(DirectMutationError::Capacity);
        }
        self.check_apply_credit(visible)?;
        let sequence = *next;
        let slot = sequence % capacity;
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let txn_digest = direct_write_delta_digest(
            file,
            owner,
            ofd_id,
            ofd_token,
            grant.lease,
            file_range,
            dirty_span,
            new_file_size,
            zero_initialized,
            writer_persisted,
            txid,
            self.lease.lease_generation,
        );
        let reference = TxnRef {
            authority: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            marker_offset: marker_offset - self.lane.markers.offset,
            txid,
            digest: txn_digest,
        };
        let body = DirectWriteDeltaBody {
            file,
            owner,
            ofd_id,
            ofd_token,
            arena_lease: grant.lease,
            file_range,
            dirty_span,
            new_file_size,
            zero_initialized,
            writer_persisted,
            marker: reference,
        };
        body.validate()?;
        let record = DirectMutationRecord {
            sequence,
            writer_state: DirectMutationWriterState::Writing,
            txid,
            lease_generation: self.lease.lease_generation,
            body: DirectMutationBody::WriteDelta(body),
        };
        let encoded = record.encode_le()?;
        self.mapping
            .write(record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker {
            authority_id: self.lease.authority_id,
            format_generation: self.lease.format_generation,
            segment_generation: self.lease.lease_generation,
            lease_generation: self.lease.lease_generation,
            txid,
            record_sequence: sequence,
            record_offset,
            txn_digest,
            record_checksum: read_u64(&encoded, RECORD_CHECKSUM_OFFSET),
        };
        drop(next);
        Ok(PreparedDirectWriteDelta {
            record_offset,
            marker_offset,
            record,
            marker,
        })
    }

    pub fn seal_write_delta(
        &self,
        mut prepared: PreparedDirectWriteDelta,
    ) -> Result<SealedDirectWriteDelta, DirectMutationError> {
        self.validate_gate()?;
        let current = self
            .mapping
            .read(prepared.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&current)? != prepared.record
            || prepared.record.writer_state != DirectMutationWriterState::Writing
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        prepared.record.writer_state = DirectMutationWriterState::Sealed;
        let encoded = prepared.record.encode_le()?;
        prepared.marker.record_checksum = read_u64(&encoded, RECORD_CHECKSUM_OFFSET);
        self.mapping
            .write(prepared.record_offset, &encoded)
            .map_err(|_| DirectMutationError::Malformed)?;
        self.mapping
            .write(prepared.marker_offset, &prepared.marker.encode_le()?)
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(SealedDirectWriteDelta(prepared))
    }

    /// Publish one ordinary write input. The caller must still wait for the
    /// authority-owned applied cursor before reporting filesystem visibility.
    pub fn publish_write_delta_visible(
        &self,
        sealed: SealedDirectWriteDelta,
    ) -> Result<u64, DirectMutationError> {
        self.validate_gate()?;
        let sealed = sealed.0;
        let body = match sealed.record.body {
            DirectMutationBody::WriteDelta(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        let record_bytes = self
            .mapping
            .read(sealed.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker_bytes = self
            .mapping
            .read(sealed.marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        if DirectMutationRecord::decode_le(&record_bytes)? != sealed.record
            || DirectMutationMarker::decode_le(&marker_bytes)? != sealed.marker
            || body.marker.txid != sealed.record.txid
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let expected_visible = sealed
            .record
            .sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        let mut next = self
            .next_sequence
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if *next != sealed.record.sequence
            || self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?
                != sealed.record.sequence
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.visible_cursor_offset,
                expected_visible,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = expected_visible;
        drop(next);
        // Writer-before-visibility supplies its proof in the immutable body;
        // otherwise the contiguous proof cursor stops at this sequence.
        self.advance_persisted_prefix()?;
        Ok(expected_visible)
    }

    fn validate_gate(&self) -> Result<ServingGateSnapshot, DirectMutationError> {
        let gate = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        self.lease.validate_runtime(
            gate,
            self.lease.lane_id,
            self.lease.session_generation,
            self.lease.lane_generation,
        )?;
        Ok(gate)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectDirectoryLookupOutcome {
    Hit {
        /// Producer lane of the current name version. Mutations that append a
        /// tombstone may use this only after holding the same shard ticket.
        producer_lane_id: u32,
        producer_record_sequence: u64,
        /// Directory-wide order allocated while holding the cross-lane shard
        /// ticket. This, rather than a lane-local record sequence, orders
        /// competing producers of the same name.
        producer_logical_sequence: u64,
        file: FileId,
        inode: DirectInodeRecord,
        /// Present for a direct FileVersion publication. Empty direct creates
        /// have no payload layout until their last writer publishes one.
        layout: Option<DirectFileLayoutEntry>,
    },
    /// A validated overlay tombstone suppresses any older immutable-base
    /// entry.  It is not equivalent to an overlay miss.
    Tombstoned {
        producer_lane_id: u32,
        producer_record_sequence: u64,
        producer_logical_sequence: u64,
    },
    NotFound,
    /// Catalog admission is closed for a membership transition. Drop the
    /// reader admission before waiting; retirement may be waiting on it.
    MembershipChanging,
    Retry,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectDirectorySnapshotEntry {
    Present {
        dentry: DentryKey,
        file: FileId,
        inode: DirectInodeRecord,
        layout: Option<DirectFileLayoutEntry>,
    },
    Tombstone {
        dentry: DentryKey,
    },
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectDirectorySnapshot {
    pub directory_incarnation: u64,
    pub entries: Vec<DirectDirectorySnapshotEntry>,
}

pub struct DirectDirectoryReader {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    geometry: DirectMutationGeometry,
    gate: CxlServingGate,
    catalog: DirectDirectoryCatalog,
    authority_id: u32,
    format_generation: u32,
}

impl fmt::Debug for DirectDirectoryReader {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("DirectDirectoryReader")
            .field("layout", &self.layout)
            .field("authority_id", &self.authority_id)
            .field("format_generation", &self.format_generation)
            .finish_non_exhaustive()
    }
}

impl DirectDirectoryReader {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
    ) -> Result<Self, DirectMutationError> {
        let geometry = DirectMutationGeometry::new(layout)?;
        let gate = CxlServingGate::open(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
        )
        .map_err(|_| DirectMutationError::GateMismatch)?;
        let catalog = DirectDirectoryCatalog::open(Arc::clone(&mapping), layout)?;
        Ok(Self {
            mapping,
            layout,
            geometry,
            gate,
            catalog,
            authority_id,
            format_generation,
        })
    }

    pub fn lookup(
        &self,
        admission_lane: &crate::serving_transport::lane::ClientLane,
        parent: FileId,
        name: &[u8],
    ) -> Result<DirectDirectoryLookupOutcome, DirectMutationError> {
        let admission = admission_lane
            .enter_direct_metadata_read()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        self.lookup_admitted(&admission, parent, name)
    }

    /// Observe catalog admission only. This must not acquire a reader lane or
    /// follow producer roots: the closing authority may already have sampled
    /// that lane as inactive. An open catalog permits a fresh admitted lookup,
    /// whose normal validation still protects against another transition.
    pub fn membership_ready(&self, parent: FileId) -> Result<bool, DirectMutationError> {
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
        match self.catalog.lookup_all(parent) {
            Err(DirectMutationError::MembershipChanging) => Ok(false),
            Ok(_) => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// Resolve one overlay leaf beneath an admission entered before any base
    /// RootAnchor or overlay catalog load. This is the primitive used by the
    /// base+overlay joint reader.
    pub fn lookup_admitted(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        parent: FileId,
        name: &[u8],
    ) -> Result<DirectDirectoryLookupOutcome, DirectMutationError> {
        let key = DentryKey::new(parent, name).map_err(|_| DirectMutationError::InvalidBody)?;
        let retry = |stage: &'static str| {
            eprintln!(
                "legofs_direct_directory_retry stage={} parent={} name={:?}",
                stage,
                parent.local_ino,
                String::from_utf8_lossy(name)
            );
            DirectDirectoryLookupOutcome::Retry
        };
        let gate_before = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate_before.state != ServingGateState::Serving
            || gate_before.authority_id != self.authority_id
            || gate_before.format_generation != self.format_generation
            || gate_before.layout_digest != self.layout.layout_digest()
        {
            return Ok(retry("gate"));
        }
        let catalogs_before = match self.catalog.lookup_all(parent) {
            Err(DirectMutationError::MembershipChanging) => {
                return Ok(DirectDirectoryLookupOutcome::MembershipChanging);
            }
            result => result?,
        };
        let Some(first_catalog) = catalogs_before.first().copied() else {
            // Retirement can leave a stable base-only directory. No producer
            // is required to join again, so retrying cannot establish progress.
            // Prove overlay absence under the same admission; the joint reader
            // will still resolve and revalidate the authoritative base.
            let catalogs_after = match self.catalog.lookup_all(parent) {
                Err(DirectMutationError::MembershipChanging) => {
                    return Ok(DirectDirectoryLookupOutcome::MembershipChanging);
                }
                result => result?,
            };
            let gate_after = self
                .gate
                .current()
                .map_err(|_| DirectMutationError::GateMismatch)?;
            return Ok(if catalogs_after.is_empty() && gate_after == gate_before {
                DirectDirectoryLookupOutcome::NotFound
            } else {
                DirectDirectoryLookupOutcome::Retry
            });
        };
        let shard = (key.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        let mut roots_before = Vec::with_capacity(catalogs_before.len());
        let mut found: Option<(u32, DirectChainHit)> = None;
        let mut tombstone: Option<(u32, u64, u64, FileId, Vec<(u64, DirectMutationMarker)>)> = None;
        for (index, catalog) in catalogs_before.iter().copied().enumerate() {
            if catalog.authority_id != self.authority_id
                || catalog.format_generation != self.format_generation
                || catalog.parent != parent
                || catalog.directory_incarnation != first_catalog.directory_incarnation
                || catalogs_before[..index]
                    .iter()
                    .any(|earlier| earlier.lane_id == catalog.lane_id)
            {
                return Ok(retry("catalog-identity"));
            }
            admission
                .capture(catalog.grace_sequence)
                .map_err(|_| DirectMutationError::InvalidTransition)?;
            if catalog.shard_mask & (1u64 << shard) == 0 {
                continue;
            }
            let lane = self.geometry.lane(catalog.lane_id)?;
            if catalog.root_vector_offset != lane.lane.offset + 4096 {
                return Ok(retry("root-vector"));
            }
            let shard_offset = root_offset(lane, shard)?;
            let root = load_shard_root(&self.mapping, shard_offset)?;
            if root.lease_generation != catalog.lease_generation
                || root.entry_count > lane.capacity()
            {
                return Ok(retry("root-identity"));
            }
            match load_chain_hit(&self.mapping, lane, root, &key, catalog.into())? {
                DirectChainResolution::Present(hit) => match &found {
                    Some((_, current)) if current.logical_sequence > hit.logical_sequence => {}
                    Some((_, current)) if current.logical_sequence == hit.logical_sequence => {
                        return Ok(retry("conflicting-live-versions"));
                    }
                    _ => found = Some((catalog.lane_id, hit)),
                },
                DirectChainResolution::Tombstone {
                    record_sequence,
                    logical_sequence,
                    file,
                    markers,
                } => match &tombstone {
                    Some((_, _, current_logical, _, _)) if *current_logical > logical_sequence => {}
                    Some((_, _, current_logical, _, _)) if *current_logical == logical_sequence => {
                        return Ok(retry("conflicting-tombstone-versions"));
                    }
                    _ => {
                        tombstone = Some((
                            catalog.lane_id,
                            record_sequence,
                            logical_sequence,
                            file,
                            markers,
                        ));
                    }
                },
                DirectChainResolution::Absent => {}
            }
            roots_before.push((shard_offset, root));
        }

        for (offset, root) in &roots_before {
            if load_shard_root(&self.mapping, *offset)? != *root {
                return Ok(retry("root-after-walk"));
            }
        }
        let catalogs_after = match self.catalog.lookup_all(parent) {
            Err(DirectMutationError::MembershipChanging) => {
                return Ok(DirectDirectoryLookupOutcome::MembershipChanging);
            }
            result => result?,
        };
        let gate_after = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if catalogs_after != catalogs_before || gate_after != gate_before {
            return Ok(retry("catalog-or-gate-after"));
        }
        if found.is_some() || tombstone.is_some() {
            // Every returned overlay result participates in the same marker,
            // root, catalog and Gate revalidation pass.
            let markers_stable = found
                .iter()
                .flat_map(|(_, hit)| hit.markers.iter())
                .chain(
                    tombstone
                        .iter()
                        .flat_map(|(_, _, _, _, markers)| markers.iter()),
                )
                .all(|(marker_offset, marker_before)| {
                    DirectMutationMarker::decode_le(
                        &self
                            .mapping
                            .read(*marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                            .unwrap_or_default(),
                    )
                    .map(|marker_after| marker_after == *marker_before)
                    .unwrap_or(false)
                });
            let catalogs_final = match self.catalog.lookup_all(parent) {
                Err(DirectMutationError::MembershipChanging) => {
                    return Ok(DirectDirectoryLookupOutcome::MembershipChanging);
                }
                result => result?,
            };
            if !markers_stable
                || roots_before.iter().any(|(offset, root)| {
                    load_shard_root(&self.mapping, *offset)
                        .map(|observed| observed != *root)
                        .unwrap_or(true)
                })
                || catalogs_final != catalogs_before
                || self
                    .gate
                    .current()
                    .map_err(|_| DirectMutationError::GateMismatch)?
                    != gate_before
            {
                return Ok(retry("marker-root-catalog-or-gate-final"));
            }
        }
        match (found, tombstone) {
            (Some((producer_lane_id, hit)), None) => Ok(DirectDirectoryLookupOutcome::Hit {
                producer_lane_id,
                producer_record_sequence: hit.record_sequence,
                producer_logical_sequence: hit.logical_sequence,
                file: hit.file,
                inode: hit.inode,
                layout: hit.layout,
            }),
            (None, Some((producer_lane_id, producer_record_sequence, logical_sequence, _, _))) => {
                Ok(DirectDirectoryLookupOutcome::Tombstoned {
                    producer_lane_id,
                    producer_record_sequence,
                    producer_logical_sequence: logical_sequence,
                })
            }
            (None, None) => Ok(DirectDirectoryLookupOutcome::NotFound),
            (
                Some((producer_lane_id, hit)),
                Some((tombstone_lane_id, tombstone_record, tombstone_logical, _, _)),
            ) => match hit.logical_sequence.cmp(&tombstone_logical) {
                std::cmp::Ordering::Greater => Ok(DirectDirectoryLookupOutcome::Hit {
                    producer_lane_id,
                    producer_record_sequence: hit.record_sequence,
                    producer_logical_sequence: hit.logical_sequence,
                    file: hit.file,
                    inode: hit.inode,
                    layout: hit.layout,
                }),
                std::cmp::Ordering::Less => Ok(DirectDirectoryLookupOutcome::Tombstoned {
                    producer_lane_id: tombstone_lane_id,
                    producer_record_sequence: tombstone_record,
                    producer_logical_sequence: tombstone_logical,
                }),
                std::cmp::Ordering::Equal => Ok(DirectDirectoryLookupOutcome::Retry),
            },
        }
    }

    /// Read the complete direct namespace overlay for `parent` under an
    /// admission that was entered before the caller read its base namespace.
    /// `None` is the retry result: roots, markers, catalog membership and the
    /// serving Gate are one joint validation domain.
    pub fn snapshot_admitted(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        parent: FileId,
    ) -> Result<Option<DirectDirectorySnapshot>, DirectMutationError> {
        parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        let gate_before = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate_before.state != ServingGateState::Serving
            || gate_before.authority_id != self.authority_id
            || gate_before.format_generation != self.format_generation
            || gate_before.layout_digest != self.layout.layout_digest()
        {
            return Ok(None);
        }
        let catalogs_before = match self.catalog.lookup_all(parent) {
            Err(DirectMutationError::MembershipChanging) => return Ok(None),
            result => result?,
        };
        if catalogs_before.is_empty() {
            let catalogs_after = match self.catalog.lookup_all(parent) {
                Err(DirectMutationError::MembershipChanging) => return Ok(None),
                result => result?,
            };
            let gate_after = self
                .gate
                .current()
                .map_err(|_| DirectMutationError::GateMismatch)?;
            if catalogs_after == catalogs_before && gate_after == gate_before {
                return Ok(Some(DirectDirectorySnapshot {
                    directory_incarnation: 0,
                    entries: Vec::new(),
                }));
            }
            return Ok(None);
        }

        let directory_incarnation = catalogs_before[0].directory_incarnation;
        for (index, catalog) in catalogs_before.iter().copied().enumerate() {
            if catalog.authority_id != self.authority_id
                || catalog.format_generation != self.format_generation
                || catalog.parent != parent
                || catalog.directory_incarnation != directory_incarnation
                || catalogs_before[..index]
                    .iter()
                    .any(|earlier| earlier.lane_id == catalog.lane_id)
            {
                return Ok(None);
            }
            // Capture every grace before touching any producer root. This is
            // the membership-wide admission required by a directory scan.
            admission
                .capture(catalog.grace_sequence)
                .map_err(|_| DirectMutationError::InvalidTransition)?;
        }

        let mut roots_before: Vec<(u64, DirectDirectoryShardRoot)> = Vec::new();
        let mut keys: Vec<DentryKey> = Vec::new();
        let mut key_digests: Vec<[u8; 32]> = Vec::new();
        let mut markers: Vec<(u64, DirectMutationMarker)> = Vec::new();
        for catalog in catalogs_before.iter().copied() {
            let lane = self.geometry.lane(catalog.lane_id)?;
            if catalog.root_vector_offset != lane.lane.offset + 4096 {
                return Ok(None);
            }
            let identity = catalog.into();
            for shard in 0..DIRECT_DIRECTORY_SHARDS {
                if catalog.shard_mask & (1u64 << shard) == 0 {
                    continue;
                }
                let offset = root_offset(lane, shard)?;
                let root = load_shard_root(&self.mapping, offset)?;
                if root.lease_generation != catalog.lease_generation
                    || root.entry_count > lane.capacity()
                {
                    return Ok(None);
                }
                let scan =
                    scan_directory_chain(&self.mapping, lane, root, parent, shard, identity)?;
                for key in scan.keys {
                    if !keys.iter().any(|known: &DentryKey| known == &key) {
                        keys.push(key);
                    }
                }
                for marker in scan.markers {
                    if !markers.iter().any(|known| known.0 == marker.0) {
                        markers.push(marker);
                    }
                }
                for digest in scan.key_digests {
                    if !key_digests.iter().any(|known| *known == digest) {
                        key_digests.push(digest);
                    }
                }
                roots_before.push((offset, root));
            }
        }

        if key_digests.iter().any(|digest| {
            !keys.iter().any(|key| {
                dentry_key_digest(key.parent, &key.name)
                    .map(|observed| observed == *digest)
                    .unwrap_or(false)
            })
        }) {
            return Ok(None);
        }

        // A FileVersion node has no name payload. Every key digest seen in a
        // chain must therefore be recoverable from a Create/Unlink body.
        // load_chain_hit below performs the complete after-image validation.
        let mut selected: Vec<(DentryKey, u64, DirectChainResolution)> = Vec::new();
        for key in keys {
            let shard = (key.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
            let mut best: Option<(u64, DirectChainResolution)> = None;
            for catalog in catalogs_before.iter().copied() {
                if catalog.shard_mask & (1u64 << shard) == 0 {
                    continue;
                }
                let lane = self.geometry.lane(catalog.lane_id)?;
                let offset = root_offset(lane, shard)?;
                let root = roots_before
                    .iter()
                    .find(|(root_offset, _)| *root_offset == offset)
                    .map(|(_, root)| *root)
                    .ok_or(DirectMutationError::InvalidTransition)?;
                match load_chain_hit(&self.mapping, lane, root, &key, catalog.into())? {
                    DirectChainResolution::Absent => {}
                    resolution => {
                        let logical_sequence = match &resolution {
                            DirectChainResolution::Present(hit) => hit.logical_sequence,
                            DirectChainResolution::Tombstone {
                                logical_sequence, ..
                            } => *logical_sequence,
                            DirectChainResolution::Absent => unreachable!(),
                        };
                        for marker in match &resolution {
                            DirectChainResolution::Present(hit) => &hit.markers,
                            DirectChainResolution::Tombstone { markers, .. } => markers,
                            DirectChainResolution::Absent => unreachable!(),
                        } {
                            if !markers.iter().any(|known| known.0 == marker.0) {
                                markers.push(*marker);
                            }
                        }
                        match &best {
                            Some((current, _)) if *current > logical_sequence => {}
                            Some((current, _)) if *current == logical_sequence => return Ok(None),
                            _ => best = Some((logical_sequence, resolution)),
                        }
                    }
                }
            }
            if let Some((logical_sequence, resolution)) = best {
                selected.push((key, logical_sequence, resolution));
            }
        }

        let roots_stable = roots_before.iter().all(|(offset, root)| {
            load_shard_root(&self.mapping, *offset)
                .map(|observed| observed == *root)
                .unwrap_or(false)
        });
        let markers_stable = markers.iter().all(|(offset, before)| {
            self.mapping
                .read(*offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .ok()
                .and_then(|bytes| DirectMutationMarker::decode_le(&bytes).ok())
                .map(|after| after == *before)
                .unwrap_or(false)
        });
        let catalogs_after = match self.catalog.lookup_all(parent) {
            Err(DirectMutationError::MembershipChanging) => return Ok(None),
            result => result?,
        };
        let gate_after = self
            .gate
            .current()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if !roots_stable
            || !markers_stable
            || catalogs_after != catalogs_before
            || gate_after != gate_before
        {
            return Ok(None);
        }

        selected.sort_by(|left, right| left.0.name.cmp(&right.0.name));
        let entries = selected
            .into_iter()
            .map(|(dentry, _, resolution)| match resolution {
                DirectChainResolution::Present(hit) => DirectDirectorySnapshotEntry::Present {
                    dentry,
                    file: hit.file,
                    inode: hit.inode,
                    layout: hit.layout,
                },
                DirectChainResolution::Tombstone { .. } => {
                    DirectDirectorySnapshotEntry::Tombstone { dentry }
                }
                DirectChainResolution::Absent => unreachable!(),
            })
            .collect();
        Ok(Some(DirectDirectorySnapshot {
            directory_incarnation,
            entries,
        }))
    }

    /// `applied > sequence` is an authority-owned proof that a producer's
    /// visible after-image has entered the authority state machine. It is not
    /// a durability proof and is intentionally sufficient for a later
    /// V-before-D namespace tombstone; physical reuse still waits for D.
    pub fn publication_applied(
        &self,
        producer_lane_id: u32,
        producer_record_sequence: u64,
    ) -> Result<bool, DirectMutationError> {
        let lane = self.geometry.lane(producer_lane_id)?;
        let visible = self
            .mapping
            .load_u64(lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = self
            .mapping
            .load_u64(lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied > visible || visible.saturating_sub(applied) > lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(applied > producer_record_sequence)
    }

    /// Return the producer's authority-owned visibility and apply cursors.
    /// A writer that has exhausted V-A credit may wait for A to advance;
    /// elapsed time and the durability cursor do not grant more credit.
    pub fn lane_apply_progress(
        &self,
        producer_lane_id: u32,
    ) -> Result<(u64, u64), DirectMutationError> {
        let lane = self.geometry.lane(producer_lane_id)?;
        let visible = self
            .mapping
            .load_u64(lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = self
            .mapping
            .load_u64(lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied > visible || visible.saturating_sub(applied) > lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok((visible, applied))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityVisibleCreate {
    pub sequence: u64,
    pub dentry: DentryKey,
    pub file: FileId,
    pub metadata: DirectStatMetadata,
    pub owner: u64,
    pub ofd_id: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityVisibleUnlink {
    pub sequence: u64,
    pub dentry: DentryKey,
    pub body: DirectUnlinkBody,
}

/// Complete client-published small-file generation after the authority has
/// independently revalidated its record, marker, namespace root, inode, and
/// layout.  The authority may hand `body.lifecycle_item()` to the existing
/// lifecycle group-commit path; it must not trust a record obtained only from
/// `next_visible()` for that transition.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityVisibleFileVersion {
    pub sequence: u64,
    pub dentry: DentryKey,
    pub body: DirectFileVersionBody,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AuthorityVisibleWriterRelease {
    pub sequence: u64,
    pub dentry: DentryKey,
    pub body: DirectWriterReleaseBody,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct AuthorityVisibleWriteDelta {
    pub sequence: u64,
    pub body: DirectWriteDeltaBody,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationCursorSnapshot {
    pub visible: u64,
    pub applied: u64,
    pub durable: u64,
    pub retired: u64,
}

impl DirectMutationCursorSnapshot {
    pub const fn is_dependency_closed(self) -> bool {
        self.visible == self.applied && self.applied == self.durable && self.durable >= self.retired
    }
}

pub struct AuthorityMutationReader {
    mapping: Arc<FabricRegionMapping>,
    lane: DirectMutationLaneGeometry,
    next_durable: Mutex<u64>,
    next_applied: Mutex<u64>,
}

impl AuthorityMutationReader {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        lane_id: u32,
    ) -> Result<Self, DirectMutationError> {
        let lane = DirectMutationGeometry::new(layout)?.lane(lane_id)?;
        let durable = mapping
            .load_u64(lane.durable_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let retired = mapping
            .load_u64(lane.retired_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let applied = mapping
            .load_u64(lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let visible = mapping
            .load_u64(lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let persisted = mapping
            .load_u64(lane.persisted_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if retired > durable || durable > applied || applied > visible || persisted > visible {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(Self {
            mapping,
            lane,
            next_durable: Mutex::new(durable),
            next_applied: Mutex::new(applied),
        })
    }

    pub fn next_visible(&self) -> Result<Option<DirectMutationRecord>, DirectMutationError> {
        let next = self
            .next_durable
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if visible < *next || visible - *next > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        if visible == *next {
            return Ok(None);
        }
        let offset = self.lane.records.offset
            + (*next % self.lane.capacity()) * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != *next || record.writer_state != DirectMutationWriterState::Sealed {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(Some(record))
    }

    pub fn persisted_cursor(&self) -> Result<u64, DirectMutationError> {
        let persisted = self
            .mapping
            .load_u64(self.lane.persisted_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if persisted > visible || visible - persisted > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(persisted)
    }

    /// Publish the authority's exact persistence owner before advancing A.
    /// The producer may replace this cell with its proof only after observing
    /// A and only for `WriterProofRequired`.
    pub fn publish_write_disposition(
        &self,
        sequence: u64,
        disposition: DirectWriteDisposition,
    ) -> Result<(), DirectMutationError> {
        let applied = self
            .mapping
            .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied > sequence || sequence >= visible || visible - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let record_offset = self.lane.records.offset
            + (sequence % self.lane.capacity()) * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != sequence
            || !matches!(
                record.body,
                DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                    writer_persisted: false,
                    ..
                })
            )
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let proof_offset = self.lane.proofs.offset
            + (sequence % self.lane.capacity()) * DIRECT_WRITE_PROOF_BYTES as u64;
        self.mapping
            .write(proof_offset, &disposition.encode_le(sequence))
            .map_err(|_| DirectMutationError::Malformed)
    }

    /// Read one exact proof only after the producer's release-published
    /// contiguous cursor covers it. A proof cell alone has no authority.
    pub fn write_proof_at(
        &self,
        sequence: u64,
    ) -> Result<Option<DirectWriteProofCell>, DirectMutationError> {
        let persisted = self.persisted_cursor()?;
        if sequence >= persisted {
            return Ok(None);
        }
        if persisted - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != sequence
            || !matches!(
                record.body,
                DirectMutationBody::WriteDelta(DirectWriteDeltaBody {
                    writer_persisted: false,
                    ..
                })
            )
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let proof_offset = self.lane.proofs.offset + slot * DIRECT_WRITE_PROOF_BYTES as u64;
        let proof = DirectWriteProofCell::decode_le(
            &self
                .mapping
                .read(proof_offset, DIRECT_WRITE_PROOF_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if proof.record_sequence != sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(Some(proof))
    }

    pub fn cursor_snapshot(&self) -> Result<DirectMutationCursorSnapshot, DirectMutationError> {
        let snapshot = DirectMutationCursorSnapshot {
            visible: self
                .mapping
                .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?,
            applied: self
                .mapping
                .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?,
            durable: self
                .mapping
                .load_u64(self.lane.durable_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?,
            retired: self
                .mapping
                .load_u64(self.lane.retired_cursor_offset, Ordering::Acquire)
                .map_err(|_| DirectMutationError::Malformed)?,
        };
        if snapshot.retired > snapshot.durable
            || snapshot.durable > snapshot.applied
            || snapshot.applied > snapshot.visible
            || snapshot.visible - snapshot.retired > self.lane.capacity()
        {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_CURSOR_INVALID lane={} visible={} applied={} durable={} retired={} capacity={}",
                self.lane.lane_id,
                snapshot.visible,
                snapshot.applied,
                snapshot.durable,
                snapshot.retired,
                self.lane.capacity()
            );
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(snapshot)
    }

    pub fn retire_dependency_closed_prefix(&self) -> Result<u64, DirectMutationError> {
        let snapshot = self.cursor_snapshot()?;
        if !snapshot.is_dependency_closed() {
            return Err(DirectMutationError::InvalidTransition);
        }
        self.mapping
            .store_u64(
                self.lane.retired_cursor_offset,
                snapshot.durable,
                Ordering::Release,
            )
            .map_err(|_| DirectMutationError::Malformed)?;
        Ok(snapshot.durable)
    }

    /// Read the sealed record at an authority-selected apply sequence.  This
    /// validates only the lane envelope and is therefore suitable for kind
    /// dispatch, not for applying the client after-image.  Call the matching
    /// `visible_*_at` resolver before changing authority state.
    pub fn visible_record_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
    ) -> Result<Option<DirectMutationRecord>, DirectMutationError> {
        lease.validate()?;
        if lease.lane_id != self.lane.lane_id
            || lease.region != self.lane.lane
            || lease.records != self.lane.records
            || lease.markers != self.lane.markers
            || lease.metadata != self.lane.metadata
            || lease.layouts != self.lane.layouts
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence >= visible {
            return Ok(None);
        }
        if visible - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let offset = self.lane.records.offset
            + (sequence % self.lane.capacity()) * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record = DirectMutationRecord::decode_le(
            &self
                .mapping
                .read(offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if record.sequence != sequence
            || record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != lease.lease_generation
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        Ok(Some(record))
    }

    /// Resolve one already-visible create into the complete immutable
    /// after-image consumed by the authority. This repeats all linked-object
    /// checks instead of trusting the client-owned record alone.
    pub fn visible_create_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
    ) -> Result<Option<AuthorityVisibleCreate>, DirectMutationError> {
        lease.validate()?;
        if lease.lane_id != self.lane.lane_id
            || lease.region != self.lane.lane
            || lease.records != self.lane.records
            || lease.markers != self.lane.markers
            || lease.metadata != self.lane.metadata
            || lease.layouts != self.lane.layouts
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence >= visible {
            return Ok(None);
        }
        if visible - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record_bytes = self
            .mapping
            .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let record = DirectMutationRecord::decode_le(&record_bytes)?;
        if record.sequence != sequence
            || record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != lease.lease_generation
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let body = match &record.body {
            DirectMutationBody::Create(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        let dentry = body.dentry_key()?;
        let inode_end = lease
            .inode_start
            .checked_add(u64::from(lease.inode_count))
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if dentry.parent != lease.parent
            || body.file.home_authority != lease.authority_id
            || body.file.home_generation != lease.inode_home_generation
            || body.file.local_ino < lease.inode_start
            || body.file.local_ino >= inode_end
            || !lease
                .metadata
                .contains(body.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES)
            || !lease
                .metadata
                .contains(body.inode_offset, DIRECT_METADATA_INODE_BYTES)
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let expected_marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        let marker_offset = self
            .lane
            .markers
            .offset
            .checked_add(body.marker.marker_offset)
            .ok_or(DirectMutationError::InvalidRange)?;
        if marker_offset != expected_marker_offset
            || !lease
                .markers
                .contains(marker_offset, DIRECT_MUTATION_MARKER_BYTES)
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let marker = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if marker.authority_id != lease.authority_id
            || marker.format_generation != lease.format_generation
            || marker.segment_generation != lease.lease_generation
            || marker.lease_generation != lease.lease_generation
            || marker.txid != record.txid
            || marker.record_sequence != sequence
            || marker.record_offset != record_offset
            || marker.txn_digest != body.marker.digest
            || marker.record_checksum != read_u64(&record_bytes, RECORD_CHECKSUM_OFFSET)
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let dentry_cell = DirectMutationDentryCell::decode_le(
            &self
                .mapping
                .read(body.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if dentry_cell.state != DirectMutationDentryState::Present
            || dentry_cell.lease_generation != lease.lease_generation
            || dentry_cell.parent != dentry.parent
            || dentry_cell.child != body.file
            || dentry_cell.key_digest
                != dentry_key_digest(dentry.parent, &dentry.name)
                    .map_err(|_| DirectMutationError::InvalidBody)?
            || dentry_cell.record_offset != record_offset
            || dentry_cell.inode_offset != body.inode_offset
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let inode = DirectInodeRecord::decode_le(
            &self
                .mapping
                .read(body.inode_offset, DIRECT_METADATA_INODE_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
            body.inode_offset,
        )
        .map_err(|_| DirectMutationError::InvalidBody)?;
        if inode.file_id != body.file || inode.version != 1 || inode.metadata.nlink != 1 {
            return Err(DirectMutationError::InvalidBody);
        }

        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if lease.shard_mask & (1u64 << shard) == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let shard_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, shard_offset)?;
        if root_before.lease_generation != lease.lease_generation
            || root_before.head_record_sequence < sequence
            || !chain_contains_dentry_offset(
                &self.mapping,
                self.lane,
                root_before,
                body.dentry_offset,
                lease.lease_generation,
            )?
        {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_WITNESS_FAILED stage=create-root lane={} sequence={} root={:?}",
                lease.lane_id, sequence, root_before
            );
            return Err(DirectMutationError::InvalidTransition);
        }
        if load_shard_root(&self.mapping, shard_offset)? != root_before {
            return Err(DirectMutationError::SnapshotChanging);
        }
        Ok(Some(AuthorityVisibleCreate {
            sequence,
            dentry,
            file: body.file,
            metadata: inode.metadata,
            owner: body.owner,
            ofd_id: body.ofd_id,
        }))
    }

    /// Resolve one visible tombstone into the exact name and FileId consumed
    /// by the authority. The tombstone need not remain the newest name state
    /// (a later same-lane recreate may already be visible), but its immutable
    /// cell must remain reachable from the captured root and its marker must
    /// remain stable across revalidation. Membership is deliberately not
    /// reread here: the authority coordinator calls this resolver while
    /// holding an `ActiveDirectoryLease`, and conflict barriers intentionally
    /// publish the directory catalog generation as odd before draining their
    /// captured lanes. Treating that authority-owned odd generation as a
    /// failed client lookup would make the barrier unable to drain the prefix
    /// it just froze.
    pub fn visible_unlink_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
    ) -> Result<Option<AuthorityVisibleUnlink>, DirectMutationError> {
        let Some(record) = self.visible_record_at(lease, sequence)? else {
            return Ok(None);
        };
        let body = match record.body {
            DirectMutationBody::Unlink(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        let dentry = body.dentry_key()?;
        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        if dentry.parent != lease.parent
            || body.file.home_authority != lease.authority_id
            || body.file.home_generation != lease.inode_home_generation
            || body.marker.marker_offset != marker_offset - self.lane.markers.offset
            || body.marker.digest
                != direct_unlink_digest(
                    &dentry,
                    body.file,
                    body.owner,
                    record.txid,
                    lease.lease_generation,
                )
            || !lease
                .metadata
                .contains(body.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES)
            || !lease
                .metadata
                .contains(body.inode_offset, DIRECT_METADATA_INODE_BYTES)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let record_bytes = self
            .mapping
            .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let marker = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if marker.authority_id != lease.authority_id
            || marker.format_generation != lease.format_generation
            || marker.segment_generation != lease.lease_generation
            || marker.lease_generation != lease.lease_generation
            || marker.txid != record.txid
            || marker.record_sequence != sequence
            || marker.record_offset != record_offset
            || marker.txn_digest != body.marker.digest
            || marker.record_checksum != read_u64(&record_bytes, RECORD_CHECKSUM_OFFSET)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &self
                .mapping
                .read(body.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        let inode = DirectInodeRecord::decode_le(
            &self
                .mapping
                .read(body.inode_offset, DIRECT_METADATA_INODE_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
            body.inode_offset,
        )
        .map_err(|_| DirectMutationError::InvalidBody)?;
        if cell.state != DirectMutationDentryState::Tombstone
            || cell.lease_generation != lease.lease_generation
            || cell.parent != dentry.parent
            || cell.child != body.file
            || cell.key_digest
                != dentry_key_digest(dentry.parent, &dentry.name)
                    .map_err(|_| DirectMutationError::InvalidBody)?
            || cell.record_offset != record_offset
            || cell.inode_offset != body.inode_offset
            || inode.file_id != body.file
            || inode.metadata.nlink != 1
            || inode.metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if lease.shard_mask & (1u64 << shard) == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let shard_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, shard_offset)?;
        if root_before.lease_generation != lease.lease_generation
            || root_before.head_record_sequence < sequence
            || !chain_contains_dentry_offset(
                &self.mapping,
                self.lane,
                root_before,
                body.dentry_offset,
                lease.lease_generation,
            )?
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let marker_after = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if marker_after != marker {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_WITNESS_FAILED stage=unlink-revalidation lane={} sequence={} marker_stable={}",
                lease.lane_id,
                sequence,
                marker_after == marker
            );
            return Err(DirectMutationError::InvalidTransition);
        }
        if load_shard_root(&self.mapping, shard_offset)? != root_before {
            return Err(DirectMutationError::SnapshotChanging);
        }
        Ok(Some(AuthorityVisibleUnlink {
            sequence,
            dentry,
            body,
        }))
    }

    /// Resolve a visible FileVersion while its shard root, current marker and
    /// original-create marker remain stable. The authority coordinator owns
    /// the lease and any conflict barrier; client-side catalog admission and
    /// revalidation remain the responsibility of `DirectDirectoryReader`.
    /// The expected dentry comes from the already-applied Create record, which
    /// prevents substitution of a same-digest or unrelated name.
    pub fn visible_file_version_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
        expected_dentry: &DentryKey,
    ) -> Result<Option<AuthorityVisibleFileVersion>, DirectMutationError> {
        lease.validate()?;
        expected_dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if lease.lane_id != self.lane.lane_id
            || lease.region != self.lane.lane
            || lease.records != self.lane.records
            || lease.markers != self.lane.markers
            || lease.metadata != self.lane.metadata
            || lease.layouts != self.lane.layouts
            || expected_dentry.parent != lease.parent
        {
            return Err(DirectMutationError::InvalidRange);
        }

        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence >= visible {
            return Ok(None);
        }
        if visible - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record_bytes = self
            .mapping
            .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let record = DirectMutationRecord::decode_le(&record_bytes)?;
        if record.sequence != sequence
            || record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != lease.lease_generation
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let body = match record.body {
            DirectMutationBody::FileVersion(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        let expected_digest = dentry_key_digest(expected_dentry.parent, &expected_dentry.name)
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let inode_end = lease
            .inode_start
            .checked_add(u64::from(lease.inode_count))
            .ok_or(DirectMutationError::InvalidIdentity)?;
        if body.parent != expected_dentry.parent
            || body.key_digest != expected_digest
            || body.file.home_authority != lease.authority_id
            || body.file.home_generation != lease.inode_home_generation
            || body.file.local_ino < lease.inode_start
            || body.file.local_ino >= inode_end
            || body.ofd_token != direct_ofd_token(lease, body.file, body.owner, body.ofd_id)?
            || !lease
                .metadata
                .contains(body.dentry_offset, DIRECT_MUTATION_DENTRY_BYTES)
            || !lease
                .metadata
                .contains(body.inode_offset, DIRECT_METADATA_INODE_BYTES)
            || !lease
                .layouts
                .contains(body.layout_offset, DIRECT_FILE_LAYOUT_ENTRY_BYTES)
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let shard = (expected_dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if lease.shard_mask & (1u64 << shard) == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let shard_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, shard_offset)?;
        let hit = load_historical_chain_hit(
            &self.mapping,
            self.lane,
            root_before,
            expected_dentry,
            lease.into(),
            body.file,
            body.version,
        )?;
        if hit.record_sequence != sequence
            || root_before.head_record_sequence < sequence
            || hit.file != body.file
            || hit.inode.version != body.version
            || hit.inode.metadata.size != body.size
            || hit.inode.metadata.blocks != body.blocks
            || hit.inode.metadata.mtime != body.mtime
            || hit.inode.metadata.ctime != body.ctime
            || hit.layout.map(|layout| layout.entry.extent_id) != Some(body.arena_lease.extent_id)
            || hit.layout.map(|layout| layout.entry.extent_generation)
                != Some(body.arena_lease.extent_generation)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let markers_stable = hit.markers.iter().all(|(marker_offset, marker_before)| {
            DirectMutationMarker::decode_le(
                &self
                    .mapping
                    .read(*marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                    .unwrap_or_default(),
            )
            .map(|marker_after| marker_after == *marker_before)
            .unwrap_or(false)
        });
        if !markers_stable {
            eprintln!(
                "LEGOFS_DIRECT_MUTATION_WITNESS_FAILED stage=file-version-revalidation lane={} sequence={} markers_stable={}",
                lease.lane_id, sequence, markers_stable
            );
            return Err(DirectMutationError::InvalidTransition);
        }
        if load_shard_root(&self.mapping, shard_offset)? != root_before {
            return Err(DirectMutationError::SnapshotChanging);
        }
        Ok(Some(AuthorityVisibleFileVersion {
            sequence,
            dentry: expected_dentry.clone(),
            body,
        }))
    }

    pub fn visible_write_delta_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
    ) -> Result<Option<AuthorityVisibleWriteDelta>, DirectMutationError> {
        lease.validate()?;
        if lease.lane_id != self.lane.lane_id || lease.records != self.lane.records {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let visible = self
            .mapping
            .load_u64(self.lane.visible_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if sequence >= visible {
            return Ok(None);
        }
        if visible - sequence > self.lane.capacity() {
            return Err(DirectMutationError::InvalidTransition);
        }
        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let record_bytes = self
            .mapping
            .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let record = DirectMutationRecord::decode_le(&record_bytes)?;
        if record.sequence != sequence
            || record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != lease.lease_generation
        {
            return Err(DirectMutationError::InvalidTransition);
        }
        let body = match record.body {
            DirectMutationBody::WriteDelta(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        if body.file.home_authority != lease.authority_id
            || body.marker.digest
                != direct_write_delta_digest(
                    body.file,
                    body.owner,
                    body.ofd_id,
                    body.ofd_token,
                    body.arena_lease,
                    body.file_range,
                    body.dirty_span,
                    body.new_file_size,
                    body.zero_initialized,
                    body.writer_persisted,
                    record.txid,
                    lease.lease_generation,
                )
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let marker_offset = self
            .lane
            .markers
            .offset
            .checked_add(body.marker.marker_offset)
            .ok_or(DirectMutationError::InvalidRange)?;
        let expected_marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        if marker_offset != expected_marker_offset
            || !lease
                .markers
                .contains(marker_offset, DIRECT_MUTATION_MARKER_BYTES)
        {
            return Err(DirectMutationError::InvalidRange);
        }
        let marker = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if marker.authority_id != lease.authority_id
            || marker.format_generation != lease.format_generation
            || marker.segment_generation != lease.lease_generation
            || marker.lease_generation != lease.lease_generation
            || marker.txid != record.txid
            || marker.record_sequence != sequence
            || marker.record_offset != record_offset
            || marker.txn_digest != body.marker.digest
            || marker.record_checksum != read_u64(&record_bytes, RECORD_CHECKSUM_OFFSET)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(Some(AuthorityVisibleWriteDelta { sequence, body }))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn visible_writer_release_at(
        &self,
        lease: DirectMutationLease,
        sequence: u64,
        expected_dentry: &DentryKey,
        expected_file: FileId,
        expected_owner: u64,
        expected_ofd_id: u64,
        expected_version: u64,
    ) -> Result<Option<AuthorityVisibleWriterRelease>, DirectMutationError> {
        let Some(record) = self.visible_record_at(lease, sequence)? else {
            return Ok(None);
        };
        expected_dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if expected_dentry.parent != lease.parent {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let body = match record.body {
            DirectMutationBody::WriterRelease(body) => body,
            _ => return Err(DirectMutationError::InvalidBody),
        };
        let expected_token =
            direct_ofd_token(lease, expected_file, expected_owner, expected_ofd_id)?;
        let expected_digest = direct_writer_release_digest(
            expected_dentry,
            expected_file,
            expected_version,
            expected_token,
            record.txid,
            lease.lease_generation,
        );
        if body.file != expected_file
            || body.ofd_token != expected_token
            || body.published_version != expected_version
            || body.marker.digest != expected_digest
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let slot = sequence % self.lane.capacity();
        let record_offset = self.lane.records.offset + slot * DIRECT_MUTATION_RECORD_BYTES as u64;
        let marker_offset = self.lane.markers.offset + slot * DIRECT_MUTATION_MARKER_BYTES;
        if body.marker.marker_offset != marker_offset - self.lane.markers.offset {
            return Err(DirectMutationError::InvalidRange);
        }
        let record_bytes = self
            .mapping
            .read(record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let release_marker = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if release_marker.authority_id != lease.authority_id
            || release_marker.format_generation != lease.format_generation
            || release_marker.segment_generation != lease.lease_generation
            || release_marker.lease_generation != lease.lease_generation
            || release_marker.txid != record.txid
            || release_marker.record_sequence != sequence
            || release_marker.record_offset != record_offset
            || release_marker.txn_digest != body.marker.digest
            || release_marker.record_checksum != read_u64(&record_bytes, RECORD_CHECKSUM_OFFSET)
        {
            return Err(DirectMutationError::InvalidBody);
        }

        let shard = (expected_dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        if lease.shard_mask & (1u64 << shard) == 0 {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let shard_offset = root_offset(self.lane, shard)?;
        let root_before = load_shard_root(&self.mapping, shard_offset)?;
        let hit = load_historical_chain_hit(
            &self.mapping,
            self.lane,
            root_before,
            expected_dentry,
            lease.into(),
            expected_file,
            expected_version,
        )?;
        if hit.file != expected_file
            || hit.inode.version != expected_version
            || hit.inode.metadata.size != 0
            || hit.layout.is_some()
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let namespace_markers_stable = hit.markers.iter().all(|(marker_offset, marker_before)| {
            DirectMutationMarker::decode_le(
                &self
                    .mapping
                    .read(*marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                    .unwrap_or_default(),
            )
            .map(|marker_after| marker_after == *marker_before)
            .unwrap_or(false)
        });
        let release_marker_after = DirectMutationMarker::decode_le(
            &self
                .mapping
                .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if !namespace_markers_stable || release_marker_after != release_marker {
            return Err(DirectMutationError::InvalidTransition);
        }
        if load_shard_root(&self.mapping, shard_offset)? != root_before {
            return Err(DirectMutationError::SnapshotChanging);
        }
        Ok(Some(AuthorityVisibleWriterRelease {
            sequence,
            dentry: expected_dentry.clone(),
            body,
        }))
    }

    pub fn mark_durable(&self, sequence: u64) -> Result<u64, DirectMutationError> {
        let mut next = self
            .next_durable
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if sequence != *next {
            return Err(DirectMutationError::InvalidTransition);
        }
        let applied = self
            .mapping
            .load_u64(self.lane.applied_cursor_offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if applied <= sequence {
            return Err(DirectMutationError::InvalidTransition);
        }
        let advanced = sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        self.mapping
            .store_u64(self.lane.durable_cursor_offset, advanced, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = advanced;
        Ok(advanced)
    }

    /// Publish that all authority-side reads and volatile state changes for
    /// this record completed. Applied is intentionally independent of D.
    pub fn mark_applied(&self, sequence: u64) -> Result<u64, DirectMutationError> {
        let mut next = self
            .next_applied
            .lock()
            .map_err(|_| DirectMutationError::InvalidTransition)?;
        if sequence != *next {
            return Err(DirectMutationError::InvalidTransition);
        }
        let advanced = sequence
            .checked_add(1)
            .ok_or(DirectMutationError::Capacity)?;
        self.mapping
            .store_u64(self.lane.applied_cursor_offset, advanced, Ordering::Release)
            .map_err(|_| DirectMutationError::Malformed)?;
        *next = advanced;
        Ok(advanced)
    }
}

/// Runtime authority for exactly one lane and directory-local shard set.
///
/// Serving incarnation is intentionally present because a lease belongs to a
/// runtime Gate universe. It remains absent from persistent `TxnRef` identity.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationLease {
    pub authority_id: u32,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub gate_publication_generation: u64,
    pub serving_incarnation: u64,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub lane_id: u32,
    pub parent: FileId,
    pub directory_incarnation: u64,
    pub lease_generation: u64,
    pub shard_mask: u64,
    pub region: DirectMutationRange,
    pub records: DirectMutationRange,
    pub markers: DirectMutationRange,
    pub metadata: DirectMutationRange,
    pub layouts: DirectMutationRange,
    pub inode_start: u64,
    pub inode_count: u32,
    pub inode_home_generation: u32,
    pub start_sequence: u64,
}

impl DirectMutationLease {
    pub fn validate(self) -> Result<(), DirectMutationError> {
        self.parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        if self.format_generation == 0
            || self.layout_digest == 0
            || self.gate_publication_generation == 0
            || self.serving_incarnation == 0
            || self.session_generation == 0
            || self.lane_generation == 0
            || self.directory_incarnation == 0
            || self.lease_generation == 0
            || self.shard_mask == 0
            || self.inode_start == 0
            || self.inode_count == 0
            || self.inode_home_generation == 0
            || self.parent.home_authority != self.authority_id
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        self.inode_start
            .checked_add(u64::from(self.inode_count))
            .ok_or(DirectMutationError::InvalidIdentity)?;

        self.region.validate(64)?;
        self.records.validate(DIRECT_MUTATION_RECORD_BYTES as u64)?;
        self.markers.validate(TXN_MARKER_BYTES)?;
        self.metadata.validate(128)?;
        self.layouts.validate(256)?;
        let ranges = [self.records, self.markers, self.metadata, self.layouts];
        for range in ranges {
            if !self.region.contains(range.offset, range.length) {
                return Err(DirectMutationError::InvalidRange);
            }
        }
        for left in 0..ranges.len() {
            for right in left + 1..ranges.len() {
                if ranges[left].overlaps(ranges[right])? {
                    return Err(DirectMutationError::OverlappingRange);
                }
            }
        }
        Ok(())
    }

    pub fn validate_runtime(
        self,
        gate: ServingGateSnapshot,
        lane_id: u32,
        session_generation: u64,
        lane_generation: u64,
    ) -> Result<(), DirectMutationError> {
        self.validate()?;
        gate.validate()
            .map_err(|_| DirectMutationError::GateMismatch)?;
        if gate.state != ServingGateState::Serving
            || gate.authority_id != self.authority_id
            || gate.format_generation != self.format_generation
            || gate.layout_digest != self.layout_digest
            || gate.publication_generation != self.gate_publication_generation
            || gate.serving_incarnation != self.serving_incarnation
            || lane_id != self.lane_id
            || session_generation != self.session_generation
            || lane_generation != self.lane_generation
        {
            return Err(DirectMutationError::GateMismatch);
        }
        Ok(())
    }

    pub fn encode_le(self) -> Result<[u8; DIRECT_MUTATION_LEASE_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_MUTATION_LEASE_BYTES];
        bytes[0..4].copy_from_slice(&LEASE_MAGIC.to_le_bytes());
        bytes[4..6].copy_from_slice(&LEASE_VERSION.to_le_bytes());
        put_u32(&mut bytes, 8, self.authority_id);
        put_u32(&mut bytes, 12, self.format_generation);
        put_u64(&mut bytes, 16, self.layout_digest);
        put_u64(&mut bytes, 24, self.gate_publication_generation);
        put_u64(&mut bytes, 32, self.serving_incarnation);
        put_u64(&mut bytes, 40, self.session_generation);
        put_u64(&mut bytes, 48, self.lane_generation);
        put_u32(&mut bytes, 56, self.lane_id);
        encode_file_id(self.parent, &mut bytes[64..80]);
        put_u64(&mut bytes, 80, self.directory_incarnation);
        put_u64(&mut bytes, 88, self.lease_generation);
        put_u64(&mut bytes, 96, self.shard_mask);
        encode_range(self.region, &mut bytes[104..120]);
        encode_range(self.records, &mut bytes[120..136]);
        encode_range(self.markers, &mut bytes[136..152]);
        encode_range(self.metadata, &mut bytes[152..168]);
        encode_range(self.layouts, &mut bytes[168..184]);
        put_u64(&mut bytes, 184, self.inode_start);
        put_u32(&mut bytes, 192, self.inode_count);
        put_u32(&mut bytes, 196, self.inode_home_generation);
        put_u64(&mut bytes, 200, self.start_sequence);
        let digest: [u8; 32] = Sha256::digest(&bytes[..LEASE_DIGEST_OFFSET]).into();
        bytes[LEASE_DIGEST_OFFSET..LEASE_CHECKSUM_OFFSET].copy_from_slice(&digest);
        let checksum = fabric_checksum(&bytes[..LEASE_CHECKSUM_OFFSET]);
        put_u64(&mut bytes, LEASE_CHECKSUM_OFFSET, checksum);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_MUTATION_LEASE_BYTES
            || read_u32(bytes, 0) != LEASE_MAGIC
            || read_u16(bytes, 4) != LEASE_VERSION
            || bytes[6..8].iter().any(|byte| *byte != 0)
            || bytes[60..64].iter().any(|byte| *byte != 0)
            || bytes[208..LEASE_DIGEST_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
            || Sha256::digest(&bytes[..LEASE_DIGEST_OFFSET]).as_slice()
                != &bytes[LEASE_DIGEST_OFFSET..LEASE_CHECKSUM_OFFSET]
            || read_u64(bytes, LEASE_CHECKSUM_OFFSET)
                != fabric_checksum(&bytes[..LEASE_CHECKSUM_OFFSET])
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            authority_id: read_u32(bytes, 8),
            format_generation: read_u32(bytes, 12),
            layout_digest: read_u64(bytes, 16),
            gate_publication_generation: read_u64(bytes, 24),
            serving_incarnation: read_u64(bytes, 32),
            session_generation: read_u64(bytes, 40),
            lane_generation: read_u64(bytes, 48),
            lane_id: read_u32(bytes, 56),
            parent: decode_file_id(&bytes[64..80]),
            directory_incarnation: read_u64(bytes, 80),
            lease_generation: read_u64(bytes, 88),
            shard_mask: read_u64(bytes, 96),
            region: decode_range(&bytes[104..120]),
            records: decode_range(&bytes[120..136]),
            markers: decode_range(&bytes[136..152]),
            metadata: decode_range(&bytes[152..168]),
            layouts: decode_range(&bytes[168..184]),
            inode_start: read_u64(bytes, 184),
            inode_count: read_u32(bytes, 192),
            inode_home_generation: read_u32(bytes, 196),
            start_sequence: read_u64(bytes, 200),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum DirectMutationWriterState {
    Writing = 1,
    Sealed = 2,
}

impl DirectMutationWriterState {
    fn decode(value: u8) -> Result<Self, DirectMutationError> {
        match value {
            1 => Ok(Self::Writing),
            2 => Ok(Self::Sealed),
            _ => Err(DirectMutationError::Malformed),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum DirectMutationKind {
    Create = 1,
    FileVersion = 2,
    WriterRelease = 3,
    Unlink = 4,
    WriteDelta = 5,
}

impl DirectMutationKind {
    fn decode(value: u8) -> Result<Self, DirectMutationError> {
        match value {
            1 => Ok(Self::Create),
            2 => Ok(Self::FileVersion),
            3 => Ok(Self::WriterRelease),
            4 => Ok(Self::Unlink),
            5 => Ok(Self::WriteDelta),
            _ => Err(DirectMutationError::Malformed),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectCreateBody {
    pub parent: FileId,
    pub file: FileId,
    pub name_digest: u64,
    pub name_len: u16,
    pub name: [u8; MAX_DENTRY_NAME_BYTES],
    pub dentry_offset: u64,
    pub inode_offset: u64,
    pub marker: TxnRef,
    pub owner: u64,
    pub ofd_id: u64,
}

impl DirectCreateBody {
    pub fn new(
        dentry: &DentryKey,
        file: FileId,
        dentry_offset: u64,
        inode_offset: u64,
        marker: TxnRef,
        owner: u64,
        ofd_id: u64,
    ) -> Result<Self, DirectMutationError> {
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let mut name = [0u8; MAX_DENTRY_NAME_BYTES];
        name[..dentry.name.len()].copy_from_slice(&dentry.name);
        let result = Self {
            parent: dentry.parent,
            file,
            name_digest: dentry.name_digest,
            name_len: dentry.name.len() as u16,
            name,
            dentry_offset,
            inode_offset,
            marker,
            owner,
            ofd_id,
        };
        result.validate()?;
        Ok(result)
    }

    pub fn dentry_key(&self) -> Result<DentryKey, DirectMutationError> {
        let name_len = usize::from(self.name_len);
        if name_len > self.name.len() {
            return Err(DirectMutationError::InvalidBody);
        }
        let result = DentryKey {
            parent: self.parent,
            name_digest: self.name_digest,
            name: self.name[..name_len].to_vec(),
        };
        result
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        Ok(result)
    }

    fn validate(&self) -> Result<(), DirectMutationError> {
        self.file
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.marker
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let key = self.dentry_key()?;
        if self.file.home_authority != key.parent.home_authority
            || self.marker.authority != key.parent.home_authority
            || self.dentry_offset == 0
            || self.dentry_offset % 128 != 0
            || self.inode_offset == 0
            || self.inode_offset % 128 != 0
            || self.owner == 0
            || self.ofd_id == 0
            || self.name[usize::from(self.name_len)..]
                .iter()
                .any(|byte| *byte != 0)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    fn encode(&self) -> Result<[u8; DIRECT_CREATE_BODY_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_CREATE_BODY_BYTES];
        encode_file_id(self.parent, &mut bytes[0..16]);
        encode_file_id(self.file, &mut bytes[16..32]);
        put_u64(&mut bytes, 32, self.name_digest);
        put_u16(&mut bytes, 40, self.name_len);
        bytes[48..303].copy_from_slice(&self.name);
        put_u64(&mut bytes, 304, self.dentry_offset);
        put_u64(&mut bytes, 312, self.inode_offset);
        encode_txn_ref(self.marker, &mut bytes[320..392]);
        put_u64(&mut bytes, 392, self.owner);
        put_u64(&mut bytes, 400, self.ofd_id);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_CREATE_BODY_BYTES
            || bytes[42..48].iter().any(|byte| *byte != 0)
            || bytes[303] != 0
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            parent: decode_file_id(&bytes[0..16]),
            file: decode_file_id(&bytes[16..32]),
            name_digest: read_u64(bytes, 32),
            name_len: read_u16(bytes, 40),
            name: bytes[48..303].try_into().unwrap(),
            dentry_offset: read_u64(bytes, 304),
            inode_offset: read_u64(bytes, 312),
            marker: decode_txn_ref(&bytes[320..392])?,
            owner: read_u64(bytes, 392),
            ofd_id: read_u64(bytes, 400),
        };
        result.validate()?;
        Ok(result)
    }
}

/// A command-free single-link namespace removal.  The target identity and
/// full DentryKey are immutable inputs to the authority; a tombstone becomes
/// visible in the producer lane before the syscall returns.  This first
/// profile is deliberately restricted by the client to a closed file whose
/// current overlay entry was produced by the same lane.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectUnlinkBody {
    pub parent: FileId,
    pub file: FileId,
    pub name_digest: u64,
    pub name_len: u16,
    pub name: [u8; MAX_DENTRY_NAME_BYTES],
    pub dentry_offset: u64,
    pub inode_offset: u64,
    pub marker: TxnRef,
    pub owner: u64,
}

impl DirectUnlinkBody {
    fn new(
        dentry: &DentryKey,
        file: FileId,
        dentry_offset: u64,
        inode_offset: u64,
        marker: TxnRef,
        owner: u64,
    ) -> Result<Self, DirectMutationError> {
        dentry
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let mut name = [0u8; MAX_DENTRY_NAME_BYTES];
        name[..dentry.name.len()].copy_from_slice(&dentry.name);
        let result = Self {
            parent: dentry.parent,
            file,
            name_digest: dentry.name_digest,
            name_len: dentry.name.len() as u16,
            name,
            dentry_offset,
            inode_offset,
            marker,
            owner,
        };
        result.validate()?;
        Ok(result)
    }

    pub fn dentry_key(&self) -> Result<DentryKey, DirectMutationError> {
        let name_len = usize::from(self.name_len);
        if name_len > self.name.len() {
            return Err(DirectMutationError::InvalidBody);
        }
        let result = DentryKey {
            parent: self.parent,
            name_digest: self.name_digest,
            name: self.name[..name_len].to_vec(),
        };
        result
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        Ok(result)
    }

    fn validate(&self) -> Result<(), DirectMutationError> {
        self.file
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.marker
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let key = self.dentry_key()?;
        if self.file.home_authority != key.parent.home_authority
            || self.marker.authority != key.parent.home_authority
            || self.dentry_offset == 0
            || self.dentry_offset % DIRECT_MUTATION_DENTRY_BYTES != 0
            || self.inode_offset == 0
            || self.inode_offset % DIRECT_METADATA_INODE_BYTES != 0
            || self.owner == 0
            || self.name[usize::from(self.name_len)..]
                .iter()
                .any(|byte| *byte != 0)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    fn encode(&self) -> Result<[u8; DIRECT_UNLINK_BODY_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_UNLINK_BODY_BYTES];
        encode_file_id(self.parent, &mut bytes[0..16]);
        encode_file_id(self.file, &mut bytes[16..32]);
        put_u64(&mut bytes, 32, self.name_digest);
        put_u16(&mut bytes, 40, self.name_len);
        bytes[48..303].copy_from_slice(&self.name);
        put_u64(&mut bytes, 304, self.dentry_offset);
        put_u64(&mut bytes, 312, self.inode_offset);
        encode_txn_ref(self.marker, &mut bytes[320..392]);
        put_u64(&mut bytes, 392, self.owner);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_UNLINK_BODY_BYTES
            || bytes[42..48].iter().any(|byte| *byte != 0)
            || bytes[303] != 0
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            parent: decode_file_id(&bytes[0..16]),
            file: decode_file_id(&bytes[16..32]),
            name_digest: read_u64(bytes, 32),
            name_len: read_u16(bytes, 40),
            name: bytes[48..303].try_into().unwrap(),
            dentry_offset: read_u64(bytes, 304),
            inode_offset: read_u64(bytes, 312),
            marker: decode_txn_ref(&bytes[320..392])?,
            owner: read_u64(bytes, 392),
        };
        result.validate()?;
        Ok(result)
    }
}

/// The runtime file-version after-image required by direct stat/read.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectFileVersionBody {
    pub file: FileId,
    pub parent: FileId,
    pub key_digest: [u8; 32],
    pub version: u64,
    pub size: u64,
    pub blocks: u64,
    pub mtime: i64,
    pub ctime: i64,
    pub layout_root: u64,
    pub dentry_offset: u64,
    pub inode_offset: u64,
    pub layout_offset: u64,
    pub marker: TxnRef,
    pub owner: u64,
    pub ofd_id: u64,
    pub ofd_token: [u8; 32],
    pub arena_lease: LifecycleLease,
    pub file_range: LogicalRange,
    pub dirty_span: LifecycleDirtySpan,
    pub zero_initialized: bool,
    pub writer_persisted: bool,
}

impl DirectFileVersionBody {
    pub fn validate(self) -> Result<(), DirectMutationError> {
        self.file
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.parent
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.marker
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let dirty_end = self
            .dirty_span
            .offset
            .checked_add(self.dirty_span.length)
            .ok_or(DirectMutationError::InvalidBody)?;
        if self.version < 2
            || self.size == 0
            || self.size > u64::from(LIFECYCLE_DIRECT_ARENA_SLOT_BYTES)
            || self.blocks != self.size.saturating_add(511) / 512
            || self.layout_root == 0
            || self.layout_root % 256 != 0
            || self.dentry_offset == 0
            || self.dentry_offset % 128 != 0
            || self.inode_offset == 0
            || self.inode_offset % 128 != 0
            || self.layout_offset == 0
            || self.layout_offset % 256 != 0
            || self.layout_root != self.layout_offset
            || self.marker.authority != self.file.home_authority
            || self.parent.home_authority != self.file.home_authority
            || self.key_digest == [0; 32]
            || self.owner == 0
            || self.ofd_id == 0
            || self.ofd_token == [0; 32]
            || self.arena_lease.op_id == 0
            || self.arena_lease.owner != self.owner
            || self.arena_lease.file_id != u64::MAX
            || self.arena_lease.range.length != LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
            || self.file_range.start != 0
            || self.file_range.length != LIFECYCLE_DIRECT_ARENA_SLOT_BYTES
            || self.arena_lease.extent_id == 0
            || self.arena_lease.extent_generation == 0
            || self.arena_lease.lease_epoch == 0
            || self.arena_lease.prepared_layout_epoch == 0
            || self.dirty_span.length == 0
            || dirty_end > self.file_range.length
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    pub fn lifecycle_item(self) -> Result<LifecycleDirectWriteBatchItem, DirectMutationError> {
        self.validate()?;
        Ok(LifecycleDirectWriteBatchItem {
            arena_lease: self.arena_lease,
            request: LifecycleReserveRequest {
                op_id: self.arena_lease.op_id,
                owner: self.owner,
                file_id: self.file.local_ino,
                range: self.file_range,
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            },
            dirty_spans: vec![self.dirty_span],
            writer_persisted: self.writer_persisted,
            zero_initialized: self.zero_initialized,
        })
    }

    fn encode(self) -> Result<[u8; DIRECT_FILE_VERSION_BODY_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_FILE_VERSION_BODY_BYTES];
        encode_file_id(self.file, &mut bytes[0..16]);
        encode_file_id(self.parent, &mut bytes[16..32]);
        bytes[32..64].copy_from_slice(&self.key_digest);
        put_u64(&mut bytes, 64, self.version);
        put_u64(&mut bytes, 72, self.size);
        put_u64(&mut bytes, 80, self.blocks);
        put_i64(&mut bytes, 88, self.mtime);
        put_i64(&mut bytes, 96, self.ctime);
        put_u64(&mut bytes, 104, self.layout_root);
        put_u64(&mut bytes, 112, self.dentry_offset);
        put_u64(&mut bytes, 120, self.inode_offset);
        put_u64(&mut bytes, 128, self.layout_offset);
        encode_txn_ref(self.marker, &mut bytes[136..208]);
        put_u64(&mut bytes, 208, self.owner);
        put_u64(&mut bytes, 216, self.ofd_id);
        bytes[224..256].copy_from_slice(&self.ofd_token);
        put_u64(&mut bytes, 256, self.arena_lease.op_id);
        put_u64(&mut bytes, 264, self.arena_lease.owner);
        put_u64(&mut bytes, 272, self.arena_lease.file_id);
        put_u64(&mut bytes, 280, self.arena_lease.range.start);
        put_u32(&mut bytes, 288, self.arena_lease.range.length);
        put_u64(&mut bytes, 296, self.arena_lease.extent_id);
        put_u64(&mut bytes, 304, self.arena_lease.extent_generation);
        put_u64(&mut bytes, 312, self.arena_lease.lease_epoch);
        put_u64(&mut bytes, 320, self.arena_lease.prepared_layout_epoch);
        put_u32(&mut bytes, 328, self.dirty_span.offset);
        put_u32(&mut bytes, 332, self.dirty_span.length);
        bytes[336] = u8::from(self.zero_initialized);
        bytes[337] = u8::from(self.writer_persisted);
        put_u64(&mut bytes, 344, self.file_range.start);
        put_u32(&mut bytes, 352, self.file_range.length);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_FILE_VERSION_BODY_BYTES
            || bytes[292..296].iter().any(|byte| *byte != 0)
            || bytes[338..344].iter().any(|byte| *byte != 0)
            || bytes[356..].iter().any(|byte| *byte != 0)
            || bytes[336] > 1
            || bytes[337] > 1
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            file: decode_file_id(&bytes[0..16]),
            parent: decode_file_id(&bytes[16..32]),
            key_digest: bytes[32..64].try_into().unwrap(),
            version: read_u64(bytes, 64),
            size: read_u64(bytes, 72),
            blocks: read_u64(bytes, 80),
            mtime: read_i64(bytes, 88),
            ctime: read_i64(bytes, 96),
            layout_root: read_u64(bytes, 104),
            dentry_offset: read_u64(bytes, 112),
            inode_offset: read_u64(bytes, 120),
            layout_offset: read_u64(bytes, 128),
            marker: decode_txn_ref(&bytes[136..208])?,
            owner: read_u64(bytes, 208),
            ofd_id: read_u64(bytes, 216),
            ofd_token: bytes[224..256].try_into().unwrap(),
            arena_lease: LifecycleLease {
                op_id: read_u64(bytes, 256),
                owner: read_u64(bytes, 264),
                file_id: read_u64(bytes, 272),
                range: LogicalRange {
                    start: read_u64(bytes, 280),
                    length: read_u32(bytes, 288),
                },
                extent_id: read_u64(bytes, 296),
                extent_generation: read_u64(bytes, 304),
                lease_epoch: read_u64(bytes, 312),
                prepared_layout_epoch: read_u64(bytes, 320),
            },
            file_range: LogicalRange {
                start: read_u64(bytes, 344),
                length: read_u32(bytes, 352),
            },
            dirty_span: LifecycleDirtySpan {
                offset: read_u32(bytes, 328),
                length: read_u32(bytes, 332),
            },
            zero_initialized: bytes[336] != 0,
            writer_persisted: bytes[337] != 0,
        };
        result.validate()?;
        Ok(result)
    }
}

/// One ordinary write publication carried by a producer-owned PGAS lane.
///
/// Unlike `DirectFileVersionBody`, this is a range delta for an already-open
/// file and does not replace the direct-metadata inode/layout after-image. The
/// authority must validate the OFD and arena capability, apply the delta to
/// lifecycle state, and advance the lane's applied cursor before the producer
/// may report the write as visible. A later proof cell closes persistence; the
/// visibility record itself remains immutable.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWriteDeltaBody {
    pub file: FileId,
    pub owner: u64,
    pub ofd_id: u64,
    pub ofd_token: [u8; 32],
    pub arena_lease: LifecycleLease,
    pub file_range: LogicalRange,
    pub dirty_span: LifecycleDirtySpan,
    pub new_file_size: u64,
    pub zero_initialized: bool,
    pub writer_persisted: bool,
    pub marker: TxnRef,
}

impl DirectWriteDeltaBody {
    pub fn validate(self) -> Result<(), DirectMutationError> {
        self.file
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.marker
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        let dirty_file_end = self
            .file_range
            .start
            .checked_add(u64::from(self.dirty_span.offset))
            .and_then(|start| start.checked_add(u64::from(self.dirty_span.length)))
            .ok_or(DirectMutationError::InvalidBody)?;
        let dirty_end = self
            .dirty_span
            .offset
            .checked_add(self.dirty_span.length)
            .ok_or(DirectMutationError::InvalidBody)?;
        if self.marker.authority != self.file.home_authority
            || self.owner == 0
            || self.ofd_id == 0
            || self.ofd_token == [0; 32]
            || self.arena_lease.op_id == 0
            || self.arena_lease.owner != self.owner
            || self.arena_lease.file_id != u64::MAX
            || self.arena_lease.range.length == 0
            || self.arena_lease.extent_id == 0
            || self.arena_lease.extent_generation == 0
            || self.arena_lease.lease_epoch == 0
            || self.arena_lease.prepared_layout_epoch == 0
            || self.file_range.length == 0
            || self.file_range.length > self.arena_lease.range.length
            || self.dirty_span.length == 0
            || dirty_end > self.file_range.length
            || (self.new_file_size != 0 && self.new_file_size < dirty_file_end)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    pub fn lifecycle_item(self) -> Result<LifecycleDirectWriteBatchItem, DirectMutationError> {
        self.validate()?;
        Ok(LifecycleDirectWriteBatchItem {
            arena_lease: self.arena_lease,
            request: LifecycleReserveRequest {
                op_id: self.arena_lease.op_id,
                owner: self.owner,
                file_id: self.file.local_ino,
                range: self.file_range,
                precondition: LifecycleWritePrecondition::CurrentRange,
                failpoint: None,
            },
            dirty_spans: vec![self.dirty_span],
            writer_persisted: self.writer_persisted,
            zero_initialized: self.zero_initialized,
        })
    }

    pub(crate) fn encode(self) -> Result<[u8; DIRECT_WRITE_DELTA_BODY_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_WRITE_DELTA_BODY_BYTES];
        encode_file_id(self.file, &mut bytes[0..16]);
        put_u64(&mut bytes, 16, self.owner);
        put_u64(&mut bytes, 24, self.ofd_id);
        bytes[32..64].copy_from_slice(&self.ofd_token);
        put_u64(&mut bytes, 64, self.arena_lease.op_id);
        put_u64(&mut bytes, 72, self.arena_lease.owner);
        put_u64(&mut bytes, 80, self.arena_lease.file_id);
        put_u64(&mut bytes, 88, self.arena_lease.range.start);
        put_u32(&mut bytes, 96, self.arena_lease.range.length);
        put_u64(&mut bytes, 104, self.arena_lease.extent_id);
        put_u64(&mut bytes, 112, self.arena_lease.extent_generation);
        put_u64(&mut bytes, 120, self.arena_lease.lease_epoch);
        put_u64(&mut bytes, 128, self.arena_lease.prepared_layout_epoch);
        put_u64(&mut bytes, 136, self.file_range.start);
        put_u32(&mut bytes, 144, self.file_range.length);
        put_u32(&mut bytes, 148, self.dirty_span.offset);
        put_u32(&mut bytes, 152, self.dirty_span.length);
        put_u64(&mut bytes, 160, self.new_file_size);
        bytes[168] = u8::from(self.zero_initialized);
        bytes[169] = u8::from(self.writer_persisted);
        encode_txn_ref(self.marker, &mut bytes[176..248]);
        Ok(bytes)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_WRITE_DELTA_BODY_BYTES
            || bytes[100..104].iter().any(|byte| *byte != 0)
            || bytes[156..160].iter().any(|byte| *byte != 0)
            || bytes[170..176].iter().any(|byte| *byte != 0)
            || bytes[248..].iter().any(|byte| *byte != 0)
            || bytes[168] > 1
            || bytes[169] > 1
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            file: decode_file_id(&bytes[0..16]),
            owner: read_u64(bytes, 16),
            ofd_id: read_u64(bytes, 24),
            ofd_token: bytes[32..64].try_into().unwrap(),
            arena_lease: LifecycleLease {
                op_id: read_u64(bytes, 64),
                owner: read_u64(bytes, 72),
                file_id: read_u64(bytes, 80),
                range: LogicalRange {
                    start: read_u64(bytes, 88),
                    length: read_u32(bytes, 96),
                },
                extent_id: read_u64(bytes, 104),
                extent_generation: read_u64(bytes, 112),
                lease_epoch: read_u64(bytes, 120),
                prepared_layout_epoch: read_u64(bytes, 128),
            },
            file_range: LogicalRange {
                start: read_u64(bytes, 136),
                length: read_u32(bytes, 144),
            },
            dirty_span: LifecycleDirtySpan {
                offset: read_u32(bytes, 148),
                length: read_u32(bytes, 152),
            },
            new_file_size: read_u64(bytes, 160),
            zero_initialized: bytes[168] != 0,
            writer_persisted: bytes[169] != 0,
            marker: decode_txn_ref(&bytes[176..248])?,
        };
        result.validate()?;
        Ok(result)
    }
}

/// Writer-owned after-image for one locally completed payload operation.
/// Publication is ordered by `persisted_cursor_offset`; the authority derives
/// the full ticket from the immutable write record and compares its expected
/// evidence digest with this compact cell.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWriteProofCell {
    pub record_sequence: u64,
    pub provider_generation: u64,
    pub completion_sequence: u64,
    pub evidence_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectWriteDisposition {
    WriterProofRequired,
    ProofNotRequired,
}

impl DirectWriteDisposition {
    pub(crate) fn encode_le(self, record_sequence: u64) -> [u8; DIRECT_WRITE_PROOF_BYTES] {
        let mut bytes = [0u8; DIRECT_WRITE_PROOF_BYTES];
        put_u64(&mut bytes, 0, WRITE_DISPOSITION_MAGIC);
        put_u64(&mut bytes, 8, record_sequence);
        put_u64(
            &mut bytes,
            16,
            match self {
                Self::WriterProofRequired => 1,
                Self::ProofNotRequired => 2,
            },
        );
        let checksum = fabric_checksum(&bytes[..120]);
        put_u64(&mut bytes, 120, checksum);
        bytes
    }

    pub(crate) fn decode_le(
        bytes: &[u8],
        record_sequence: u64,
    ) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_WRITE_PROOF_BYTES
            || read_u64(bytes, 0) != WRITE_DISPOSITION_MAGIC
            || read_u64(bytes, 8) != record_sequence
            || bytes[24..120].iter().any(|byte| *byte != 0)
            || read_u64(bytes, 120) != fabric_checksum(&bytes[..120])
        {
            return Err(DirectMutationError::Malformed);
        }
        match read_u64(bytes, 16) {
            1 => Ok(Self::WriterProofRequired),
            2 => Ok(Self::ProofNotRequired),
            _ => Err(DirectMutationError::Malformed),
        }
    }
}

impl DirectWriteProofCell {
    pub fn validate(self) -> Result<(), DirectMutationError> {
        if self.provider_generation == 0
            || self.completion_sequence == 0
            || self.evidence_digest == [0; 32]
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    pub fn encode_le(self) -> Result<[u8; DIRECT_WRITE_PROOF_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_WRITE_PROOF_BYTES];
        put_u64(&mut bytes, 0, WRITE_PROOF_MAGIC);
        put_u64(&mut bytes, 8, self.record_sequence);
        put_u64(&mut bytes, 16, self.provider_generation);
        put_u64(&mut bytes, 24, self.completion_sequence);
        bytes[32..64].copy_from_slice(&self.evidence_digest);
        let checksum = fabric_checksum(&bytes[..120]);
        put_u64(&mut bytes, 120, checksum);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_WRITE_PROOF_BYTES
            || read_u64(bytes, 0) != WRITE_PROOF_MAGIC
            || bytes[64..120].iter().any(|byte| *byte != 0)
            || read_u64(bytes, 120) != fabric_checksum(&bytes[..120])
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            record_sequence: read_u64(bytes, 8),
            provider_generation: read_u64(bytes, 16),
            completion_sequence: read_u64(bytes, 24),
            evidence_digest: bytes[32..64].try_into().unwrap(),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectWriterReleaseBody {
    pub file: FileId,
    pub ofd_token: [u8; 32],
    pub published_version: u64,
    pub marker: TxnRef,
}

impl DirectWriterReleaseBody {
    fn validate(self) -> Result<(), DirectMutationError> {
        self.file
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        self.marker
            .validate()
            .map_err(|_| DirectMutationError::InvalidBody)?;
        if self.ofd_token == [0; 32]
            || self.published_version == 0
            || self.marker.authority != self.file.home_authority
        {
            return Err(DirectMutationError::InvalidBody);
        }
        Ok(())
    }

    fn encode(self) -> Result<[u8; DIRECT_WRITER_RELEASE_BODY_BYTES], DirectMutationError> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_WRITER_RELEASE_BODY_BYTES];
        encode_file_id(self.file, &mut bytes[0..16]);
        bytes[16..48].copy_from_slice(&self.ofd_token);
        put_u64(&mut bytes, 48, self.published_version);
        encode_txn_ref(self.marker, &mut bytes[56..128]);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_WRITER_RELEASE_BODY_BYTES {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            file: decode_file_id(&bytes[0..16]),
            ofd_token: bytes[16..48].try_into().unwrap(),
            published_version: read_u64(bytes, 48),
            marker: decode_txn_ref(&bytes[56..128])?,
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectMutationBody {
    Create(DirectCreateBody),
    FileVersion(DirectFileVersionBody),
    WriterRelease(DirectWriterReleaseBody),
    Unlink(DirectUnlinkBody),
    WriteDelta(DirectWriteDeltaBody),
}

impl DirectMutationBody {
    pub fn kind(&self) -> DirectMutationKind {
        match self {
            Self::Create(_) => DirectMutationKind::Create,
            Self::FileVersion(_) => DirectMutationKind::FileVersion,
            Self::WriterRelease(_) => DirectMutationKind::WriterRelease,
            Self::Unlink(_) => DirectMutationKind::Unlink,
            Self::WriteDelta(_) => DirectMutationKind::WriteDelta,
        }
    }

    fn encode(&self) -> Result<Vec<u8>, DirectMutationError> {
        Ok(match self {
            Self::Create(body) => body.encode()?.to_vec(),
            Self::FileVersion(body) => body.encode()?.to_vec(),
            Self::WriterRelease(body) => body.encode()?.to_vec(),
            Self::Unlink(body) => body.encode()?.to_vec(),
            Self::WriteDelta(body) => body.encode()?.to_vec(),
        })
    }

    fn decode(kind: DirectMutationKind, bytes: &[u8]) -> Result<Self, DirectMutationError> {
        match kind {
            DirectMutationKind::Create => Ok(Self::Create(DirectCreateBody::decode(bytes)?)),
            DirectMutationKind::FileVersion => {
                Ok(Self::FileVersion(DirectFileVersionBody::decode(bytes)?))
            }
            DirectMutationKind::WriterRelease => {
                Ok(Self::WriterRelease(DirectWriterReleaseBody::decode(bytes)?))
            }
            DirectMutationKind::Unlink => Ok(Self::Unlink(DirectUnlinkBody::decode(bytes)?)),
            DirectMutationKind::WriteDelta => {
                Ok(Self::WriteDelta(DirectWriteDeltaBody::decode(bytes)?))
            }
        }
    }

    fn marker(&self) -> TxnRef {
        match self {
            Self::Create(body) => body.marker,
            Self::FileVersion(body) => body.marker,
            Self::WriterRelease(body) => body.marker,
            Self::Unlink(body) => body.marker,
            Self::WriteDelta(body) => body.marker,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationRecord {
    pub sequence: u64,
    pub writer_state: DirectMutationWriterState,
    pub txid: TxId,
    pub lease_generation: u64,
    pub body: DirectMutationBody,
}

impl DirectMutationRecord {
    pub fn validate(&self) -> Result<(), DirectMutationError> {
        self.txid
            .validate()
            .map_err(|_| DirectMutationError::InvalidIdentity)?;
        if self.lease_generation == 0 || self.body.marker().txid != self.txid {
            return Err(DirectMutationError::InvalidIdentity);
        }
        self.body.encode()?;
        Ok(())
    }

    pub fn encode_le(&self) -> Result<[u8; DIRECT_MUTATION_RECORD_BYTES], DirectMutationError> {
        self.validate()?;
        let body = self.body.encode()?;
        if body.len() > DIRECT_MUTATION_RECORD_BODY_BYTES {
            return Err(DirectMutationError::Capacity);
        }
        let mut bytes = [0u8; DIRECT_MUTATION_RECORD_BYTES];
        put_u64(&mut bytes, 0, RECORD_MAGIC);
        put_u32(&mut bytes, 8, RECORD_VERSION);
        bytes[12] = self.body.kind() as u8;
        bytes[13] = self.writer_state as u8;
        put_u64(&mut bytes, 16, self.sequence);
        put_u32(&mut bytes, 24, self.txid.coordinator_authority);
        put_u32(&mut bytes, 28, self.txid.coordinator_generation);
        put_u64(&mut bytes, 32, self.txid.sequence);
        put_u64(&mut bytes, 40, self.lease_generation);
        put_u32(&mut bytes, 48, body.len() as u32);
        let digest: [u8; 32] = Sha256::digest(&body).into();
        bytes[56..88].copy_from_slice(&digest);
        bytes[RECORD_BODY_OFFSET..RECORD_BODY_OFFSET + body.len()].copy_from_slice(&body);
        let checksum = fabric_checksum(&bytes[..RECORD_CHECKSUM_OFFSET]);
        put_u64(&mut bytes, RECORD_CHECKSUM_OFFSET, checksum);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, DirectMutationError> {
        if bytes.len() != DIRECT_MUTATION_RECORD_BYTES
            || read_u64(bytes, 0) != RECORD_MAGIC
            || read_u32(bytes, 8) != RECORD_VERSION
            || bytes[14..16].iter().any(|byte| *byte != 0)
            || bytes[52..56].iter().any(|byte| *byte != 0)
            || bytes[88..96].iter().any(|byte| *byte != 0)
            || read_u64(bytes, RECORD_CHECKSUM_OFFSET)
                != fabric_checksum(&bytes[..RECORD_CHECKSUM_OFFSET])
        {
            return Err(DirectMutationError::Malformed);
        }
        let kind = DirectMutationKind::decode(bytes[12])?;
        let writer_state = DirectMutationWriterState::decode(bytes[13])?;
        let body_len = read_u32(bytes, 48) as usize;
        if body_len > DIRECT_MUTATION_RECORD_BODY_BYTES
            || bytes[RECORD_BODY_OFFSET + body_len..RECORD_CHECKSUM_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
            || Sha256::digest(&bytes[RECORD_BODY_OFFSET..RECORD_BODY_OFFSET + body_len]).as_slice()
                != &bytes[56..88]
        {
            return Err(DirectMutationError::Malformed);
        }
        let result = Self {
            sequence: read_u64(bytes, 16),
            writer_state,
            txid: TxId {
                coordinator_authority: read_u32(bytes, 24),
                coordinator_generation: read_u32(bytes, 28),
                sequence: read_u64(bytes, 32),
            },
            lease_generation: read_u64(bytes, 40),
            body: DirectMutationBody::decode(
                kind,
                &bytes[RECORD_BODY_OFFSET..RECORD_BODY_OFFSET + body_len],
            )?,
        };
        result.validate()?;
        Ok(result)
    }

    pub fn resolve_marker(
        &self,
        descriptor: MarkerSegmentDescriptor,
    ) -> Result<u64, DirectMutationError> {
        self.body
            .marker()
            .resolve(descriptor)
            .map_err(|_| DirectMutationError::InvalidRange)
    }
}

/// Logical state derived from immutable client records and owner-separated
/// visible, durable, and retired cursors.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectMutationState {
    Free,
    Writing,
    Sealed,
    Visible,
    Durable,
    Retired,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectMutationEvent {
    Begin,
    Seal,
    PublishVisible,
    MarkDurable,
    Retire,
    Timeout,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMutationRecovery {
    pub exposed_prefix: u64,
    pub quarantined_from: u64,
    pub quarantined_to: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct ModelSlot {
    sequence: Option<u64>,
    writer_state: Option<DirectMutationWriterState>,
}

/// Small executable model used to exhaust crash cuts before wiring the ABI to
/// shared mappings. Cursor values are exclusive absolute sequence prefixes.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectMutationModel {
    slots: Vec<ModelSlot>,
    next_sequence: u64,
    visible_cursor: u64,
    durable_cursor: u64,
    retired_cursor: u64,
}

impl DirectMutationModel {
    pub fn new(depth: usize) -> Result<Self, DirectMutationError> {
        if depth < 2 || !depth.is_power_of_two() {
            return Err(DirectMutationError::Capacity);
        }
        Ok(Self {
            slots: vec![
                ModelSlot {
                    sequence: None,
                    writer_state: None,
                };
                depth
            ],
            next_sequence: 0,
            visible_cursor: 0,
            durable_cursor: 0,
            retired_cursor: 0,
        })
    }

    pub fn visible_cursor(&self) -> u64 {
        self.visible_cursor
    }

    pub fn durable_cursor(&self) -> u64 {
        self.durable_cursor
    }

    pub fn retired_cursor(&self) -> u64 {
        self.retired_cursor
    }

    pub fn state(&self, sequence: u64) -> DirectMutationState {
        let slot = self.slots[(sequence as usize) & (self.slots.len() - 1)];
        if slot.sequence != Some(sequence) {
            return DirectMutationState::Free;
        }
        if sequence < self.retired_cursor {
            DirectMutationState::Retired
        } else if sequence < self.durable_cursor {
            DirectMutationState::Durable
        } else if sequence < self.visible_cursor {
            DirectMutationState::Visible
        } else {
            match slot.writer_state {
                Some(DirectMutationWriterState::Writing) => DirectMutationState::Writing,
                Some(DirectMutationWriterState::Sealed) => DirectMutationState::Sealed,
                None => DirectMutationState::Free,
            }
        }
    }

    pub fn step(
        &mut self,
        sequence: u64,
        event: DirectMutationEvent,
    ) -> Result<DirectMutationState, DirectMutationError> {
        if event == DirectMutationEvent::Timeout {
            return Err(DirectMutationError::Unauthorized);
        }
        let slot_index = (sequence as usize) & (self.slots.len() - 1);
        match event {
            DirectMutationEvent::Begin => {
                if sequence != self.next_sequence {
                    return Err(DirectMutationError::InvalidTransition);
                }
                if let Some(old_sequence) = self.slots[slot_index].sequence {
                    if old_sequence >= self.retired_cursor {
                        return Err(DirectMutationError::InvalidTransition);
                    }
                }
                self.slots[slot_index] = ModelSlot {
                    sequence: Some(sequence),
                    writer_state: Some(DirectMutationWriterState::Writing),
                };
                self.next_sequence = self
                    .next_sequence
                    .checked_add(1)
                    .ok_or(DirectMutationError::Capacity)?;
            }
            DirectMutationEvent::Seal => {
                if self.state(sequence) != DirectMutationState::Writing {
                    return Err(DirectMutationError::InvalidTransition);
                }
                self.slots[slot_index].writer_state = Some(DirectMutationWriterState::Sealed);
            }
            DirectMutationEvent::PublishVisible => {
                if sequence != self.visible_cursor
                    || self.state(sequence) != DirectMutationState::Sealed
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                self.visible_cursor += 1;
            }
            DirectMutationEvent::MarkDurable => {
                if sequence != self.durable_cursor
                    || self.state(sequence) != DirectMutationState::Visible
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                self.durable_cursor += 1;
            }
            DirectMutationEvent::Retire => {
                if sequence != self.retired_cursor
                    || self.state(sequence) != DirectMutationState::Durable
                {
                    return Err(DirectMutationError::InvalidTransition);
                }
                self.retired_cursor += 1;
            }
            DirectMutationEvent::Timeout => unreachable!(),
        }
        Ok(self.state(sequence))
    }

    pub fn crash_recovery(&self) -> DirectMutationRecovery {
        DirectMutationRecovery {
            exposed_prefix: self.durable_cursor,
            quarantined_from: self.durable_cursor,
            quarantined_to: self.next_sequence,
        }
    }
}

fn encode_file_id(file: FileId, bytes: &mut [u8]) {
    put_u32(bytes, 0, file.home_authority);
    put_u32(bytes, 4, file.home_generation);
    put_u64(bytes, 8, file.local_ino);
}

fn directory_catalog_hash(parent: FileId) -> u64 {
    let mut bytes = [0u8; 16];
    encode_file_id(parent, &mut bytes);
    fabric_checksum(&bytes)
}

fn direct_create_digest(
    dentry: &DentryKey,
    file: FileId,
    txid: TxId,
    lease_generation: u64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct create v1\0");
    digest.update(dentry.parent.home_authority.to_le_bytes());
    digest.update(dentry.parent.home_generation.to_le_bytes());
    digest.update(dentry.parent.local_ino.to_le_bytes());
    digest.update(dentry.name_digest.to_le_bytes());
    digest.update((dentry.name.len() as u64).to_le_bytes());
    digest.update(&dentry.name);
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(txid.coordinator_authority.to_le_bytes());
    digest.update(txid.coordinator_generation.to_le_bytes());
    digest.update(txid.sequence.to_le_bytes());
    digest.update(lease_generation.to_le_bytes());
    digest.finalize().into()
}

fn direct_unlink_digest(
    dentry: &DentryKey,
    file: FileId,
    owner: u64,
    txid: TxId,
    lease_generation: u64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct unlink v1\0");
    digest.update(dentry.parent.home_authority.to_le_bytes());
    digest.update(dentry.parent.home_generation.to_le_bytes());
    digest.update(dentry.parent.local_ino.to_le_bytes());
    digest.update(dentry.name_digest.to_le_bytes());
    digest.update((dentry.name.len() as u64).to_le_bytes());
    digest.update(&dentry.name);
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(owner.to_le_bytes());
    digest.update(txid.coordinator_authority.to_le_bytes());
    digest.update(txid.coordinator_generation.to_le_bytes());
    digest.update(txid.sequence.to_le_bytes());
    digest.update(lease_generation.to_le_bytes());
    digest.finalize().into()
}

fn direct_file_version_digest(
    dentry: &DentryKey,
    file: FileId,
    version: u64,
    size: u64,
    arena_lease: LifecycleLease,
    txid: TxId,
    lease_generation: u64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct file version v1\0");
    digest.update(dentry.parent.home_authority.to_le_bytes());
    digest.update(dentry.parent.home_generation.to_le_bytes());
    digest.update(dentry.parent.local_ino.to_le_bytes());
    digest.update(dentry.name_digest.to_le_bytes());
    digest.update((dentry.name.len() as u64).to_le_bytes());
    digest.update(&dentry.name);
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(version.to_le_bytes());
    digest.update(size.to_le_bytes());
    digest.update(arena_lease.op_id.to_le_bytes());
    digest.update(arena_lease.extent_id.to_le_bytes());
    digest.update(arena_lease.extent_generation.to_le_bytes());
    digest.update(txid.coordinator_authority.to_le_bytes());
    digest.update(txid.coordinator_generation.to_le_bytes());
    digest.update(txid.sequence.to_le_bytes());
    digest.update(lease_generation.to_le_bytes());
    digest.finalize().into()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn direct_write_delta_digest(
    file: FileId,
    owner: u64,
    ofd_id: u64,
    ofd_token: [u8; 32],
    arena_lease: LifecycleLease,
    file_range: LogicalRange,
    dirty_span: LifecycleDirtySpan,
    new_file_size: u64,
    zero_initialized: bool,
    writer_persisted: bool,
    txid: TxId,
    lease_generation: u64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct write delta v1\0");
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(owner.to_le_bytes());
    digest.update(ofd_id.to_le_bytes());
    digest.update(ofd_token);
    digest.update(arena_lease.op_id.to_le_bytes());
    digest.update(arena_lease.owner.to_le_bytes());
    digest.update(arena_lease.file_id.to_le_bytes());
    digest.update(arena_lease.range.start.to_le_bytes());
    digest.update(arena_lease.range.length.to_le_bytes());
    digest.update(arena_lease.extent_id.to_le_bytes());
    digest.update(arena_lease.extent_generation.to_le_bytes());
    digest.update(arena_lease.lease_epoch.to_le_bytes());
    digest.update(arena_lease.prepared_layout_epoch.to_le_bytes());
    digest.update(file_range.start.to_le_bytes());
    digest.update(file_range.length.to_le_bytes());
    digest.update(dirty_span.offset.to_le_bytes());
    digest.update(dirty_span.length.to_le_bytes());
    digest.update(new_file_size.to_le_bytes());
    digest.update([u8::from(zero_initialized), u8::from(writer_persisted)]);
    digest.update(txid.coordinator_authority.to_le_bytes());
    digest.update(txid.coordinator_generation.to_le_bytes());
    digest.update(txid.sequence.to_le_bytes());
    digest.update(lease_generation.to_le_bytes());
    digest.finalize().into()
}

fn direct_writer_release_digest(
    dentry: &DentryKey,
    file: FileId,
    published_version: u64,
    ofd_token: [u8; 32],
    txid: TxId,
    lease_generation: u64,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct writer release v1\0");
    digest.update(dentry.parent.home_authority.to_le_bytes());
    digest.update(dentry.parent.home_generation.to_le_bytes());
    digest.update(dentry.parent.local_ino.to_le_bytes());
    digest.update(dentry.name_digest.to_le_bytes());
    digest.update((dentry.name.len() as u64).to_le_bytes());
    digest.update(&dentry.name);
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(published_version.to_le_bytes());
    digest.update(ofd_token);
    digest.update(txid.coordinator_authority.to_le_bytes());
    digest.update(txid.coordinator_generation.to_le_bytes());
    digest.update(txid.sequence.to_le_bytes());
    digest.update(lease_generation.to_le_bytes());
    digest.finalize().into()
}

pub fn direct_ofd_token(
    lease: DirectMutationLease,
    file: FileId,
    owner: u64,
    ofd_id: u64,
) -> Result<[u8; 32], DirectMutationError> {
    lease.validate()?;
    file.validate()
        .map_err(|_| DirectMutationError::InvalidIdentity)?;
    let inode_end = lease
        .inode_start
        .checked_add(u64::from(lease.inode_count))
        .ok_or(DirectMutationError::InvalidIdentity)?;
    if owner == 0
        || ofd_id == 0
        || file.home_authority != lease.authority_id
        || file.home_generation != lease.inode_home_generation
        || file.local_ino < lease.inode_start
        || file.local_ino >= inode_end
    {
        return Err(DirectMutationError::InvalidIdentity);
    }
    let mut digest = Sha256::new();
    digest.update(b"LegoFS direct OFD token v1\0");
    digest.update(lease.authority_id.to_le_bytes());
    digest.update(lease.format_generation.to_le_bytes());
    digest.update(lease.directory_incarnation.to_le_bytes());
    digest.update(lease.lease_generation.to_le_bytes());
    digest.update(lease.lane_id.to_le_bytes());
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
    digest.update(owner.to_le_bytes());
    digest.update(ofd_id.to_le_bytes());
    Ok(digest.finalize().into())
}

fn chain_contains_key(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    key: &DentryKey,
    lease_generation: u64,
) -> Result<bool, DirectMutationError> {
    let expected_digest =
        dentry_key_digest(key.parent, &key.name).map_err(|_| DirectMutationError::InvalidBody)?;
    let mut offset = root.head_dentry_offset;
    for _ in 0..root.entry_count.min(lane.capacity()) {
        if !lane.metadata.contains(offset, DIRECT_MUTATION_DENTRY_BYTES) {
            return Err(DirectMutationError::InvalidRange);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &mapping
                .read(offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if cell.lease_generation != lease_generation || cell.parent != key.parent {
            return Err(DirectMutationError::InvalidIdentity);
        }
        if cell.key_digest == expected_digest {
            if !lane
                .records
                .contains(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES as u64)
            {
                return Err(DirectMutationError::InvalidRange);
            }
            let record = DirectMutationRecord::decode_le(
                &mapping
                    .read(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES)
                    .map_err(|_| DirectMutationError::Malformed)?,
            )?;
            if record.writer_state != DirectMutationWriterState::Sealed
                || record.lease_generation != lease_generation
            {
                return Err(DirectMutationError::InvalidBody);
            }
            match &record.body {
                DirectMutationBody::Create(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.dentry_key()? == *key
                        && body.file == cell.child
                        && body.dentry_offset == offset
                        && body.inode_offset == cell.inode_offset =>
                {
                    return Ok(true);
                }
                DirectMutationBody::FileVersion(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.parent == key.parent
                        && body.key_digest == expected_digest
                        && body.file == cell.child
                        && body.dentry_offset == offset
                        && body.inode_offset == cell.inode_offset =>
                {
                    return Ok(true);
                }
                DirectMutationBody::Unlink(body)
                    if cell.state == DirectMutationDentryState::Tombstone
                        && body.dentry_key()? == *key
                        && body.file == cell.child
                        && body.dentry_offset == offset
                        && body.inode_offset == cell.inode_offset =>
                {
                    return Ok(false);
                }
                _ => {}
            }
        }
        offset = cell.previous_offset;
        if offset == 0 {
            return Ok(false);
        }
    }
    if offset == 0 {
        Ok(false)
    } else {
        Err(DirectMutationError::InvalidTransition)
    }
}

fn chain_contains_dentry_offset(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    target_offset: u64,
    lease_generation: u64,
) -> Result<bool, DirectMutationError> {
    if !lane
        .metadata
        .contains(target_offset, DIRECT_MUTATION_DENTRY_BYTES)
    {
        return Err(DirectMutationError::InvalidRange);
    }
    let mut offset = root.head_dentry_offset;
    for _ in 0..root.entry_count.min(lane.capacity()) {
        if !lane.metadata.contains(offset, DIRECT_MUTATION_DENTRY_BYTES) {
            return Err(DirectMutationError::InvalidRange);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &mapping
                .read(offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if cell.lease_generation != lease_generation {
            return Err(DirectMutationError::InvalidIdentity);
        }
        if offset == target_offset {
            return Ok(true);
        }
        offset = cell.previous_offset;
        if offset == 0 {
            return Ok(false);
        }
    }
    if offset == 0 {
        Ok(false)
    } else {
        Err(DirectMutationError::InvalidTransition)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct DirectChainHit {
    record_sequence: u64,
    logical_sequence: u64,
    file: FileId,
    inode: DirectInodeRecord,
    layout: Option<DirectFileLayoutEntry>,
    markers: Vec<(u64, DirectMutationMarker)>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct DirectDirectoryChainScan {
    keys: Vec<DentryKey>,
    key_digests: Vec<[u8; 32]>,
    markers: Vec<(u64, DirectMutationMarker)>,
}

fn scan_directory_chain(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    parent: FileId,
    shard: u32,
    identity: DirectMutationSegmentIdentity,
) -> Result<DirectDirectoryChainScan, DirectMutationError> {
    if shard >= DIRECT_DIRECTORY_SHARDS
        || root.lease_generation != identity.lease_generation
        || root.entry_count > lane.capacity()
    {
        return Err(DirectMutationError::InvalidIdentity);
    }
    let mut scan = DirectDirectoryChainScan {
        keys: Vec::new(),
        key_digests: Vec::new(),
        markers: Vec::new(),
    };
    let mut offset = root.head_dentry_offset;
    for index in 0..root.entry_count {
        if !lane.metadata.contains(offset, DIRECT_MUTATION_DENTRY_BYTES) {
            return Err(DirectMutationError::InvalidRange);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &mapping
                .read(offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if !scan
            .key_digests
            .iter()
            .any(|known| *known == cell.key_digest)
        {
            scan.key_digests.push(cell.key_digest);
        }
        if cell.lease_generation != identity.lease_generation
            || cell.parent != parent
            || cell.logical_sequence > root.logical_sequence
            || !lane
                .records
                .contains(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES as u64)
            || !lane
                .metadata
                .contains(cell.inode_offset, DIRECT_METADATA_INODE_BYTES)
        {
            return Err(DirectMutationError::InvalidIdentity);
        }
        let record_bytes = mapping
            .read(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES)
            .map_err(|_| DirectMutationError::Malformed)?;
        let record = DirectMutationRecord::decode_le(&record_bytes)?;
        if record.writer_state != DirectMutationWriterState::Sealed
            || record.lease_generation != identity.lease_generation
            || (root.head_record_sequence != 0 && record.sequence > root.head_record_sequence)
        {
            return Err(DirectMutationError::InvalidBody);
        }
        let marker = load_record_marker(
            mapping,
            lane,
            identity,
            cell.record_offset,
            &record_bytes,
            &record,
        )?;
        if !scan.markers.iter().any(|known| known.0 == marker.0) {
            scan.markers.push(marker);
        }
        match &record.body {
            DirectMutationBody::Create(body) => {
                let key = body.dentry_key()?;
                if cell.state != DirectMutationDentryState::Present
                    || key.parent != parent
                    || (key.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1))
                        != u64::from(shard)
                    || body.file != cell.child
                    || body.dentry_offset != offset
                    || body.inode_offset != cell.inode_offset
                    || dentry_key_digest(key.parent, &key.name)
                        .map_err(|_| DirectMutationError::InvalidBody)?
                        != cell.key_digest
                {
                    return Err(DirectMutationError::InvalidBody);
                }
                if !scan.keys.iter().any(|known| known == &key) {
                    scan.keys.push(key);
                }
            }
            DirectMutationBody::Unlink(body) => {
                let key = body.dentry_key()?;
                if cell.state != DirectMutationDentryState::Tombstone
                    || key.parent != parent
                    || (key.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1))
                        != u64::from(shard)
                    || body.file != cell.child
                    || body.dentry_offset != offset
                    || body.inode_offset != cell.inode_offset
                    || dentry_key_digest(key.parent, &key.name)
                        .map_err(|_| DirectMutationError::InvalidBody)?
                        != cell.key_digest
                {
                    return Err(DirectMutationError::InvalidBody);
                }
                if !scan.keys.iter().any(|known| known == &key) {
                    scan.keys.push(key);
                }
            }
            DirectMutationBody::FileVersion(body) => {
                if cell.state != DirectMutationDentryState::Present
                    || body.parent != parent
                    || body.file != cell.child
                    || body.key_digest != cell.key_digest
                    || body.dentry_offset != offset
                    || body.inode_offset != cell.inode_offset
                {
                    return Err(DirectMutationError::InvalidBody);
                }
            }
            DirectMutationBody::WriterRelease(_) | DirectMutationBody::WriteDelta(_) => {
                // WriterRelease and WriteDelta records do not publish dentry
                // cells and must never be reachable from a directory root
                // chain.
                return Err(DirectMutationError::InvalidTransition);
            }
        }
        offset = cell.previous_offset;
        if offset == 0 {
            if index + 1 != root.entry_count {
                return Err(DirectMutationError::InvalidTransition);
            }
            break;
        }
    }
    if root.entry_count != 0 && offset != 0 {
        return Err(DirectMutationError::InvalidTransition);
    }
    Ok(scan)
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum DirectChainResolution {
    Present(DirectChainHit),
    Tombstone {
        record_sequence: u64,
        logical_sequence: u64,
        file: FileId,
        markers: Vec<(u64, DirectMutationMarker)>,
    },
    Absent,
}

/// Immutable identity needed to validate one lane's records, markers and
/// after-images. Client reads derive it from a catalog entry after entering
/// read admission and revalidate that catalog separately. Authority apply
/// derives the same identity from its coordinator-owned lease, so an
/// intentional odd catalog generation can close client admission without
/// preventing the authority from draining the captured prefix.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct DirectMutationSegmentIdentity {
    authority_id: u32,
    format_generation: u32,
    segment_generation: u64,
    lease_generation: u64,
}

impl From<DirectDirectoryCatalogEntry> for DirectMutationSegmentIdentity {
    fn from(catalog: DirectDirectoryCatalogEntry) -> Self {
        Self {
            authority_id: catalog.authority_id,
            format_generation: catalog.format_generation,
            segment_generation: catalog.segment_generation,
            lease_generation: catalog.lease_generation,
        }
    }
}

impl From<DirectMutationLease> for DirectMutationSegmentIdentity {
    fn from(lease: DirectMutationLease) -> Self {
        Self {
            authority_id: lease.authority_id,
            format_generation: lease.format_generation,
            segment_generation: lease.lease_generation,
            lease_generation: lease.lease_generation,
        }
    }
}

fn load_record_marker(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    identity: DirectMutationSegmentIdentity,
    record_offset: u64,
    record_bytes: &[u8],
    record: &DirectMutationRecord,
) -> Result<(u64, DirectMutationMarker), DirectMutationError> {
    let reference = record.body.marker();
    let descriptor = MarkerSegmentDescriptor {
        authority: identity.authority_id,
        format_generation: identity.format_generation,
        segment_generation: identity.segment_generation,
        region_offset: lane.markers.offset,
        length: lane.markers.length,
    };
    let marker_offset = reference
        .resolve(descriptor)
        .map_err(|_| DirectMutationError::InvalidRange)?;
    let marker = DirectMutationMarker::decode_le(
        &mapping
            .read(marker_offset, DIRECT_MUTATION_MARKER_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?,
    )?;
    if marker.authority_id != identity.authority_id
        || marker.format_generation != identity.format_generation
        || marker.segment_generation != identity.segment_generation
        || marker.lease_generation != identity.lease_generation
        || marker.txid != record.txid
        || marker.record_sequence != record.sequence
        || marker.record_offset != record_offset
        || marker.txn_digest != reference.digest
        || marker.record_checksum != read_u64(record_bytes, RECORD_CHECKSUM_OFFSET)
    {
        return Err(DirectMutationError::InvalidBody);
    }
    Ok((marker_offset, marker))
}

fn find_original_create_marker(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    mut offset: u64,
    key: &DentryKey,
    file: FileId,
    identity: DirectMutationSegmentIdentity,
) -> Result<(u64, DirectMutationMarker), DirectMutationError> {
    let expected_digest =
        dentry_key_digest(key.parent, &key.name).map_err(|_| DirectMutationError::InvalidBody)?;
    for _ in 0..lane.capacity() {
        if !lane.metadata.contains(offset, DIRECT_MUTATION_DENTRY_BYTES) {
            return Err(DirectMutationError::InvalidRange);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &mapping
                .read(offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if cell.lease_generation != identity.lease_generation || cell.parent != key.parent {
            return Err(DirectMutationError::InvalidIdentity);
        }
        if cell.key_digest == expected_digest {
            if !lane
                .records
                .contains(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES as u64)
            {
                return Err(DirectMutationError::InvalidRange);
            }
            let record_bytes = mapping
                .read(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?;
            let record = DirectMutationRecord::decode_le(&record_bytes)?;
            if record.writer_state != DirectMutationWriterState::Sealed
                || record.lease_generation != identity.lease_generation
            {
                return Err(DirectMutationError::InvalidBody);
            }
            match &record.body {
                DirectMutationBody::Create(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.dentry_key()? == *key
                        && body.file == file
                        && body.dentry_offset == offset
                        && body.inode_offset == cell.inode_offset
                        && cell.child == file =>
                {
                    return load_record_marker(
                        mapping,
                        lane,
                        identity,
                        cell.record_offset,
                        &record_bytes,
                        &record,
                    );
                }
                DirectMutationBody::FileVersion(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.parent == key.parent
                        && body.key_digest == expected_digest
                        && body.file == file
                        && body.dentry_offset == offset
                        && body.inode_offset == cell.inode_offset
                        && cell.child == file => {}
                _ => {}
            }
        }
        offset = cell.previous_offset;
        if offset == 0 {
            break;
        }
    }
    Err(DirectMutationError::InvalidTransition)
}

fn load_chain_hit(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    key: &DentryKey,
    identity: DirectMutationSegmentIdentity,
) -> Result<DirectChainResolution, DirectMutationError> {
    load_chain_hit_matching(mapping, lane, root, key, identity, None)
}

/// Resolve one immutable historical Present node even when a newer node for
/// the same name is already at the head of the chain. Authority replay uses
/// this for an earlier FileVersion/WriterRelease in a captured visible prefix:
/// a later tombstone is valid ordering evidence, not proof that the earlier
/// sealed terminal record was malformed.
fn load_historical_chain_hit(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    key: &DentryKey,
    identity: DirectMutationSegmentIdentity,
    file: FileId,
    version: u64,
) -> Result<DirectChainHit, DirectMutationError> {
    match load_chain_hit_matching(mapping, lane, root, key, identity, Some((file, version)))? {
        DirectChainResolution::Present(hit) => Ok(hit),
        DirectChainResolution::Tombstone { .. } | DirectChainResolution::Absent => {
            Err(DirectMutationError::InvalidTransition)
        }
    }
}

fn load_chain_hit_matching(
    mapping: &FabricRegionMapping,
    lane: DirectMutationLaneGeometry,
    root: DirectDirectoryShardRoot,
    key: &DentryKey,
    identity: DirectMutationSegmentIdentity,
    historical_file_version: Option<(FileId, u64)>,
) -> Result<DirectChainResolution, DirectMutationError> {
    if root.lease_generation != identity.lease_generation || root.entry_count > lane.capacity() {
        return Err(DirectMutationError::InvalidIdentity);
    }
    let expected_digest =
        dentry_key_digest(key.parent, &key.name).map_err(|_| DirectMutationError::InvalidBody)?;
    let mut offset = root.head_dentry_offset;
    for _ in 0..root.entry_count.min(lane.capacity()) {
        if !lane.metadata.contains(offset, DIRECT_MUTATION_DENTRY_BYTES) {
            return Err(DirectMutationError::InvalidRange);
        }
        let cell = DirectMutationDentryCell::decode_le(
            &mapping
                .read(offset, DIRECT_MUTATION_DENTRY_BYTES as usize)
                .map_err(|_| DirectMutationError::Malformed)?,
        )?;
        if cell.lease_generation != identity.lease_generation || cell.parent != key.parent {
            return Err(DirectMutationError::InvalidIdentity);
        }
        if cell.key_digest == expected_digest {
            if !lane
                .records
                .contains(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES as u64)
                || !lane
                    .metadata
                    .contains(cell.inode_offset, DIRECT_METADATA_INODE_BYTES)
            {
                return Err(DirectMutationError::InvalidRange);
            }
            let record_bytes = mapping
                .read(cell.record_offset, DIRECT_MUTATION_RECORD_BYTES)
                .map_err(|_| DirectMutationError::Malformed)?;
            let record = DirectMutationRecord::decode_le(&record_bytes)?;
            if record.writer_state != DirectMutationWriterState::Sealed
                || record.lease_generation != identity.lease_generation
            {
                return Err(DirectMutationError::InvalidBody);
            }
            let inode = DirectInodeRecord::decode_le(
                &mapping
                    .read(cell.inode_offset, DIRECT_METADATA_INODE_BYTES as usize)
                    .map_err(|_| DirectMutationError::Malformed)?,
                cell.inode_offset,
            )
            .map_err(|_| DirectMutationError::InvalidBody)?;
            match &record.body {
                DirectMutationBody::Create(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.dentry_key()? == *key =>
                {
                    if body.file != cell.child
                        || body.dentry_offset != offset
                        || body.inode_offset != cell.inode_offset
                        || inode.file_id != cell.child
                    {
                        return Err(DirectMutationError::InvalidBody);
                    }
                    let marker = load_record_marker(
                        mapping,
                        lane,
                        identity,
                        cell.record_offset,
                        &record_bytes,
                        &record,
                    )?;
                    let hit = DirectChainHit {
                        record_sequence: record.sequence,
                        logical_sequence: cell.logical_sequence,
                        file: cell.child,
                        inode,
                        layout: None,
                        markers: vec![marker],
                    };
                    if historical_file_version
                        .map(|(file, version)| hit.file == file && hit.inode.version == version)
                        .unwrap_or(true)
                    {
                        return Ok(DirectChainResolution::Present(hit));
                    }
                }
                DirectMutationBody::FileVersion(body)
                    if cell.state == DirectMutationDentryState::Present
                        && body.parent == key.parent
                        && body.key_digest == expected_digest =>
                {
                    if body.file != cell.child
                        || body.dentry_offset != offset
                        || body.inode_offset != cell.inode_offset
                        || body.layout_root != body.layout_offset
                        || inode.file_id != body.file
                        || inode.version != body.version
                        || inode.metadata.size != body.size
                        || inode.metadata.blocks != body.blocks
                        || inode.metadata.mtime != body.mtime
                        || inode.metadata.ctime != body.ctime
                        || inode.layout_root != body.layout_root
                        || !lane
                            .layouts
                            .contains(body.layout_offset, DIRECT_FILE_LAYOUT_ENTRY_BYTES)
                    {
                        return Err(DirectMutationError::InvalidBody);
                    }
                    let layout = DirectFileLayoutEntry::decode_le(
                        &mapping
                            .read(body.layout_offset, DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize)
                            .map_err(|_| DirectMutationError::Malformed)?,
                    )
                    .map_err(|_| DirectMutationError::InvalidBody)?;
                    if layout.file_id != body.file
                        || layout.segment_generation != identity.segment_generation
                        || layout.layout_generation != body.version
                        || layout.entry_index != 0
                        || layout.entry_count != 1
                        || layout.entry.range != body.file_range
                        || layout.entry.extent_id != body.arena_lease.extent_id
                        || layout.entry.extent_generation != body.arena_lease.extent_generation
                    {
                        return Err(DirectMutationError::InvalidBody);
                    }
                    let latest_marker = load_record_marker(
                        mapping,
                        lane,
                        identity,
                        cell.record_offset,
                        &record_bytes,
                        &record,
                    )?;
                    let create_marker = find_original_create_marker(
                        mapping,
                        lane,
                        cell.previous_offset,
                        key,
                        body.file,
                        identity,
                    )?;
                    let hit = DirectChainHit {
                        record_sequence: record.sequence,
                        logical_sequence: cell.logical_sequence,
                        file: body.file,
                        inode,
                        layout: Some(layout),
                        markers: vec![latest_marker, create_marker],
                    };
                    if historical_file_version
                        .map(|(file, version)| hit.file == file && hit.inode.version == version)
                        .unwrap_or(true)
                    {
                        return Ok(DirectChainResolution::Present(hit));
                    }
                }
                DirectMutationBody::Unlink(body)
                    if cell.state == DirectMutationDentryState::Tombstone
                        && body.dentry_key()? == *key =>
                {
                    if body.file != cell.child
                        || body.dentry_offset != offset
                        || body.inode_offset != cell.inode_offset
                        || inode.file_id != body.file
                    {
                        return Err(DirectMutationError::InvalidBody);
                    }
                    let marker = load_record_marker(
                        mapping,
                        lane,
                        identity,
                        cell.record_offset,
                        &record_bytes,
                        &record,
                    )?;
                    if historical_file_version.is_none() {
                        return Ok(DirectChainResolution::Tombstone {
                            record_sequence: record.sequence,
                            logical_sequence: cell.logical_sequence,
                            file: body.file,
                            markers: vec![marker],
                        });
                    }
                }
                _ => {}
            }
        }
        offset = cell.previous_offset;
        if offset == 0 {
            return Ok(DirectChainResolution::Absent);
        }
    }
    if offset == 0 {
        Ok(DirectChainResolution::Absent)
    } else {
        Err(DirectMutationError::InvalidTransition)
    }
}

fn load_catalog_entry(
    mapping: &FabricRegionMapping,
    offset: u64,
) -> Result<Option<DirectDirectoryCatalogEntry>, DirectMutationError> {
    let mut observed_transition = false;
    for _ in 0..128 {
        let before = mapping
            .load_u64(offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if before == 0 {
            return Ok(None);
        }
        if before & 1 != 0 {
            observed_transition = true;
            std::hint::spin_loop();
            continue;
        }
        let bytes = mapping
            .read(offset, DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        let after = mapping
            .load_u64(offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if before == after {
            let entry = DirectDirectoryCatalogEntry::decode_le(&bytes)?;
            if entry.publication_sequence != after {
                return Err(DirectMutationError::Malformed);
            }
            return Ok(Some(entry));
        }
        observed_transition = true;
    }
    if observed_transition {
        Err(DirectMutationError::MembershipChanging)
    } else {
        Err(DirectMutationError::InvalidTransition)
    }
}

fn root_offset(lane: DirectMutationLaneGeometry, shard: u32) -> Result<u64, DirectMutationError> {
    if shard >= DIRECT_DIRECTORY_SHARDS {
        return Err(DirectMutationError::InvalidRange);
    }
    lane.lane
        .offset
        .checked_add(4096)
        .and_then(|offset| offset.checked_add(u64::from(shard) * DIRECT_DIRECTORY_SHARD_ROOT_BYTES))
        .filter(|offset| {
            offset + DIRECT_DIRECTORY_SHARD_ROOT_BYTES
                <= lane.lane.offset + DIRECT_MUTATION_LANE_CONTROL_BYTES
        })
        .ok_or(DirectMutationError::InvalidRange)
}

fn bakery_choosing_offset(
    lane: DirectMutationLaneGeometry,
    shard: u32,
) -> Result<u64, DirectMutationError> {
    bakery_word_offset(lane, BAKERY_CHOOSING_BASE, shard)
}

fn bakery_ticket_offset(
    lane: DirectMutationLaneGeometry,
    shard: u32,
) -> Result<u64, DirectMutationError> {
    bakery_word_offset(lane, BAKERY_TICKET_BASE, shard)
}

fn bakery_word_offset(
    lane: DirectMutationLaneGeometry,
    base: u64,
    shard: u32,
) -> Result<u64, DirectMutationError> {
    if shard >= DIRECT_DIRECTORY_SHARDS {
        return Err(DirectMutationError::InvalidRange);
    }
    lane.lane
        .offset
        .checked_add(base)
        .and_then(|offset| offset.checked_add(u64::from(shard) * 8))
        .filter(|offset| *offset + 8 <= lane.lane.offset + 4096)
        .ok_or(DirectMutationError::InvalidRange)
}

fn load_shard_root(
    mapping: &FabricRegionMapping,
    offset: u64,
) -> Result<DirectDirectoryShardRoot, DirectMutationError> {
    let mut last_observed = 0;
    let mut observed_change = false;
    for _ in 0..128 {
        let before = mapping
            .load_u64(offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        last_observed = before;
        if before == 0 || before & 1 != 0 {
            observed_change |= before & 1 != 0;
            std::hint::spin_loop();
            continue;
        }
        let bytes = mapping
            .read(offset, DIRECT_DIRECTORY_SHARD_ROOT_BYTES as usize)
            .map_err(|_| DirectMutationError::Malformed)?;
        let after = mapping
            .load_u64(offset, Ordering::Acquire)
            .map_err(|_| DirectMutationError::Malformed)?;
        if before == after {
            let root = DirectDirectoryShardRoot::decode_le(&bytes)?;
            if root.publication_sequence != after {
                return Err(DirectMutationError::Malformed);
            }
            return Ok(root);
        }
        observed_change = true;
    }
    if observed_change {
        return Err(DirectMutationError::SnapshotChanging);
    }
    eprintln!(
        "LEGOFS_DIRECT_MUTATION_SHARD_UNSTABLE offset={:#x} publication_sequence={} attempts=128",
        offset, last_observed
    );
    Err(DirectMutationError::InvalidTransition)
}

fn publish_shard_root(
    mapping: &FabricRegionMapping,
    offset: u64,
    expected: DirectDirectoryShardRoot,
    mut next: DirectDirectoryShardRoot,
) -> Result<DirectDirectoryShardRoot, DirectMutationError> {
    if load_shard_root(mapping, offset)? != expected {
        return Err(DirectMutationError::InvalidTransition);
    }
    let odd = expected
        .publication_sequence
        .checked_add(1)
        .ok_or(DirectMutationError::InvalidTransition)?;
    next.publication_sequence = odd
        .checked_add(1)
        .ok_or(DirectMutationError::InvalidTransition)?;
    let encoded = next.encode_le()?;
    mapping
        .store_u64(offset, odd, Ordering::Release)
        .map_err(|_| DirectMutationError::Malformed)?;
    mapping
        .write(offset + 8, &encoded[8..])
        .map_err(|_| DirectMutationError::Malformed)?;
    mapping
        .store_u64(offset, next.publication_sequence, Ordering::Release)
        .map_err(|_| DirectMutationError::Malformed)?;
    Ok(next)
}

fn decode_file_id(bytes: &[u8]) -> FileId {
    FileId {
        home_authority: read_u32(bytes, 0),
        home_generation: read_u32(bytes, 4),
        local_ino: read_u64(bytes, 8),
    }
}

fn encode_range(range: DirectMutationRange, bytes: &mut [u8]) {
    put_u64(bytes, 0, range.offset);
    put_u64(bytes, 8, range.length);
}

fn decode_range(bytes: &[u8]) -> DirectMutationRange {
    DirectMutationRange {
        offset: read_u64(bytes, 0),
        length: read_u64(bytes, 8),
    }
}

fn encode_txn_ref(reference: TxnRef, bytes: &mut [u8]) {
    debug_assert_eq!(bytes.len(), TXN_REF_BYTES);
    put_u32(bytes, 0, reference.authority);
    put_u32(bytes, 4, reference.format_generation);
    put_u64(bytes, 8, reference.segment_generation);
    put_u64(bytes, 16, reference.marker_offset);
    put_u32(bytes, 24, reference.txid.coordinator_authority);
    put_u32(bytes, 28, reference.txid.coordinator_generation);
    put_u64(bytes, 32, reference.txid.sequence);
    bytes[40..72].copy_from_slice(&reference.digest);
}

fn decode_txn_ref(bytes: &[u8]) -> Result<TxnRef, DirectMutationError> {
    if bytes.len() != TXN_REF_BYTES {
        return Err(DirectMutationError::Malformed);
    }
    let result = TxnRef {
        authority: read_u32(bytes, 0),
        format_generation: read_u32(bytes, 4),
        segment_generation: read_u64(bytes, 8),
        marker_offset: read_u64(bytes, 16),
        txid: TxId {
            coordinator_authority: read_u32(bytes, 24),
            coordinator_generation: read_u32(bytes, 28),
            sequence: read_u64(bytes, 32),
        },
        digest: bytes[40..72].try_into().unwrap(),
    };
    result
        .validate()
        .map_err(|_| DirectMutationError::InvalidBody)?;
    Ok(result)
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn put_i64(bytes: &mut [u8], offset: usize, value: i64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn read_i64(bytes: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use crate::serving_transport::bootstrap::ServingLaneRole;
    use crate::serving_transport::lane::{ClientLane, ServingRegionOwner};
    use crate::serving_transport::layout::DEFAULT_LANE_DEPTH;
    use std::fs::OpenOptions;

    fn txid(sequence: u64) -> TxId {
        TxId {
            coordinator_authority: 1,
            coordinator_generation: 7,
            sequence,
        }
    }

    fn marker(sequence: u64) -> TxnRef {
        TxnRef {
            authority: 1,
            format_generation: 3,
            segment_generation: 5,
            marker_offset: sequence * TXN_MARKER_BYTES,
            txid: txid(sequence + 1),
            digest: [0x5a; 32],
        }
    }

    fn lease() -> DirectMutationLease {
        DirectMutationLease {
            authority_id: 1,
            format_generation: 3,
            layout_digest: 0x1234,
            gate_publication_generation: 2,
            serving_incarnation: 9,
            session_generation: 11,
            lane_generation: 13,
            lane_id: 2,
            parent: FileId {
                home_authority: 1,
                home_generation: 4,
                local_ino: 10,
            },
            directory_incarnation: 6,
            lease_generation: 8,
            shard_mask: 0xff,
            region: DirectMutationRange {
                offset: 0x20_0000,
                length: 0x40_0000,
            },
            records: DirectMutationRange {
                offset: 0x20_0000,
                length: 0x10_0000,
            },
            markers: DirectMutationRange {
                offset: 0x30_0000,
                length: 0x10_0000,
            },
            metadata: DirectMutationRange {
                offset: 0x40_0000,
                length: 0x10_0000,
            },
            layouts: DirectMutationRange {
                offset: 0x50_0000,
                length: 0x10_0000,
            },
            inode_start: 100,
            inode_count: 64,
            inode_home_generation: 4,
            start_sequence: 0,
        }
    }

    #[test]
    fn apply_credit_bounds_every_append_without_waiting_for_d() {
        assert_eq!(DIRECT_MUTATION_APPLY_CREDIT, 64);
        assert!(validate_apply_credit(7, 63, 0).is_ok());
        assert_eq!(
            validate_apply_credit(7, 64, 0),
            Err(DirectMutationError::ApplyBackpressure {
                lane_id: 7,
                visible: 64,
                applied: 0,
            })
        );
        // No durable/retired cursor is involved in restoring apply credit.
        assert!(validate_apply_credit(7, 64, 1).is_ok());
        assert!(validate_apply_credit(7, 1064, 1001).is_ok());
        assert_eq!(
            validate_apply_credit(7, 3, 4),
            Err(DirectMutationError::InvalidTransition)
        );
    }

    #[test]
    fn lease_is_fixed_width_and_runtime_gate_bound() {
        let lease = lease();
        let encoded = lease.encode_le().unwrap();
        assert_eq!(encoded.len(), DIRECT_MUTATION_LEASE_BYTES);
        assert_eq!(DirectMutationLease::decode_le(&encoded).unwrap(), lease);

        let gate = ServingGateSnapshot::genesis_closed(1, 3, 0x1234, 9, 1, 2)
            .unwrap()
            .transition(ServingGateState::Serving, 9)
            .unwrap();
        lease.validate_runtime(gate, 2, 11, 13).unwrap();
        assert_eq!(
            lease.validate_runtime(gate, 2, 11, 14),
            Err(DirectMutationError::GateMismatch)
        );
    }

    #[test]
    fn geometry_page_separates_lane_writers_and_authority_cursors() {
        let layout = ServingRegionLayout::new(
            0,
            64 * 1024 * 1024 * 1024,
            64,
            crate::serving_transport::layout::DEFAULT_LANE_DEPTH,
            2 * 1024 * 1024,
        )
        .unwrap();
        let geometry = DirectMutationGeometry::new(layout).unwrap();
        assert!(geometry.lane_count > layout.client_lane_count());
        assert_eq!(geometry.lane_count, 59);
        assert_eq!(geometry.lane_stride, layout.protection_granularity);

        let mut lane_ranges = Vec::new();
        let mut cursor_offsets = Vec::new();
        for lane_id in 0..geometry.lane_count {
            let lane = geometry.lane(lane_id).unwrap();
            assert_eq!(lane.lane.offset % layout.protection_granularity, 0);
            assert_eq!(lane.lane.length % layout.protection_granularity, 0);
            assert_eq!(lane.capacity(), 1632);
            assert!(lane.lane.contains(lane.records.offset, lane.records.length));
            assert!(lane.lane.contains(lane.markers.offset, lane.markers.length));
            assert!(lane
                .lane
                .contains(lane.metadata.offset, lane.metadata.length));
            assert!(lane.lane.contains(lane.layouts.offset, lane.layouts.length));
            assert!(lane.lane.contains(lane.proofs.offset, lane.proofs.length));
            assert_eq!(
                lane.persisted_cursor_offset,
                lane.durable_cursor_offset + 24
            );
            lane_ranges.push(lane.lane);
            cursor_offsets.push(lane.durable_cursor_offset);
        }
        for pair in lane_ranges.windows(2) {
            assert_eq!(pair[0].end().unwrap(), pair[1].offset);
        }
        for pair in cursor_offsets.windows(2) {
            assert_eq!(pair[1] - pair[0], 64);
        }
        assert_eq!(
            lane_ranges.last().unwrap().end().unwrap(),
            geometry.arena.end().unwrap()
        );

        let regular_file_layout = ServingRegionLayout::new(
            0,
            64 * 1024 * 1024 * 1024,
            64,
            crate::serving_transport::layout::DEFAULT_LANE_DEPTH,
            4096,
        )
        .unwrap();
        let regular_file_geometry = DirectMutationGeometry::new(regular_file_layout).unwrap();
        assert_eq!(regular_file_layout.client_lane_count(), 44);
        assert_eq!(regular_file_geometry.lane_count, 44 * 8);
        assert_eq!(regular_file_geometry.lane_stride, 256 * 1024);
        assert!(
            regular_file_layout.direct_directory_catalog_length
                + regular_file_layout.direct_mutation_arena_length
                + regular_file_layout.direct_durable_cursor_length
                <= (regular_file_layout.metadata_segment_length
                    - regular_file_layout.metadata_anchor_length)
                    / 2
        );
    }

    #[test]
    fn write_proofs_advance_only_one_contiguous_producer_prefix() {
        let path = std::env::temp_dir().join(format!(
            "legofs-direct-write-proof-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        ServingRegionOwner::initialize(Arc::clone(&mapping), layout, 3, layout.layout_digest())
            .unwrap()
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 11, 13)
            .unwrap();
        let gate = CxlServingGate::initialize_genesis(Arc::clone(&mapping), layout, 1, 3, 9, 1, 2)
            .unwrap();
        let serving = gate
            .transition(gate.current().unwrap(), ServingGateState::Serving, 9)
            .unwrap();
        let geometry = DirectMutationGeometry::new(layout).unwrap();
        let lane = geometry.lane(0).unwrap();
        let lease = DirectMutationLease {
            authority_id: 1,
            format_generation: 3,
            layout_digest: layout.layout_digest(),
            gate_publication_generation: serving.publication_generation,
            serving_incarnation: serving.serving_incarnation,
            session_generation: 11,
            lane_generation: 13,
            lane_id: 0,
            parent: FileId {
                home_authority: 1,
                home_generation: 4,
                local_ino: 10,
            },
            directory_incarnation: 5,
            lease_generation: 7,
            shard_mask: u64::MAX,
            region: lane.lane,
            records: lane.records,
            markers: lane.markers,
            metadata: lane.metadata,
            layouts: lane.layouts,
            inode_start: 100,
            inode_count: 64,
            inode_home_generation: 4,
            start_sequence: 0,
        };
        DirectDirectoryCatalog::open(Arc::clone(&mapping), layout)
            .unwrap()
            .publish_lease(lease, 1)
            .unwrap();
        let writer = DirectMutationWriter::open(Arc::clone(&mapping), layout, lease).unwrap();
        let target = FileId {
            home_authority: 1,
            home_generation: 4,
            local_ino: 101,
        };
        for sequence in 0..4u64 {
            let marker = marker(20 + sequence);
            let body = DirectWriteDeltaBody {
                file: target,
                owner: 7,
                ofd_id: 9,
                ofd_token: [0x33; 32],
                arena_lease: LifecycleLease {
                    op_id: 41 + sequence,
                    owner: 7,
                    file_id: u64::MAX,
                    range: LogicalRange::new((41 + sequence) * 2 * 1024 * 1024, 4096).unwrap(),
                    extent_id: 51 + sequence,
                    extent_generation: 3,
                    lease_epoch: 9,
                    prepared_layout_epoch: 11,
                },
                file_range: LogicalRange::new(sequence * 4096, 4096).unwrap(),
                dirty_span: LifecycleDirtySpan {
                    offset: 0,
                    length: 4096,
                },
                new_file_size: (sequence + 1) * 4096,
                zero_initialized: true,
                writer_persisted: false,
                marker,
            };
            let record = DirectMutationRecord {
                sequence,
                writer_state: DirectMutationWriterState::Sealed,
                txid: marker.txid,
                lease_generation: lease.lease_generation,
                body: DirectMutationBody::WriteDelta(body),
            };
            mapping
                .write(
                    lane.records.offset + sequence * DIRECT_MUTATION_RECORD_BYTES as u64,
                    &record.encode_le().unwrap(),
                )
                .unwrap();
        }
        mapping
            .store_u64(lane.visible_cursor_offset, 4, Ordering::Release)
            .unwrap();
        let authority = AuthorityMutationReader::open(Arc::clone(&mapping), layout, 0).unwrap();
        let proof = |record_sequence, byte| DirectWriteProofCell {
            record_sequence,
            provider_generation: 19,
            completion_sequence: record_sequence + 1,
            evidence_digest: [byte; 32],
        };
        authority
            .publish_write_disposition(0, DirectWriteDisposition::WriterProofRequired)
            .unwrap();
        assert_eq!(writer.write_disposition_at(0).unwrap(), None);
        mapping
            .store_u64(lane.applied_cursor_offset, 1, Ordering::Release)
            .unwrap();
        assert_eq!(
            writer.write_disposition_at(0).unwrap(),
            Some(DirectWriteDisposition::WriterProofRequired)
        );
        assert_eq!(authority.write_proof_at(2).unwrap(), None);
        assert_eq!(writer.publish_write_proof(proof(2, 3)).unwrap(), 0);
        assert_eq!(authority.persisted_cursor().unwrap(), 0);
        assert_eq!(writer.publish_write_proof(proof(0, 1)).unwrap(), 1);
        assert_eq!(authority.persisted_cursor().unwrap(), 1);
        assert_eq!(writer.publish_write_proof(proof(1, 2)).unwrap(), 3);
        assert_eq!(authority.write_proof_at(2).unwrap(), Some(proof(2, 3)));
        authority
            .publish_write_disposition(3, DirectWriteDisposition::ProofNotRequired)
            .unwrap();
        mapping
            .store_u64(lane.applied_cursor_offset, 4, Ordering::Release)
            .unwrap();
        assert_eq!(writer.acknowledge_proof_not_required(3).unwrap(), 4);
        assert_eq!(authority.persisted_cursor().unwrap(), 4);
        mapping
            .store_u64(lane.durable_cursor_offset, 4, Ordering::Release)
            .unwrap();
        mapping
            .store_u64(lane.retired_cursor_offset, 4, Ordering::Release)
            .unwrap();
        mapping
            .write(
                lane.proofs.offset + 3 * DIRECT_WRITE_PROOF_BYTES as u64,
                &[0; DIRECT_WRITE_PROOF_BYTES],
            )
            .unwrap();
        assert_eq!(
            writer.write_disposition_at(3).unwrap(),
            Some(DirectWriteDisposition::ProofNotRequired),
            "a delayed receipt uses real D after its cell has been reclaimed"
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn two_mappings_publish_and_jointly_validate_direct_create() {
        let path = std::env::temp_dir().join(format!(
            "legofs-direct-mutation-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);

        let owner_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let owner = ServingRegionOwner::initialize(
            Arc::clone(&owner_mapping),
            layout,
            3,
            layout.layout_digest(),
        )
        .unwrap();
        owner
            .initialize_lane(0, ServingLaneRole::CLIENT_FS, 11, 13)
            .unwrap();
        let gate =
            CxlServingGate::initialize_genesis(Arc::clone(&owner_mapping), layout, 1, 3, 9, 1, 2)
                .unwrap();
        let serving_gate = gate
            .transition(gate.current().unwrap(), ServingGateState::Serving, 9)
            .unwrap();
        let geometry = DirectMutationGeometry::new(layout).unwrap();
        let lane_geometry = geometry.lane(0).unwrap();
        let parent = FileId {
            home_authority: 1,
            home_generation: 4,
            local_ino: 10,
        };
        let lease = DirectMutationLease {
            authority_id: 1,
            format_generation: 3,
            layout_digest: layout.layout_digest(),
            gate_publication_generation: serving_gate.publication_generation,
            serving_incarnation: serving_gate.serving_incarnation,
            session_generation: 11,
            lane_generation: 13,
            lane_id: 0,
            parent,
            directory_incarnation: 5,
            lease_generation: 7,
            shard_mask: u64::MAX,
            region: lane_geometry.lane,
            records: lane_geometry.records,
            markers: lane_geometry.markers,
            metadata: lane_geometry.metadata,
            layouts: lane_geometry.layouts,
            inode_start: 100,
            inode_count: 64,
            inode_home_generation: 4,
            start_sequence: 0,
        };
        let catalog = DirectDirectoryCatalog::open(Arc::clone(&owner_mapping), layout).unwrap();
        catalog.publish_lease(lease, 1).unwrap();

        let writer_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let writer = Arc::new(DirectMutationWriter::open(writer_mapping, layout, lease).unwrap());
        // Exercise the real mapped authority cursor independently of D. The
        // credit probe is read-only even when denying the proposed append.
        let before = owner_mapping.read(lane_geometry.lane.offset, 8192).unwrap();
        assert!(matches!(
            writer.check_apply_credit(64),
            Err(DirectMutationError::ApplyBackpressure {
                visible: 64,
                applied: 0,
                ..
            })
        ));
        assert_eq!(
            owner_mapping.read(lane_geometry.lane.offset, 8192).unwrap(),
            before
        );
        owner_mapping
            .store_u64(lane_geometry.applied_cursor_offset, 1, Ordering::Release)
            .unwrap();
        assert!(writer.check_apply_credit(64).is_ok());
        assert_eq!(
            owner_mapping
                .load_u64(lane_geometry.durable_cursor_offset, Ordering::Acquire)
                .unwrap(),
            0
        );
        // Restore the empty fixture; no real publication was injected above.
        owner_mapping
            .store_u64(lane_geometry.applied_cursor_offset, 0, Ordering::Release)
            .unwrap();
        let reader_mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let reader =
            DirectDirectoryReader::open(Arc::clone(&reader_mapping), layout, 1, 3).unwrap();
        let lane = ClientLane::open(
            reader_mapping,
            layout,
            0,
            ServingLaneRole::CLIENT_FS,
            3,
            layout.layout_digest(),
            11,
            13,
        )
        .unwrap();
        let authority_reader =
            AuthorityMutationReader::open(Arc::clone(&owner_mapping), layout, 0).unwrap();
        let dentry = DentryKey::new(parent, b"alpha").unwrap();
        let file = FileId {
            home_authority: 1,
            home_generation: 4,
            local_ino: 100,
        };
        let shard_guard = writer.lock_create(&dentry).unwrap();
        let prepared = writer
            .prepare_create(
                &shard_guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 1000,
                    gid: 1000,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 20,
                    mtime: 20,
                    ctime: 20,
                },
                txid(1),
                7,
                9,
            )
            .unwrap();
        assert_eq!(
            reader.lookup(&lane, parent, b"alpha").unwrap(),
            DirectDirectoryLookupOutcome::NotFound
        );
        let sealed = writer.seal_create(prepared).unwrap();
        let published_marker_offset = sealed.0.marker_offset;
        let published_root_offset = sealed.0.root_offset;
        assert_eq!(
            reader.lookup(&lane, parent, b"alpha").unwrap(),
            DirectDirectoryLookupOutcome::NotFound
        );
        assert_eq!(
            writer.publish_create_visible(&shard_guard, sealed).unwrap(),
            1
        );
        drop(shard_guard);
        match reader.lookup(&lane, parent, b"alpha").unwrap() {
            DirectDirectoryLookupOutcome::Hit {
                file: observed,
                inode,
                layout,
                ..
            } => {
                assert_eq!(observed, file);
                assert_eq!(inode.file_id, file);
                assert_eq!(inode.metadata.size, 0);
                assert!(layout.is_none());
            }
            outcome => panic!("unexpected lookup outcome: {:?}", outcome),
        }
        let snapshot_admission = lane.enter_direct_metadata_read().unwrap();
        let snapshot = reader
            .snapshot_admitted(&snapshot_admission, parent)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.directory_incarnation, lease.directory_incarnation);
        assert!(snapshot.entries.iter().any(|entry| matches!(
            entry,
            DirectDirectorySnapshotEntry::Present { dentry, file: observed, .. }
                if dentry.name == b"alpha" && *observed == file
        )));
        drop(snapshot_admission);

        let file_version_guard = writer.lock_create(&dentry).unwrap();
        let arena_lease = LifecycleLease {
            op_id: 41,
            owner: 7,
            file_id: u64::MAX,
            range: LogicalRange::new(41 * 2 * 1024 * 1024, 4096).unwrap(),
            extent_id: 51,
            extent_generation: 3,
            lease_epoch: 9,
            prepared_layout_epoch: 11,
        };
        let grant = LifecycleDirectGrant {
            lease: arena_lease,
            region_id: crate::fabric::FabricRegionId::from_u128(0x1234),
            mapping_offset: layout.data_pool_offset,
            mapping_length: 2 * 1024 * 1024,
            data_length: 4096,
            data_offset: 0,
            physical: crate::lifecycle::LifecyclePhysicalRef::SmallCell(
                crate::small_segment::SmallCellRef {
                    segment_id: 61,
                    segment_generation: 5,
                    cell_index: 0,
                    cell_generation: 3,
                },
            ),
        };
        let version = writer
            .prepare_file_version_and_release(
                &file_version_guard,
                &dentry,
                file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o640,
                    uid: 1000,
                    gid: 1000,
                    nlink: 1,
                    size: 3901,
                    blocks: 8,
                    atime: 20,
                    mtime: 22,
                    ctime: 22,
                },
                2,
                txid(3),
                7,
                9,
                direct_ofd_token(lease, file, 7, 9).unwrap(),
                grant,
                LogicalRange::new(0, 4096).unwrap(),
                LifecycleDirtySpan {
                    offset: 0,
                    length: 3901,
                },
                true,
                false,
            )
            .unwrap();
        let version = writer.seal_file_version(version).unwrap();
        assert_eq!(
            writer
                .publish_file_version_visible(&file_version_guard, &dentry, version)
                .unwrap(),
            2
        );
        drop(file_version_guard);
        match reader.lookup(&lane, parent, b"alpha").unwrap() {
            DirectDirectoryLookupOutcome::Hit {
                file: observed,
                inode,
                layout: Some(layout),
                ..
            } => {
                assert_eq!(observed, file);
                assert_eq!(inode.version, 2);
                assert_eq!(inode.metadata.size, 3901);
                assert_eq!(layout.entry.range, LogicalRange::new(0, 4096).unwrap());
                assert_eq!(layout.entry.physical, grant.physical);
                assert!(layout.entry.publication.is_none());
            }
            outcome => panic!("unexpected version lookup outcome: {:?}", outcome),
        }

        let lane_one_geometry = geometry.lane(1).unwrap();
        let lane_one_lease = DirectMutationLease {
            authority_id: lease.authority_id,
            format_generation: lease.format_generation,
            layout_digest: lease.layout_digest,
            gate_publication_generation: lease.gate_publication_generation,
            serving_incarnation: lease.serving_incarnation,
            session_generation: 17,
            lane_generation: 19,
            lane_id: 1,
            parent,
            directory_incarnation: lease.directory_incarnation,
            lease_generation: lease.lease_generation + 1,
            shard_mask: u64::MAX,
            region: lane_one_geometry.lane,
            records: lane_one_geometry.records,
            markers: lane_one_geometry.markers,
            metadata: lane_one_geometry.metadata,
            layouts: lane_one_geometry.layouts,
            inode_start: lease.inode_start + u64::from(lease.inode_count),
            inode_count: lease.inode_count,
            inode_home_generation: lease.inode_home_generation,
            start_sequence: 0,
        };
        // A joining lane is not reachable yet, so its control state must be
        // prepared before the authority closes the published membership. An
        // already-admitted writer must remain valid while the authority waits
        // for its ticket, and initializing the new lane must not sweep the
        // unreachable record payload.
        let stale_record = [0xa5; DIRECT_MUTATION_RECORD_BYTES];
        owner_mapping
            .write(lane_one_geometry.records.offset, &stale_record)
            .unwrap();
        let join_dentry = DentryKey::new(parent, b"join-proof").unwrap();
        let join_guard = writer.lock_create(&join_dentry).unwrap();
        let catalog_capacity =
            geometry.directory_catalog.length / DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        let primary_offset = geometry.directory_catalog.offset
            + (directory_catalog_hash(parent) % catalog_capacity)
                * DIRECT_DIRECTORY_CATALOG_ENTRY_BYTES;
        assert_eq!(
            load_catalog_entry(&owner_mapping, primary_offset)
                .unwrap()
                .unwrap()
                .parent,
            parent
        );
        let publisher_mapping = Arc::clone(&owner_mapping);
        let publisher = std::thread::spawn(move || {
            DirectDirectoryCatalog::open(publisher_mapping, layout)
                .unwrap()
                .publish_lease(lane_one_lease, 2)
                .unwrap();
        });
        let mut observed_closing = false;
        for _ in 0..100_000 {
            if owner_mapping
                .load_u64(primary_offset, Ordering::Acquire)
                .unwrap()
                & 1
                != 0
            {
                observed_closing = true;
                break;
            }
            std::thread::yield_now();
        }
        assert!(observed_closing, "membership join never entered closing");
        assert_eq!(
            load_shard_root(&owner_mapping, root_offset(lane_one_geometry, 0).unwrap())
                .unwrap()
                .lease_generation,
            lane_one_lease.lease_generation
        );
        assert_eq!(
            reader.lookup(&lane, parent, b"membership-retry").unwrap(),
            DirectDirectoryLookupOutcome::MembershipChanging
        );
        join_guard.validate(&join_dentry).unwrap();
        drop(join_guard);
        publisher.join().unwrap();
        assert_eq!(
            owner_mapping
                .read(
                    lane_one_geometry.records.offset,
                    DIRECT_MUTATION_RECORD_BYTES
                )
                .unwrap(),
            stale_record
        );
        let lane_one_writer = Arc::new(
            DirectMutationWriter::open(
                Arc::new(
                    FabricRegionMapping::open(
                        &path,
                        layout.region_offset,
                        layout.region_length,
                        FabricMapAccess::ReadWrite,
                    )
                    .unwrap(),
                ),
                layout,
                lane_one_lease,
            )
            .unwrap(),
        );

        // Both producer lanes contend using only their own choosing/ticket
        // words. A second initiator cannot enter until the first guard clears
        // its ticket; no cross-initiator compare-exchange is required.
        let contention_dentry = DentryKey::new(parent, b"shared-ior-file").unwrap();
        let (first_locked_tx, first_locked_rx) = std::sync::mpsc::channel();
        let (release_first_tx, release_first_rx) = std::sync::mpsc::channel();
        let first_writer = Arc::clone(&writer);
        let first_dentry = contention_dentry.clone();
        let first = std::thread::spawn(move || {
            let guard = first_writer.lock_create(&first_dentry).unwrap();
            first_locked_tx.send(()).unwrap();
            release_first_rx.recv().unwrap();
            drop(guard);
        });
        first_locked_rx.recv().unwrap();
        let (second_locked_tx, second_locked_rx) = std::sync::mpsc::channel();
        let (budget_reached_tx, budget_reached_rx) = std::sync::mpsc::channel();
        let (continue_wait_tx, continue_wait_rx) = std::sync::mpsc::channel();
        let second_writer = Arc::clone(&lane_one_writer);
        let second_dentry = contention_dentry.clone();
        let second = std::thread::spawn(move || {
            let mut reported = false;
            let guard = second_writer
                .lock_create_observed(&second_dentry, |observations| {
                    if observations >= 1_000_000 && !reported {
                        reported = true;
                        budget_reached_tx.send(()).unwrap();
                        continue_wait_rx.recv().unwrap();
                    }
                })
                .unwrap();
            second_locked_tx.send(()).unwrap();
            drop(guard);
        });
        // Force the old hard limit without timing-dependent sleeps: a live
        // peer still legitimately owns the ticket. Observations are not an
        // invalid-state witness and must not turn last close into EIO.
        budget_reached_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .unwrap();
        assert!(
            second_locked_rx
                .recv_timeout(std::time::Duration::from_millis(10))
                .is_err(),
            "the second producer entered the same shard while its peer held a bakery ticket"
        );
        release_first_tx.send(()).unwrap();
        first.join().unwrap();
        continue_wait_tx.send(()).unwrap();
        second_locked_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the second producer must make progress after release");
        second.join().unwrap();

        let beta_file = FileId {
            home_authority: 1,
            home_generation: 4,
            local_ino: lane_one_lease.inode_start,
        };
        let beta_dentry = DentryKey::new(parent, b"beta").unwrap();
        let beta_guard = lane_one_writer.lock_create(&beta_dentry).unwrap();
        let beta = lane_one_writer
            .prepare_create(
                &beta_guard,
                &beta_dentry,
                beta_file,
                DirectStatMetadata {
                    mode: libc::S_IFREG | 0o600,
                    uid: 1001,
                    gid: 1001,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 21,
                    mtime: 21,
                    ctime: 21,
                },
                txid(2),
                11,
                13,
            )
            .unwrap();
        let beta = lane_one_writer.seal_create(beta).unwrap();
        lane_one_writer
            .publish_create_visible(&beta_guard, beta)
            .unwrap();
        drop(beta_guard);
        assert!(matches!(
            reader.lookup(&lane, parent, b"beta").unwrap(),
            DirectDirectoryLookupOutcome::Hit { file, .. } if file == beta_file
        ));
        let beta_release_guard = lane_one_writer.lock_create(&beta_dentry).unwrap();
        let beta_release = lane_one_writer
            .prepare_writer_release(
                &beta_release_guard,
                &beta_dentry,
                beta_file,
                1,
                txid(4),
                direct_ofd_token(lane_one_lease, beta_file, 11, 13).unwrap(),
            )
            .unwrap();
        let beta_release = lane_one_writer.seal_writer_release(beta_release).unwrap();
        lane_one_writer
            .publish_writer_release_visible(&beta_release_guard, &beta_dentry, beta_release)
            .unwrap();
        drop(beta_release_guard);
        // Authority progress may lag behind an entire syscall phase. A later
        // unlink can therefore be visible before the earlier empty-file
        // WriterRelease is materialized. The immutable historical Present
        // node remains the release proof even though the current head is a
        // tombstone.
        let beta_unlink_guard = lane_one_writer.lock_create(&beta_dentry).unwrap();
        let beta_unlink = lane_one_writer
            .prepare_unlink(&beta_unlink_guard, &beta_dentry, beta_file, txid(5), 11)
            .unwrap();
        let beta_unlink = lane_one_writer.seal_unlink(beta_unlink).unwrap();
        lane_one_writer
            .publish_unlink_visible(&beta_unlink_guard, beta_unlink)
            .unwrap();
        drop(beta_unlink_guard);
        assert!(matches!(
            reader.lookup(&lane, parent, b"beta").unwrap(),
            DirectDirectoryLookupOutcome::Tombstoned { .. }
        ));
        let lane_one_authority =
            AuthorityMutationReader::open(Arc::clone(&owner_mapping), layout, 1).unwrap();
        assert!(lane_one_authority
            .visible_create_at(lane_one_lease, 0)
            .unwrap()
            .is_some());
        assert!(!lane_one_writer.publication_applied(0).unwrap());
        lane_one_authority.mark_applied(0).unwrap();
        assert!(lane_one_writer.publication_applied(0).unwrap());
        lane_one_authority.mark_durable(0).unwrap();
        let release = lane_one_authority
            .visible_writer_release_at(lane_one_lease, 1, &beta_dentry, beta_file, 11, 13, 1)
            .unwrap()
            .unwrap();
        assert_eq!(release.body.file, beta_file);
        lane_one_authority.mark_applied(1).unwrap();
        lane_one_authority.mark_durable(1).unwrap();
        let unlink = lane_one_authority
            .visible_unlink_at(lane_one_lease, 2)
            .unwrap()
            .unwrap();
        assert_eq!(unlink.body.file, beta_file);
        lane_one_authority.mark_applied(2).unwrap();
        lane_one_authority.mark_durable(2).unwrap();
        let visible = authority_reader.next_visible().unwrap().unwrap();
        assert_eq!(visible.sequence, 0);
        let materialized = authority_reader
            .visible_create_at(lease, 0)
            .unwrap()
            .unwrap();
        assert_eq!(materialized.dentry, dentry);
        assert_eq!(materialized.file, file);
        assert_eq!(materialized.owner, 7);
        assert_eq!(materialized.ofd_id, 9);
        authority_reader.mark_applied(0).unwrap();
        assert_eq!(authority_reader.mark_durable(0).unwrap(), 1);
        let visible_version = authority_reader.next_visible().unwrap().unwrap();
        let DirectMutationBody::FileVersion(version) = visible_version.body else {
            panic!("expected a visible file-version record")
        };
        assert_eq!(version.file, file);
        assert_eq!(version.lifecycle_item().unwrap().request.range.length, 4096);
        let materialized_version = authority_reader
            .visible_file_version_at(lease, 1, &dentry)
            .unwrap()
            .unwrap();
        assert_eq!(materialized_version.body, version);
        assert_eq!(
            materialized_version
                .body
                .lifecycle_item()
                .unwrap()
                .request
                .file_id,
            file.local_ino
        );
        authority_reader.mark_applied(1).unwrap();
        assert_eq!(authority_reader.mark_durable(1).unwrap(), 2);
        assert!(authority_reader.next_visible().unwrap().is_none());

        let original_marker = owner_mapping
            .read(
                published_marker_offset,
                DIRECT_MUTATION_MARKER_BYTES as usize,
            )
            .unwrap();
        let mut corrupt_marker = original_marker.clone();
        corrupt_marker[72] ^= 1;
        owner_mapping
            .write(published_marker_offset, &corrupt_marker)
            .unwrap();
        assert!(reader.lookup(&lane, parent, b"alpha").is_err());
        let corrupt_snapshot_admission = lane.enter_direct_metadata_read().unwrap();
        assert!(reader
            .snapshot_admitted(&corrupt_snapshot_admission, parent)
            .is_err());
        drop(corrupt_snapshot_admission);
        owner_mapping
            .write(published_marker_offset, &original_marker)
            .unwrap();

        let stable_root = load_shard_root(&owner_mapping, published_root_offset).unwrap();
        owner_mapping
            .store_u64(
                published_root_offset,
                stable_root.publication_sequence + 1,
                Ordering::Release,
            )
            .unwrap();
        assert!(reader.lookup(&lane, parent, b"alpha").is_err());
        let odd_root_snapshot_admission = lane.enter_direct_metadata_read().unwrap();
        assert!(reader
            .snapshot_admitted(&odd_root_snapshot_admission, parent)
            .is_err());
        drop(odd_root_snapshot_admission);
        owner_mapping
            .store_u64(
                published_root_offset,
                stable_root.publication_sequence,
                Ordering::Release,
            )
            .unwrap();
        assert!(matches!(
            reader.lookup(&lane, parent, b"alpha").unwrap(),
            DirectDirectoryLookupOutcome::Hit { .. }
        ));

        let unlink_guard = writer.lock_create(&dentry).unwrap();
        let unlink = writer
            .prepare_unlink(&unlink_guard, &dentry, file, txid(5), 7)
            .unwrap();
        let unlink = writer.seal_unlink(unlink).unwrap();
        assert_eq!(
            writer
                .publish_unlink_visible(&unlink_guard, unlink)
                .unwrap(),
            3
        );
        drop(unlink_guard);
        let first_tombstone_logical_sequence = match reader.lookup(&lane, parent, b"alpha").unwrap()
        {
            DirectDirectoryLookupOutcome::Tombstoned {
                producer_lane_id,
                producer_record_sequence: 2,
                producer_logical_sequence,
            } if producer_lane_id == lease.lane_id => producer_logical_sequence,
            outcome => panic!("unexpected first tombstone outcome: {:?}", outcome),
        };
        let snapshot_admission = lane.enter_direct_metadata_read().unwrap();
        let snapshot = reader
            .snapshot_admitted(&snapshot_admission, parent)
            .unwrap()
            .unwrap();
        assert!(snapshot.entries.iter().any(|entry| matches!(
            entry,
            DirectDirectorySnapshotEntry::Tombstone { dentry }
                if dentry.name == b"alpha"
        )));
        drop(snapshot_admission);
        let historical_version = authority_reader
            .visible_file_version_at(lease, 1, &dentry)
            .unwrap()
            .unwrap();
        assert_eq!(historical_version.body.file, file);
        assert_eq!(historical_version.body.version, 2);
        let visible_unlink = authority_reader.next_visible().unwrap().unwrap();
        assert!(matches!(visible_unlink.body, DirectMutationBody::Unlink(_)));
        let materialized_unlink = authority_reader
            .visible_unlink_at(lease, 2)
            .unwrap()
            .unwrap();
        assert_eq!(materialized_unlink.dentry, dentry);
        assert_eq!(materialized_unlink.body.file, file);
        authority_reader.mark_applied(2).unwrap();
        assert_eq!(authority_reader.mark_durable(2).unwrap(), 3);
        assert!(authority_reader.next_visible().unwrap().is_none());

        // A tombstone may target an immutable-base inode allocated by an old
        // lease. Inode grants constrain create allocation, not namespace
        // removal; the authority later verifies this exact FileId against
        // the current base before applying the unlink.
        let base_dentry = DentryKey::new(parent, b"base-only").unwrap();
        let base_file = FileId {
            home_authority: lease.authority_id,
            home_generation: lease.inode_home_generation,
            local_ino: lease.inode_start + u64::from(lease.inode_count) + 37,
        };
        let base_metadata = DirectStatMetadata {
            mode: libc::S_IFREG as u32 | 0o640,
            uid: 1000,
            gid: 1000,
            nlink: 1,
            size: 4096,
            blocks: 8,
            atime: 11,
            mtime: 12,
            ctime: 13,
        };
        let base_guard = writer.lock_create(&base_dentry).unwrap();
        let base_unlink = writer
            .prepare_unlink_from_base(
                &base_guard,
                &base_dentry,
                base_file,
                base_metadata,
                txid(6),
                8,
            )
            .unwrap();
        let base_unlink = writer.seal_unlink(base_unlink).unwrap();
        assert_eq!(
            writer
                .publish_unlink_visible(&base_guard, base_unlink)
                .unwrap(),
            4
        );
        drop(base_guard);
        assert!(matches!(
            reader.lookup(&lane, parent, b"base-only").unwrap(),
            DirectDirectoryLookupOutcome::Tombstoned {
                producer_lane_id,
                producer_record_sequence: 3,
                ..
            } if producer_lane_id == lease.lane_id
        ));
        let materialized_base_unlink = authority_reader
            .visible_unlink_at(lease, 3)
            .unwrap()
            .unwrap();
        assert_eq!(materialized_base_unlink.body.file, base_file);
        authority_reader.mark_applied(3).unwrap();
        assert_eq!(authority_reader.mark_durable(3).unwrap(), 4);

        // A later producer may recreate the same name after the first lane's
        // tombstone. Per-dentry logical order selects the newer peer create,
        // and an authority-applied proof lets the first lane append a
        // V-before-D tombstone without a serving command. The intervening
        // base-only mutation also proves that unrelated names need no shared
        // directory-wide sequence.
        let peer_file = FileId {
            home_authority: lane_one_lease.authority_id,
            home_generation: lane_one_lease.inode_home_generation,
            local_ino: lane_one_lease.inode_start + 1,
        };
        let peer_guard = lane_one_writer.lock_create(&dentry).unwrap();
        let peer_create = lane_one_writer
            .prepare_create_after_applied_tombstone(
                &peer_guard,
                &dentry,
                peer_file,
                DirectStatMetadata {
                    mode: libc::S_IFREG as u32 | 0o600,
                    uid: 1001,
                    gid: 1001,
                    nlink: 1,
                    size: 0,
                    blocks: 0,
                    atime: 30,
                    mtime: 30,
                    ctime: 30,
                },
                first_tombstone_logical_sequence,
                txid(7),
                11,
                15,
            )
            .unwrap();
        let peer_create = lane_one_writer.seal_create(peer_create).unwrap();
        assert_eq!(
            lane_one_writer
                .publish_create_visible(&peer_guard, peer_create)
                .unwrap(),
            4
        );
        drop(peer_guard);
        let (peer_record_sequence, peer_logical_sequence, peer_inode) =
            match reader.lookup(&lane, parent, b"alpha").unwrap() {
                DirectDirectoryLookupOutcome::Hit {
                    producer_lane_id,
                    producer_record_sequence,
                    producer_logical_sequence,
                    file,
                    inode,
                    ..
                } if producer_lane_id == lane_one_lease.lane_id && file == peer_file => {
                    (producer_record_sequence, producer_logical_sequence, inode)
                }
                outcome => panic!("unexpected cross-lane create outcome: {:?}", outcome),
            };
        assert!(!reader
            .publication_applied(lane_one_lease.lane_id, peer_record_sequence)
            .unwrap());
        assert_eq!(
            reader.lane_apply_progress(lane_one_lease.lane_id).unwrap(),
            (peer_record_sequence + 1, peer_record_sequence)
        );
        assert!(lane_one_authority
            .visible_create_at(lane_one_lease, peer_record_sequence)
            .unwrap()
            .is_some());
        lane_one_authority
            .mark_applied(peer_record_sequence)
            .unwrap();
        assert!(reader
            .publication_applied(lane_one_lease.lane_id, peer_record_sequence)
            .unwrap());
        assert_eq!(
            reader.lane_apply_progress(lane_one_lease.lane_id).unwrap(),
            (peer_record_sequence + 1, peer_record_sequence + 1)
        );
        lane_one_authority
            .mark_durable(peer_record_sequence)
            .unwrap();

        let peer_unlink_guard = writer.lock_create(&dentry).unwrap();
        let peer_unlink = writer
            .prepare_unlink_from_applied_overlay(
                &peer_unlink_guard,
                &dentry,
                peer_file,
                peer_inode.metadata,
                peer_logical_sequence,
                txid(8),
                7,
            )
            .unwrap();
        let peer_unlink = writer.seal_unlink(peer_unlink).unwrap();
        assert_eq!(
            writer
                .publish_unlink_visible(&peer_unlink_guard, peer_unlink)
                .unwrap(),
            5
        );
        drop(peer_unlink_guard);
        assert!(matches!(
            reader.lookup(&lane, parent, b"alpha").unwrap(),
            DirectDirectoryLookupOutcome::Tombstoned {
                producer_lane_id,
                producer_record_sequence: 4,
                ..
            } if producer_lane_id == lease.lane_id
        ));
        assert!(authority_reader
            .visible_unlink_at(lease, 4)
            .unwrap()
            .is_some());
        authority_reader.mark_applied(4).unwrap();
        assert_eq!(authority_reader.mark_durable(4).unwrap(), 5);

        // A real gate change must still cancel a blocked waiter promptly.
        // It clears its own ticket, never the legitimate peer's ticket.
        let held = writer.lock_create(&dentry).unwrap();
        let shard = (dentry.name_digest & u64::from(DIRECT_DIRECTORY_SHARDS - 1)) as u32;
        let peer_ticket_offset = bakery_ticket_offset(lane_geometry, shard).unwrap();
        let own_ticket_offset = bakery_ticket_offset(lane_one_geometry, shard).unwrap();
        let peer_ticket = owner_mapping
            .load_u64(peer_ticket_offset, Ordering::SeqCst)
            .unwrap();
        assert_ne!(peer_ticket, 0);
        let error = lane_one_writer
            .lock_create_observed(&dentry, |observations| {
                if observations == BAKERY_WAIT_QUANTUM {
                    gate.transition(
                        gate.current().unwrap(),
                        ServingGateState::AdmissionClosed,
                        9,
                    )
                    .unwrap();
                }
            })
            .unwrap_err();
        assert_eq!(error, DirectMutationError::GateMismatch);
        assert_eq!(
            owner_mapping
                .load_u64(own_ticket_offset, Ordering::SeqCst)
                .unwrap(),
            0
        );
        assert_eq!(
            owner_mapping
                .load_u64(peer_ticket_offset, Ordering::SeqCst)
                .unwrap(),
            peer_ticket
        );
        drop(held);
        assert_eq!(
            reader.lookup(&lane, parent, b"alpha").unwrap(),
            DirectDirectoryLookupOutcome::Retry
        );
        assert_eq!(
            catalog.publish_lease(lease, 2),
            Err(DirectMutationError::InvalidTransition)
        );

        drop(lane);
        drop(owner);
        drop(owner_mapping);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn lease_rejects_corruption_reserved_bytes_and_overlaps() {
        let encoded = lease().encode_le().unwrap();
        for offset in [0usize, 6, 24, 60, 120, 196, 216, 248] {
            let mut damaged = encoded;
            damaged[offset] ^= 1;
            assert!(
                DirectMutationLease::decode_le(&damaged).is_err(),
                "corruption at byte {} was accepted",
                offset
            );
        }
        let mut overlapping = lease();
        overlapping.markers = overlapping.records;
        assert_eq!(
            overlapping.validate(),
            Err(DirectMutationError::OverlappingRange)
        );
    }

    #[test]
    fn create_record_round_trips_and_directly_resolves_marker() {
        let dentry = DentryKey::new(lease().parent, b"small-file").unwrap();
        let body = DirectCreateBody::new(
            &dentry,
            FileId {
                home_authority: 1,
                home_generation: 4,
                local_ino: 101,
            },
            0x40_0000,
            0x40_0080,
            marker(1),
            7,
            9,
        )
        .unwrap();
        let record = DirectMutationRecord {
            sequence: 0,
            writer_state: DirectMutationWriterState::Sealed,
            txid: marker(1).txid,
            lease_generation: 8,
            body: DirectMutationBody::Create(body),
        };
        let encoded = record.encode_le().unwrap();
        assert_eq!(encoded.len(), DIRECT_MUTATION_RECORD_BYTES);
        assert_eq!(DirectMutationRecord::decode_le(&encoded).unwrap(), record);
        let descriptor = MarkerSegmentDescriptor {
            authority: 1,
            format_generation: 3,
            segment_generation: 5,
            region_offset: 0x30_0000,
            length: 0x10_0000,
        };
        assert_eq!(
            record.resolve_marker(descriptor).unwrap(),
            descriptor.region_offset + TXN_MARKER_BYTES
        );
    }

    #[test]
    fn write_delta_body_round_trips_and_preserves_exact_capability() {
        let body = DirectWriteDeltaBody {
            file: FileId {
                home_authority: 1,
                home_generation: 4,
                local_ino: 101,
            },
            owner: 7,
            ofd_id: 9,
            ofd_token: [0x33; 32],
            arena_lease: LifecycleLease {
                op_id: 41,
                owner: 7,
                file_id: u64::MAX,
                range: LogicalRange::new(41 * 2 * 1024 * 1024, 64 * 1024).unwrap(),
                extent_id: 51,
                extent_generation: 3,
                lease_epoch: 9,
                prepared_layout_epoch: 11,
            },
            file_range: LogicalRange::new(47_008, 47_008).unwrap(),
            dirty_span: LifecycleDirtySpan {
                offset: 0,
                length: 47_008,
            },
            new_file_size: 94_016,
            zero_initialized: false,
            writer_persisted: false,
            marker: marker(4),
        };
        let encoded = body.encode().unwrap();
        assert_eq!(encoded.len(), DIRECT_WRITE_DELTA_BODY_BYTES);
        assert_eq!(DirectWriteDeltaBody::decode(&encoded).unwrap(), body);
        let item = body.lifecycle_item().unwrap();
        assert_eq!(item.arena_lease, body.arena_lease);
        assert_eq!(item.request.file_id, body.file.local_ino);
        assert_eq!(item.request.range, body.file_range);
        assert_eq!(item.dirty_spans, vec![body.dirty_span]);
        let record = DirectMutationRecord {
            sequence: 4,
            writer_state: DirectMutationWriterState::Sealed,
            txid: body.marker.txid,
            lease_generation: 8,
            body: DirectMutationBody::WriteDelta(body),
        };
        let record_bytes = record.encode_le().unwrap();
        assert_eq!(
            DirectMutationRecord::decode_le(&record_bytes).unwrap(),
            record
        );

        let mut invalid = body;
        invalid.dirty_span.length = invalid.file_range.length + 1;
        assert_eq!(invalid.validate(), Err(DirectMutationError::InvalidBody));
        let mut damaged = encoded;
        damaged[172] = 1;
        assert_eq!(
            DirectWriteDeltaBody::decode(&damaged),
            Err(DirectMutationError::Malformed)
        );
    }

    #[test]
    fn write_proof_cell_round_trips_and_rejects_corruption() {
        let proof = DirectWriteProofCell {
            record_sequence: 17,
            provider_generation: 19,
            completion_sequence: 23,
            evidence_digest: [0xa5; 32],
        };
        let encoded = proof.encode_le().unwrap();
        assert_eq!(encoded.len(), DIRECT_WRITE_PROOF_BYTES);
        assert_eq!(DirectWriteProofCell::decode_le(&encoded).unwrap(), proof);
        for offset in [0usize, 8, 16, 24, 32, 63, 64, 120] {
            let mut damaged = encoded;
            damaged[offset] ^= 1;
            assert!(
                DirectWriteProofCell::decode_le(&damaged).is_err(),
                "corruption at byte {} was accepted",
                offset
            );
        }
    }

    #[test]
    fn record_rejects_header_body_and_trailing_corruption() {
        let body = DirectWriterReleaseBody {
            file: FileId {
                home_authority: 1,
                home_generation: 4,
                local_ino: 101,
            },
            ofd_token: [7; 32],
            published_version: 2,
            marker: marker(2),
        };
        let record = DirectMutationRecord {
            sequence: 2,
            writer_state: DirectMutationWriterState::Sealed,
            txid: marker(2).txid,
            lease_generation: 8,
            body: DirectMutationBody::WriterRelease(body),
        };
        let encoded = record.encode_le().unwrap();
        for offset in [0usize, 12, 14, 24, 40, 52, 56, 88, 96, 300, 504] {
            let mut damaged = encoded;
            damaged[offset] ^= 1;
            assert!(
                DirectMutationRecord::decode_le(&damaged).is_err(),
                "corruption at byte {} was accepted",
                offset
            );
        }
    }

    #[test]
    fn crash_cuts_expose_only_the_continuous_durable_prefix() {
        let events = [
            DirectMutationEvent::Begin,
            DirectMutationEvent::Seal,
            DirectMutationEvent::PublishVisible,
            DirectMutationEvent::MarkDurable,
            DirectMutationEvent::Retire,
        ];
        for cut in 0..=events.len() {
            let mut model = DirectMutationModel::new(2).unwrap();
            for event in events.iter().take(cut) {
                model.step(0, *event).unwrap();
            }
            let recovery = model.crash_recovery();
            assert_eq!(recovery.exposed_prefix, u64::from(cut >= 4));
            assert_eq!(recovery.quarantined_from, recovery.exposed_prefix);
            assert_eq!(recovery.quarantined_to, u64::from(cut >= 1));
        }
    }

    #[test]
    fn holes_reuse_and_timeout_fail_closed() {
        let mut model = DirectMutationModel::new(2).unwrap();
        model.step(0, DirectMutationEvent::Begin).unwrap();
        model.step(0, DirectMutationEvent::Seal).unwrap();
        model.step(1, DirectMutationEvent::Begin).unwrap();
        model.step(1, DirectMutationEvent::Seal).unwrap();
        assert_eq!(
            model.step(1, DirectMutationEvent::PublishVisible),
            Err(DirectMutationError::InvalidTransition)
        );
        let before = model.clone();
        assert_eq!(
            model.step(0, DirectMutationEvent::Timeout),
            Err(DirectMutationError::Unauthorized)
        );
        assert_eq!(model, before);

        model.step(0, DirectMutationEvent::PublishVisible).unwrap();
        model.step(0, DirectMutationEvent::MarkDurable).unwrap();
        model.step(0, DirectMutationEvent::Retire).unwrap();
        model.step(1, DirectMutationEvent::PublishVisible).unwrap();
        model.step(1, DirectMutationEvent::MarkDurable).unwrap();
        model.step(1, DirectMutationEvent::Retire).unwrap();
        model.step(2, DirectMutationEvent::Begin).unwrap();
        assert_eq!(model.state(2), DirectMutationState::Writing);
    }
}
