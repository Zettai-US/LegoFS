//! Packed 4 KiB lifecycle cells inside mapping-aligned CXL segments.
//!
//! This module owns only physical geometry and the bounded runtime allocation
//! state. Logical file versions, durable dependency closure, publication, and
//! reader grace remain lifecycle responsibilities.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::TryFrom;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const SMALL_CELL_BYTES: u64 = 4096;
pub const MIN_SMALL_SEGMENT_BYTES: u64 = 2 * 1024 * 1024;
pub const SMALL_PUBLICATION_DESCRIPTOR_BYTES: u64 = 64;
pub const SMALL_PHYSICAL_DESCRIPTOR_BYTES: u64 = 32;
pub const SMALL_POOL_SUPERBLOCK_BYTES: u64 = 4096;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
pub enum SmallSegmentError {
    #[error("invalid packed small-segment geometry")]
    InvalidGeometry,
    #[error("packed small-segment arithmetic overflow")]
    Overflow,
    #[error("packed small-segment pool is full")]
    NoSpace,
    #[error("stale or invalid packed small-cell reference")]
    StaleReference,
    #[error("invalid packed small-segment state transition")]
    InvalidTransition,
    #[error("packed small-segment owner does not match")]
    WrongOwner,
    #[error("packed small-segment is quarantined")]
    Quarantined,
}

fn align_up(value: u64, alignment: u64) -> Result<u64, SmallSegmentError> {
    if alignment == 0 || !alignment.is_power_of_two() {
        return Err(SmallSegmentError::InvalidGeometry);
    }
    value
        .checked_add(alignment - 1)
        .map(|rounded| rounded / alignment * alignment)
        .ok_or(SmallSegmentError::Overflow)
}

/// Immutable layout-v7 geometry. All offsets are relative to one authority's
/// negotiated pool partition, never to a process-local mapping address.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct SmallSegmentGeometry {
    pub pool_partition_length: u64,
    pub map_alignment: u64,
    pub segment_bytes: u64,
    pub cell_bytes: u64,
    pub cells_per_segment: u32,
    pub small_segment_count: u32,
    pub small_cell_count: u64,
    pub general_descriptor_count: u32,
    pub publication_descriptor_count: u64,
    pub physical_descriptor_offset: u64,
    pub publication_descriptor_offset: u64,
    pub header_bytes: u64,
    pub small_area_offset: u64,
    pub small_area_bytes: u64,
    pub general_area_offset: u64,
    pub general_area_bytes: u64,
}

impl SmallSegmentGeometry {
    /// Build the packed portion of layout v7. `None` reserves the nominal
    /// first half of the whole partition for small segments; an explicit
    /// count is part of the durable format identity.
    pub fn new(
        pool_partition_length: u64,
        max_general_extents: u32,
        requested_small_segments: Option<u32>,
        map_alignment: u64,
    ) -> Result<Self, SmallSegmentError> {
        if pool_partition_length == 0
            || !pool_partition_length.is_multiple_of(SMALL_CELL_BYTES)
            || max_general_extents == 0
            || map_alignment < SMALL_CELL_BYTES
            || !map_alignment.is_power_of_two()
            || !map_alignment.is_multiple_of(SMALL_CELL_BYTES)
        {
            return Err(SmallSegmentError::InvalidGeometry);
        }

        let segment_bytes = MIN_SMALL_SEGMENT_BYTES.max(map_alignment);
        if !segment_bytes.is_multiple_of(map_alignment)
            || !segment_bytes.is_multiple_of(SMALL_CELL_BYTES)
        {
            return Err(SmallSegmentError::InvalidGeometry);
        }
        let cells_per_segment_u64 = segment_bytes / SMALL_CELL_BYTES;
        let cells_per_segment =
            u32::try_from(cells_per_segment_u64).map_err(|_| SmallSegmentError::InvalidGeometry)?;
        let default_small_segments = pool_partition_length
            .checked_div(
                segment_bytes
                    .checked_mul(2)
                    .ok_or(SmallSegmentError::Overflow)?,
            )
            .ok_or(SmallSegmentError::InvalidGeometry)?;
        let small_segment_count = match requested_small_segments {
            Some(0) => return Err(SmallSegmentError::InvalidGeometry),
            Some(count) => count,
            None => u32::try_from(default_small_segments)
                .map_err(|_| SmallSegmentError::InvalidGeometry)?,
        };
        if small_segment_count == 0 {
            return Err(SmallSegmentError::InvalidGeometry);
        }

        let small_cell_count = u64::from(small_segment_count)
            .checked_mul(cells_per_segment_u64)
            .ok_or(SmallSegmentError::Overflow)?;
        let publication_descriptor_count = small_cell_count
            .checked_add(u64::from(max_general_extents))
            .ok_or(SmallSegmentError::Overflow)?;
        let physical_descriptor_offset = SMALL_POOL_SUPERBLOCK_BYTES;
        let physical_descriptor_bytes = u64::from(max_general_extents)
            .checked_mul(SMALL_PHYSICAL_DESCRIPTOR_BYTES)
            .ok_or(SmallSegmentError::Overflow)?;
        let physical_descriptor_end = physical_descriptor_offset
            .checked_add(physical_descriptor_bytes)
            .ok_or(SmallSegmentError::Overflow)?;
        let publication_descriptor_offset =
            align_up(physical_descriptor_end, SMALL_PUBLICATION_DESCRIPTOR_BYTES)?;
        let publication_descriptor_bytes = publication_descriptor_count
            .checked_mul(SMALL_PUBLICATION_DESCRIPTOR_BYTES)
            .ok_or(SmallSegmentError::Overflow)?;
        let header_end = publication_descriptor_offset
            .checked_add(publication_descriptor_bytes)
            .ok_or(SmallSegmentError::Overflow)?;
        let header_bytes = align_up(header_end, map_alignment)?;
        let small_area_offset = header_bytes;
        let small_area_bytes = u64::from(small_segment_count)
            .checked_mul(segment_bytes)
            .ok_or(SmallSegmentError::Overflow)?;
        let general_area_offset = small_area_offset
            .checked_add(small_area_bytes)
            .ok_or(SmallSegmentError::Overflow)?;
        let general_area_bytes = pool_partition_length
            .checked_sub(general_area_offset)
            .ok_or(SmallSegmentError::InvalidGeometry)?;
        if general_area_bytes < map_alignment {
            return Err(SmallSegmentError::InvalidGeometry);
        }

        Ok(Self {
            pool_partition_length,
            map_alignment,
            segment_bytes,
            cell_bytes: SMALL_CELL_BYTES,
            cells_per_segment,
            small_segment_count,
            small_cell_count,
            general_descriptor_count: max_general_extents,
            publication_descriptor_count,
            physical_descriptor_offset,
            publication_descriptor_offset,
            header_bytes,
            small_area_offset,
            small_area_bytes,
            general_area_offset,
            general_area_bytes,
        })
    }

    pub fn segment_offset(&self, segment_id: u64) -> Result<u64, SmallSegmentError> {
        if segment_id >= u64::from(self.small_segment_count) {
            return Err(SmallSegmentError::StaleReference);
        }
        self.small_area_offset
            .checked_add(
                segment_id
                    .checked_mul(self.segment_bytes)
                    .ok_or(SmallSegmentError::Overflow)?,
            )
            .ok_or(SmallSegmentError::Overflow)
    }

    pub fn cell_offset(&self, segment_id: u64, cell_index: u32) -> Result<u64, SmallSegmentError> {
        if cell_index >= self.cells_per_segment {
            return Err(SmallSegmentError::StaleReference);
        }
        self.segment_offset(segment_id)?
            .checked_add(
                u64::from(cell_index)
                    .checked_mul(self.cell_bytes)
                    .ok_or(SmallSegmentError::Overflow)?,
            )
            .ok_or(SmallSegmentError::Overflow)
    }

    pub fn publication_offset(
        &self,
        segment_id: u64,
        cell_index: u32,
    ) -> Result<u64, SmallSegmentError> {
        if segment_id >= u64::from(self.small_segment_count) || cell_index >= self.cells_per_segment
        {
            return Err(SmallSegmentError::StaleReference);
        }
        let index = segment_id
            .checked_mul(u64::from(self.cells_per_segment))
            .and_then(|base| base.checked_add(u64::from(cell_index)))
            .ok_or(SmallSegmentError::Overflow)?;
        self.publication_descriptor_offset
            .checked_add(
                index
                    .checked_mul(SMALL_PUBLICATION_DESCRIPTOR_BYTES)
                    .ok_or(SmallSegmentError::Overflow)?,
            )
            .ok_or(SmallSegmentError::Overflow)
    }

    pub fn validate_ref(&self, reference: SmallCellRef) -> Result<(), SmallSegmentError> {
        if reference.segment_generation == 0 || reference.cell_generation == 0 {
            return Err(SmallSegmentError::StaleReference);
        }
        self.cell_offset(reference.segment_id, reference.cell_index)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq, Ord, PartialOrd)]
pub struct SmallCellRef {
    pub segment_id: u64,
    pub segment_generation: u64,
    pub cell_index: u32,
    pub cell_generation: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum SmallSegmentState {
    CleanFree,
    ActiveAppend,
    SealedLive,
    Retired,
    Sanitizing,
    Quarantined,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum SmallCellState {
    Free,
    Granted,
    Written,
    Durable,
    PublishedImmutable,
    Retired,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct SmallSegmentClaim {
    pub segment_id: u64,
    pub segment_generation: u64,
    pub owner: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct SmallCellGrant {
    pub reference: SmallCellRef,
    pub claim: Option<SmallSegmentClaim>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct CellRuntime {
    generation: u64,
    state: SmallCellState,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct SegmentRuntime {
    generation: u64,
    owner: u64,
    state: SmallSegmentState,
    next_free: u32,
    cells: Vec<CellRuntime>,
}

/// Bounded authority-local allocator. Its runtime bitmap is reconstructed from
/// durable lifecycle refs; it is not itself recovery authority.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SmallSegmentPool {
    geometry: SmallSegmentGeometry,
    /// Only segments that have durable recovery state or have been claimed in
    /// this runtime are materialized. An absent in-range segment is the
    /// implicit generation-1 `CleanFree` state.
    segments: BTreeMap<u64, SegmentRuntime>,
    /// Derived from segment state, never recovery or reuse authority. These
    /// indexes survive individual allocation transactions and owner interleaving.
    active_by_owner: BTreeMap<u64, BTreeSet<u64>>,
    clean_free: BTreeSet<u64>,
    /// Lowest segment id that may still be in the implicit state. This cursor
    /// makes fresh allocation proportional to claimed state, not pool
    /// capacity.
    next_unclaimed: u64,
}

/// Exclusive allocation transaction. Only touched headers and cells are saved;
/// dropping an uncommitted batch restores cells, claims and the sparse cursor.
/// The mutable borrow prevents concurrent observation or mutation of the pool.
pub(crate) struct SmallSegmentAllocation<'a> {
    pool: &'a mut SmallSegmentPool,
    originals: BTreeMap<u64, Option<SegmentUndo>>,
    next_unclaimed: u64,
    active_segment: Option<(u64, u64)>,
    committed: bool,
}

struct SegmentUndo {
    generation: u64,
    owner: u64,
    state: SmallSegmentState,
    next_free: u32,
    cells: BTreeMap<u32, CellRuntime>,
}

impl SegmentUndo {
    fn new(segment: &SegmentRuntime) -> Self {
        Self {
            generation: segment.generation,
            owner: segment.owner,
            state: segment.state,
            next_free: segment.next_free,
            cells: BTreeMap::new(),
        }
    }
}

impl SmallSegmentAllocation<'_> {
    pub(crate) fn allocate(&mut self, owner: u64) -> Result<SmallCellGrant, SmallSegmentError> {
        let cached = self.active_segment.filter(|&(cached_owner, id)| {
            cached_owner == owner
                && self.pool.segments.get(&id).is_some_and(|segment| {
                    segment.owner == owner && segment.state == SmallSegmentState::ActiveAppend
                })
        });
        let id = match cached {
            Some((_, id)) => id,
            None => self.pool.allocation_target(owner)?,
        };
        if let std::collections::btree_map::Entry::Vacant(entry) = self.originals.entry(id) {
            entry.insert(self.pool.segments.get(&id).map(SegmentUndo::new));
        }
        let grant = self.pool.allocate_at(owner, id)?;
        if let Some(Some(original)) = self.originals.get_mut(&id) {
            // allocate_at changes one Free cell to Granted without changing its
            // generation. Newly materialized segments only need removal on undo.
            original
                .cells
                .entry(grant.reference.cell_index)
                .or_insert(CellRuntime {
                    generation: grant.reference.cell_generation,
                    state: SmallCellState::Free,
                });
        }
        self.active_segment = Some((owner, id));
        Ok(grant)
    }

    pub(crate) fn segment_state(&self, id: u64) -> Option<SmallSegmentState> {
        self.pool.segment_state(id)
    }

    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for SmallSegmentAllocation<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        for (id, original) in std::mem::take(&mut self.originals) {
            let current = self
                .pool
                .segments
                .get(&id)
                .map(|segment| (segment.state, segment.owner));
            self.pool.replace_allocation_index(id, current, None);
            match original {
                Some(original) => {
                    let segment = self
                        .pool
                        .segments
                        .get_mut(&id)
                        .expect("original segment retained");
                    segment.generation = original.generation;
                    segment.owner = original.owner;
                    segment.state = original.state;
                    segment.next_free = original.next_free;
                    for (cell, value) in original.cells {
                        segment.cells[cell as usize] = value;
                    }
                    self.pool.replace_allocation_index(
                        id,
                        None,
                        Some((original.state, original.owner)),
                    );
                }
                None => {
                    self.pool.segments.remove(&id);
                }
            }
        }
        self.pool.next_unclaimed = self.next_unclaimed;
    }
}

impl SmallSegmentPool {
    pub fn new(geometry: SmallSegmentGeometry) -> Self {
        Self {
            geometry,
            segments: BTreeMap::new(),
            active_by_owner: BTreeMap::new(),
            clean_free: BTreeSet::new(),
            next_unclaimed: 0,
        }
    }

    fn materialized_segment(
        &self,
        generation: u64,
        owner: u64,
        state: SmallSegmentState,
    ) -> SegmentRuntime {
        let cells = vec![
            CellRuntime {
                generation,
                state: SmallCellState::Free,
            };
            self.geometry.cells_per_segment as usize
        ];
        SegmentRuntime {
            generation,
            owner,
            state,
            next_free: 0,
            cells,
        }
    }

    pub fn geometry(&self) -> SmallSegmentGeometry {
        self.geometry
    }

    pub fn runtime_segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn runtime_cell_count(&self) -> usize {
        self.segments
            .values()
            .map(|segment| segment.cells.len())
            .sum()
    }

    pub fn segment_state(&self, segment_id: u64) -> Option<SmallSegmentState> {
        if segment_id >= u64::from(self.geometry.small_segment_count) {
            return None;
        }
        Some(
            self.segments
                .get(&segment_id)
                .map(|segment| segment.state)
                .unwrap_or(SmallSegmentState::CleanFree),
        )
    }

    /// Reconstruct one segment from recovery-authoritative state. Callers
    /// must supply every durable cell reference in the segment. Missing cells
    /// remain free only when the recovered segment is not quarantined; a
    /// quarantined segment is never considered by `allocate` regardless of
    /// their apparent bitmap state.
    pub fn restore_segment(
        &mut self,
        segment_id: u64,
        generation: u64,
        owner: u64,
        state: SmallSegmentState,
        cells: &[(SmallCellRef, SmallCellState)],
    ) -> Result<(), SmallSegmentError> {
        if generation == 0
            || segment_id >= u64::from(self.geometry.small_segment_count)
            || matches!(state, SmallSegmentState::CleanFree) != (owner == 0)
        {
            return Err(SmallSegmentError::InvalidTransition);
        }
        if self.segments.contains_key(&segment_id) {
            return Err(SmallSegmentError::InvalidTransition);
        }
        let mut segment = self.materialized_segment(generation, owner, state);
        let mut seen = vec![false; self.geometry.cells_per_segment as usize];
        for (reference, cell_state) in cells {
            if reference.segment_id != segment_id
                || reference.segment_generation != generation
                || reference.cell_generation == 0
                || *cell_state == SmallCellState::Free
            {
                return Err(SmallSegmentError::StaleReference);
            }
            let cell_index = usize::try_from(reference.cell_index)
                .map_err(|_| SmallSegmentError::StaleReference)?;
            let cell = segment
                .cells
                .get_mut(cell_index)
                .ok_or(SmallSegmentError::StaleReference)?;
            if std::mem::replace(&mut seen[cell_index], true) {
                return Err(SmallSegmentError::StaleReference);
            }
            cell.generation = reference.cell_generation;
            cell.state = *cell_state;
        }
        segment.next_free = segment
            .cells
            .iter()
            .position(|cell| cell.state == SmallCellState::Free)
            .map(|index| index as u32)
            .unwrap_or(self.geometry.cells_per_segment);
        self.segments.insert(segment_id, segment);
        self.replace_allocation_index(segment_id, None, Some((state, owner)));
        while self.next_unclaimed < u64::from(self.geometry.small_segment_count)
            && self.segments.contains_key(&self.next_unclaimed)
        {
            self.next_unclaimed += 1;
        }
        Ok(())
    }

    pub(crate) fn allocation_transaction(&mut self) -> SmallSegmentAllocation<'_> {
        let next_unclaimed = self.next_unclaimed;
        SmallSegmentAllocation {
            pool: self,
            originals: BTreeMap::new(),
            next_unclaimed,
            active_segment: None,
            committed: false,
        }
    }

    fn replace_allocation_index(
        &mut self,
        id: u64,
        before: Option<(SmallSegmentState, u64)>,
        after: Option<(SmallSegmentState, u64)>,
    ) {
        if before == after {
            return;
        }
        match before {
            Some((SmallSegmentState::ActiveAppend, owner)) => {
                if let Some(segments) = self.active_by_owner.get_mut(&owner) {
                    segments.remove(&id);
                    if segments.is_empty() {
                        self.active_by_owner.remove(&owner);
                    }
                }
            }
            Some((SmallSegmentState::CleanFree, _)) => {
                self.clean_free.remove(&id);
            }
            _ => {}
        }
        match after {
            Some((SmallSegmentState::ActiveAppend, owner)) => {
                self.active_by_owner.entry(owner).or_default().insert(id);
            }
            Some((SmallSegmentState::CleanFree, _)) => {
                self.clean_free.insert(id);
            }
            _ => {}
        }
    }

    fn allocation_target(&self, owner: u64) -> Result<u64, SmallSegmentError> {
        if owner == 0 {
            return Err(SmallSegmentError::WrongOwner);
        }
        if let Some(&id) = self.active_by_owner.get(&owner).and_then(BTreeSet::first) {
            if !self.segments.get(&id).is_some_and(|segment| {
                segment.state == SmallSegmentState::ActiveAppend && segment.owner == owner
            }) {
                return Err(SmallSegmentError::InvalidTransition);
            }
            return Ok(id);
        }
        if let Some(&id) = self.clean_free.first() {
            if !self.segments.get(&id).is_some_and(|segment| {
                segment.state == SmallSegmentState::CleanFree && segment.owner == 0
            }) {
                return Err(SmallSegmentError::InvalidTransition);
            }
            return Ok(id);
        }
        let mut id = self.next_unclaimed;
        while id < u64::from(self.geometry.small_segment_count) && self.segments.contains_key(&id) {
            id += 1;
        }
        if id >= u64::from(self.geometry.small_segment_count) {
            return Err(SmallSegmentError::NoSpace);
        }
        Ok(id)
    }

    pub fn allocate(&mut self, owner: u64) -> Result<SmallCellGrant, SmallSegmentError> {
        let segment_id = self.allocation_target(owner)?;
        self.allocate_at(owner, segment_id)
    }

    fn allocate_at(
        &mut self,
        owner: u64,
        segment_id: u64,
    ) -> Result<SmallCellGrant, SmallSegmentError> {
        // Select before changing ownership/index state. An invalid restored
        // full ActiveAppend segment is an error, not a reason to skip or retry.
        let before = self
            .segments
            .get(&segment_id)
            .map(|segment| (segment.state, segment.owner));
        let cell_index = match self.segments.get(&segment_id) {
            Some(segment)
                if (segment.state == SmallSegmentState::ActiveAppend && segment.owner == owner)
                    || (segment.state == SmallSegmentState::CleanFree && segment.owner == 0) =>
            {
                (segment.next_free..self.geometry.cells_per_segment)
                    .chain(0..segment.next_free)
                    .find(|&index| segment.cells[index as usize].state == SmallCellState::Free)
                    .ok_or(SmallSegmentError::NoSpace)?
            }
            Some(_) => return Err(SmallSegmentError::WrongOwner),
            None => 0,
        };
        let claim = match self.segments.get_mut(&segment_id) {
            Some(segment)
                if segment.state == SmallSegmentState::ActiveAppend && segment.owner == owner =>
            {
                None
            }
            Some(segment) if segment.state == SmallSegmentState::CleanFree => {
                segment.state = SmallSegmentState::ActiveAppend;
                segment.owner = owner;
                Some(SmallSegmentClaim {
                    segment_id,
                    segment_generation: segment.generation,
                    owner,
                })
            }
            Some(_) => return Err(SmallSegmentError::WrongOwner),
            None => {
                let segment = self.materialized_segment(1, owner, SmallSegmentState::ActiveAppend);
                self.segments.insert(segment_id, segment);
                self.next_unclaimed = segment_id + 1;
                Some(SmallSegmentClaim {
                    segment_id,
                    segment_generation: 1,
                    owner,
                })
            }
        };
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        let cell_generation = {
            let cell = &mut segment.cells[cell_index as usize];
            cell.state = SmallCellState::Granted;
            cell.generation
        };
        segment.next_free = cell_index.saturating_add(1);
        if segment.next_free >= self.geometry.cells_per_segment
            && !segment
                .cells
                .iter()
                .any(|cell| cell.state == SmallCellState::Free)
        {
            segment.state = SmallSegmentState::SealedLive;
        }
        let after = (segment.state, segment.owner);
        let segment_generation = segment.generation;
        self.replace_allocation_index(segment_id, before, Some(after));
        Ok(SmallCellGrant {
            reference: SmallCellRef {
                segment_id,
                segment_generation,
                cell_index,
                cell_generation,
            },
            claim,
        })
    }

    pub fn mark_written(
        &mut self,
        owner: u64,
        reference: SmallCellRef,
    ) -> Result<(), SmallSegmentError> {
        self.transition(
            owner,
            reference,
            SmallCellState::Granted,
            SmallCellState::Written,
        )
    }

    pub fn mark_durable(
        &mut self,
        owner: u64,
        reference: SmallCellRef,
    ) -> Result<(), SmallSegmentError> {
        self.transition(
            owner,
            reference,
            SmallCellState::Written,
            SmallCellState::Durable,
        )
    }

    pub fn mark_published(
        &mut self,
        owner: u64,
        reference: SmallCellRef,
    ) -> Result<(), SmallSegmentError> {
        self.transition(
            owner,
            reference,
            SmallCellState::Durable,
            SmallCellState::PublishedImmutable,
        )
    }

    pub(crate) fn cell_state(
        &self,
        reference: SmallCellRef,
    ) -> Result<SmallCellState, SmallSegmentError> {
        let (segment_id, cell_index) = self.resolve_indices(reference)?;
        Ok(self
            .segments
            .get(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?
            .cells[cell_index]
            .state)
    }

    pub fn retire_cell(&mut self, reference: SmallCellRef) -> Result<(), SmallSegmentError> {
        let (segment_id, cell_index) = self.resolve_indices(reference)?;
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.cells[cell_index].state != SmallCellState::PublishedImmutable {
            return Err(SmallSegmentError::InvalidTransition);
        }
        segment.cells[cell_index].state = SmallCellState::Retired;
        if segment
            .cells
            .iter()
            .all(|cell| matches!(cell.state, SmallCellState::Retired | SmallCellState::Free))
            && segment.state == SmallSegmentState::SealedLive
        {
            segment.state = SmallSegmentState::Retired;
        }
        Ok(())
    }

    /// Validate the entire exact-cell return before mutation. Touch only the
    /// selected cells/segments; never clone or scan the historical pool.
    pub(crate) fn retire_unpublished_batch(
        &mut self,
        owner: u64,
        references: &[SmallCellRef],
    ) -> Result<(), SmallSegmentError> {
        let mut cells = std::collections::BTreeSet::new();
        let mut segments = std::collections::BTreeSet::new();
        for reference in references {
            let (id, index) = self.resolve_indices(*reference)?;
            let segment = self
                .segments
                .get(&id)
                .ok_or(SmallSegmentError::StaleReference)?;
            if segment.owner != owner {
                return Err(SmallSegmentError::WrongOwner);
            }
            if !cells.insert((id, index))
                || !matches!(
                    segment.cells[index].state,
                    SmallCellState::Granted | SmallCellState::Written | SmallCellState::Durable
                )
            {
                return Err(SmallSegmentError::InvalidTransition);
            }
            segments.insert(id);
        }
        for (id, index) in cells {
            self.segments.get_mut(&id).expect("validated segment").cells[index].state =
                SmallCellState::Retired;
        }
        for id in segments {
            let segment = self.segments.get_mut(&id).expect("validated segment");
            if segment.state == SmallSegmentState::SealedLive
                && segment.cells.iter().all(|cell| {
                    matches!(cell.state, SmallCellState::Retired | SmallCellState::Free)
                })
            {
                segment.state = SmallSegmentState::Retired;
            }
        }
        Ok(())
    }

    pub fn retire_unpublished(
        &mut self,
        owner: u64,
        reference: SmallCellRef,
    ) -> Result<(), SmallSegmentError> {
        let (segment_id, cell_index) = self.resolve_indices(reference)?;
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.owner != owner {
            return Err(SmallSegmentError::WrongOwner);
        }
        if !matches!(
            segment.cells[cell_index].state,
            SmallCellState::Granted | SmallCellState::Written | SmallCellState::Durable
        ) {
            return Err(SmallSegmentError::InvalidTransition);
        }
        segment.cells[cell_index].state = SmallCellState::Retired;
        if segment
            .cells
            .iter()
            .all(|cell| matches!(cell.state, SmallCellState::Retired | SmallCellState::Free))
            && segment.state == SmallSegmentState::SealedLive
        {
            segment.state = SmallSegmentState::Retired;
        }
        Ok(())
    }

    /// End an owner's append lifetime after every outstanding unpublished
    /// grant has been retired. A partially filled segment must not remain
    /// `ActiveAppend` after the process has completed its clean handoff: no
    /// future owner may append to that runtime publication universe. Live
    /// immutable cells keep the segment sealed; an otherwise empty segment
    /// advances to `Retired` and awaits full-segment sanitization.
    pub fn seal_owner(
        &mut self,
        owner: u64,
    ) -> Result<Vec<(u64, SmallSegmentState)>, SmallSegmentError> {
        if owner == 0 {
            return Err(SmallSegmentError::WrongOwner);
        }
        let mut owned = Vec::new();
        for (&segment_id, segment) in &self.segments {
            if segment.owner != owner {
                continue;
            }
            if !matches!(
                segment.state,
                SmallSegmentState::ActiveAppend
                    | SmallSegmentState::SealedLive
                    | SmallSegmentState::Retired
            ) {
                return Err(SmallSegmentError::InvalidTransition);
            }
            if segment.cells.iter().any(|cell| {
                matches!(
                    cell.state,
                    SmallCellState::Granted | SmallCellState::Written | SmallCellState::Durable
                )
            }) {
                return Err(SmallSegmentError::InvalidTransition);
            }
            owned.push(segment_id);
        }
        let mut sealed = Vec::with_capacity(owned.len());
        for segment_id in owned {
            let segment = self
                .segments
                .get_mut(&segment_id)
                .expect("validated owner segment");
            let before = (segment.state, segment.owner);
            if segment.state == SmallSegmentState::ActiveAppend {
                segment.state = SmallSegmentState::SealedLive;
            }
            if segment.state == SmallSegmentState::SealedLive
                && segment.cells.iter().all(|cell| {
                    matches!(cell.state, SmallCellState::Free | SmallCellState::Retired)
                })
            {
                segment.state = SmallSegmentState::Retired;
            }
            sealed.push((segment_id, segment.state));
            let after = (segment.state, segment.owner);
            self.replace_allocation_index(segment_id, Some(before), Some(after));
        }
        Ok(sealed)
    }

    pub fn begin_sanitize(&mut self, segment_id: u64) -> Result<(), SmallSegmentError> {
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.state != SmallSegmentState::Retired {
            return Err(SmallSegmentError::InvalidTransition);
        }
        segment.state = SmallSegmentState::Sanitizing;
        Ok(())
    }

    pub fn finish_sanitize(&mut self, segment_id: u64) -> Result<(), SmallSegmentError> {
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.state != SmallSegmentState::Sanitizing {
            return Err(SmallSegmentError::InvalidTransition);
        }
        segment.generation = segment
            .generation
            .checked_add(1)
            .ok_or(SmallSegmentError::Overflow)?;
        for cell in &mut segment.cells {
            cell.generation = cell
                .generation
                .checked_add(1)
                .ok_or(SmallSegmentError::Overflow)?;
            cell.state = SmallCellState::Free;
        }
        segment.owner = 0;
        segment.next_free = 0;
        segment.state = SmallSegmentState::CleanFree;
        self.replace_allocation_index(segment_id, None, Some((SmallSegmentState::CleanFree, 0)));
        Ok(())
    }

    pub fn quarantine(&mut self, segment_id: u64) -> Result<(), SmallSegmentError> {
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        let before = (segment.state, segment.owner);
        segment.state = SmallSegmentState::Quarantined;
        self.replace_allocation_index(segment_id, Some(before), None);
        Ok(())
    }

    fn transition(
        &mut self,
        owner: u64,
        reference: SmallCellRef,
        from: SmallCellState,
        to: SmallCellState,
    ) -> Result<(), SmallSegmentError> {
        let (segment_id, cell_index) = self.resolve_indices(reference)?;
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.state == SmallSegmentState::Quarantined {
            return Err(SmallSegmentError::Quarantined);
        }
        if segment.owner != owner {
            return Err(SmallSegmentError::WrongOwner);
        }
        let cell = &mut segment.cells[cell_index];
        if cell.state != from {
            return Err(SmallSegmentError::InvalidTransition);
        }
        cell.state = to;
        Ok(())
    }

    fn resolve_indices(&self, reference: SmallCellRef) -> Result<(u64, usize), SmallSegmentError> {
        self.geometry.validate_ref(reference)?;
        let cell_index =
            usize::try_from(reference.cell_index).map_err(|_| SmallSegmentError::StaleReference)?;
        let segment = self
            .segments
            .get(&reference.segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        if segment.generation != reference.segment_generation {
            return Err(SmallSegmentError::StaleReference);
        }
        let cell = segment
            .cells
            .get(cell_index)
            .ok_or(SmallSegmentError::StaleReference)?;
        if cell.generation != reference.cell_generation {
            return Err(SmallSegmentError::StaleReference);
        }
        Ok((reference.segment_id, cell_index))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn geometry(segments: u32) -> SmallSegmentGeometry {
        SmallSegmentGeometry::new(256 * MIB, 4096, Some(segments), 2 * MIB).unwrap()
    }

    #[test]
    fn allocation_transaction_saves_only_changed_cells() {
        let mut pool = SmallSegmentPool::new(
            SmallSegmentGeometry::new(4096 * MIB, 4096, Some(1024), 2 * MIB).unwrap(),
        );
        for owner in 1..=1000 {
            pool.allocate(owner).unwrap();
        }
        let before = pool.clone();
        {
            let mut transaction = pool.allocation_transaction();
            transaction.allocate(998).unwrap();
            transaction.allocate(999).unwrap();
            transaction.allocate(998).unwrap();
            let saved_cells: usize = transaction
                .originals
                .values()
                .filter_map(Option::as_ref)
                .map(|original| original.cells.len())
                .sum();
            assert_eq!(saved_cells, 3, "undo must not copy unchanged cells");
        }
        assert_eq!(
            pool, before,
            "rollback must restore indexes and exact cells"
        );
    }

    fn assert_allocation_indexes(pool: &SmallSegmentPool) {
        let mut active = BTreeMap::<u64, BTreeSet<u64>>::new();
        let mut free = BTreeSet::new();
        for (&id, segment) in &pool.segments {
            match segment.state {
                SmallSegmentState::ActiveAppend => {
                    active.entry(segment.owner).or_default().insert(id);
                }
                SmallSegmentState::CleanFree => {
                    free.insert(id);
                }
                _ => {}
            }
        }
        assert_eq!(pool.active_by_owner, active);
        assert_eq!(pool.clean_free, free);
    }

    #[test]
    fn allocation_indexes_restore_select_and_roll_back_interleaved_owners() {
        let mut pool = SmallSegmentPool::new(geometry(16));
        for (id, owner, state) in [
            (7, 11, SmallSegmentState::ActiveAppend),
            (3, 11, SmallSegmentState::ActiveAppend),
            (9, 0, SmallSegmentState::CleanFree),
            (0, 12, SmallSegmentState::Quarantined),
        ] {
            pool.restore_segment(id, 2, owner, state, &[]).unwrap();
        }
        assert_allocation_indexes(&pool);
        for _ in 0..512 {
            assert_eq!(pool.allocate(11).unwrap().reference.segment_id, 3);
        }
        assert_eq!(pool.allocate(11).unwrap().reference.segment_id, 7);
        assert_allocation_indexes(&pool);
        pool.quarantine(7).unwrap();
        let before = pool.clone();
        {
            let mut transaction = pool.allocation_transaction();
            assert_eq!(transaction.allocate(13).unwrap().reference.segment_id, 9);
            assert_eq!(transaction.allocate(14).unwrap().reference.segment_id, 1);
            assert_eq!(transaction.allocate(13).unwrap().reference.segment_id, 9);
            assert_allocation_indexes(transaction.pool);
        }
        assert_eq!(pool, before);
        assert_allocation_indexes(&pool);
        let grant = pool.allocate(11).unwrap();
        assert_eq!(grant.reference.segment_id, 9);
        assert_eq!(grant.reference.segment_generation, 2);
        assert_allocation_indexes(&pool);
    }

    #[test]
    fn allocation_indexes_preserve_failed_seal_sanitize_and_quarantine() {
        let mut pool = SmallSegmentPool::new(geometry(4));
        let grant = pool.allocate(10).unwrap();
        let before = pool.clone();
        assert_eq!(
            pool.seal_owner(10),
            Err(SmallSegmentError::InvalidTransition)
        );
        assert_eq!(
            pool, before,
            "a failed seal must retain active allocation state"
        );
        pool.retire_unpublished(10, grant.reference).unwrap();
        assert_eq!(
            pool.seal_owner(10).unwrap(),
            vec![(0, SmallSegmentState::Retired)]
        );
        assert_allocation_indexes(&pool);
        pool.begin_sanitize(0).unwrap();
        pool.finish_sanitize(0).unwrap();
        assert_allocation_indexes(&pool);
        pool.quarantine(0).unwrap();
        assert_allocation_indexes(&pool);
        assert_eq!(pool.allocate(20).unwrap().reference.segment_id, 1);
        // A stale index is an invariant failure, not an allocation hint that
        // permits bypassing quarantine or silently falling back to a scan.
        pool.clean_free.insert(0);
        assert_eq!(pool.allocate(30), Err(SmallSegmentError::InvalidTransition));
    }

    #[test]
    fn allocation_transaction_rolls_back_partial_capacity_and_claims() {
        let mut pool = SmallSegmentPool::new(geometry(2));
        pool.allocate(11).unwrap();
        let before = pool.clone();
        {
            let mut transaction = pool.allocation_transaction();
            // Finish the existing segment and exhaust a newly claimed one.
            for _ in 0..1023 {
                transaction.allocate(11).unwrap();
            }
            assert_eq!(transaction.allocate(11), Err(SmallSegmentError::NoSpace));
        }
        assert_eq!(pool, before);
        assert_eq!(pool.allocate(11).unwrap().reference.cell_index, 1);
        let before = pool.clone();
        {
            let mut transaction = pool.allocation_transaction();
            transaction.allocate(12).unwrap();
            assert_eq!(transaction.allocate(0), Err(SmallSegmentError::WrongOwner));
        }
        assert_eq!(pool, before);
    }

    #[test]
    fn allocation_transaction_matches_sequential_and_keeps_untouched_storage() {
        let mut pool = SmallSegmentPool::new(geometry(32));
        for owner in 1..=16 {
            pool.allocate(owner).unwrap();
        }
        let untouched = pool.segments[&15].cells.as_ptr();
        let mut expected = pool.clone();
        let owners = [1, 1, 2, 1, 17, 17];
        let grants = owners.map(|owner| expected.allocate(owner).unwrap());
        {
            let mut transaction = pool.allocation_transaction();
            for (owner, expected) in owners.iter().copied().zip(grants) {
                assert_eq!(transaction.allocate(owner).unwrap(), expected);
            }
            assert_eq!(transaction.originals.len(), 3);
            transaction.commit();
        }
        assert_eq!(pool, expected);
        assert_eq!(pool.segments[&15].cells.as_ptr(), untouched);
    }

    #[test]
    fn allocation_transaction_restores_recycled_segment_generation() {
        let mut pool = SmallSegmentPool::new(geometry(1));
        let mut references = Vec::new();
        for _ in 0..512 {
            let grant = pool.allocate(9).unwrap();
            pool.mark_written(9, grant.reference).unwrap();
            pool.mark_durable(9, grant.reference).unwrap();
            pool.mark_published(9, grant.reference).unwrap();
            references.push(grant.reference);
        }
        for reference in references {
            pool.retire_cell(reference).unwrap();
        }
        pool.begin_sanitize(0).unwrap();
        pool.finish_sanitize(0).unwrap();
        let before = pool.clone();
        {
            let mut transaction = pool.allocation_transaction();
            assert_eq!(
                transaction
                    .allocate(10)
                    .unwrap()
                    .reference
                    .segment_generation,
                2
            );
        }
        assert_eq!(pool, before);
    }

    #[test]
    fn geometry_packs_512_cells_per_two_mib_segment() {
        let geometry = geometry(32);
        assert_eq!(geometry.segment_bytes, 2 * MIB);
        assert_eq!(geometry.cells_per_segment, 512);
        assert_eq!(geometry.small_cell_count, 16_384);
        assert_eq!(geometry.small_area_bytes, 64 * MIB);
        assert!(geometry.header_bytes.is_multiple_of(2 * MIB));
        assert!(geometry.general_area_bytes >= 2 * MIB);
        assert_eq!(
            geometry.cell_offset(1, 7).unwrap(),
            geometry.segment_offset(1).unwrap() + 7 * 4096
        );
        assert_eq!(
            geometry.publication_offset(1, 0).unwrap(),
            geometry.publication_descriptor_offset + 512 * 64
        );
    }

    #[test]
    fn default_reserves_nominal_half_partition_before_header() {
        let geometry = SmallSegmentGeometry::new(256 * MIB, 4096, None, 2 * MIB).unwrap();
        assert_eq!(geometry.small_segment_count, 64);
        assert_eq!(geometry.small_area_bytes, 128 * MIB);
        assert!(geometry.general_area_offset > geometry.small_area_bytes);
    }

    #[test]
    fn geometry_rejects_overlap_overflow_and_bad_alignment() {
        assert!(SmallSegmentGeometry::new(2 * MIB, 1, Some(1), 2 * MIB).is_err());
        assert!(SmallSegmentGeometry::new(u64::MAX, 1, None, 1 << 63).is_err());
        assert!(SmallSegmentGeometry::new(256 * MIB, 1, Some(1), 8193).is_err());
        let geometry = geometry(2);
        assert!(geometry.cell_offset(2, 0).is_err());
        assert!(geometry.cell_offset(0, 512).is_err());
    }

    #[test]
    fn empty_runtime_is_sparse_across_configured_capacity() {
        let small = SmallSegmentPool::new(geometry(32));
        let large_geometry =
            SmallSegmentGeometry::new(128 * 1024 * MIB, 4096, Some(32_767), 2 * MIB).unwrap();
        let large = SmallSegmentPool::new(large_geometry);

        assert_eq!(small.runtime_segment_count(), 0);
        assert_eq!(small.runtime_cell_count(), 0);
        assert_eq!(large.runtime_segment_count(), 0);
        assert_eq!(large.runtime_cell_count(), 0);
        assert_eq!(
            large.segment_state(32_766),
            Some(SmallSegmentState::CleanFree)
        );
        assert_eq!(large.segment_state(32_767), None);
    }

    #[test]
    fn clone_cost_tracks_claimed_segments_not_configured_capacity() {
        let large_geometry =
            SmallSegmentGeometry::new(128 * 1024 * MIB, 4096, Some(32_767), 2 * MIB).unwrap();
        let mut pool = SmallSegmentPool::new(large_geometry);
        let first = pool.allocate(17).unwrap();
        assert_eq!(first.reference.segment_id, 0);
        assert!(first.claim.is_some());

        let cloned = pool.clone();
        assert_eq!(cloned.runtime_segment_count(), 1);
        assert_eq!(
            cloned.runtime_cell_count(),
            large_geometry.cells_per_segment as usize
        );
    }

    #[test]
    fn one_claim_is_amortized_across_all_cells() {
        let mut pool = SmallSegmentPool::new(geometry(2));
        for index in 0..512 {
            let grant = pool.allocate(17).unwrap();
            assert_eq!(grant.reference.segment_id, 0);
            assert_eq!(grant.reference.cell_index, index);
            assert_eq!(grant.claim.is_some(), index == 0);
        }
        assert_eq!(pool.segment_state(0), Some(SmallSegmentState::SealedLive));
        let rollover = pool.allocate(17).unwrap();
        assert_eq!(rollover.reference.segment_id, 1);
        assert_eq!(rollover.reference.cell_index, 0);
        assert!(rollover.claim.is_some());
    }

    #[test]
    fn owners_never_share_an_active_segment() {
        let mut pool = SmallSegmentPool::new(geometry(2));
        let first = pool.allocate(11).unwrap();
        let second = pool.allocate(12).unwrap();
        assert_eq!(first.reference.segment_id, 0);
        assert_eq!(second.reference.segment_id, 1);
        assert!(first.claim.is_some());
        assert!(second.claim.is_some());
    }

    #[test]
    fn reuse_changes_both_generations_and_rejects_old_reference() {
        let mut pool = SmallSegmentPool::new(geometry(1));
        let mut refs = Vec::new();
        for _ in 0..512 {
            let grant = pool.allocate(9).unwrap();
            pool.mark_written(9, grant.reference).unwrap();
            pool.mark_durable(9, grant.reference).unwrap();
            pool.mark_published(9, grant.reference).unwrap();
            refs.push(grant.reference);
        }
        for reference in refs.iter().copied() {
            pool.retire_cell(reference).unwrap();
        }
        pool.begin_sanitize(0).unwrap();
        pool.finish_sanitize(0).unwrap();
        let new = pool.allocate(9).unwrap().reference;
        assert!(new.segment_generation > refs[0].segment_generation);
        assert!(new.cell_generation > refs[0].cell_generation);
        assert_eq!(
            pool.mark_written(9, refs[0]),
            Err(SmallSegmentError::StaleReference)
        );
    }

    #[test]
    fn recovery_restores_live_cells_and_quarantine_blocks_allocation() {
        let geometry = geometry(2);
        let mut pool = SmallSegmentPool::new(geometry);
        let published = SmallCellRef {
            segment_id: 0,
            segment_generation: 7,
            cell_index: 3,
            cell_generation: 11,
        };
        pool.restore_segment(
            0,
            7,
            19,
            SmallSegmentState::Quarantined,
            &[(published, SmallCellState::PublishedImmutable)],
        )
        .unwrap();
        assert_eq!(pool.segment_state(0), Some(SmallSegmentState::Quarantined));
        let grant = pool.allocate(19).unwrap();
        assert_eq!(grant.reference.segment_id, 1);
        assert!(grant.claim.is_some());
    }

    #[test]
    fn quarantine_is_fail_closed() {
        let mut pool = SmallSegmentPool::new(geometry(1));
        let grant = pool.allocate(21).unwrap();
        pool.quarantine(0).unwrap();
        assert_eq!(
            pool.mark_written(21, grant.reference),
            Err(SmallSegmentError::Quarantined)
        );
        assert_eq!(pool.allocate(21), Err(SmallSegmentError::NoSpace));
    }

    #[test]
    fn exact_batch_return_validates_before_retiring_and_preserves_other_grants() {
        let mut pool = SmallSegmentPool::new(geometry(1));
        let first = pool.allocate(21).unwrap().reference;
        let second = pool.allocate(21).unwrap().reference;
        let third = pool.allocate(21).unwrap().reference;
        let mut stale = second;
        stale.cell_generation += 1;
        assert!(pool.retire_unpublished_batch(21, &[first, stale]).is_err());
        assert!(pool.retire_unpublished_batch(21, &[first, first]).is_err());
        assert_eq!(
            pool.retire_unpublished_batch(22, &[first]),
            Err(SmallSegmentError::WrongOwner)
        );
        // All failed batches leave first live. A successful exact return does
        // not retire neighboring grants or seal their session's append segment.
        pool.mark_written(21, first).unwrap();
        pool.retire_unpublished_batch(21, &[first]).unwrap();
        assert!(pool.mark_durable(21, first).is_err());
        pool.mark_written(21, second).unwrap();
        pool.mark_durable(21, second).unwrap();
        pool.mark_published(21, second).unwrap();
        assert_eq!(pool.segment_state(0), Some(SmallSegmentState::ActiveAppend));
        assert!(pool.retire_unpublished_batch(21, &[third, second]).is_err());
        pool.mark_written(21, third).unwrap();
        pool.retire_unpublished_batch(21, &[third]).unwrap();
        let next = pool.allocate(21).unwrap().reference;
        assert_ne!(next.cell_index, first.cell_index);
        assert_ne!(next.cell_index, third.cell_index);
    }

    #[test]
    fn clean_owner_close_seals_partial_segment_and_retires_empty_segment() {
        let mut pool = SmallSegmentPool::new(geometry(2));
        let published = pool.allocate(21).unwrap().reference;
        let unused = pool.allocate(21).unwrap().reference;
        pool.mark_written(21, published).unwrap();
        pool.mark_durable(21, published).unwrap();
        pool.mark_published(21, published).unwrap();
        pool.retire_unpublished(21, unused).unwrap();

        assert_eq!(
            pool.seal_owner(21).unwrap(),
            vec![(0, SmallSegmentState::SealedLive)]
        );
        assert_eq!(pool.segment_state(0), Some(SmallSegmentState::SealedLive));

        pool.retire_cell(published).unwrap();
        assert_eq!(pool.segment_state(0), Some(SmallSegmentState::Retired));

        let empty = pool.allocate(22).unwrap().reference;
        pool.retire_unpublished(22, empty).unwrap();
        assert_eq!(
            pool.seal_owner(22).unwrap(),
            vec![(1, SmallSegmentState::Retired)]
        );
    }
}
