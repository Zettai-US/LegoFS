//! Packed 4 KiB lifecycle cells inside mapping-aligned CXL segments.
//!
//! This module owns only physical geometry and the bounded runtime allocation
//! state. Logical file versions, durable dependency closure, publication, and
//! reader grace remain lifecycle responsibilities.

use std::collections::BTreeMap;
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
    /// Lowest segment id that may still be in the implicit state. This cursor
    /// makes fresh allocation proportional to claimed state, not pool
    /// capacity.
    next_unclaimed: u64,
}

impl SmallSegmentPool {
    pub fn new(geometry: SmallSegmentGeometry) -> Self {
        Self {
            geometry,
            segments: BTreeMap::new(),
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
        while self.next_unclaimed < u64::from(self.geometry.small_segment_count)
            && self.segments.contains_key(&self.next_unclaimed)
        {
            self.next_unclaimed += 1;
        }
        Ok(())
    }

    pub fn allocate(&mut self, owner: u64) -> Result<SmallCellGrant, SmallSegmentError> {
        if owner == 0 {
            return Err(SmallSegmentError::WrongOwner);
        }
        let existing = self.segments.iter().find_map(|(&segment_id, segment)| {
            (segment.state == SmallSegmentState::ActiveAppend && segment.owner == owner)
                .then_some(segment_id)
        });
        let (segment_id, claim) = match existing {
            Some(segment_id) => (segment_id, None),
            None => {
                let explicit_clean = self.segments.iter().find_map(|(&segment_id, segment)| {
                    (segment.state == SmallSegmentState::CleanFree).then_some(segment_id)
                });
                let segment_id = if let Some(segment_id) = explicit_clean {
                    let segment = self
                        .segments
                        .get_mut(&segment_id)
                        .ok_or(SmallSegmentError::StaleReference)?;
                    segment.state = SmallSegmentState::ActiveAppend;
                    segment.owner = owner;
                    segment_id
                } else {
                    while self.next_unclaimed < u64::from(self.geometry.small_segment_count)
                        && self.segments.contains_key(&self.next_unclaimed)
                    {
                        self.next_unclaimed += 1;
                    }
                    if self.next_unclaimed >= u64::from(self.geometry.small_segment_count) {
                        return Err(SmallSegmentError::NoSpace);
                    }
                    let segment_id = self.next_unclaimed;
                    self.next_unclaimed += 1;
                    let segment =
                        self.materialized_segment(1, owner, SmallSegmentState::ActiveAppend);
                    self.segments.insert(segment_id, segment);
                    segment_id
                };
                let generation = self
                    .segments
                    .get(&segment_id)
                    .ok_or(SmallSegmentError::StaleReference)?
                    .generation;
                (
                    segment_id,
                    Some(SmallSegmentClaim {
                        segment_id,
                        segment_generation: generation,
                        owner,
                    }),
                )
            }
        };
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        let cell_index = (segment.next_free..self.geometry.cells_per_segment)
            .find(|&index| segment.cells[index as usize].state == SmallCellState::Free)
            .or_else(|| {
                (0..segment.next_free)
                    .find(|&index| segment.cells[index as usize].state == SmallCellState::Free)
            })
            .ok_or(SmallSegmentError::NoSpace)?;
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
        Ok(SmallCellGrant {
            reference: SmallCellRef {
                segment_id,
                segment_generation: segment.generation,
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
        let mut sealed = Vec::new();
        for (&segment_id, segment) in self.segments.iter_mut() {
            if segment.owner != owner {
                continue;
            }
            if segment.state == SmallSegmentState::ActiveAppend {
                segment.state = SmallSegmentState::SealedLive;
            }
            if !matches!(
                segment.state,
                SmallSegmentState::SealedLive | SmallSegmentState::Retired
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
            if segment.state == SmallSegmentState::SealedLive
                && segment.cells.iter().all(|cell| {
                    matches!(cell.state, SmallCellState::Free | SmallCellState::Retired)
                })
            {
                segment.state = SmallSegmentState::Retired;
            }
            sealed.push((segment_id, segment.state));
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
        Ok(())
    }

    pub fn quarantine(&mut self, segment_id: u64) -> Result<(), SmallSegmentError> {
        let segment = self
            .segments
            .get_mut(&segment_id)
            .ok_or(SmallSegmentError::StaleReference)?;
        segment.state = SmallSegmentState::Quarantined;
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
