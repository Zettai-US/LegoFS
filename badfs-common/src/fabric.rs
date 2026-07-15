use serde::{Deserialize, Serialize};
use std::convert::TryFrom;
use std::sync::{Mutex, MutexGuard};
use thiserror::Error;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricKind {
    Cxl,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricEndpoint {
    pub kind: FabricKind,
}

impl FabricEndpoint {
    pub fn cxl() -> Self {
        Self {
            kind: FabricKind::Cxl,
        }
    }
}

/// Server reply for `connect_fabric`. If the server is serving its data
/// plane out of a memory device (DAX/CXL) it surfaces the device path and
/// the byte size of the mapping so an enlightened client can `mmap` the
/// same device and serve fabric block I/O locally without RPC.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricSession {
    pub client_id: usize,
    pub kind: FabricKind,
    pub device_path: Option<String>,
    pub device_size: u64,
}

/// One server-side block within a window.
///
/// `device_offset` is the byte offset within the fabric pool when the
/// server is backed by a memory device; clients that mapped the same
/// device can read/write at this offset directly.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricBlockHandle {
    pub kind: FabricKind,
    pub window_id: u64,
    pub block_index: usize,
    pub block_len: usize,
    pub device_offset: u64,
}

/// Stable identity for a shared fabric region.
///
/// A device path is deliberately not part of this identity: each host must
/// resolve the same region ID to its own local mapping.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq)]
pub struct FabricRegionId([u8; 16]);

impl FabricRegionId {
    pub fn from_u128(value: u128) -> Self {
        Self(value.to_be_bytes())
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricPartition {
    pub region_id: FabricRegionId,
    pub owner: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct CxlBufferRef {
    pub region_id: FabricRegionId,
    pub owner: u64,
    pub lease_id: u64,
    pub lease_epoch: u64,
    pub generation: u64,
    pub offset: u64,
    pub length: u32,
    pub checksum: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricLeaseMode {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricLeaseState {
    Free,
    Leased,
    Producing,
    Ready,
    Consuming,
    Done,
    Quarantined,
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum FabricLeaseError {
    #[error("invalid fabric lease configuration")]
    InvalidConfig,
    #[error("fabric reference is outside its fixed partition")]
    Bounds,
    #[error("fabric reference belongs to a different region")]
    RegionMismatch,
    #[error("fabric reference belongs to a different owner")]
    OwnerMismatch,
    #[error("fabric reference belongs to a different lease epoch")]
    EpochMismatch,
    #[error("no free fabric slot is available")]
    NoSpace,
    #[error("fabric reference has a stale slot generation")]
    StaleGeneration,
    #[error("fabric lease is not active")]
    UnknownLease,
    #[error("fabric reference does not match the active lease")]
    ReferenceMismatch,
    #[error("fabric lease is in the wrong state")]
    InvalidState,
    #[error("fabric reference checksum does not match the published lease")]
    ChecksumMismatch,
    #[error("fabric lease counter is exhausted")]
    CounterExhausted,
    #[error("fabric lease registry mutex is poisoned")]
    Poisoned,
}

#[derive(Debug, Clone, Copy)]
struct ActiveLease {
    reference: CxlBufferRef,
    _mode: FabricLeaseMode,
}

#[derive(Debug)]
struct FabricSlot {
    offset: u64,
    generation: u64,
    state: FabricLeaseState,
    active: Option<ActiveLease>,
}

#[derive(Debug)]
struct FabricLeaseRegistryState {
    next_lease_id: u64,
    slots: Vec<FabricSlot>,
}

/// In-memory lease authority for one fixed, producer-owned partition.
///
/// This state machine prevents logical reuse of stale descriptors. It does not
/// revoke a process's physical mapping; callers must fence or revoke mappings
/// before calling `fence_owner` after an uncertain failure.
#[derive(Debug)]
pub struct FabricLeaseRegistry {
    partition: FabricPartition,
    epoch: u64,
    slot_size: u64,
    state: Mutex<FabricLeaseRegistryState>,
}

impl FabricLeaseRegistry {
    pub fn new(
        partition: FabricPartition,
        epoch: u64,
        slot_size: u64,
    ) -> Result<Self, FabricLeaseError> {
        partition
            .offset
            .checked_add(partition.length)
            .ok_or(FabricLeaseError::Bounds)?;
        if slot_size == 0
            || partition.length == 0
            || !partition.length.is_multiple_of(slot_size)
            || slot_size > u64::from(u32::MAX)
        {
            return Err(FabricLeaseError::InvalidConfig);
        }

        let slot_count = usize::try_from(partition.length / slot_size)
            .map_err(|_| FabricLeaseError::InvalidConfig)?;
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(slot_count)
            .map_err(|_| FabricLeaseError::InvalidConfig)?;
        for index in 0..slot_count {
            let index = u64::try_from(index).map_err(|_| FabricLeaseError::InvalidConfig)?;
            let offset = partition
                .offset
                .checked_add(
                    index
                        .checked_mul(slot_size)
                        .ok_or(FabricLeaseError::Bounds)?,
                )
                .ok_or(FabricLeaseError::Bounds)?;
            slots.push(FabricSlot {
                offset,
                generation: 1,
                state: FabricLeaseState::Free,
                active: None,
            });
        }

        Ok(Self {
            partition,
            epoch,
            slot_size,
            state: Mutex::new(FabricLeaseRegistryState {
                next_lease_id: 1,
                slots,
            }),
        })
    }

    pub fn grant(
        &self,
        owner: u64,
        mode: FabricLeaseMode,
        length: u32,
    ) -> Result<CxlBufferRef, FabricLeaseError> {
        if owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if length == 0 || u64::from(length) > self.slot_size {
            return Err(FabricLeaseError::Bounds);
        }

        let mut state = self.lock_state()?;
        let slot_index = state
            .slots
            .iter()
            .position(|slot| slot.state == FabricLeaseState::Free && slot.active.is_none())
            .ok_or(FabricLeaseError::NoSpace)?;
        let lease_id = state.next_lease_id;
        state.next_lease_id = state
            .next_lease_id
            .checked_add(1)
            .ok_or(FabricLeaseError::CounterExhausted)?;

        let slot = &mut state.slots[slot_index];
        let reference = CxlBufferRef {
            region_id: self.partition.region_id,
            owner,
            lease_id,
            lease_epoch: self.epoch,
            generation: slot.generation,
            offset: slot.offset,
            length,
            checksum: 0,
        };
        slot.active = Some(ActiveLease {
            reference,
            _mode: mode,
        });
        slot.state = FabricLeaseState::Leased;
        Ok(reference)
    }

    pub fn state(&self, reference: &CxlBufferRef) -> Result<FabricLeaseState, FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let state = self.lock_state()?;
        let slot = &state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        Ok(slot.state)
    }

    pub fn mark_producing(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        self.transition(
            reference,
            FabricLeaseState::Leased,
            FabricLeaseState::Producing,
        )
    }

    pub fn mark_ready(
        &self,
        reference: &CxlBufferRef,
        checksum: u64,
    ) -> Result<CxlBufferRef, FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != FabricLeaseState::Producing {
            return Err(FabricLeaseError::InvalidState);
        }

        let active = slot.active.as_mut().ok_or(FabricLeaseError::UnknownLease)?;
        active.reference.checksum = checksum;
        slot.state = FabricLeaseState::Ready;
        Ok(active.reference)
    }

    pub fn begin_consume(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        self.transition(
            reference,
            FabricLeaseState::Ready,
            FabricLeaseState::Consuming,
        )
    }

    pub fn complete(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != FabricLeaseState::Consuming {
            return Err(FabricLeaseError::InvalidState);
        }

        let next_generation = slot
            .generation
            .checked_add(1)
            .ok_or(FabricLeaseError::CounterExhausted)?;
        slot.state = FabricLeaseState::Done;
        slot.active = None;
        slot.generation = next_generation;
        slot.state = FabricLeaseState::Free;
        Ok(())
    }

    pub fn quarantine(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        match slot.state {
            FabricLeaseState::Leased
            | FabricLeaseState::Producing
            | FabricLeaseState::Ready
            | FabricLeaseState::Consuming => {
                slot.state = FabricLeaseState::Quarantined;
                Ok(())
            }
            _ => Err(FabricLeaseError::InvalidState),
        }
    }

    /// Releases quarantined slots after the caller has externally fenced the
    /// owner and revoked any stale writable mappings.
    pub fn fence_owner(&self, owner: u64, epoch: u64) -> Result<usize, FabricLeaseError> {
        if owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if epoch != self.epoch {
            return Err(FabricLeaseError::EpochMismatch);
        }

        let mut state = self.lock_state()?;
        if state
            .slots
            .iter()
            .any(|slot| slot.state == FabricLeaseState::Quarantined && slot.generation == u64::MAX)
        {
            return Err(FabricLeaseError::CounterExhausted);
        }

        let mut released = 0;
        for slot in &mut state.slots {
            if slot.state == FabricLeaseState::Quarantined {
                slot.active = None;
                slot.generation += 1;
                slot.state = FabricLeaseState::Free;
                released += 1;
            }
        }
        Ok(released)
    }

    pub fn active_leases(&self) -> usize {
        self.lock_state_recover()
            .slots
            .iter()
            .filter(|slot| slot.active.is_some())
            .count()
    }

    pub fn quarantined_slots(&self) -> usize {
        self.lock_state_recover()
            .slots
            .iter()
            .filter(|slot| slot.state == FabricLeaseState::Quarantined)
            .count()
    }

    fn transition(
        &self,
        reference: &CxlBufferRef,
        from: FabricLeaseState,
        to: FabricLeaseState,
    ) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != from {
            return Err(FabricLeaseError::InvalidState);
        }
        slot.state = to;
        Ok(())
    }

    fn slot_index(&self, reference: &CxlBufferRef) -> Result<usize, FabricLeaseError> {
        if reference.region_id != self.partition.region_id {
            return Err(FabricLeaseError::RegionMismatch);
        }
        if reference.owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if reference.lease_epoch != self.epoch {
            return Err(FabricLeaseError::EpochMismatch);
        }

        let length = u64::from(reference.length);
        let reference_end = reference
            .offset
            .checked_add(length)
            .ok_or(FabricLeaseError::Bounds)?;
        let partition_end = self
            .partition
            .offset
            .checked_add(self.partition.length)
            .ok_or(FabricLeaseError::Bounds)?;
        if length == 0
            || length > self.slot_size
            || reference.offset < self.partition.offset
            || reference_end > partition_end
        {
            return Err(FabricLeaseError::Bounds);
        }

        let relative_offset = reference.offset - self.partition.offset;
        if !relative_offset.is_multiple_of(self.slot_size) {
            return Err(FabricLeaseError::Bounds);
        }
        usize::try_from(relative_offset / self.slot_size).map_err(|_| FabricLeaseError::Bounds)
    }

    fn validate_active(
        slot: &FabricSlot,
        reference: &CxlBufferRef,
    ) -> Result<(), FabricLeaseError> {
        if reference.generation != slot.generation {
            return Err(FabricLeaseError::StaleGeneration);
        }
        let active = slot.active.ok_or(FabricLeaseError::UnknownLease)?;
        if reference.lease_id != active.reference.lease_id
            || reference.offset != active.reference.offset
            || reference.length != active.reference.length
        {
            return Err(FabricLeaseError::ReferenceMismatch);
        }
        if matches!(
            slot.state,
            FabricLeaseState::Ready | FabricLeaseState::Consuming
        ) && reference.checksum != active.reference.checksum
        {
            return Err(FabricLeaseError::ChecksumMismatch);
        }
        Ok(())
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, FabricLeaseRegistryState>, FabricLeaseError> {
        self.state.lock().map_err(|_| FabricLeaseError::Poisoned)
    }

    fn lock_state_recover(&self) -> MutexGuard<'_, FabricLeaseRegistryState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    const OWNER: u64 = 41;
    const EPOCH: u64 = 7;
    const SLOT_SIZE: u64 = 4096;

    fn region() -> FabricRegionId {
        FabricRegionId::from_u128(0x1234)
    }

    fn registry(slot_count: u64) -> FabricLeaseRegistry {
        FabricLeaseRegistry::new(
            FabricPartition {
                region_id: region(),
                owner: OWNER,
                offset: 8192,
                length: SLOT_SIZE * slot_count,
            },
            EPOCH,
            SLOT_SIZE,
        )
        .unwrap()
    }

    #[test]
    fn rejects_invalid_partition_geometry() {
        assert!(matches!(
            FabricLeaseRegistry::new(
                FabricPartition {
                    region_id: region(),
                    owner: OWNER,
                    offset: u64::MAX - 1,
                    length: 4,
                },
                EPOCH,
                SLOT_SIZE,
            ),
            Err(FabricLeaseError::Bounds)
        ));
        assert!(matches!(
            FabricLeaseRegistry::new(
                FabricPartition {
                    region_id: region(),
                    owner: OWNER,
                    offset: 0,
                    length: SLOT_SIZE,
                },
                EPOCH,
                0,
            ),
            Err(FabricLeaseError::InvalidConfig)
        ));
    }

    #[test]
    fn grants_only_within_the_fixed_owner_partition() {
        let leases = registry(2);
        let first = leases.grant(OWNER, FabricLeaseMode::Write, 3901).unwrap();
        let second = leases.grant(OWNER, FabricLeaseMode::Read, 4096).unwrap();

        assert_eq!(first.offset, 8192);
        assert_eq!(first.length, 3901);
        assert_eq!(second.offset, 8192 + SLOT_SIZE);
        assert_eq!(second.length, 4096);
        assert_eq!(leases.active_leases(), 2);
        assert!(matches!(
            leases.grant(OWNER, FabricLeaseMode::Write, 1),
            Err(FabricLeaseError::NoSpace)
        ));
        assert!(matches!(
            leases.grant(OWNER + 1, FabricLeaseMode::Write, 1),
            Err(FabricLeaseError::OwnerMismatch)
        ));
    }

    #[test]
    fn completes_the_full_state_machine_and_increments_generation() {
        let leases = registry(1);
        let granted = leases.grant(OWNER, FabricLeaseMode::Write, 32).unwrap();
        assert_eq!(leases.state(&granted).unwrap(), FabricLeaseState::Leased);

        leases.mark_producing(&granted).unwrap();
        assert_eq!(leases.state(&granted).unwrap(), FabricLeaseState::Producing);
        let ready = leases.mark_ready(&granted, 0x55aa).unwrap();
        assert_eq!(ready.checksum, 0x55aa);
        assert_eq!(leases.state(&ready).unwrap(), FabricLeaseState::Ready);
        leases.begin_consume(&ready).unwrap();
        assert_eq!(leases.state(&ready).unwrap(), FabricLeaseState::Consuming);
        leases.complete(&ready).unwrap();
        assert_eq!(leases.active_leases(), 0);

        let reused = leases.grant(OWNER, FabricLeaseMode::Write, 16).unwrap();
        assert_eq!(reused.offset, granted.offset);
        assert_ne!(reused.lease_id, granted.lease_id);
        assert_eq!(reused.generation, granted.generation + 1);
    }

    #[test]
    fn rejects_stale_generation_after_slot_reuse() {
        let leases = registry(1);
        let first = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&first).unwrap();
        let first = leases.mark_ready(&first, 1).unwrap();
        leases.begin_consume(&first).unwrap();
        leases.complete(&first).unwrap();
        let second = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();

        assert!(matches!(
            leases.state(&first),
            Err(FabricLeaseError::StaleGeneration)
        ));
        assert_eq!(leases.state(&second).unwrap(), FabricLeaseState::Leased);
    }

    #[test]
    fn rejects_wrong_region_owner_epoch_and_bounds() {
        let leases = registry(1);
        let valid = leases.grant(OWNER, FabricLeaseMode::Write, 64).unwrap();

        let mut wrong = valid;
        wrong.region_id = FabricRegionId::from_u128(0x9999);
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::RegionMismatch)
        ));

        let mut wrong = valid;
        wrong.owner += 1;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::OwnerMismatch)
        ));

        let mut wrong = valid;
        wrong.lease_epoch += 1;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::EpochMismatch)
        ));

        let mut wrong = valid;
        wrong.offset = u64::MAX;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::Bounds)
        ));
    }

    #[test]
    fn rejects_illegal_state_transitions() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();

        assert!(matches!(
            leases.begin_consume(&lease),
            Err(FabricLeaseError::InvalidState)
        ));
        assert!(matches!(
            leases.complete(&lease),
            Err(FabricLeaseError::InvalidState)
        ));
    }

    #[test]
    fn quarantined_slot_is_not_reused_until_owner_is_fenced() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        leases.quarantine(&lease).unwrap();

        assert_eq!(leases.quarantined_slots(), 1);
        assert!(matches!(
            leases.grant(OWNER, FabricLeaseMode::Write, 8),
            Err(FabricLeaseError::NoSpace)
        ));
        assert!(matches!(
            leases.fence_owner(OWNER + 1, EPOCH),
            Err(FabricLeaseError::OwnerMismatch)
        ));

        assert_eq!(leases.fence_owner(OWNER, EPOCH).unwrap(), 1);
        let reused = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        assert_eq!(reused.generation, lease.generation + 1);
    }

    #[test]
    fn checksum_is_part_of_the_published_reference() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        let ready = leases.mark_ready(&lease, 0x1122).unwrap();

        let mut corrupted = ready;
        corrupted.checksum ^= 1;
        assert!(matches!(
            leases.begin_consume(&corrupted),
            Err(FabricLeaseError::ChecksumMismatch)
        ));
        leases.begin_consume(&ready).unwrap();
    }

    #[test]
    fn counter_exhaustion_does_not_partially_complete_a_lease() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        let lease = leases.mark_ready(&lease, 1).unwrap();
        leases.begin_consume(&lease).unwrap();

        let saturated = {
            let mut state = leases.state.lock().unwrap();
            let slot = &mut state.slots[0];
            slot.generation = u64::MAX;
            let active = slot.active.as_mut().unwrap();
            active.reference.generation = u64::MAX;
            active.reference
        };

        assert!(matches!(
            leases.complete(&saturated),
            Err(FabricLeaseError::CounterExhausted)
        ));
        assert_eq!(
            leases.state(&saturated).unwrap(),
            FabricLeaseState::Consuming
        );
        assert_eq!(leases.active_leases(), 1);
    }
}
