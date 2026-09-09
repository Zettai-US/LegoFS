//! A revocable immutable file index. The enclosing lifecycle snapshot pins its
//! physical generations; this index alone never grants recycling authority.
use crate::{
    error::Error, fabric::FabricRegionId, fabric_mapping::FabricRegionMapping,
    lifecycle::LifecycleReadSnapshotEntry, serving_transport::internal::FileId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::convert::TryInto;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::Ordering, Arc},
};

pub const NAMESPACE_FILE_READ_MAX_RANGES: usize = 262_144;
const HEADER: u64 = 128;
const ENTRY: u64 = 64;
const MAGIC: u64 = u64::from_le_bytes(*b"LGFR0001");

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceFileReadGrant {
    pub file: FileId,
    pub owner: u64,
    pub snapshot_id: u64,
    pub server_epoch: u64,
    pub region_id: FabricRegionId,
    pub index_offset: u64,
    pub index_length: u64,
    pub entry_count: u32,
    pub range_length: u32,
    pub file_size: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NamespaceReadIndexEntry {
    pub start: u64,
    pub extent_id: u64,
    pub generation: u64,
    pub layout_epoch: u64,
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_offset: u32,
    pub data_length: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NamespaceReadIndexAllocation {
    pub offset: u64,
    pub length: u64,
}

/// Bounded buddy arena over the namespace-only layout subregion. Allocation
/// touches at most one block per size class, independent of live file count.
/// Callers free only after all exact OFD capabilities acknowledge revocation.
pub struct NamespaceReadIndexArena {
    mapping: Arc<FabricRegionMapping>,
    start: u64,
    length: u64,
    free: BTreeMap<u64, BTreeSet<u64>>,
    live: BTreeMap<u64, u64>,
    published: BTreeSet<u64>,
}
impl NamespaceReadIndexArena {
    pub fn new(mapping: Arc<FabricRegionMapping>, start: u64, length: u64) -> Result<Self, Error> {
        if start % HEADER != 0 || length < HEADER || length % HEADER != 0 {
            return Err(Error::Invalid);
        }
        mapping
            .load_u64(start, Ordering::Acquire)
            .map_err(|_| Error::Invalid)?;
        mapping
            .load_u64(
                start.checked_add(length - 8).ok_or(Error::Invalid)?,
                Ordering::Acquire,
            )
            .map_err(|_| Error::Invalid)?;
        let mut arena = Self {
            mapping,
            start,
            length,
            free: BTreeMap::new(),
            live: BTreeMap::new(),
            published: BTreeSet::new(),
        };
        let mut offset = 0u64;
        while offset < length {
            let remaining = length - offset;
            let mut size = 1u64 << (63 - remaining.leading_zeros());
            if offset != 0 {
                size = size.min(1u64 << offset.trailing_zeros());
            }
            arena.free.entry(size).or_default().insert(offset);
            offset += size;
        }
        Ok(arena)
    }
    pub fn allocate(&mut self, entries: usize) -> Result<NamespaceReadIndexAllocation, Error> {
        if entries > NAMESPACE_FILE_READ_MAX_RANGES {
            return Err(Error::NotSupported);
        }
        let need = (HEADER + ENTRY * entries as u64).next_power_of_two();
        let (&size, blocks) = self.free.range(need..).next().ok_or(Error::NoSpace)?;
        let offset = *blocks.first().ok_or(Error::Io)?;
        self.take_free(size, offset)?;
        let mut split = size;
        while split > need {
            split /= 2;
            self.free.entry(split).or_default().insert(offset + split);
        }
        self.live.insert(offset, need);
        Ok(NamespaceReadIndexAllocation {
            offset: self.start + offset,
            length: need,
        })
    }
    fn take_free(&mut self, size: u64, offset: u64) -> Result<(), Error> {
        let blocks = self.free.get_mut(&size).ok_or(Error::Invalid)?;
        if !blocks.remove(&offset) {
            return Err(Error::Invalid);
        }
        if blocks.is_empty() {
            self.free.remove(&size);
        }
        Ok(())
    }
    pub fn release(&mut self, allocation: NamespaceReadIndexAllocation) -> Result<(), Error> {
        let mut offset = allocation
            .offset
            .checked_sub(self.start)
            .ok_or(Error::Invalid)?;
        if self.live.get(&offset) != Some(&allocation.length) {
            return Err(Error::Invalid);
        }
        // Retired tokens cannot look valid even before the next allocation.
        self.mapping
            .store_u64(allocation.offset, 0, Ordering::Release)
            .map_err(|_| Error::Io)?;
        self.live.remove(&offset);
        self.published.remove(&offset);
        let mut size = allocation.length;
        loop {
            let buddy = offset ^ size;
            if buddy.checked_add(size).is_none_or(|end| end > self.length)
                || !self
                    .free
                    .get(&size)
                    .is_some_and(|blocks| blocks.contains(&buddy))
            {
                break;
            }
            self.take_free(size, buddy)?;
            offset = offset.min(buddy);
            size *= 2;
        }
        self.free.entry(size).or_default().insert(offset);
        Ok(())
    }
    pub fn publish(
        &mut self,
        allocation: NamespaceReadIndexAllocation,
        grant: NamespaceFileReadGrant,
        entries: &[LifecycleReadSnapshotEntry],
    ) -> Result<(), Error> {
        let relative = allocation
            .offset
            .checked_sub(self.start)
            .ok_or(Error::Invalid)?;
        if self.live.get(&relative) != Some(&allocation.length)
            || self.published.contains(&relative)
            || grant.index_offset != allocation.offset
            || grant.index_length > allocation.length
            || entries.len() != grant.entry_count as usize
        {
            return Err(Error::Invalid);
        }
        grant.validate((self.start, self.length))?;
        let mut bytes = vec![0u8; grant.index_length as usize];
        put(&mut bytes, 8, MAGIC);
        put(&mut bytes, 16, grant.snapshot_id);
        put(&mut bytes, 24, grant.server_epoch);
        put(
            &mut bytes,
            32,
            u64::from(grant.file.home_authority) | u64::from(grant.file.home_generation) << 32,
        );
        put(&mut bytes, 40, grant.file.local_ino);
        put(&mut bytes, 48, grant.file_size);
        put(
            &mut bytes,
            56,
            u64::from(grant.range_length) | u64::from(grant.entry_count) << 32,
        );
        bytes[64..80].copy_from_slice(grant.region_id.as_bytes());
        for (i, entry) in entries.iter().enumerate() {
            if entry.range.length != grant.range_length {
                return Err(Error::Invalid);
            }
            let base = HEADER as usize + i * ENTRY as usize;
            for (word, value) in [
                entry.range.start,
                entry.extent_id,
                entry.extent_generation,
                entry.layout_epoch,
                entry.mapping_offset,
                entry.mapping_length,
                u64::from(entry.data_offset) | u64::from(entry.data_length) << 32,
            ]
            .iter()
            .copied()
            .enumerate()
            {
                put(&mut bytes, base + word * 8, value);
            }
        }
        let digest = checksum(&bytes);
        bytes[80..112].copy_from_slice(&digest);
        self.published.insert(relative);
        self.mapping
            .store_u64(grant.index_offset, 0, Ordering::Release)
            .map_err(|_| Error::Io)?;
        self.mapping
            .write(grant.index_offset + 8, &bytes[8..])
            .map_err(|_| Error::Io)?;
        self.mapping
            .store_u64(grant.index_offset, 1, Ordering::Release)
            .map_err(|_| Error::Io)
    }
    pub fn invalidate(&self, grant: NamespaceFileReadGrant) -> Result<(), Error> {
        grant.validate((self.start, self.length))?;
        if self
            .mapping
            .load_u64(grant.index_offset + 16, Ordering::Acquire)
            .map_err(|_| Error::Io)?
            != grant.snapshot_id
        {
            return Err(Error::Io);
        }
        self.mapping
            .store_u64(grant.index_offset, 0, Ordering::Release)
            .map_err(|_| Error::Io)
    }
}

impl NamespaceFileReadGrant {
    pub fn index_bytes(entries: usize) -> Result<u64, Error> {
        if entries > NAMESPACE_FILE_READ_MAX_RANGES {
            return Err(Error::NotSupported);
        }
        Ok(HEADER + ENTRY * entries as u64)
    }
    pub fn validate(&self, bounds: (u64, u64)) -> Result<(), Error> {
        self.file.validate().map_err(|_| Error::Invalid)?;
        if self.owner == 0
            || self.snapshot_id == 0
            || self.server_epoch == 0
            || self.index_offset % HEADER != 0
            || self.index_length != Self::index_bytes(self.entry_count as usize)?
            || self.index_offset < bounds.0
            || self
                .index_offset
                .checked_add(self.index_length)
                .ok_or(Error::Invalid)?
                > bounds.0.checked_add(bounds.1).ok_or(Error::Invalid)?
            || (self.range_length == 0 && self.entry_count != 0)
            || (self.range_length != 0
                && !crate::lifecycle::lifecycle_direct_semantic_range_length_valid(
                    self.range_length,
                ))
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    /// No retry loop. Once invalidated, an index remains invalid for its entire
    /// lifetime. The owner's local view lock excludes release and index reuse.
    pub fn is_current(&self, mapping: &FabricRegionMapping) -> Result<bool, Error> {
        Ok(mapping
            .load_u64(self.index_offset, Ordering::Acquire)
            .map_err(|_| Error::Io)?
            == 1
            && mapping
                .load_u64(self.index_offset + 16, Ordering::Acquire)
                .map_err(|_| Error::Io)?
                == self.snapshot_id)
    }
}

#[derive(Debug)]
pub struct NamespaceReadIndex {
    pub grant: NamespaceFileReadGrant,
    pub entries: Vec<NamespaceReadIndexEntry>,
}
impl NamespaceReadIndex {
    /// Verify metadata once, including the absence of omitted or duplicate
    /// entries, before using it to answer holes and EOF without server control.
    pub fn read(
        mapping: &FabricRegionMapping,
        grant: NamespaceFileReadGrant,
        index_bounds: (u64, u64),
        data_bounds: (u64, u64),
    ) -> Result<Option<Self>, Error> {
        grant.validate(index_bounds)?;
        if !grant.is_current(mapping)? {
            return Ok(None);
        }
        let mut bytes = vec![0u8; grant.index_length as usize];
        // Word zero is atomic and is deliberately excluded from ordinary reads.
        mapping
            .read_into(grant.index_offset + 8, &mut bytes[8..])
            .map_err(|_| Error::Io)?;
        if !grant.is_current(mapping)? {
            return Ok(None);
        }
        if word(&bytes, 8) != MAGIC
            || word(&bytes, 16) != grant.snapshot_id
            || word(&bytes, 24) != grant.server_epoch
            || word(&bytes, 32)
                != u64::from(grant.file.home_authority)
                    | u64::from(grant.file.home_generation) << 32
            || word(&bytes, 40) != grant.file.local_ino
            || word(&bytes, 48) != grant.file_size
            || word(&bytes, 56)
                != u64::from(grant.range_length) | u64::from(grant.entry_count) << 32
            || &bytes[64..80] != grant.region_id.as_bytes()
            || bytes[80..112] != checksum(&bytes)
        {
            return Err(Error::Io);
        }
        let pool_end = data_bounds
            .0
            .checked_add(data_bounds.1)
            .ok_or(Error::Invalid)?;
        let mut entries = Vec::with_capacity(grant.entry_count as usize);
        for bytes in bytes[HEADER as usize..].chunks_exact(ENTRY as usize) {
            let entry = NamespaceReadIndexEntry {
                start: word(bytes, 0),
                extent_id: word(bytes, 8),
                generation: word(bytes, 16),
                layout_epoch: word(bytes, 24),
                mapping_offset: word(bytes, 32),
                mapping_length: word(bytes, 40),
                data_offset: word(bytes, 48) as u32,
                data_length: (word(bytes, 48) >> 32) as u32,
            };
            let end = entry
                .mapping_offset
                .checked_add(entry.mapping_length)
                .ok_or(Error::Invalid)?;
            if entry.generation == 0
                || entry.layout_epoch == 0
                || entry.start % u64::from(grant.range_length) != 0
                || entry
                    .start
                    .checked_add(u64::from(grant.range_length))
                    .is_none()
                || entries
                    .last()
                    .is_some_and(|last: &NamespaceReadIndexEntry| last.start >= entry.start)
                || entry.mapping_length == 0
                || entry.mapping_offset < data_bounds.0
                || end > pool_end
                || entry.data_length != grant.range_length
                || u64::from(entry.data_offset) + u64::from(entry.data_length)
                    > entry.mapping_length
            {
                return Err(Error::Io);
            }
            entries.push(entry);
        }
        Ok(Some(Self { grant, entries }))
    }
}
fn put(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}
fn word(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}
fn checksum(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(&bytes[8..80]);
    hasher.update(&bytes[112..]);
    hasher.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fabric_mapping::FabricMapAccess,
        lifecycle::{LifecyclePhysicalRef, LogicalRange},
    };
    struct Region {
        path: std::path::PathBuf,
        mapping: Arc<FabricRegionMapping>,
    }
    impl Region {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "file-read-index-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .unwrap()
                .set_len(65536)
                .unwrap();
            let mapping = Arc::new(
                FabricRegionMapping::open_aligned(
                    &path,
                    0,
                    65536,
                    FabricMapAccess::ReadWrite,
                    4096,
                )
                .unwrap(),
            );
            Self { path, mapping }
        }
    }
    impl Drop for Region {
        fn drop(&mut self) {
            std::fs::remove_file(&self.path).unwrap();
        }
    }
    fn entry(start: u64) -> LifecycleReadSnapshotEntry {
        LifecycleReadSnapshotEntry {
            range: LogicalRange::new(start, 4096).unwrap(),
            extent_id: 1,
            extent_generation: 2,
            layout_epoch: 3,
            mapping_offset: 32768,
            mapping_length: 4096,
            data_offset: 0,
            data_length: 4096,
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: 1,
                block_index: 0,
            },
            checksum: 0,
            publication: None,
        }
    }
    fn grant(allocation: NamespaceReadIndexAllocation) -> NamespaceFileReadGrant {
        NamespaceFileReadGrant {
            file: FileId {
                home_authority: 2,
                home_generation: 3,
                local_ino: 4,
            },
            owner: 5,
            snapshot_id: 6,
            server_epoch: 7,
            region_id: FabricRegionId::from_u128(8),
            index_offset: allocation.offset,
            index_length: NamespaceFileReadGrant::index_bytes(2).unwrap(),
            entry_count: 2,
            range_length: 4096,
            file_size: 16384,
        }
    }
    #[test]
    fn file_read_index_preserves_holes_eof_identity_and_monotonic_revocation() {
        let region = Region::new();
        let mut arena = NamespaceReadIndexArena::new(region.mapping.clone(), 4096, 16384).unwrap();
        let allocation = arena.allocate(2).unwrap();
        let grant = grant(allocation);
        arena
            .publish(allocation, grant, &[entry(0), entry(8192)])
            .unwrap();
        let read =
            |grant| NamespaceReadIndex::read(&region.mapping, grant, (4096, 16384), (32768, 32768));
        let index = read(grant).unwrap().unwrap();
        assert_eq!(index.grant.file_size, 16384);
        assert_eq!(
            index.entries.iter().map(|e| e.start).collect::<Vec<_>>(),
            vec![0, 8192]
        );
        assert!(read(NamespaceFileReadGrant {
            file_size: 32768,
            ..grant
        })
        .is_err());
        assert!(read(NamespaceFileReadGrant {
            region_id: FabricRegionId::from_u128(9),
            ..grant
        })
        .is_err());
        arena.invalidate(grant).unwrap();
        assert!(read(grant).unwrap().is_none());
        assert!(arena
            .publish(allocation, grant, &[entry(0), entry(8192)])
            .is_err());
        arena.release(allocation).unwrap();
        assert!(arena.release(allocation).is_err());
        let reused = arena.allocate(2).unwrap();
        assert_eq!(reused, allocation);
        arena
            .publish(
                reused,
                NamespaceFileReadGrant {
                    snapshot_id: 9,
                    ..grant
                },
                &[entry(0), entry(8192)],
            )
            .unwrap();
        assert!(read(grant).unwrap().is_none());
    }
    #[test]
    fn file_read_index_rejects_corruption_duplicates_geometry_and_pool_escape() {
        let region = Region::new();
        let mut arena = NamespaceReadIndexArena::new(region.mapping.clone(), 4096, 16384).unwrap();
        let allocation = arena.allocate(2).unwrap();
        let grant = grant(allocation);
        let read =
            || NamespaceReadIndex::read(&region.mapping, grant, (4096, 16384), (32768, 32768));
        arena
            .publish(allocation, grant, &[entry(0), entry(8192)])
            .unwrap();
        region
            .mapping
            .write(grant.index_offset + HEADER + 8, &[99])
            .unwrap();
        assert!(read().is_err());
        arena.release(allocation).unwrap();
        assert_eq!(arena.allocate(2).unwrap(), allocation);
        arena
            .publish(allocation, grant, &[entry(0), entry(0)])
            .unwrap();
        assert!(read().is_err());
        let mut escaped = entry(8192);
        escaped.mapping_offset = 61440;
        escaped.mapping_length = 8192;
        arena.release(allocation).unwrap();
        assert_eq!(arena.allocate(2).unwrap(), allocation);
        arena
            .publish(allocation, grant, &[entry(0), escaped])
            .unwrap();
        assert!(read().is_err());
        assert!(NamespaceFileReadGrant {
            index_offset: u64::MAX - 127,
            ..grant
        }
        .validate((4096, 16384))
        .is_err());
        assert!(arena.allocate(NAMESPACE_FILE_READ_MAX_RANGES + 1).is_err());
    }
    #[test]
    fn file_read_index_buddy_fragmentation_never_overlaps_and_fully_coalesces() {
        let region = Region::new();
        let mut arena =
            NamespaceReadIndexArena::new(region.mapping.clone(), 4096, 7 * 4096).unwrap();
        let mut active: Vec<NamespaceReadIndexAllocation> = Vec::new();
        let mut seed = 19u64;
        for _ in 0..2000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            if seed % 3 == 0 && !active.is_empty() {
                let freed = active.swap_remove(seed as usize % active.len());
                arena.release(freed).unwrap();
            } else if let Ok(allocation) = arena.allocate((seed % 50) as usize) {
                assert!(active
                    .iter()
                    .all(
                        |other| allocation.offset + allocation.length <= other.offset
                            || other.offset + other.length <= allocation.offset
                    ));
                active.push(allocation);
            }
        }
        for allocation in active {
            arena.release(allocation).unwrap();
        }
        let a = arena.allocate(200).unwrap(); // 16 KiB
        let b = arena.allocate(100).unwrap(); // 8 KiB
        let c = arena.allocate(50).unwrap(); // 4 KiB
        assert!(arena.allocate(0).is_err());
        for allocation in [b, a, c] {
            arena.release(allocation).unwrap();
        }
        assert!(arena.allocate(200).is_ok());
    }
}
