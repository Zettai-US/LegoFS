//! Server-side block storage backends.
//!
//! Three implementations live behind one trait so the server picks at startup
//! between an in-memory model (the original behaviour), a memory-mapped file
//! pool (durable), or a real CXL/DAX memory device whose exact ranges can be
//! exposed through the server-authoritative lifecycle protocol.

use std::cell::UnsafeCell;
use std::collections::{HashMap, HashSet};
use std::convert::{TryFrom, TryInto};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;

use crate::data::data::BLOCK_SIZE;
use crate::error::Error;
use crate::extent_allocator::{ExtentAllocError, ExtentAllocator};
use crate::fabric::{FabricBlockHandle, FabricKind};
use crate::range_persist::{
    MappedPersistRegion, MsyncRangePersistProvider, RangePersistAdmission,
    RangePersistDeviceIdentity, RangePersistProvider, RangePersistPurpose, RangePersistRequest,
};
use crate::small_segment::{SmallCellRef, SmallSegmentGeometry, SMALL_CELL_BYTES};

pub const CXL_EXTENT_PAGE_SIZE: usize = 4096;
pub const CXL_EXTENT_DESCRIPTOR_BYTES: usize = 32;
pub const CXL_PUBLICATION_DESCRIPTOR_BYTES: usize = 64;
pub const CXL_PUBLICATION_PUBLISHED_BIT: u64 = 1 << 32;
const CXL_SUPERBLOCK_BYTES: usize = 4096;
const CXL_PACKED_LAYOUT_VERSION: u32 = 2;
const CXL_ALIGNED_LAYOUT_VERSION: u32 = 3;
const CXL_CLEAN_ALIGNED_LAYOUT_VERSION: u32 = 4;
const CXL_COHERENT_PUBLICATION_LAYOUT_VERSION: u32 = 5;
const CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION: u32 = 6;
const CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION: u32 = 7;

fn is_aligned_layout(version: u32) -> bool {
    matches!(
        version,
        CXL_ALIGNED_LAYOUT_VERSION
            | CXL_CLEAN_ALIGNED_LAYOUT_VERSION
            | CXL_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
    )
}

fn has_clean_free_extents(version: u32) -> bool {
    matches!(
        version,
        CXL_CLEAN_ALIGNED_LAYOUT_VERSION
            | CXL_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
    )
}

fn has_coherent_publication(version: u32) -> bool {
    matches!(
        version,
        CXL_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION
            | CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
    )
}

fn has_variable_extents(version: u32) -> bool {
    matches!(
        version,
        CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION | CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
    )
}

fn has_packed_small_segments(version: u32) -> bool {
    version == CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CxlPoolGeometry {
    pub layout_version: u32,
    pub descriptor_count: usize,
    pub header_bytes: usize,
    pub data_bytes: usize,
    pub logical_data_bytes: usize,
    pub required_bytes: usize,
    pub map_alignment: usize,
    pub logical_block_size: usize,
    pub slot_size: usize,
    pub publication_descriptor_offset: usize,
    pub publication_descriptor_count: usize,
    /// Layout-v7-only deterministic small-segment geometry. Existing layouts
    /// keep these fields zero and begin general data at `header_bytes`.
    pub small_segment_count: usize,
    pub small_segment_bytes: usize,
    pub small_cell_count: usize,
    pub small_area_offset: usize,
    pub small_area_bytes: usize,
    pub general_data_offset: usize,
}

/// Exact page-aligned physical range owned by one backend block.
///
/// This is deliberately narrower than [`FabricBlockHandle`]: lifecycle-direct
/// callers may map only the unpublished candidate allocation returned here,
/// never the pool header or an entire final-backend device.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BackendDirectMapping {
    pub offset: u64,
    pub length: u64,
}

/// One client-modified backend interval whose intersecting cache lines must be
/// owned by the server before the interval can enter the persistence domain.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BackendCoherentRange {
    pub window_id: u64,
    pub block_index: usize,
    pub offset: usize,
    pub length: usize,
}

/// One exact byte interval inside a packed small cell. `offset` is relative
/// to the 4 KiB cell, never to the segment or whole region.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BackendSmallRange {
    pub reference: SmallCellRef,
    pub offset: usize,
    pub length: usize,
}

/// One cache-line publication record in the coherent control plane. It is a
/// visibility hint rebuilt from the durable lifecycle state after restart;
/// it is deliberately not a second crash-consistency log.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct LifecyclePublicationDescriptor {
    pub server_epoch: u64,
    pub file_id: u64,
    pub range_start: u64,
    pub range_length: u32,
    pub published: bool,
    pub extent_id: u64,
    pub extent_generation: u64,
    pub layout_epoch: u64,
}

/// Exact read-only control mapping and record offset returned with a data
/// grant. `descriptor_offset` is absolute within the same fabric region.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BackendPublicationMapping {
    pub mapping: BackendDirectMapping,
    pub descriptor_offset: u64,
}

/// Physical identity already authorized under the lifecycle state lock.
#[derive(Debug, Clone, Copy)]
pub enum BackendReadLocation {
    Window { window_id: u64, block_index: usize },
    SmallCell(SmallCellRef),
}

/// Validated data/control mappings after coherent publication has been armed.
pub struct BackendArmedRead {
    pub data: BackendDirectMapping,
    pub data_offset: u32,
    pub publication: BackendPublicationMapping,
}

impl CxlPoolGeometry {
    pub fn new(window_size_blocks: usize, max_windows: usize) -> std::io::Result<Self> {
        if window_size_blocks == 0 || max_windows == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool geometry requires non-zero window blocks and capacity",
            ));
        }
        let full_blocks = window_size_blocks.checked_mul(max_windows).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool geometry overflows usize",
            )
        })?;
        let data_bytes = full_blocks.checked_mul(BLOCK_SIZE).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool data size overflows usize",
            )
        })?;
        let descriptor_count = data_bytes / CXL_EXTENT_PAGE_SIZE;
        if descriptor_count > u32::MAX as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool has more data pages than v2 descriptors can address",
            ));
        }
        let descriptor_bytes = descriptor_count
            .checked_mul(CXL_EXTENT_DESCRIPTOR_BYTES)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL pool descriptor table overflows usize",
                )
            })?;
        let header_raw = CXL_SUPERBLOCK_BYTES
            .checked_add(descriptor_bytes)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL pool header size overflows usize",
                )
            })?;
        let header_bytes = align_up_checked(header_raw, CXL_EXTENT_PAGE_SIZE)?;
        let required_bytes = header_bytes.checked_add(data_bytes).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool total size overflows usize",
            )
        })?;
        Ok(Self {
            layout_version: CXL_PACKED_LAYOUT_VERSION,
            descriptor_count,
            header_bytes,
            data_bytes,
            logical_data_bytes: data_bytes,
            required_bytes,
            map_alignment: CXL_EXTENT_PAGE_SIZE,
            logical_block_size: BLOCK_SIZE,
            slot_size: 0,
            publication_descriptor_offset: 0,
            publication_descriptor_count: 0,
            small_segment_count: 0,
            small_segment_bytes: 0,
            small_cell_count: 0,
            small_area_offset: 0,
            small_area_bytes: 0,
            general_data_offset: header_bytes,
        })
    }

    /// Fresh layout for direct mappings whose offset and envelope must both
    /// satisfy a device-provided mapping alignment. Each logical block owns a
    /// complete physical slot; no aligned envelope contains another extent.
    pub fn new_aligned(
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        Self::new_aligned_with_version(
            window_size_blocks,
            max_windows,
            map_alignment,
            CXL_ALIGNED_LAYOUT_VERSION,
        )
    }

    /// Aligned layout whose free logical extent bytes are known zero. A fresh
    /// pool must be provisioned from a zeroed device/file; every later release
    /// sanitizes and persists an extent before returning it to the allocator.
    pub fn new_clean_aligned(
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        Self::new_aligned_with_version(
            window_size_blocks,
            max_windows,
            map_alignment,
            CXL_CLEAN_ALIGNED_LAYOUT_VERSION,
        )
    }

    /// Layout v5: v4 clean-free data slots plus one coherent 64-byte
    /// publication record per lifecycle extent.
    pub fn new_coherent_publication_aligned(
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        Self::new_aligned_with_version(
            window_size_blocks,
            max_windows,
            map_alignment,
            CXL_COHERENT_PUBLICATION_LAYOUT_VERSION,
        )
    }

    /// Layout v6 keeps the coherent publication table but allocates only the
    /// aligned pages required by each lifecycle range. The v5 one-MiB slot
    /// remains available for legacy callers; v6 is used when the filesystem
    /// binds a file to an adaptive 4 KiB/64 KiB/1 MiB semantic range.
    pub fn new_variable_coherent_publication(
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        Self::new_aligned_with_version(
            window_size_blocks,
            max_windows,
            map_alignment,
            CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION,
        )
    }

    /// Layout v6 for a fixed-size device. Data capacity and extent metadata
    /// capacity are independent: a 2 GiB pool can contain either 2,048 one-MiB
    /// extents or 524,288 four-KiB extents without changing its data capacity.
    pub fn new_variable_coherent_publication_for_pool(
        pool_size: u64,
        max_extents: usize,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        let pool_size = usize::try_from(pool_size).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL variable pool size does not fit usize",
            )
        })?;
        let probe = Self::new_aligned_with_capacity(
            max_extents,
            CXL_EXTENT_PAGE_SIZE,
            map_alignment,
            CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION,
        )?;
        let data_bytes = pool_size.checked_sub(probe.header_bytes).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL variable pool has no space after its descriptor tables",
            )
        })?;
        if data_bytes == 0 || !data_bytes.is_multiple_of(CXL_EXTENT_PAGE_SIZE) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL variable pool data capacity must be a non-zero multiple of 4 KiB",
            ));
        }
        Self::new_aligned_with_capacity(
            max_extents,
            data_bytes,
            map_alignment,
            CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION,
        )
    }

    /// Layout v7 divides one fixed pool partition into deterministic packed
    /// small segments and a conventional variable-extent area. Physical
    /// descriptors cover only general extents; coherent publication records
    /// cover every small cell followed by every general descriptor.
    pub fn new_packed_small_segments_for_pool(
        pool_size: u64,
        max_general_extents: usize,
        requested_small_segments: Option<u32>,
        map_alignment: usize,
    ) -> std::io::Result<Self> {
        let max_general_extents_u32 = u32::try_from(max_general_extents).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "layout-v7 general extent count exceeds u32",
            )
        })?;
        let geometry = SmallSegmentGeometry::new(
            pool_size,
            max_general_extents_u32,
            requested_small_segments,
            map_alignment as u64,
        )
        .map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid layout-v7 packed small-segment geometry: {error}"),
            )
        })?;
        let to_usize = |value: u64, field: &str| {
            usize::try_from(value).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("layout-v7 {field} does not fit usize"),
                )
            })
        };
        let header_bytes = to_usize(geometry.header_bytes, "header size")?;
        let data_bytes = to_usize(geometry.general_area_bytes, "general data size")?;
        let required_bytes = to_usize(geometry.pool_partition_length, "pool size")?;
        let publication_descriptor_count = to_usize(
            geometry.publication_descriptor_count,
            "publication descriptor count",
        )?;
        Ok(Self {
            layout_version: CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION,
            descriptor_count: max_general_extents,
            header_bytes,
            data_bytes,
            logical_data_bytes: data_bytes,
            required_bytes,
            map_alignment,
            logical_block_size: BLOCK_SIZE,
            slot_size: 0,
            publication_descriptor_offset: to_usize(
                geometry.publication_descriptor_offset,
                "publication descriptor offset",
            )?,
            publication_descriptor_count,
            small_segment_count: geometry.small_segment_count as usize,
            small_segment_bytes: to_usize(geometry.segment_bytes, "small segment size")?,
            small_cell_count: to_usize(geometry.small_cell_count, "small cell count")?,
            small_area_offset: to_usize(geometry.small_area_offset, "small area offset")?,
            small_area_bytes: to_usize(geometry.small_area_bytes, "small area size")?,
            general_data_offset: to_usize(geometry.general_area_offset, "general area offset")?,
        })
    }

    pub fn small_segment_geometry(&self) -> Option<SmallSegmentGeometry> {
        if self.layout_version != CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION {
            return None;
        }
        Some(SmallSegmentGeometry {
            pool_partition_length: self.required_bytes as u64,
            map_alignment: self.map_alignment as u64,
            segment_bytes: self.small_segment_bytes as u64,
            cell_bytes: SMALL_CELL_BYTES,
            cells_per_segment: u32::try_from(self.small_segment_bytes / SMALL_CELL_BYTES as usize)
                .ok()?,
            small_segment_count: u32::try_from(self.small_segment_count).ok()?,
            small_cell_count: self.small_cell_count as u64,
            general_descriptor_count: u32::try_from(self.descriptor_count).ok()?,
            publication_descriptor_count: self.publication_descriptor_count as u64,
            physical_descriptor_offset: CXL_SUPERBLOCK_BYTES as u64,
            publication_descriptor_offset: self.publication_descriptor_offset as u64,
            header_bytes: self.header_bytes as u64,
            small_area_offset: self.small_area_offset as u64,
            small_area_bytes: self.small_area_bytes as u64,
            general_area_offset: self.general_data_offset as u64,
            general_area_bytes: self.data_bytes as u64,
        })
    }

    pub fn format_checksum(&self) -> u64 {
        let fields = [
            self.layout_version as u64,
            self.descriptor_count as u64,
            self.header_bytes as u64,
            self.data_bytes as u64,
            self.logical_data_bytes as u64,
            self.required_bytes as u64,
            self.map_alignment as u64,
            self.logical_block_size as u64,
            self.slot_size as u64,
            self.publication_descriptor_offset as u64,
            self.publication_descriptor_count as u64,
            self.small_segment_count as u64,
            self.small_segment_bytes as u64,
            self.small_cell_count as u64,
            self.small_area_offset as u64,
            self.small_area_bytes as u64,
            self.general_data_offset as u64,
        ];
        fields.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, value| {
            value.to_le_bytes().iter().fold(hash, |inner, byte| {
                (inner ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
        })
    }

    fn new_aligned_with_version(
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        layout_version: u32,
    ) -> std::io::Result<Self> {
        if window_size_blocks == 0 || max_windows == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool geometry requires non-zero window blocks and capacity",
            ));
        }
        let descriptor_count = window_size_blocks.checked_mul(max_windows).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned descriptor count overflows usize",
            )
        })?;
        if descriptor_count > u32::MAX as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned layout has too many candidate slots",
            ));
        }
        let logical_data_bytes = descriptor_count.checked_mul(BLOCK_SIZE).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned logical capacity overflows usize",
            )
        })?;
        Self::new_aligned_with_capacity(
            descriptor_count,
            logical_data_bytes,
            map_alignment,
            layout_version,
        )
    }

    fn new_aligned_with_capacity(
        descriptor_count: usize,
        logical_data_bytes: usize,
        map_alignment: usize,
        layout_version: u32,
    ) -> std::io::Result<Self> {
        if map_alignment < CXL_EXTENT_PAGE_SIZE
            || !map_alignment.is_power_of_two()
            || !map_alignment.is_multiple_of(CXL_EXTENT_PAGE_SIZE)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL map alignment must be a power-of-two multiple of 4 KiB",
            ));
        }
        if descriptor_count == 0 || logical_data_bytes == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned geometry requires non-zero data and descriptor capacity",
            ));
        }
        if descriptor_count > u32::MAX as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned layout has too many candidate slots",
            ));
        }
        if has_variable_extents(layout_version)
            && !logical_data_bytes.is_multiple_of(CXL_EXTENT_PAGE_SIZE)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL variable data capacity must be a multiple of 4 KiB",
            ));
        }
        let slot_size = if has_variable_extents(layout_version) {
            0
        } else {
            align_up_checked(BLOCK_SIZE, map_alignment)?
        };
        let data_bytes = if has_variable_extents(layout_version) {
            logical_data_bytes
        } else {
            descriptor_count.checked_mul(slot_size).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL aligned physical capacity overflows usize",
                )
            })?
        };
        let descriptor_bytes = descriptor_count
            .checked_mul(CXL_EXTENT_DESCRIPTOR_BYTES)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL aligned descriptor table overflows usize",
                )
            })?;
        let extent_table_end = CXL_SUPERBLOCK_BYTES
            .checked_add(descriptor_bytes)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL aligned header overflows usize",
                )
            })?;
        let (publication_descriptor_offset, publication_descriptor_count, header_raw) =
            if has_coherent_publication(layout_version) {
                let offset = align_up_checked(extent_table_end, CXL_PUBLICATION_DESCRIPTOR_BYTES)?;
                let bytes = descriptor_count
                    .checked_mul(CXL_PUBLICATION_DESCRIPTOR_BYTES)
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "CXL publication descriptor table overflows usize",
                        )
                    })?;
                let end = offset.checked_add(bytes).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "CXL publication metadata size overflows usize",
                    )
                })?;
                (offset, descriptor_count, end)
            } else {
                (0, 0, extent_table_end)
            };
        let header_bytes = align_up_checked(header_raw, map_alignment)?;
        let required_bytes = header_bytes.checked_add(data_bytes).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned pool size overflows usize",
            )
        })?;
        Ok(Self {
            layout_version,
            descriptor_count,
            header_bytes,
            data_bytes,
            logical_data_bytes,
            required_bytes,
            map_alignment,
            logical_block_size: BLOCK_SIZE,
            slot_size,
            publication_descriptor_offset,
            publication_descriptor_count,
            small_segment_count: 0,
            small_segment_bytes: 0,
            small_cell_count: 0,
            small_area_offset: 0,
            small_area_bytes: 0,
            general_data_offset: header_bytes,
        })
    }
}

/// Evidence class accepted for a one-time layout-v7 format operation. The
/// functional model proves the software protocol only; it is deliberately not
/// physical-hardware evidence.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CxlFreshProvisioningEvidence {
    FunctionalModelOnly,
}

/// Exact, one-start authorization to format a provisioned-fresh layout-v7
/// authority partition. A zero header is never sufficient authorization.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CxlFreshPoolAuthorization {
    pub evidence: CxlFreshProvisioningEvidence,
    pub provisioner_generation: u64,
    pub region_size: u64,
    pub pool_offset: u64,
    pub pool_size: u64,
    pub layout_version: u32,
    pub format_checksum: u64,
}

impl CxlFreshPoolAuthorization {
    pub fn functional_model_only(
        provisioner_generation: u64,
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        geometry: &CxlPoolGeometry,
    ) -> std::io::Result<Self> {
        if provisioner_generation == 0
            || region_size == 0
            || pool_size == 0
            || pool_offset
                .checked_add(pool_size)
                .is_none_or(|end| end > region_size)
            || geometry.layout_version != CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
            || geometry.required_bytes as u64 != pool_size
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid layout-v7 fresh provisioning authorization",
            ));
        }
        Ok(Self {
            evidence: CxlFreshProvisioningEvidence::FunctionalModelOnly,
            provisioner_generation,
            region_size,
            pool_offset,
            pool_size,
            layout_version: geometry.layout_version,
            format_checksum: geometry.format_checksum(),
        })
    }

    fn matches(
        &self,
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        geometry: &CxlPoolGeometry,
    ) -> bool {
        self.provisioner_generation != 0
            && self.region_size == region_size
            && self.pool_offset == pool_offset
            && self.pool_size == pool_size
            && self.layout_version == geometry.layout_version
            && self.format_checksum == geometry.format_checksum()
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CxlPoolOpenIntent {
    OpenExisting,
    FormatProvisionedFresh(CxlFreshPoolAuthorization),
}

fn align_up_checked(value: usize, alignment: usize) -> std::io::Result<usize> {
    let add = alignment.checked_sub(1).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid alignment")
    })?;
    value
        .checked_add(add)
        .map(|rounded| rounded / alignment * alignment)
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "aligned size overflows usize",
            )
        })
}

/// Byte-storage interface for a server-owned pool. Lifecycle coordination is
/// responsible for deciding whether an exact backend range may be mapped.
pub trait BlockBackend: Send + Sync {
    /// Arm one exact published read without waiting for a mutex or spinning.
    /// None leaves descriptors unchanged; the caller uses its storage worker.
    /// Success must validate both mappings before publishing and must perform
    /// no persistence I/O. The caller serializes lifecycle writers and installs
    /// the read lease before releasing its lifecycle/registry locks.
    fn try_arm_read(
        &self,
        _location: BackendReadLocation,
        _descriptor: LifecyclePublicationDescriptor,
    ) -> Result<Option<BackendArmedRead>, Error> {
        Ok(None)
    }

    /// Backend-local path used to open storage and inspect its geometry. It is
    /// neither a fabric identity nor a pathname that may be sent to a client.
    fn device_path(&self) -> Option<&str> {
        None
    }
    fn device_size(&self) -> u64 {
        0
    }
    fn data_capacity_bytes(&self) -> u64 {
        self.device_size()
    }
    fn map_alignment(&self) -> u64 {
        CXL_EXTENT_PAGE_SIZE as u64
    }
    fn persist_provider_kind(&self) -> &'static str {
        "none"
    }
    fn persist_stats(&self) -> BackendPersistStats {
        BackendPersistStats::default()
    }
    fn startup_stats(&self) -> BackendStartupStats {
        BackendStartupStats::default()
    }
    /// Install the serving-layer quiescence boundary used immediately before
    /// a physical range-persistence operation. Non-CXL backends do not expose
    /// such an operation to the shared serving region.
    fn install_range_persist_admission(
        &self,
        _admission: Arc<dyn RangePersistAdmission>,
    ) -> Result<(), Error> {
        Err(Error::NotSupported)
    }
    fn allocated_bytes(&self) -> u64 {
        0
    }

    fn packed_small_geometry(&self) -> Option<SmallSegmentGeometry> {
        None
    }

    fn packed_small_segment_mapping(
        &self,
        _reference: SmallCellRef,
    ) -> Option<BackendDirectMapping> {
        None
    }

    fn packed_small_publication_mapping(
        &self,
        _reference: SmallCellRef,
    ) -> Option<BackendPublicationMapping> {
        None
    }

    fn acquire_packed_small_ranges(&self, _ranges: &[BackendSmallRange]) -> Result<(), Error> {
        Err(Error::NotSupported)
    }

    fn persist_packed_small_ranges(&self, _ranges: &[BackendSmallRange]) -> Result<(), Error> {
        Err(Error::NotSupported)
    }

    fn read_packed_small_range(
        &self,
        _reference: SmallCellRef,
        _offset: usize,
        _length: usize,
    ) -> Result<Vec<u8>, Error> {
        Err(Error::NotSupported)
    }

    fn write_packed_small_range(
        &self,
        _reference: SmallCellRef,
        _offset: usize,
        _data: &[u8],
    ) -> Result<(), Error> {
        Err(Error::NotSupported)
    }

    fn zero_packed_small_range(
        &self,
        reference: SmallCellRef,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        if length == 0 {
            return Err(Error::Invalid);
        }
        self.write_packed_small_range(reference, offset, &vec![0; length])
    }

    fn write_packed_small_publication(
        &self,
        _reference: SmallCellRef,
        _descriptor: LifecyclePublicationDescriptor,
    ) -> Result<(), Error> {
        Err(Error::NotSupported)
    }

    fn sanitize_packed_small_segment(&self, _segment_id: u64) -> Result<(), Error> {
        Err(Error::NotSupported)
    }

    /// Durable window identities currently owned by this backend. Persistent
    /// layout recovery uses this to reclaim backend-only orphan allocations.
    fn live_window_ids(&self) -> Vec<u64> {
        Vec::new()
    }

    /// Reopen backend-local state for an already durable window mapping.
    fn recover_window(&self, _window_id: u64) -> Result<(), Error> {
        Ok(())
    }

    /// Ensure a window exists with at least `block_count` blocks.
    fn ensure_window(&self, window_id: u64, block_count: usize);
    /// Maximum blocks a single backend window can hold. Unbounded backends use
    /// a large safe value so the data layer does not need to chunk files.
    fn max_blocks_per_window(&self) -> usize {
        usize::MAX / BLOCK_SIZE
    }
    /// Number of currently-allocated blocks in this window.
    fn block_count(&self, window_id: u64) -> usize;
    /// Used byte length of a single block.
    fn block_len(&self, window_id: u64, block_index: usize) -> usize;
    /// Reserve the range described by `write_offset` and `write_length`.
    /// Newly exposed bytes up to the reserved end must read as zero. Lifecycle
    /// therefore does not initialize a new candidate a second time before it
    /// grants a bounded direct mapping.
    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize);
    fn reserve_block(
        &self,
        window_id: u64,
        block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<(), Error> {
        let write_end = write_offset
            .checked_add(write_length)
            .ok_or(Error::Invalid)?;
        if window_id == 0 || write_end > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        let block_count = block_index.checked_add(1).ok_or(Error::Invalid)?;
        self.ensure_window(window_id, block_count);
        self.set_block_used(window_id, block_index, write_end);
        if self.block_len(window_id, block_index) >= write_end {
            Ok(())
        } else {
            Err(Error::NoSpace)
        }
    }
    /// Allocate several previously unseen one-block windows. Backends that
    /// keep persistent allocation metadata can override this to make the
    /// entire refill one durability operation.
    fn reserve_fresh_windows_batch(&self, windows: &[(u64, usize)]) -> Result<(), Error> {
        let mut seen = HashSet::with_capacity(windows.len());
        for &(window_id, used_len) in windows {
            if window_id == 0
                || used_len == 0
                || used_len > BLOCK_SIZE
                || !seen.insert(window_id)
                || self.block_count(window_id) != 0
            {
                return Err(Error::Invalid);
            }
        }
        for &(window_id, used_len) in windows {
            self.reserve_block(window_id, 0, 0, used_len)?;
        }
        Ok(())
    }
    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8>;
    /// Copy bytes between two already-reserved backend ranges without making
    /// either range durable. The lifecycle layer persists the destination
    /// only after it has materialized the complete next generation.
    fn copy_range(
        &self,
        source_window_id: u64,
        source_block_index: usize,
        source_offset: usize,
        destination_window_id: u64,
        destination_block_index: usize,
        destination_offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        if length == 0 {
            return Err(Error::Invalid);
        }
        let bytes = self.read(source_window_id, source_block_index, source_offset, length);
        if bytes.len() != length
            || self.write(
                destination_window_id,
                destination_block_index,
                destination_offset,
                &bytes,
            ) != length
        {
            return Err(Error::Io);
        }
        Ok(())
    }
    /// Initialize an already-reserved backend range without a temporary
    /// payload buffer. As with `copy_range`, durability is a separate step.
    fn zero_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        if length == 0 {
            return Err(Error::Invalid);
        }
        let zeros = vec![0u8; length];
        if self.write(window_id, block_index, offset, &zeros) != length {
            return Err(Error::Io);
        }
        Ok(())
    }
    /// Acquire ownership of every cache line intersecting a client-written
    /// range before persistence. Backends without coherent direct mappings
    /// conservatively read the requested bytes; CXL/DAX overrides this with
    /// one load per cache line so BI returns dirty data without a payload scan.
    fn acquire_coherent_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        if length == 0 {
            return Err(Error::Invalid);
        }
        let data = self.read(window_id, block_index, offset, length);
        if data.len() == length {
            Ok(())
        } else {
            Err(Error::Io)
        }
    }
    /// Acquire several independent dirty intervals as one ownership barrier.
    /// The default preserves backend semantics; coherent DAX may issue
    /// independent cache-set transactions concurrently.
    fn acquire_coherent_ranges(&self, ranges: &[BackendCoherentRange]) -> Result<(), Error> {
        for range in ranges {
            self.acquire_coherent_range(
                range.window_id,
                range.block_index,
                range.offset,
                range.length,
            )?;
        }
        Ok(())
    }
    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize;
    fn truncate(&self, window_id: u64, new_size: usize);
    fn resize_window(&self, window_id: u64, new_size: usize) -> Result<(), Error> {
        self.truncate(window_id, new_size);
        Ok(())
    }
    fn release(&self, window_id: u64);
    fn release_checked(&self, window_id: u64) -> Result<(), Error> {
        self.release(window_id);
        Ok(())
    }
    /// Force durability (msync, fsync, or no-op).
    fn flush(&self, window_id: u64);
    /// Persist a bounded range and return any failure to the lifecycle caller.
    /// Backends without a stronger range primitive retain their existing
    /// whole-window flush behavior. The file-backed backend provides an
    /// explicit implementation below.
    fn persist_range(
        &self,
        window_id: u64,
        _block_index: usize,
        _offset: usize,
        _length: usize,
    ) -> Result<(), Error> {
        self.flush(window_id);
        Ok(())
    }
    /// Persist several logical ranges under one filesystem durability
    /// boundary. Backends may merge physically adjacent ranges; the default
    /// preserves the existing one-range behavior.
    fn persist_ranges(&self, ranges: &[(u64, usize, usize, usize)]) -> Result<(), Error> {
        if ranges.is_empty() {
            return Err(Error::Invalid);
        }
        for &(window_id, block_index, offset, length) in ranges {
            self.persist_range(window_id, block_index, offset, length)?;
        }
        Ok(())
    }
    /// Return the exact physical pages backing one block when this backend can
    /// safely support a bounded direct-final mapping.
    fn direct_mapping(&self, _window_id: u64, _block_index: usize) -> Option<BackendDirectMapping> {
        None
    }
    /// Return the shared read-only control mapping and the exact publication
    /// record for one lifecycle extent when the backend implements layout v5.
    fn lifecycle_publication_mapping(&self, _extent_id: u64) -> Option<BackendPublicationMapping> {
        None
    }
    /// Publish one coherent descriptor. Backends without the v5 control plane
    /// keep the existing per-read RPC protocol and treat this as a no-op.
    fn write_lifecycle_publication(
        &self,
        _descriptor: LifecyclePublicationDescriptor,
    ) -> Result<(), Error> {
        Ok(())
    }
    /// Clear all coherent publication records before restart reconstruction.
    /// Implementations must limit this to publication slots reachable from
    /// recovered live general extents; it is not a capacity-sized table scan.
    fn reset_lifecycle_publications(&self) -> Result<(), Error> {
        Ok(())
    }
    /// Clear the recovered packed-small publication slots named by durable
    /// lifecycle state. Non-packed backends accept only an empty set.
    fn reset_packed_small_publications(&self, references: &[SmallCellRef]) -> Result<(), Error> {
        if references.is_empty() {
            Ok(())
        } else {
            Err(Error::NotSupported)
        }
    }
    /// Byte offset of this block within the fabric device, when applicable.
    fn device_offset(&self, window_id: u64, block_index: usize) -> u64;

    fn make_handle(&self, window_id: u64, block_index: usize) -> FabricBlockHandle {
        FabricBlockHandle {
            kind: FabricKind::Cxl,
            window_id,
            block_index,
            block_len: self.block_len(window_id, block_index),
            device_offset: self.device_offset(window_id, block_index),
        }
    }
}

/* -------------------------------------------------------------------------- */
/* In-memory                                                                  */
/* -------------------------------------------------------------------------- */

struct InMemoryWindow {
    blocks: RwLock<Vec<Vec<u8>>>,
}

pub struct InMemoryBackend {
    windows: DashMap<u64, InMemoryWindow>,
}

impl InMemoryBackend {
    pub fn new() -> Self {
        Self {
            windows: DashMap::new(),
        }
    }
}

impl BlockBackend for InMemoryBackend {
    fn live_window_ids(&self) -> Vec<u64> {
        self.windows.iter().map(|entry| *entry.key()).collect()
    }

    fn ensure_window(&self, window_id: u64, block_count: usize) {
        let entry = self
            .windows
            .entry(window_id)
            .or_insert_with(|| InMemoryWindow {
                blocks: RwLock::new(Vec::new()),
            });
        let mut blocks = entry.blocks.write().unwrap();
        if blocks.len() < block_count {
            blocks.resize_with(block_count, Vec::new);
        }
    }

    fn block_count(&self, window_id: u64) -> usize {
        self.windows
            .get(&window_id)
            .map(|w| w.blocks.read().unwrap().len())
            .unwrap_or(0)
    }

    fn block_len(&self, window_id: u64, block_index: usize) -> usize {
        self.windows
            .get(&window_id)
            .and_then(|w| w.blocks.read().unwrap().get(block_index).map(|b| b.len()))
            .unwrap_or(0)
    }

    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize) {
        let used = used.min(BLOCK_SIZE);
        self.ensure_window(window_id, block_index + 1);
        let window = self.windows.get(&window_id).unwrap();
        let mut blocks = window.blocks.write().unwrap();
        if blocks[block_index].len() < used {
            blocks[block_index].resize(used, 0);
        }
    }

    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8> {
        let window = match self.windows.get(&window_id) {
            None => return Vec::new(),
            Some(w) => w,
        };
        let blocks = window.blocks.read().unwrap();
        let block = match blocks.get(block_index) {
            None => return Vec::new(),
            Some(b) => b,
        };
        if offset >= block.len() {
            return Vec::new();
        }
        let end = std::cmp::min(block.len(), offset + length);
        block[offset..end].to_vec()
    }

    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize {
        if offset >= BLOCK_SIZE {
            return 0;
        }
        self.ensure_window(window_id, block_index + 1);
        let window = self.windows.get(&window_id).unwrap();
        let mut blocks = window.blocks.write().unwrap();
        let block = &mut blocks[block_index];
        let length = std::cmp::min(data.len(), BLOCK_SIZE - offset);
        let end = offset + length;
        if block.len() < end {
            block.resize(end, 0);
        }
        block[offset..end].copy_from_slice(&data[..length]);
        length
    }

    fn truncate(&self, window_id: u64, new_size: usize) {
        if new_size == 0 {
            self.release(window_id);
            return;
        }
        let want_blocks = block_count_for(new_size);
        self.ensure_window(window_id, want_blocks);
        let window = self.windows.get(&window_id).unwrap();
        let mut blocks = window.blocks.write().unwrap();
        blocks.truncate(want_blocks);
        blocks.resize_with(want_blocks, Vec::new);
        let full_blocks = new_size / BLOCK_SIZE;
        let tail = new_size % BLOCK_SIZE;
        for (idx, block) in blocks.iter_mut().enumerate() {
            let used = if idx < full_blocks {
                BLOCK_SIZE
            } else if idx == full_blocks {
                tail
            } else {
                0
            };
            block.resize(used, 0);
        }
    }

    fn release(&self, window_id: u64) {
        self.windows.remove(&window_id);
    }

    fn flush(&self, _window_id: u64) {}

    fn device_offset(&self, _window_id: u64, _block_index: usize) -> u64 {
        0
    }
}

/* -------------------------------------------------------------------------- */
/* Mmap-backed file pool                                                      */
/* -------------------------------------------------------------------------- */

/// Each window is a single sparse file at `<root>/window-<id>.dat`. Blocks
/// live at fixed offsets within that file (block_i lives at i * BLOCK_SIZE).
pub struct MmapFileBackend {
    root: PathBuf,
    windows: DashMap<u64, Mutex<MmapWindow>>,
}

struct MmapWindow {
    file: File,
    map_ptr: *mut u8,
    map_len: usize,
    used_block_count: usize,
    block_used_len: Vec<usize>,
}

const MMAP_WINDOW_META_MAGIC: [u8; 8] = *b"BDFSMMP1";

unsafe impl Send for MmapWindow {}
unsafe impl Sync for MmapWindow {}

impl MmapFileBackend {
    pub fn new<P: AsRef<Path>>(root: P) -> std::io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            windows: DashMap::new(),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn window_path(&self, window_id: u64) -> PathBuf {
        self.root.join(format!("window-{}.dat", window_id))
    }

    fn window_meta_path(&self, window_id: u64) -> PathBuf {
        self.root.join(format!("window-{}.meta", window_id))
    }

    fn read_window_lengths(&self, window_id: u64) -> std::io::Result<Option<Vec<usize>>> {
        let path = self.window_meta_path(window_id);
        if !path.exists() {
            return Ok(None);
        }
        let bytes = std::fs::read(path)?;
        if bytes.len() < 12 || bytes[..8] != MMAP_WINDOW_META_MAGIC {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid mmap window metadata",
            ));
        }
        let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let expected = 12usize
            .checked_add(count.checked_mul(4).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "mmap metadata overflow")
            })?)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "mmap metadata overflow")
            })?;
        if bytes.len() != expected {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "truncated mmap window metadata",
            ));
        }
        let mut lengths = Vec::with_capacity(count);
        for encoded in bytes[12..].chunks_exact(4) {
            let length = u32::from_le_bytes(encoded.try_into().unwrap()) as usize;
            if length > BLOCK_SIZE {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "mmap block used length exceeds block size",
                ));
            }
            lengths.push(length);
        }
        Ok(Some(lengths))
    }

    fn persist_window_lengths(&self, window_id: u64, window: &MmapWindow) -> std::io::Result<()> {
        let count = u32::try_from(window.block_used_len.len()).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "too many mmap blocks")
        })?;
        let mut bytes = Vec::with_capacity(12 + window.block_used_len.len() * 4);
        bytes.extend_from_slice(&MMAP_WINDOW_META_MAGIC);
        bytes.extend_from_slice(&count.to_le_bytes());
        for length in &window.block_used_len {
            let length = u32::try_from(*length).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "mmap block length overflow",
                )
            })?;
            bytes.extend_from_slice(&length.to_le_bytes());
        }
        fsync_file(&window.file)?;
        atomic_write(self.window_meta_path(window_id), &bytes)
    }

    fn open_or_create(&self, window_id: u64, blocks: usize) -> std::io::Result<MmapWindow> {
        let path = self.window_path(window_id);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;
        let want_len = (blocks.max(1) * BLOCK_SIZE) as u64;
        let existing = file.metadata()?.len();
        if existing % BLOCK_SIZE as u64 != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "mmap window file is not block aligned",
            ));
        }
        if existing < want_len {
            file.set_len(want_len)?;
        }
        let allocated_block_count = (existing as usize) / BLOCK_SIZE;
        let block_slots = blocks.max(allocated_block_count);
        let persisted_lengths = self.read_window_lengths(window_id)?;
        if persisted_lengths
            .as_ref()
            .map(|lengths| lengths.len() > block_slots)
            .unwrap_or(false)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "mmap metadata references blocks beyond data file",
            ));
        }
        let map_len = std::cmp::max(want_len, existing) as usize;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                map_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let mut block_used_len = vec![0usize; block_slots];
        if let Some(persisted) = persisted_lengths {
            block_used_len[..persisted.len()].copy_from_slice(&persisted);
        } else {
            // Explicit compatibility for pre-sidecar windows: their exact EOF
            // was never recorded, so retain the old conservative full-block
            // interpretation rather than silently discarding existing bytes.
            for length in block_used_len.iter_mut().take(allocated_block_count) {
                *length = BLOCK_SIZE;
            }
        }
        Ok(MmapWindow {
            file,
            map_ptr: ptr as *mut u8,
            map_len,
            used_block_count: allocated_block_count.max(blocks),
            block_used_len,
        })
    }
}

impl BlockBackend for MmapFileBackend {
    fn device_path(&self) -> Option<&str> {
        None
    }

    fn device_size(&self) -> u64 {
        0
    }

    fn live_window_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.windows.iter().map(|entry| *entry.key()).collect();
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if let Some(id) = name
                    .strip_prefix("window-")
                    .and_then(|name| {
                        name.strip_suffix(".dat")
                            .or_else(|| name.strip_suffix(".meta"))
                    })
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    fn recover_window(&self, window_id: u64) -> Result<(), Error> {
        if self.windows.contains_key(&window_id) {
            return Ok(());
        }
        if !self.window_path(window_id).exists() {
            return Err(Error::Io);
        }
        let window = self.open_or_create(window_id, 0).map_err(|_| Error::Io)?;
        self.windows.insert(window_id, Mutex::new(window));
        Ok(())
    }

    fn ensure_window(&self, window_id: u64, block_count: usize) {
        if let Some(window) = self.windows.get(&window_id) {
            let mut window = window.lock().unwrap();
            if window.used_block_count < block_count {
                let want_len = (block_count * BLOCK_SIZE) as u64;
                window.file.set_len(want_len).unwrap();
                if (window.map_len as u64) < want_len {
                    unsafe {
                        libc::munmap(window.map_ptr as *mut libc::c_void, window.map_len);
                    }
                    let ptr = unsafe {
                        libc::mmap(
                            std::ptr::null_mut(),
                            want_len as usize,
                            libc::PROT_READ | libc::PROT_WRITE,
                            libc::MAP_SHARED,
                            window.file.as_raw_fd(),
                            0,
                        )
                    };
                    assert!(ptr != libc::MAP_FAILED);
                    window.map_ptr = ptr as *mut u8;
                    window.map_len = want_len as usize;
                }
                if window.block_used_len.len() < block_count {
                    window.block_used_len.resize(block_count, 0);
                }
                window.used_block_count = block_count;
            }
            return;
        }
        let window = self.open_or_create(window_id, block_count).unwrap();
        self.windows.insert(window_id, Mutex::new(window));
    }

    fn block_count(&self, window_id: u64) -> usize {
        self.windows
            .get(&window_id)
            .map(|w| w.lock().unwrap().used_block_count)
            .unwrap_or(0)
    }

    fn block_len(&self, window_id: u64, block_index: usize) -> usize {
        self.windows
            .get(&window_id)
            .and_then(|w| {
                let w = w.lock().unwrap();
                w.block_used_len.get(block_index).copied()
            })
            .unwrap_or(0)
    }

    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize) {
        let used = used.min(BLOCK_SIZE);
        self.ensure_window(window_id, block_index + 1);
        let window = self.windows.get(&window_id).unwrap();
        let mut window = window.lock().unwrap();
        if window.block_used_len.len() <= block_index {
            window.block_used_len.resize(block_index + 1, 0);
        }
        if window.block_used_len[block_index] < used {
            window.block_used_len[block_index] = used;
        }
        if let Err(error) = self.persist_window_lengths(window_id, &window) {
            log::error!("failed to persist mmap window metadata: {}", error);
        }
    }

    fn reserve_block(
        &self,
        window_id: u64,
        block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<(), Error> {
        let write_end = write_offset
            .checked_add(write_length)
            .ok_or(Error::Invalid)?;
        if window_id == 0 || write_end > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        let block_count = block_index.checked_add(1).ok_or(Error::Invalid)?;
        self.ensure_window(window_id, block_count);
        let window = self.windows.get(&window_id).ok_or(Error::Io)?;
        let mut window = window.lock().map_err(|_| Error::Io)?;
        if window.block_used_len.len() <= block_index {
            window.block_used_len.resize(block_index + 1, 0);
        }
        let old_used = window.block_used_len[block_index];
        if write_end > old_used {
            let base = block_index * BLOCK_SIZE + old_used;
            unsafe {
                std::ptr::write_bytes(window.map_ptr.add(base), 0, write_end - old_used);
            }
        }
        window.block_used_len[block_index] = window.block_used_len[block_index].max(write_end);
        self.persist_window_lengths(window_id, &window)
            .map_err(|_| Error::Io)
    }

    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8> {
        let window = match self.windows.get(&window_id) {
            None => return Vec::new(),
            Some(w) => w,
        };
        let window = window.lock().unwrap();
        if block_index >= window.used_block_count {
            return Vec::new();
        }
        let used = window.block_used_len.get(block_index).copied().unwrap_or(0);
        if offset >= used {
            return Vec::new();
        }
        let end = std::cmp::min(used, offset + length);
        let base = block_index * BLOCK_SIZE + offset;
        let n = end - offset;
        let mut out = vec![0u8; n];
        unsafe {
            std::ptr::copy_nonoverlapping(window.map_ptr.add(base), out.as_mut_ptr(), n);
        }
        out
    }

    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize {
        if offset >= BLOCK_SIZE {
            return 0;
        }
        self.ensure_window(window_id, block_index + 1);
        let window = self.windows.get(&window_id).unwrap();
        let mut window = window.lock().unwrap();
        let length = std::cmp::min(data.len(), BLOCK_SIZE - offset);
        let base = block_index * BLOCK_SIZE + offset;
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), window.map_ptr.add(base), length);
        }
        let used = window.block_used_len.get(block_index).copied().unwrap_or(0);
        let new_used = std::cmp::max(used, offset + length);
        if window.block_used_len.len() <= block_index {
            window.block_used_len.resize(block_index + 1, 0);
        }
        window.block_used_len[block_index] = new_used;
        if let Err(error) = self.persist_window_lengths(window_id, &window) {
            log::error!(
                "failed to persist mmap window metadata after write: {}",
                error
            );
        }
        length
    }

    fn truncate(&self, window_id: u64, new_size: usize) {
        let _ = self.resize_window(window_id, new_size);
    }

    fn resize_window(&self, window_id: u64, new_size: usize) -> Result<(), Error> {
        if new_size == 0 {
            return self.release_checked(window_id);
        }
        let want_blocks = block_count_for(new_size);
        self.ensure_window(window_id, want_blocks);
        let window = self.windows.get(&window_id).ok_or(Error::Io)?;
        let mut window = window.lock().map_err(|_| Error::Io)?;
        window.used_block_count = want_blocks;
        window.block_used_len.resize(want_blocks, 0);
        let full_blocks = new_size / BLOCK_SIZE;
        let tail = new_size % BLOCK_SIZE;
        for idx in 0..want_blocks {
            window.block_used_len[idx] = if idx < full_blocks {
                BLOCK_SIZE
            } else if idx == full_blocks {
                tail
            } else {
                0
            };
        }
        self.persist_window_lengths(window_id, &window)
            .map_err(|_| Error::Io)
    }

    fn release(&self, window_id: u64) {
        let _ = self.release_checked(window_id);
    }

    fn release_checked(&self, window_id: u64) -> Result<(), Error> {
        if let Some((_, w)) = self.windows.remove(&window_id) {
            let w = w.into_inner().map_err(|_| Error::Io)?;
            unsafe {
                libc::munmap(w.map_ptr as *mut libc::c_void, w.map_len);
            }
        }
        // Recovery may discover an orphan by scanning the directory before it
        // has been opened into `windows`. Reclamation must remove that durable
        // file too, not only an in-memory mapping.
        for path in [
            self.window_path(window_id),
            self.window_meta_path(window_id),
        ] {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(Error::Io),
            }
        }
        let directory = File::open(&self.root).map_err(|_| Error::Io)?;
        fsync_file(&directory).map_err(|_| Error::Io)
    }

    fn flush(&self, window_id: u64) {
        if let Some(w) = self.windows.get(&window_id) {
            let w = w.lock().unwrap();
            let sync_result =
                unsafe { libc::msync(w.map_ptr as *mut libc::c_void, w.map_len, libc::MS_SYNC) };
            if sync_result != 0 {
                log::error!("failed to msync mmap window {}", window_id);
            }
            if let Err(error) = self.persist_window_lengths(window_id, &w) {
                log::error!("failed to flush mmap window metadata: {}", error);
            }
        }
    }

    fn persist_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if end > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        let window = self.windows.get(&window_id).ok_or(Error::Io)?;
        let window = window.lock().map_err(|_| Error::Io)?;
        if block_index >= window.used_block_count
            || end > window.block_used_len.get(block_index).copied().unwrap_or(0)
        {
            return Err(Error::Invalid);
        }
        // msync requires page-aligned addresses. Persisting the entire bounded
        // window conservatively satisfies the lifecycle durability contract.
        let rc = unsafe {
            libc::msync(
                window.map_ptr as *mut libc::c_void,
                window.map_len,
                libc::MS_SYNC,
            )
        };
        if rc != 0 {
            return Err(Error::Io);
        }
        self.persist_window_lengths(window_id, &window)
            .map_err(|_| Error::Io)
    }

    fn device_offset(&self, _window_id: u64, _block_index: usize) -> u64 {
        0
    }
}

/* -------------------------------------------------------------------------- */
/* CXL / DAX device pool                                                      */
/* -------------------------------------------------------------------------- */

/// One contiguous CXL pool with a persistent 4 KiB extent directory.
///
/// The client/server logical block remains 1 MiB. Each live logical block is
/// backed by one contiguous physical extent rounded to 4 KiB. Protocol-v1
/// handles retain a single `(device_offset, length)` backend location, but that
/// location is not a lifecycle direct-access grant.
pub struct CxlDaxBackend {
    device_path: String,
    device_identity: RangePersistDeviceIdentity,
    map_ptr: *mut u8,
    /// Full client-visible CXL region mapping. Direct grants use absolute
    /// offsets in this region, while this server allocates only `pool_len`
    /// bytes beginning at `pool_offset`.
    map_len: usize,
    pool_offset: usize,
    pool_len: usize,
    window_size_blocks: usize,
    max_windows: usize,
    geometry: CxlPoolGeometry,
    persist_provider: Arc<dyn RangePersistProvider>,
    persist_admission: RwLock<Option<Arc<dyn RangePersistAdmission>>>,
    next_persist_request_id: AtomicU64,
    persist_barriers: AtomicU64,
    persist_bytes: AtomicU64,
    persist_ns: AtomicU64,
    persist_payload_barriers: AtomicU64,
    persist_payload_bytes: AtomicU64,
    persist_allocator_barriers: AtomicU64,
    persist_allocator_bytes: AtomicU64,
    fresh_format_scan_bytes: AtomicU64,
    publication_slots_reset: AtomicU64,
    failed: AtomicBool,
    state: Mutex<CxlState>,
}

struct CxlState {
    allocator: ExtentAllocator,
    windows: HashMap<u64, Vec<CxlBlockExtent>>,
    free_descriptor_slots: Vec<usize>,
    next_descriptor_slot: usize,
}

#[derive(Debug, Clone, Copy)]
struct CxlBlockExtent {
    window_id: u64,
    block_index: usize,
    used_len: usize,
    start_page: usize,
    page_count: usize,
    descriptor_slot: usize,
    generation: u32,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CxlSpaceUsage {
    pub data_capacity_bytes: u64,
    pub allocated_bytes: u64,
    pub logical_used_bytes: u64,
    pub allocation_count: usize,
    pub largest_free_run_bytes: u64,
}

/// Actual calls admitted to the configured range-persistence provider. These
/// counters describe LegoFS requests, not lower-level cache-line messages that
/// a simulator or physical platform may use to implement one request.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct BackendPersistStats {
    pub barriers: u64,
    pub bytes: u64,
    pub persist_ns: u64,
    pub payload_barriers: u64,
    pub payload_bytes: u64,
    pub allocator_barriers: u64,
    pub allocator_bytes: u64,
}

/// Work performed while opening and reconstructing a backend. These counters
/// are separate from request-path persistence counters so startup complexity
/// remains directly gateable.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct BackendStartupStats {
    pub fresh_format_scan_bytes: u64,
    pub publication_slots_reset: u64,
}

const CXL_MAGIC: u32 = 0xBADF_5C01u32;
const CXL_SUPER_WINDOW_BLOCKS: usize = 8;
const CXL_SUPER_MAX_WINDOWS: usize = 12;
const CXL_SUPER_PAGE_SIZE: usize = 16;
const CXL_SUPER_DESCRIPTOR_SIZE: usize = 20;
const CXL_SUPER_DESCRIPTOR_COUNT: usize = 24;
const CXL_SUPER_HEADER_BYTES: usize = 32;
const CXL_SUPER_DATA_BYTES: usize = 40;
const CXL_SUPER_NEXT_DESCRIPTOR: usize = 48;
const CXL_SUPER_ALLOCATED_PAGES: usize = 56;
const CXL_SUPER_LIVE_EXTENTS: usize = 64;
const CXL_SUPER_MAP_ALIGNMENT: usize = 72;
const CXL_SUPER_LOGICAL_BLOCK_SIZE: usize = 80;
const CXL_SUPER_SLOT_SIZE: usize = 88;
const CXL_SUPER_LOGICAL_DATA_BYTES: usize = 96;
const CXL_SUPER_PUBLICATION_DESCRIPTOR_OFFSET: usize = 104;
const CXL_SUPER_PUBLICATION_DESCRIPTOR_SIZE: usize = 112;
const CXL_SUPER_PUBLICATION_DESCRIPTOR_COUNT: usize = 120;
const CXL_SUPER_SMALL_SEGMENT_COUNT: usize = 128;
const CXL_SUPER_SMALL_SEGMENT_BYTES: usize = 136;
const CXL_SUPER_SMALL_CELL_COUNT: usize = 144;
const CXL_SUPER_SMALL_AREA_OFFSET: usize = 152;
const CXL_SUPER_SMALL_AREA_BYTES: usize = 160;
const CXL_SUPER_GENERAL_DATA_OFFSET: usize = 168;
const CXL_SUPER_FORMAT_CHECKSUM: usize = 176;

unsafe impl Send for CxlDaxBackend {}
unsafe impl Sync for CxlDaxBackend {}

impl CxlDaxBackend {
    /// Open a CXL or DAX-backed v2 pool. `max_windows` is capacity in full
    /// `window_size_blocks * 1 MiB` equivalents, not a small-file count limit.
    pub fn open(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
    ) -> std::io::Result<Self> {
        let geometry = CxlPoolGeometry::new(window_size_blocks, max_windows)?;
        Self::open_with_geometry(
            device_path,
            pool_size,
            0,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            Arc::new(MsyncRangePersistProvider::new(
                None,
                CXL_EXTENT_PAGE_SIZE as u64,
            )),
        )
    }

    /// Open a fresh alignment-aware pool. Existing packed layouts are
    /// rejected instead of being reinterpreted.
    pub fn open_aligned(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        let geometry =
            CxlPoolGeometry::new_aligned(window_size_blocks, max_windows, map_alignment)?;
        Self::open_with_geometry(
            device_path,
            pool_size,
            0,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            persist_provider,
        )
    }

    /// Open layout v4 with a persistent clean-free-extent invariant. When the
    /// header is unformatted, the caller must have provisioned the complete
    /// logical data area as zero (for example a new sparse backing file or a
    /// device sanitize operation). Existing v4 pools preserve the invariant
    /// by scrubbing before free.
    pub fn open_clean_aligned(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        let geometry =
            CxlPoolGeometry::new_clean_aligned(window_size_blocks, max_windows, map_alignment)?;
        Self::open_with_geometry(
            device_path,
            pool_size,
            0,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            persist_provider,
        )
    }

    /// Open layout v5 with clean-free extents and a coherent publication
    /// descriptor table used by cached direct readers.
    pub fn open_coherent_publication_aligned(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        let geometry = CxlPoolGeometry::new_coherent_publication_aligned(
            window_size_blocks,
            max_windows,
            map_alignment,
        )?;
        Self::open_with_geometry(
            device_path,
            pool_size,
            0,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            persist_provider,
        )
    }

    /// Open layout v6 with variable, mapping-aligned physical extents and the
    /// same coherent publication descriptor contract as v5.
    pub fn open_variable_coherent_publication(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        let geometry = if pool_size == 0 {
            CxlPoolGeometry::new_variable_coherent_publication(
                window_size_blocks,
                max_windows,
                map_alignment,
            )?
        } else {
            CxlPoolGeometry::new_variable_coherent_publication_for_pool(
                pool_size,
                max_windows,
                map_alignment,
            )?
        };
        Self::open_with_geometry(
            device_path,
            pool_size,
            0,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            persist_provider,
        )
    }

    /// Open one allocator partition inside a larger client-visible CXL
    /// region. Every server owns a disjoint `[pool_offset, pool_offset +
    /// pool_size)` interval, but direct grants remain absolute offsets in the
    /// shared `region_size` mapping. This is the multi-server form used by the
    /// RISC-V CXL platform; it avoids both duplicate DAX devices and allocator
    /// collisions.
    #[allow(clippy::too_many_arguments)]
    pub fn open_variable_coherent_publication_at(
        device_path: &str,
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        map_alignment: usize,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        if region_size == 0 || pool_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "partitioned CXL pool requires non-zero region and pool sizes",
            ));
        }
        let geometry = CxlPoolGeometry::new_variable_coherent_publication_for_pool(
            pool_size,
            max_windows,
            map_alignment,
        )?;
        Self::open_with_geometry(
            device_path,
            region_size,
            pool_offset,
            pool_size,
            window_size_blocks,
            max_windows,
            geometry,
            None,
            persist_provider,
        )
    }

    /// Open layout v7 inside one authority partition. The complete mapping is
    /// still the negotiated shared CXL region; all returned offsets are
    /// absolute within that region.
    #[allow(clippy::too_many_arguments)]
    pub fn open_packed_coherent_publication_at(
        device_path: &str,
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        max_general_extents: usize,
        requested_small_segments: Option<u32>,
        map_alignment: usize,
        open_intent: CxlPoolOpenIntent,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        if region_size == 0 || pool_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "partitioned layout-v7 pool requires non-zero region and pool sizes",
            ));
        }
        let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
            pool_size,
            max_general_extents,
            requested_small_segments,
            map_alignment,
        )?;
        if let CxlPoolOpenIntent::FormatProvisionedFresh(authorization) = &open_intent {
            if !authorization.matches(region_size, pool_offset, pool_size, &geometry) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "layout-v7 fresh provisioning authorization does not match the exact region, partition, or geometry",
                ));
            }
        }
        Self::open_with_geometry(
            device_path,
            region_size,
            pool_offset,
            pool_size,
            1,
            max_general_extents,
            geometry,
            Some(open_intent),
            persist_provider,
        )
    }

    fn open_with_geometry(
        device_path: &str,
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        geometry: CxlPoolGeometry,
        open_intent: Option<CxlPoolOpenIntent>,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
        let pool_offset = usize::try_from(pool_offset).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool offset does not fit usize",
            )
        })?;
        if !pool_offset.is_multiple_of(geometry.map_alignment) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool offset is not mapping-aligned",
            ));
        }
        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        if !Path::new(device_path).exists() {
            opts.create(true);
        }
        let file = opts.open(device_path)?;
        let metadata = file.metadata()?;
        let original_len = metadata.len();
        if original_len > 0 {
            if original_len < 8 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "existing CXL pool is too short to contain a format header",
                ));
            }
            let mut prefix = [0u8; 8];
            if file.read_at(&mut prefix, pool_offset as u64)? != prefix.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "unable to read the existing CXL pool header",
                ));
            }
            let magic = u32::from_le_bytes(prefix[0..4].try_into().unwrap());
            let version = u32::from_le_bytes(prefix[4..8].try_into().unwrap());
            if magic != 0 || version != 0 {
                if magic != CXL_MAGIC {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("unrecognized CXL pool magic 0x{magic:08x}"),
                    ));
                }
                if version == 1 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "unsupported CXL pool version 1; create a fresh supported pool",
                    ));
                }
                if version != geometry.layout_version {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "CXL pool layout version mismatch: existing {version}, requested {}",
                            geometry.layout_version
                        ),
                    ));
                }
            }
        }
        if region_size > 0 && metadata.file_type().is_file() && original_len == 0 {
            file.set_len(region_size)?;
        }
        let len = if metadata.file_type().is_file() {
            file.metadata()?.len() as usize
        } else if region_size > 0 {
            region_size as usize
        } else {
            original_len as usize
        };

        let pool_len = if pool_size > 0 {
            usize::try_from(pool_size).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL pool length does not fit usize",
                )
            })?
        } else {
            len.checked_sub(pool_offset).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL pool offset exceeds region length",
                )
            })?
        };
        let pool_end = pool_offset.checked_add(pool_len).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "CXL pool range overflows")
        })?;
        if pool_len < geometry.required_bytes || pool_end > len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "CXL pool partition [{pool_offset}, {pool_end}) in {len} bytes cannot hold {} bytes for {} windows of {} blocks",
                    geometry.required_bytes, max_windows, window_size_blocks
                ),
            ));
        }

        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            let error = std::io::Error::last_os_error();
            return Err(std::io::Error::new(
                error.kind(),
                format!(
                    "map CXL pool {device_path}: length={len} alignment={}: {error}",
                    geometry.map_alignment
                ),
            ));
        }
        let device_identity = RangePersistDeviceIdentity {
            major: libc::major(metadata.rdev()) as u32,
            minor: libc::minor(metadata.rdev()) as u32,
        };
        // The File can be dropped after mmap; the mapping owns the fd.
        drop(file);

        let total_pages = geometry.data_bytes / CXL_EXTENT_PAGE_SIZE;
        let allocator = ExtentAllocator::new(total_pages).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool has no allocatable data pages",
            )
        })?;
        let backend = Self {
            device_path: device_path.to_owned(),
            device_identity,
            map_ptr: ptr as *mut u8,
            map_len: len,
            pool_offset,
            pool_len,
            window_size_blocks,
            max_windows,
            geometry,
            persist_provider,
            persist_admission: RwLock::new(None),
            next_persist_request_id: AtomicU64::new(1),
            persist_barriers: AtomicU64::new(0),
            persist_bytes: AtomicU64::new(0),
            persist_ns: AtomicU64::new(0),
            persist_payload_barriers: AtomicU64::new(0),
            persist_payload_bytes: AtomicU64::new(0),
            persist_allocator_barriers: AtomicU64::new(0),
            persist_allocator_bytes: AtomicU64::new(0),
            fresh_format_scan_bytes: AtomicU64::new(0),
            publication_slots_reset: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            state: Mutex::new(CxlState {
                allocator,
                windows: HashMap::new(),
                free_descriptor_slots: Vec::new(),
                next_descriptor_slot: 0,
            }),
        };

        let initialized = backend.load_or_init_header(open_intent.as_ref())?;
        if initialized {
            backend
                .persist_bytes(
                    backend.pool_offset,
                    CXL_SUPERBLOCK_BYTES,
                    RangePersistPurpose::PoolHeader,
                    true,
                )
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "CXL pool header persistence failed",
                    )
                })?;
        }
        Ok(backend)
    }

    unsafe fn read_u32(&self, off: usize) -> u32 {
        let mut raw = [0u8; 4];
        std::ptr::copy_nonoverlapping(
            self.map_ptr.add(self.pool_offset + off),
            raw.as_mut_ptr(),
            raw.len(),
        );
        u32::from_le_bytes(raw)
    }

    unsafe fn write_u32(&self, off: usize, v: u32) {
        let raw = v.to_le_bytes();
        std::ptr::copy_nonoverlapping(
            raw.as_ptr(),
            self.map_ptr.add(self.pool_offset + off),
            raw.len(),
        );
    }

    unsafe fn read_u64(&self, off: usize) -> u64 {
        let mut raw = [0u8; 8];
        std::ptr::copy_nonoverlapping(
            self.map_ptr.add(self.pool_offset + off),
            raw.as_mut_ptr(),
            raw.len(),
        );
        u64::from_le_bytes(raw)
    }

    unsafe fn write_u64(&self, off: usize, v: u64) {
        let raw = v.to_le_bytes();
        std::ptr::copy_nonoverlapping(
            raw.as_ptr(),
            self.map_ptr.add(self.pool_offset + off),
            raw.len(),
        );
    }

    fn load_or_init_header(
        &self,
        open_intent: Option<&CxlPoolOpenIntent>,
    ) -> std::io::Result<bool> {
        let magic = unsafe { self.read_u32(0) };
        let version = unsafe { self.read_u32(4) };
        if magic == 0 && version == 0 {
            if has_packed_small_segments(self.geometry.layout_version) {
                match open_intent {
                    Some(CxlPoolOpenIntent::FormatProvisionedFresh(_)) => {}
                    Some(CxlPoolOpenIntent::OpenExisting) | None => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "zero layout-v7 header requires exact fresh provisioning authorization",
                        ));
                    }
                }
                let superblock = unsafe {
                    std::slice::from_raw_parts(
                        self.map_ptr.add(self.pool_offset),
                        CXL_SUPERBLOCK_BYTES,
                    )
                };
                if superblock.iter().any(|byte| *byte != 0) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "provisioned-fresh layout-v7 superblock is not fully zeroed",
                    ));
                }
            } else if is_aligned_layout(self.geometry.layout_version) {
                // Only the superblock and descriptor table are format-owned
                // metadata.  The rest of header_bytes is alignment padding;
                // reading it is unnecessary and can be very expensive on a
                // device whose mappings are serviced a cacheline at a time.
                let extent_metadata_bytes = CXL_SUPERBLOCK_BYTES
                    .checked_add(
                        self.geometry
                            .descriptor_count
                            .checked_mul(CXL_EXTENT_DESCRIPTOR_BYTES)
                            .ok_or_else(|| {
                                std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "CXL descriptor table size overflows usize",
                                )
                            })?,
                    )
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "CXL metadata size overflows usize",
                        )
                    })?;
                let metadata_bytes = if has_coherent_publication(self.geometry.layout_version) {
                    self.geometry
                        .publication_descriptor_offset
                        .checked_add(
                            self.geometry
                                .publication_descriptor_count
                                .checked_mul(CXL_PUBLICATION_DESCRIPTOR_BYTES)
                                .ok_or_else(|| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "CXL publication table size overflows usize",
                                    )
                                })?,
                        )
                        .ok_or_else(|| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "CXL publication metadata size overflows usize",
                            )
                        })?
                } else {
                    extent_metadata_bytes
                };
                let metadata = unsafe {
                    std::slice::from_raw_parts(self.map_ptr.add(self.pool_offset), metadata_bytes)
                };
                self.fresh_format_scan_bytes.fetch_add(
                    metadata_bytes.saturating_sub(CXL_SUPERBLOCK_BYTES) as u64,
                    Ordering::Relaxed,
                );
                if metadata.iter().any(|byte| *byte != 0) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "fresh aligned CXL pool metadata is not fully zeroed",
                    ));
                }
            }
            unsafe {
                self.write_u32(0, CXL_MAGIC);
                self.write_u32(4, self.geometry.layout_version);
                self.write_u32(CXL_SUPER_WINDOW_BLOCKS, self.window_size_blocks as u32);
                self.write_u32(CXL_SUPER_MAX_WINDOWS, self.max_windows as u32);
                self.write_u32(CXL_SUPER_PAGE_SIZE, CXL_EXTENT_PAGE_SIZE as u32);
                self.write_u32(
                    CXL_SUPER_DESCRIPTOR_SIZE,
                    CXL_EXTENT_DESCRIPTOR_BYTES as u32,
                );
                self.write_u64(
                    CXL_SUPER_DESCRIPTOR_COUNT,
                    self.geometry.descriptor_count as u64,
                );
                self.write_u64(CXL_SUPER_HEADER_BYTES, self.geometry.header_bytes as u64);
                self.write_u64(CXL_SUPER_DATA_BYTES, self.geometry.data_bytes as u64);
                self.write_u64(CXL_SUPER_NEXT_DESCRIPTOR, 0);
                self.write_u64(CXL_SUPER_ALLOCATED_PAGES, 0);
                self.write_u64(CXL_SUPER_LIVE_EXTENTS, 0);
                if is_aligned_layout(self.geometry.layout_version) {
                    self.write_u64(CXL_SUPER_MAP_ALIGNMENT, self.geometry.map_alignment as u64);
                    self.write_u64(
                        CXL_SUPER_LOGICAL_BLOCK_SIZE,
                        self.geometry.logical_block_size as u64,
                    );
                    self.write_u64(CXL_SUPER_SLOT_SIZE, self.geometry.slot_size as u64);
                    self.write_u64(
                        CXL_SUPER_LOGICAL_DATA_BYTES,
                        self.geometry.logical_data_bytes as u64,
                    );
                    self.write_u64(
                        CXL_SUPER_PUBLICATION_DESCRIPTOR_OFFSET,
                        self.geometry.publication_descriptor_offset as u64,
                    );
                    self.write_u64(
                        CXL_SUPER_PUBLICATION_DESCRIPTOR_SIZE,
                        if has_coherent_publication(self.geometry.layout_version) {
                            CXL_PUBLICATION_DESCRIPTOR_BYTES as u64
                        } else {
                            0
                        },
                    );
                    self.write_u64(
                        CXL_SUPER_PUBLICATION_DESCRIPTOR_COUNT,
                        self.geometry.publication_descriptor_count as u64,
                    );
                    if has_packed_small_segments(self.geometry.layout_version) {
                        self.write_u64(
                            CXL_SUPER_SMALL_SEGMENT_COUNT,
                            self.geometry.small_segment_count as u64,
                        );
                        self.write_u64(
                            CXL_SUPER_SMALL_SEGMENT_BYTES,
                            self.geometry.small_segment_bytes as u64,
                        );
                        self.write_u64(
                            CXL_SUPER_SMALL_CELL_COUNT,
                            self.geometry.small_cell_count as u64,
                        );
                        self.write_u64(
                            CXL_SUPER_SMALL_AREA_OFFSET,
                            self.geometry.small_area_offset as u64,
                        );
                        self.write_u64(
                            CXL_SUPER_SMALL_AREA_BYTES,
                            self.geometry.small_area_bytes as u64,
                        );
                        self.write_u64(
                            CXL_SUPER_GENERAL_DATA_OFFSET,
                            self.geometry.general_data_offset as u64,
                        );
                        self.write_u64(CXL_SUPER_FORMAT_CHECKSUM, self.geometry.format_checksum());
                    }
                }
            }
            return Ok(true);
        }
        if matches!(
            open_intent,
            Some(CxlPoolOpenIntent::FormatProvisionedFresh(_))
        ) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "fresh provisioning authorization cannot open an existing layout-v7 pool",
            ));
        }
        if magic != CXL_MAGIC {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unrecognized CXL pool magic 0x{magic:08x}"),
            ));
        }
        if version == 1 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unsupported CXL pool version 1; create a fresh supported pool",
            ));
        }
        if version != self.geometry.layout_version {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "CXL pool layout version mismatch: existing {version}, requested {}",
                    self.geometry.layout_version
                ),
            ));
        }
        let saved_ws = unsafe { self.read_u32(CXL_SUPER_WINDOW_BLOCKS) as usize };
        let saved_max = unsafe { self.read_u32(CXL_SUPER_MAX_WINDOWS) as usize };
        if saved_ws != self.window_size_blocks || saved_max != self.max_windows {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "CXL pool layout mismatch: existing {} blocks/window and {} windows, requested {} blocks/window and {} windows",
                    saved_ws, saved_max, self.window_size_blocks, self.max_windows
                ),
            ));
        }
        let saved_page_size = unsafe { self.read_u32(CXL_SUPER_PAGE_SIZE) as usize };
        let saved_descriptor_size = unsafe { self.read_u32(CXL_SUPER_DESCRIPTOR_SIZE) as usize };
        let saved_descriptor_count = unsafe { self.read_u64(CXL_SUPER_DESCRIPTOR_COUNT) as usize };
        let saved_header_bytes = unsafe { self.read_u64(CXL_SUPER_HEADER_BYTES) as usize };
        let saved_data_bytes = unsafe { self.read_u64(CXL_SUPER_DATA_BYTES) as usize };
        let saved_map_alignment = unsafe { self.read_u64(CXL_SUPER_MAP_ALIGNMENT) as usize };
        let saved_logical_block_size =
            unsafe { self.read_u64(CXL_SUPER_LOGICAL_BLOCK_SIZE) as usize };
        let saved_slot_size = unsafe { self.read_u64(CXL_SUPER_SLOT_SIZE) as usize };
        let saved_logical_data_bytes =
            unsafe { self.read_u64(CXL_SUPER_LOGICAL_DATA_BYTES) as usize };
        let saved_publication_descriptor_offset =
            unsafe { self.read_u64(CXL_SUPER_PUBLICATION_DESCRIPTOR_OFFSET) as usize };
        let saved_publication_descriptor_size =
            unsafe { self.read_u64(CXL_SUPER_PUBLICATION_DESCRIPTOR_SIZE) as usize };
        let saved_publication_descriptor_count =
            unsafe { self.read_u64(CXL_SUPER_PUBLICATION_DESCRIPTOR_COUNT) as usize };
        let saved_small_segment_count =
            unsafe { self.read_u64(CXL_SUPER_SMALL_SEGMENT_COUNT) as usize };
        let saved_small_segment_bytes =
            unsafe { self.read_u64(CXL_SUPER_SMALL_SEGMENT_BYTES) as usize };
        let saved_small_cell_count = unsafe { self.read_u64(CXL_SUPER_SMALL_CELL_COUNT) as usize };
        let saved_small_area_offset =
            unsafe { self.read_u64(CXL_SUPER_SMALL_AREA_OFFSET) as usize };
        let saved_small_area_bytes = unsafe { self.read_u64(CXL_SUPER_SMALL_AREA_BYTES) as usize };
        let saved_general_data_offset =
            unsafe { self.read_u64(CXL_SUPER_GENERAL_DATA_OFFSET) as usize };
        let saved_format_checksum = unsafe { self.read_u64(CXL_SUPER_FORMAT_CHECKSUM) };
        if saved_page_size != CXL_EXTENT_PAGE_SIZE
            || saved_descriptor_size != CXL_EXTENT_DESCRIPTOR_BYTES
            || saved_descriptor_count != self.geometry.descriptor_count
            || saved_header_bytes != self.geometry.header_bytes
            || saved_data_bytes != self.geometry.data_bytes
            || (is_aligned_layout(self.geometry.layout_version)
                && (saved_map_alignment != self.geometry.map_alignment
                    || saved_logical_block_size != self.geometry.logical_block_size
                    || saved_slot_size != self.geometry.slot_size
                    || saved_logical_data_bytes != self.geometry.logical_data_bytes
                    || saved_publication_descriptor_offset
                        != self.geometry.publication_descriptor_offset
                    || saved_publication_descriptor_count
                        != self.geometry.publication_descriptor_count
                    || saved_publication_descriptor_size
                        != if has_coherent_publication(self.geometry.layout_version) {
                            CXL_PUBLICATION_DESCRIPTOR_BYTES
                        } else {
                            0
                        }
                    || (has_packed_small_segments(self.geometry.layout_version)
                        && (saved_small_segment_count != self.geometry.small_segment_count
                            || saved_small_segment_bytes != self.geometry.small_segment_bytes
                            || saved_small_cell_count != self.geometry.small_cell_count
                            || saved_small_area_offset != self.geometry.small_area_offset
                            || saved_small_area_bytes != self.geometry.small_area_bytes
                            || saved_general_data_offset != self.geometry.general_data_offset
                            || saved_format_checksum != self.geometry.format_checksum()))))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CXL pool geometry does not match the requested layout",
            ));
        }

        let next_descriptor = unsafe { self.read_u64(CXL_SUPER_NEXT_DESCRIPTOR) as usize };
        if next_descriptor > self.geometry.descriptor_count {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CXL pool descriptor cursor exceeds the descriptor table",
            ));
        }

        let mut state = self.state.lock().unwrap();
        state.next_descriptor_slot = next_descriptor;
        for slot in 0..next_descriptor {
            let extent = match self.read_descriptor(slot)? {
                Some(extent) => extent,
                None => {
                    state.free_descriptor_slots.push(slot);
                    continue;
                }
            };
            state
                .allocator
                .reserve(extent.start_page, extent.page_count)
                .map_err(|error| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("invalid or overlapping CXL extent in slot {slot}: {error:?}"),
                    )
                })?;
            let blocks = state.windows.entry(extent.window_id).or_default();
            match blocks.binary_search_by_key(&extent.block_index, |block| block.block_index) {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "duplicate CXL extent for window {} block {}",
                            extent.window_id, extent.block_index
                        ),
                    ));
                }
                Err(position) => blocks.insert(position, extent),
            }
        }
        let total_pages = self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE;
        let allocated_pages = total_pages - state.allocator.free_pages();
        let live_extents: usize = state.windows.values().map(Vec::len).sum();
        let saved_allocated_pages = unsafe { self.read_u64(CXL_SUPER_ALLOCATED_PAGES) as usize };
        let saved_live_extents = unsafe { self.read_u64(CXL_SUPER_LIVE_EXTENTS) as usize };
        if saved_allocated_pages != allocated_pages || saved_live_extents != live_extents {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CXL pool usage counters do not match recovered extents",
            ));
        }
        Ok(false)
    }

    fn read_descriptor(&self, slot: usize) -> std::io::Result<Option<CxlBlockExtent>> {
        let offset = self.descriptor_offset(slot);
        let mut raw = [0u8; CXL_EXTENT_DESCRIPTOR_BYTES];
        unsafe {
            std::ptr::copy_nonoverlapping(self.map_ptr.add(offset), raw.as_mut_ptr(), raw.len());
        }
        if raw.iter().all(|byte| *byte == 0) {
            return Ok(None);
        }
        let expected_checksum = u32::from_le_bytes(raw[28..32].try_into().unwrap());
        if descriptor_checksum(&raw[..28]) != expected_checksum {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("CXL extent descriptor checksum mismatch in slot {slot}"),
            ));
        }
        let window_id = u64::from_le_bytes(raw[0..8].try_into().unwrap());
        let block_index = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
        let used_len = u32::from_le_bytes(raw[12..16].try_into().unwrap()) as usize;
        let start_page = u32::from_le_bytes(raw[16..20].try_into().unwrap()) as usize;
        let page_count = u32::from_le_bytes(raw[20..24].try_into().unwrap()) as usize;
        let generation = u32::from_le_bytes(raw[24..28].try_into().unwrap());
        let total_pages = self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE;
        let expected_page_count = if has_variable_extents(self.geometry.layout_version) {
            align_up_checked(used_len, self.geometry.map_alignment)? / CXL_EXTENT_PAGE_SIZE
        } else if is_aligned_layout(self.geometry.layout_version) {
            self.geometry.slot_size / CXL_EXTENT_PAGE_SIZE
        } else {
            pages_for_bytes(used_len)
        };
        let required_start_alignment = if has_variable_extents(self.geometry.layout_version) {
            self.geometry.map_alignment / CXL_EXTENT_PAGE_SIZE
        } else {
            expected_page_count
        };
        if window_id == 0
            || block_index >= self.window_size_blocks
            || used_len == 0
            || used_len > BLOCK_SIZE
            || page_count != expected_page_count
            || (is_aligned_layout(self.geometry.layout_version)
                && !start_page.is_multiple_of(required_start_alignment))
            || generation == 0
            || start_page
                .checked_add(page_count)
                .map(|end| end > total_pages)
                .unwrap_or(true)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid CXL extent descriptor in slot {slot}"),
            ));
        }
        Ok(Some(CxlBlockExtent {
            window_id,
            block_index,
            used_len,
            start_page,
            page_count,
            descriptor_slot: slot,
            generation,
        }))
    }

    fn write_descriptor(&self, window_id: u64, extent: &CxlBlockExtent) {
        let mut raw = [0u8; CXL_EXTENT_DESCRIPTOR_BYTES];
        raw[0..8].copy_from_slice(&window_id.to_le_bytes());
        raw[8..12].copy_from_slice(&(extent.block_index as u32).to_le_bytes());
        raw[12..16].copy_from_slice(&(extent.used_len as u32).to_le_bytes());
        raw[16..20].copy_from_slice(&(extent.start_page as u32).to_le_bytes());
        raw[20..24].copy_from_slice(&(extent.page_count as u32).to_le_bytes());
        raw[24..28].copy_from_slice(&extent.generation.to_le_bytes());
        let checksum = descriptor_checksum(&raw[..28]);
        raw[28..32].copy_from_slice(&checksum.to_le_bytes());
        unsafe {
            std::ptr::copy_nonoverlapping(
                raw.as_ptr(),
                self.map_ptr
                    .add(self.descriptor_offset(extent.descriptor_slot)),
                raw.len(),
            );
        }
    }

    fn clear_descriptor(&self, slot: usize) {
        let raw = [0u8; CXL_EXTENT_DESCRIPTOR_BYTES];
        unsafe {
            std::ptr::copy_nonoverlapping(
                raw.as_ptr(),
                self.map_ptr.add(self.descriptor_offset(slot)),
                raw.len(),
            );
        }
    }

    fn descriptor_offset(&self, slot: usize) -> usize {
        self.pool_offset + CXL_SUPERBLOCK_BYTES + slot * CXL_EXTENT_DESCRIPTOR_BYTES
    }

    fn publication_descriptor_offset(&self, slot: usize) -> Option<usize> {
        if !has_coherent_publication(self.geometry.layout_version)
            || slot >= self.geometry.publication_descriptor_count
        {
            return None;
        }
        let relative = self
            .geometry
            .publication_descriptor_offset
            .checked_add(slot.checked_mul(CXL_PUBLICATION_DESCRIPTOR_BYTES)?)
            .filter(|offset| {
                offset
                    .checked_add(CXL_PUBLICATION_DESCRIPTOR_BYTES)
                    .map(|end| end <= self.geometry.header_bytes)
                    .unwrap_or(false)
            })?;
        self.pool_offset.checked_add(relative)
    }

    fn general_publication_slot(&self, descriptor_slot: usize) -> Option<usize> {
        if descriptor_slot >= self.geometry.descriptor_count {
            return None;
        }
        self.geometry
            .small_cell_count
            .checked_add(descriptor_slot)
            .filter(|slot| *slot < self.geometry.publication_descriptor_count)
    }

    fn small_publication_slot(&self, reference: SmallCellRef) -> Option<usize> {
        let geometry = self.geometry.small_segment_geometry()?;
        geometry.validate_ref(reference).ok()?;
        usize::try_from(reference.segment_id)
            .ok()?
            .checked_mul(geometry.cells_per_segment as usize)?
            .checked_add(reference.cell_index as usize)
            .filter(|slot| *slot < self.geometry.small_cell_count)
    }

    /// Replace one cache-line descriptor using a sequence counter. The
    /// lifecycle lock serializes semantic writers; the CAS also makes this
    /// primitive safe against maintenance/reset callers.
    fn write_publication_slot(
        &self,
        slot: usize,
        descriptor: LifecyclePublicationDescriptor,
    ) -> Result<(), Error> {
        let offset = self
            .publication_descriptor_offset(slot)
            .ok_or(Error::NotSupported)?;
        let base = unsafe { self.map_ptr.add(offset) };
        if !(base as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()) {
            return Err(Error::Io);
        }
        let words = base.cast::<AtomicU64>();
        let sequence = unsafe { &*words };
        let even = loop {
            let current = sequence.load(Ordering::Acquire);
            if current & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            match sequence.compare_exchange_weak(
                current,
                current.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break current,
                Err(_) => std::hint::spin_loop(),
            }
        };
        // SAFETY: this writer owns the odd sequence at this mapped slot.
        unsafe { Self::finish_publication_write(words, even, descriptor) };
        Ok(())
    }

    /// Caller owns the odd sequence and keeps the mapped backend alive.
    unsafe fn finish_publication_write(
        words: *mut AtomicU64,
        even: u64,
        descriptor: LifecyclePublicationDescriptor,
    ) {
        let sequence = unsafe { &*words };
        let packed = u64::from(descriptor.range_length)
            | if descriptor.published {
                CXL_PUBLICATION_PUBLISHED_BIT
            } else {
                0
            };
        unsafe {
            (&*words.add(1)).store(descriptor.server_epoch, Ordering::Relaxed);
            (&*words.add(2)).store(descriptor.file_id, Ordering::Relaxed);
            (&*words.add(3)).store(descriptor.range_start, Ordering::Relaxed);
            (&*words.add(4)).store(descriptor.extent_generation, Ordering::Relaxed);
            (&*words.add(5)).store(descriptor.layout_epoch, Ordering::Relaxed);
            (&*words.add(6)).store(packed, Ordering::Relaxed);
            (&*words.add(7)).store(descriptor.extent_id, Ordering::Relaxed);
        }
        sequence.store(even.wrapping_add(2), Ordering::Release);
    }

    /// Startup-only invalidation. This deliberately takes over an odd
    /// sequence left by a crashed writer; no new server requests are admitted
    /// until lifecycle reconstruction completes.
    fn reset_publication_slot(&self, slot: usize) -> Result<(), Error> {
        let offset = self
            .publication_descriptor_offset(slot)
            .ok_or(Error::NotSupported)?;
        let base = unsafe { self.map_ptr.add(offset) };
        if !(base as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()) {
            return Err(Error::Io);
        }
        let words = base.cast::<AtomicU64>();
        let sequence = unsafe { &*words };
        let current = sequence.load(Ordering::Acquire);
        let odd = if current & 1 == 0 {
            current.wrapping_add(1)
        } else {
            current.wrapping_add(2)
        };
        sequence.store(odd, Ordering::SeqCst);
        unsafe {
            for index in 1..8 {
                (&*words.add(index)).store(0, Ordering::Relaxed);
            }
        }
        sequence.store(odd.wrapping_add(1), Ordering::Release);
        self.publication_slots_reset.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn data_page_offset(&self, start_page: usize) -> usize {
        self.pool_offset + self.geometry.general_data_offset + start_page * CXL_EXTENT_PAGE_SIZE
    }

    fn extent_for(state: &CxlState, window_id: u64, block_index: usize) -> Option<CxlBlockExtent> {
        state.windows.get(&window_id).and_then(|blocks| {
            blocks
                .binary_search_by_key(&block_index, |block| block.block_index)
                .ok()
                .map(|position| blocks[position])
        })
    }

    fn upsert_extent(state: &mut CxlState, window_id: u64, extent: CxlBlockExtent) {
        let blocks = state.windows.entry(window_id).or_default();
        match blocks.binary_search_by_key(&extent.block_index, |block| block.block_index) {
            Ok(position) => blocks[position] = extent,
            Err(position) => blocks.insert(position, extent),
        }
    }

    fn allocate_descriptor_slot(&self, state: &mut CxlState) -> Result<usize, Error> {
        if let Some(slot) = state.free_descriptor_slots.pop() {
            return Ok(slot);
        }
        if state.next_descriptor_slot >= self.geometry.descriptor_count {
            eprintln!(
                "LEGOFS_CXL_ALLOCATION_EXHAUSTED resource=general-descriptors limit={} next={} free_pages={} total_pages={}",
                self.geometry.descriptor_count,
                state.next_descriptor_slot,
                state.allocator.free_pages(),
                self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE,
            );
            return Err(Error::NoSpace);
        }
        let slot = state.next_descriptor_slot;
        state.next_descriptor_slot += 1;
        unsafe {
            self.write_u64(CXL_SUPER_NEXT_DESCRIPTOR, state.next_descriptor_slot as u64);
        }
        Ok(slot)
    }

    fn persist_usage_counters(&self, state: &CxlState) {
        let total_pages = self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE;
        let allocated_pages = total_pages - state.allocator.free_pages();
        let live_extents: usize = state.windows.values().map(Vec::len).sum();
        unsafe {
            self.write_u64(CXL_SUPER_ALLOCATED_PAGES, allocated_pages as u64);
            self.write_u64(CXL_SUPER_LIVE_EXTENTS, live_extents as u64);
        }
    }

    fn persist_header_through_descriptor(
        &self,
        descriptor_slot: usize,
        purpose: RangePersistPurpose,
    ) -> Result<(), Error> {
        let end = self
            .descriptor_offset(descriptor_slot)
            .checked_add(CXL_EXTENT_DESCRIPTOR_BYTES)
            .ok_or(Error::Invalid)?;
        // The superblock counters and the selected descriptor are recovery
        // metadata in the same mapped header. One range-persistence request
        // covers both dirty locations. Recovery already tolerates a crash at
        // any point before this request returns, so two ordered msync calls
        // created no stronger atomicity and only added a second barrier.
        self.persist_bytes(
            self.pool_offset,
            end.checked_sub(self.pool_offset).ok_or(Error::Invalid)?,
            purpose,
            true,
        )
    }

    fn ensure_healthy(&self) -> Result<(), Error> {
        if self.failed.load(Ordering::Acquire) {
            Err(Error::Io)
        } else {
            Ok(())
        }
    }

    fn persist_bytes(
        &self,
        offset: usize,
        length: usize,
        purpose: RangePersistPurpose,
        latch_on_failure: bool,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if length == 0 || end > self.map_len {
            return Err(Error::Invalid);
        }
        let admission = self
            .persist_admission
            .read()
            .map_err(|_| Error::Io)?
            .clone();
        let _admission_guard = admission
            .map(|admission| admission.enter().map_err(|_| Error::Io))
            .transpose()?;
        let request = RangePersistRequest {
            request_id: self.next_persist_request_id.fetch_add(1, Ordering::Relaxed),
            device_path: PathBuf::from(&self.device_path),
            device_identity: self.device_identity,
            offset: offset as u64,
            length: length as u64,
            region_length: self.map_len as u64,
            purpose,
        };
        let persist_started = Instant::now();
        let result = self.persist_provider.persist(
            &request,
            MappedPersistRegion {
                base: self.map_ptr,
                length: self.map_len as u64,
            },
        );
        match result {
            Ok(receipt) => {
                let effective_bytes = receipt.effective_length;
                self.persist_barriers.fetch_add(1, Ordering::Relaxed);
                self.persist_bytes
                    .fetch_add(effective_bytes, Ordering::Relaxed);
                self.persist_ns.fetch_add(
                    u64::try_from(persist_started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
                match purpose {
                    RangePersistPurpose::Payload => {
                        self.persist_payload_barriers
                            .fetch_add(1, Ordering::Relaxed);
                        self.persist_payload_bytes
                            .fetch_add(effective_bytes, Ordering::Relaxed);
                    }
                    RangePersistPurpose::PoolHeader
                    | RangePersistPurpose::ExtentDescriptor
                    | RangePersistPurpose::AllocationMetadata
                    | RangePersistPurpose::Sanitize
                    | RangePersistPurpose::ReleaseMetadata => {
                        self.persist_allocator_barriers
                            .fetch_add(1, Ordering::Relaxed);
                        self.persist_allocator_bytes
                            .fetch_add(effective_bytes, Ordering::Relaxed);
                    }
                }
                Ok(())
            }
            Err(error) => {
                if latch_on_failure {
                    self.failed.store(true, Ordering::Release);
                }
                log::error!(
                    "range persistence failed for {} bytes at {} ({}): {}",
                    length,
                    offset,
                    purpose.as_str(),
                    error
                );
                Err(Error::Io)
            }
        }
    }

    fn allocation_page_count(&self, used_len: usize) -> usize {
        if has_variable_extents(self.geometry.layout_version) {
            // Geometry validation already proved this cannot overflow for a
            // logical block-sized request.
            (used_len + self.geometry.map_alignment - 1) / self.geometry.map_alignment
                * self.geometry.map_alignment
                / CXL_EXTENT_PAGE_SIZE
        } else if is_aligned_layout(self.geometry.layout_version) {
            self.geometry.slot_size / CXL_EXTENT_PAGE_SIZE
        } else {
            pages_for_bytes(used_len)
        }
    }

    fn allocation_alignment_pages(&self) -> usize {
        if is_aligned_layout(self.geometry.layout_version) {
            self.geometry.map_alignment / CXL_EXTENT_PAGE_SIZE
        } else {
            1
        }
    }

    pub fn layout_version(&self) -> u32 {
        self.geometry.layout_version
    }

    pub fn geometry(&self) -> CxlPoolGeometry {
        self.geometry
    }

    pub fn packed_small_segment_mapping(
        &self,
        reference: SmallCellRef,
    ) -> Option<BackendDirectMapping> {
        self.ensure_healthy().ok()?;
        let geometry = self.geometry.small_segment_geometry()?;
        geometry.validate_ref(reference).ok()?;
        let relative = usize::try_from(geometry.segment_offset(reference.segment_id).ok()?).ok()?;
        let offset = self.pool_offset.checked_add(relative)?;
        let length = usize::try_from(geometry.segment_bytes).ok()?;
        let pool_end = self.pool_offset.checked_add(self.pool_len)?;
        if offset.checked_add(length)? > pool_end {
            return None;
        }
        if !offset.is_multiple_of(self.geometry.map_alignment)
            || !length.is_multiple_of(self.geometry.map_alignment)
        {
            return None;
        }
        Some(BackendDirectMapping {
            offset: offset as u64,
            length: length as u64,
        })
    }

    fn packed_small_cell_offset(&self, reference: SmallCellRef) -> Result<usize, Error> {
        let geometry = self
            .geometry
            .small_segment_geometry()
            .ok_or(Error::NotSupported)?;
        geometry
            .validate_ref(reference)
            .map_err(|_| Error::Invalid)?;
        let relative = usize::try_from(
            geometry
                .cell_offset(reference.segment_id, reference.cell_index)
                .map_err(|_| Error::Invalid)?,
        )
        .map_err(|_| Error::Invalid)?;
        let absolute = self
            .pool_offset
            .checked_add(relative)
            .ok_or(Error::Invalid)?;
        let end = absolute
            .checked_add(CXL_EXTENT_PAGE_SIZE)
            .ok_or(Error::Invalid)?;
        if end
            > self
                .pool_offset
                .checked_add(self.pool_len)
                .ok_or(Error::Invalid)?
        {
            return Err(Error::Invalid);
        }
        Ok(absolute)
    }

    fn packed_small_physical_ranges(
        &self,
        ranges: &[BackendSmallRange],
        alignment: usize,
    ) -> Result<Vec<(usize, usize)>, Error> {
        self.ensure_healthy()?;
        if ranges.is_empty() || alignment == 0 || !alignment.is_power_of_two() {
            return Err(Error::Invalid);
        }
        let mut physical = Vec::with_capacity(ranges.len());
        for range in ranges {
            let end = range
                .offset
                .checked_add(range.length)
                .ok_or(Error::Invalid)?;
            if range.length == 0 || end > CXL_EXTENT_PAGE_SIZE {
                return Err(Error::Invalid);
            }
            let cell_start = self.packed_small_cell_offset(range.reference)?;
            let requested_start = cell_start.checked_add(range.offset).ok_or(Error::Invalid)?;
            let requested_end = requested_start
                .checked_add(range.length)
                .ok_or(Error::Invalid)?;
            let effective_start = requested_start / alignment * alignment;
            let effective_end =
                align_up_checked(requested_end, alignment).map_err(|_| Error::Invalid)?;
            let segment = self
                .packed_small_segment_mapping(range.reference)
                .ok_or(Error::Invalid)?;
            let segment_start = usize::try_from(segment.offset).map_err(|_| Error::Invalid)?;
            let segment_end = segment_start
                .checked_add(usize::try_from(segment.length).map_err(|_| Error::Invalid)?)
                .ok_or(Error::Invalid)?;
            if effective_start < segment_start
                || effective_end > segment_end
                || effective_end > self.map_len
            {
                return Err(Error::Invalid);
            }
            physical.push((effective_start, effective_end));
        }
        physical.sort_unstable();
        let mut merged = Vec::<(usize, usize)>::with_capacity(physical.len());
        for (start, end) in physical {
            if let Some((_, previous_end)) = merged.last_mut() {
                if start <= *previous_end {
                    *previous_end = (*previous_end).max(end);
                    continue;
                }
            }
            merged.push((start, end));
        }
        Ok(merged
            .into_iter()
            .map(|(start, end)| (start, end - start))
            .collect())
    }

    pub fn pool_offset(&self) -> u64 {
        self.pool_offset as u64
    }

    pub fn pool_size(&self) -> u64 {
        self.pool_len as u64
    }

    pub fn slot_size(&self) -> u64 {
        self.geometry.slot_size as u64
    }

    pub fn device_identity(&self) -> RangePersistDeviceIdentity {
        self.device_identity
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn zero_extent_range(&self, extent: &CxlBlockExtent, offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        debug_assert!(offset + len <= extent.page_count * CXL_EXTENT_PAGE_SIZE);
        unsafe {
            std::ptr::write_bytes(
                self.map_ptr
                    .add(self.data_page_offset(extent.start_page) + offset),
                0,
                len,
            );
        }
    }

    fn sanitize_extent_before_free(&self, extent: &CxlBlockExtent) -> Result<(), Error> {
        if !has_clean_free_extents(self.geometry.layout_version) || extent.used_len == 0 {
            return Ok(());
        }
        self.zero_extent_range(extent, 0, extent.used_len);
        self.persist_bytes(
            self.data_page_offset(extent.start_page),
            extent.used_len,
            RangePersistPurpose::Sanitize,
            true,
        )
    }

    fn copy_extent_prefix(&self, from: &CxlBlockExtent, to: &CxlBlockExtent) {
        if from.used_len == 0 {
            return;
        }
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.map_ptr.add(self.data_page_offset(from.start_page)),
                self.map_ptr.add(self.data_page_offset(to.start_page)),
                from.used_len,
            );
        }
    }

    pub fn try_reserve_block(
        &self,
        window_id: u64,
        block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if window_id == 0 || block_index >= self.window_size_blocks {
            return Err(Error::Invalid);
        }
        let write_end = write_offset
            .checked_add(write_length)
            .ok_or(Error::Invalid)?;
        if write_end > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        if write_length == 0 {
            return Ok(());
        }

        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        let existing = Self::extent_for(&state, window_id, block_index);
        let target_used = existing
            .map(|extent| extent.used_len.max(write_end))
            .unwrap_or(write_end);
        let target_pages = self.allocation_page_count(target_used);
        let newly_allocated = existing.is_none();

        if existing.is_some_and(|extent| {
            target_pages <= extent.page_count && target_used == extent.used_len
        }) {
            // reserve_block followed by write() is the normal Blob path. Once
            // the physical extent already covers the complete semantic range,
            // neither its descriptor nor allocator counters change. The
            // payload gets its own ordered persistence barrier before publish.
            return Ok(());
        }

        let mut extent = if let Some(old) = existing {
            if target_pages <= old.page_count {
                old
            } else if state
                .allocator
                .grow_in_place(old.start_page, old.page_count, target_pages)
                .is_ok()
            {
                CxlBlockExtent {
                    page_count: target_pages,
                    ..old
                }
            } else {
                let start_page = state
                    .allocator
                    .allocate_aligned(target_pages, self.allocation_alignment_pages())
                    .map_err(map_extent_allocation_error)?;
                let relocated = CxlBlockExtent {
                    start_page,
                    page_count: target_pages,
                    generation: old.generation.wrapping_add(1).max(1),
                    ..old
                };
                self.copy_extent_prefix(&old, &relocated);
                state
                    .allocator
                    .release(old.start_page, old.page_count)
                    .map_err(|_| Error::Io)?;
                relocated
            }
        } else {
            let start_page = state
                .allocator
                .allocate_aligned(target_pages, self.allocation_alignment_pages())
                .map_err(map_extent_allocation_error)?;
            debug_assert!(start_page.is_multiple_of(self.allocation_alignment_pages()));
            let descriptor_slot = match self.allocate_descriptor_slot(&mut state) {
                Ok(slot) => slot,
                Err(error) => {
                    let _ = state.allocator.release(start_page, target_pages);
                    return Err(error);
                }
            };
            CxlBlockExtent {
                window_id,
                block_index,
                used_len: 0,
                start_page,
                page_count: target_pages,
                descriptor_slot,
                generation: 1,
            }
        };

        if has_clean_free_extents(self.geometry.layout_version) {
            // Layout v4 provisions every free logical slot as zero and
            // persists the same invariant before free. Allocation therefore
            // performs no payload-sized initialization on the write hot path.
        } else if newly_allocated && is_aligned_layout(self.geometry.layout_version) {
            // Alignment padding is not logical backend data.  The slot is
            // candidate-exclusive, direct users are bounded by data_length,
            // and direct-mapped slots are not reusable without revocation.
            // Initialize only the bytes that BlockBackend exposes; touching
            // the complete slot would make small writes scale with the device
            // mapping alignment rather than with their logical range.
            self.zero_extent_range(&extent, 0, target_used);
        } else if target_used > extent.used_len {
            self.zero_extent_range(&extent, extent.used_len, target_used - extent.used_len);
        }
        extent.used_len = target_used;
        extent.generation = extent.generation.wrapping_add(1).max(1);
        self.write_descriptor(window_id, &extent);
        Self::upsert_extent(&mut state, window_id, extent);
        self.persist_usage_counters(&state);
        self.persist_header_through_descriptor(
            extent.descriptor_slot,
            RangePersistPurpose::AllocationMetadata,
        )?;
        Ok(())
    }

    fn persist_ranges_coalesced(&self, ranges: &[(u64, usize, usize, usize)]) -> Result<(), Error> {
        self.ensure_healthy()?;
        if ranges.is_empty() {
            return Err(Error::Invalid);
        }
        let mut physical = Vec::with_capacity(ranges.len());
        {
            let state = self.state.lock().map_err(|_| Error::Io)?;
            for &(window_id, block_index, offset, length) in ranges {
                let end = offset.checked_add(length).ok_or(Error::Invalid)?;
                if length == 0 {
                    return Err(Error::Invalid);
                }
                let extent =
                    Self::extent_for(&state, window_id, block_index).ok_or(Error::NotFound)?;
                if end > extent.used_len || end > extent.page_count * CXL_EXTENT_PAGE_SIZE {
                    return Err(Error::Invalid);
                }
                let extent_start = self.data_page_offset(extent.start_page);
                let extent_end = extent_start
                    .checked_add(
                        extent
                            .page_count
                            .checked_mul(CXL_EXTENT_PAGE_SIZE)
                            .ok_or(Error::Invalid)?,
                    )
                    .ok_or(Error::Invalid)?;
                let requested_start = extent_start.checked_add(offset).ok_or(Error::Invalid)?;
                let requested_end = requested_start.checked_add(length).ok_or(Error::Invalid)?;
                // mmap geometry and persistence granularity are separate.
                // Device-DAX may require a 2 MiB mapping envelope while
                // msync accepts system-page-aligned subranges. Expand by the
                // provider contract before merging; using map_alignment here
                // turns each small COW persistence request into a 2 MiB flush.
                let alignment = usize::try_from(self.persist_provider.request_alignment())
                    .map_err(|_| Error::Invalid)?;
                if alignment == 0 || !alignment.is_power_of_two() {
                    return Err(Error::Invalid);
                }
                let effective_start = requested_start / alignment * alignment;
                let effective_end =
                    align_up_checked(requested_end, alignment).map_err(|_| Error::Invalid)?;
                if effective_start < extent_start
                    || effective_end > extent_end
                    || effective_end > self.map_len
                {
                    return Err(Error::Io);
                }
                physical.push((effective_start, effective_end - effective_start));
            }
        }
        physical.sort_unstable_by_key(|range| range.0);
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(physical.len());
        for (offset, length) in physical {
            if let Some((previous_offset, previous_length)) = merged.last_mut() {
                let previous_end = previous_offset
                    .checked_add(*previous_length)
                    .ok_or(Error::Invalid)?;
                if offset <= previous_end {
                    let end = offset.checked_add(length).ok_or(Error::Invalid)?;
                    *previous_length = previous_end.max(end) - *previous_offset;
                    continue;
                }
            }
            merged.push((offset, length));
        }
        for (offset, length) in merged {
            self.persist_bytes(offset, length, RangePersistPurpose::Payload, false)?;
        }
        Ok(())
    }

    /// Allocate a refill of independent DAX windows and persist the allocator
    /// counters plus all new descriptors with one range barrier. This is the
    /// physical counterpart of an owner arena RPC; payload pages remain
    /// unpublished and get their durability barrier only when consumed.
    pub fn try_reserve_fresh_windows_batch(&self, windows: &[(u64, usize)]) -> Result<(), Error> {
        self.ensure_healthy()?;
        if windows.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(windows.len());
        for &(window_id, used_len) in windows {
            if window_id == 0 || used_len == 0 || used_len > BLOCK_SIZE || !seen.insert(window_id) {
                return Err(Error::Invalid);
            }
        }

        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        if windows
            .iter()
            .any(|(window_id, _)| state.windows.contains_key(window_id))
        {
            return Err(Error::Invalid);
        }
        let saved_free_descriptor_slots = state.free_descriptor_slots.clone();
        let saved_next_descriptor_slot = state.next_descriptor_slot;
        let mut allocated = Vec::with_capacity(windows.len());
        let mut failure = None;
        for &(window_id, used_len) in windows {
            let page_count = self.allocation_page_count(used_len);
            let start_page = match state
                .allocator
                .allocate_aligned(page_count, self.allocation_alignment_pages())
                .map_err(map_extent_allocation_error)
            {
                Ok(start_page) => start_page,
                Err(error) => {
                    eprintln!(
                        "LEGOFS_CXL_ALLOCATION_FAILED resource=batch-pages requested_pages={} free_pages={} total_pages={} next_descriptor={} descriptor_limit={} error={:?}",
                        page_count,
                        state.allocator.free_pages(),
                        self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE,
                        state.next_descriptor_slot,
                        self.geometry.descriptor_count,
                        error,
                    );
                    failure = Some(error);
                    break;
                }
            };
            let descriptor_slot = match self.allocate_descriptor_slot(&mut state) {
                Ok(slot) => slot,
                Err(error) => {
                    let _ = state.allocator.release(start_page, page_count);
                    failure = Some(error);
                    break;
                }
            };
            let extent = CxlBlockExtent {
                window_id,
                block_index: 0,
                used_len,
                start_page,
                page_count,
                descriptor_slot,
                // Match the first generation produced by try_reserve_block.
                generation: 2,
            };
            if !has_clean_free_extents(self.geometry.layout_version) {
                self.zero_extent_range(&extent, 0, used_len);
            }
            self.write_descriptor(window_id, &extent);
            Self::upsert_extent(&mut state, window_id, extent);
            allocated.push(extent);
        }
        if let Some(error) = failure {
            for extent in &allocated {
                let _ = state
                    .allocator
                    .release(extent.start_page, extent.page_count);
                state.windows.remove(&extent.window_id);
                self.clear_descriptor(extent.descriptor_slot);
            }
            state.free_descriptor_slots = saved_free_descriptor_slots;
            state.next_descriptor_slot = saved_next_descriptor_slot;
            unsafe {
                self.write_u64(CXL_SUPER_NEXT_DESCRIPTOR, saved_next_descriptor_slot as u64);
            }
            self.persist_usage_counters(&state);
            return Err(error);
        }

        self.persist_usage_counters(&state);
        let last_descriptor = allocated
            .iter()
            .map(|extent| extent.descriptor_slot)
            .max()
            .ok_or(Error::Io)?;
        self.persist_header_through_descriptor(
            last_descriptor,
            RangePersistPurpose::AllocationMetadata,
        )
    }

    pub fn try_truncate(&self, window_id: u64, new_size: usize) -> Result<(), Error> {
        self.ensure_healthy()?;
        if new_size == 0 {
            return self.release_checked(window_id);
        }
        let wanted_blocks = block_count_for(new_size);
        if wanted_blocks > self.window_size_blocks {
            return Err(Error::Invalid);
        }

        let existing_indices: Vec<usize> = {
            let state = self.state.lock().map_err(|_| Error::Io)?;
            state
                .windows
                .get(&window_id)
                .map(|blocks| blocks.iter().map(|block| block.block_index).collect())
                .unwrap_or_default()
        };
        for block_index in existing_indices
            .into_iter()
            .filter(|index| *index >= wanted_blocks)
        {
            self.remove_extent(window_id, block_index)?;
        }

        for block_index in 0..wanted_blocks {
            let block_start = block_index * BLOCK_SIZE;
            let target_used = (new_size - block_start).min(BLOCK_SIZE);
            let old_used = {
                let state = self.state.lock().map_err(|_| Error::Io)?;
                Self::extent_for(&state, window_id, block_index)
                    .map(|extent| extent.used_len)
                    .unwrap_or(0)
            };
            if target_used > old_used {
                self.try_reserve_block(window_id, block_index, old_used, target_used - old_used)?;
            } else if target_used < old_used {
                self.shrink_extent(window_id, block_index, target_used)?;
            }
        }
        Ok(())
    }

    fn shrink_extent(
        &self,
        window_id: u64,
        block_index: usize,
        target_used: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if target_used == 0 {
            return self.remove_extent(window_id, block_index);
        }
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        let mut extent = Self::extent_for(&state, window_id, block_index).ok_or(Error::Invalid)?;
        let target_pages = self.allocation_page_count(target_used);
        if target_pages < extent.page_count {
            state
                .allocator
                .release(
                    extent.start_page + target_pages,
                    extent.page_count - target_pages,
                )
                .map_err(|_| Error::Io)?;
            extent.page_count = target_pages;
        }
        extent.used_len = target_used;
        extent.generation = extent.generation.wrapping_add(1).max(1);
        self.write_descriptor(window_id, &extent);
        Self::upsert_extent(&mut state, window_id, extent);
        self.persist_usage_counters(&state);
        self.persist_header_through_descriptor(
            extent.descriptor_slot,
            RangePersistPurpose::ReleaseMetadata,
        )?;
        Ok(())
    }

    fn remove_extent(&self, window_id: u64, block_index: usize) -> Result<(), Error> {
        self.ensure_healthy()?;
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        let (position, extent) = match state.windows.get(&window_id).and_then(|blocks| {
            blocks
                .binary_search_by_key(&block_index, |block| block.block_index)
                .ok()
                .map(|position| (position, blocks[position]))
        }) {
            Some(found) => found,
            None => return Ok(()),
        };
        self.sanitize_extent_before_free(&extent)?;
        state
            .allocator
            .release(extent.start_page, extent.page_count)
            .map_err(|_| Error::Io)?;
        self.clear_descriptor(extent.descriptor_slot);
        state.free_descriptor_slots.push(extent.descriptor_slot);
        let blocks = state.windows.get_mut(&window_id).unwrap();
        blocks.remove(position);
        if blocks.is_empty() {
            state.windows.remove(&window_id);
        }
        self.persist_usage_counters(&state);
        self.persist_header_through_descriptor(
            extent.descriptor_slot,
            RangePersistPurpose::ReleaseMetadata,
        )?;
        Ok(())
    }

    pub fn space_usage(&self) -> CxlSpaceUsage {
        let state = self.state.lock().unwrap();
        let logical_used_bytes = state
            .windows
            .values()
            .flat_map(|blocks| blocks.iter())
            .map(|extent| extent.used_len as u64)
            .sum();
        let allocation_count = state.windows.values().map(Vec::len).sum();
        let total_pages = self.geometry.data_bytes / CXL_EXTENT_PAGE_SIZE;
        CxlSpaceUsage {
            data_capacity_bytes: self.geometry.logical_data_bytes as u64,
            allocated_bytes: ((total_pages - state.allocator.free_pages()) * CXL_EXTENT_PAGE_SIZE)
                as u64,
            logical_used_bytes,
            allocation_count,
            largest_free_run_bytes: (state.allocator.largest_free_run() * CXL_EXTENT_PAGE_SIZE)
                as u64,
        }
    }
}

fn pages_for_bytes(bytes: usize) -> usize {
    (bytes + CXL_EXTENT_PAGE_SIZE - 1) / CXL_EXTENT_PAGE_SIZE
}

fn descriptor_checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |hash, byte| {
        (hash ^ (*byte as u32)).wrapping_mul(0x0100_0193)
    })
}

fn map_extent_allocation_error(error: ExtentAllocError) -> Error {
    match error {
        ExtentAllocError::NoSpace => Error::NoSpace,
        _ => Error::Io,
    }
}

impl BlockBackend for CxlDaxBackend {
    fn try_arm_read(
        &self,
        location: BackendReadLocation,
        descriptor: LifecyclePublicationDescriptor,
    ) -> Result<Option<BackendArmedRead>, Error> {
        self.ensure_healthy()?;
        if !has_coherent_publication(self.geometry.layout_version) {
            return Ok(None);
        }
        // Keep allocator identity stable through publication. Packed-cell
        // geometry is immutable and its lifetime is protected by lifecycle.
        let state = if matches!(location, BackendReadLocation::Window { .. }) {
            match self.state.try_lock() {
                Ok(state) => Some(state),
                Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
            }
        } else {
            None
        };
        let (data, data_offset, slot) = match location {
            BackendReadLocation::Window {
                window_id,
                block_index,
            } => {
                let extent =
                    Self::extent_for(state.as_ref().ok_or(Error::Io)?, window_id, block_index)
                        .ok_or(Error::NotFound)?;
                let publication_extent =
                    Self::extent_for(state.as_ref().ok_or(Error::Io)?, descriptor.extent_id, 0)
                        .ok_or(Error::NotFound)?;
                (
                    BackendDirectMapping {
                        offset: self.data_page_offset(extent.start_page) as u64,
                        length: extent
                            .page_count
                            .checked_mul(CXL_EXTENT_PAGE_SIZE)
                            .ok_or(Error::Io)? as u64,
                    },
                    0,
                    self.general_publication_slot(publication_extent.descriptor_slot)
                        .ok_or(Error::Io)?,
                )
            }
            BackendReadLocation::SmallCell(reference) => (
                self.packed_small_segment_mapping(reference)
                    .ok_or(Error::NotSupported)?,
                reference
                    .cell_index
                    .checked_mul(SMALL_CELL_BYTES as u32)
                    .ok_or(Error::Invalid)?,
                self.small_publication_slot(reference)
                    .ok_or(Error::NotSupported)?,
            ),
        };
        let descriptor_offset = self.publication_descriptor_offset(slot).ok_or(Error::Io)?;
        let control = BackendDirectMapping {
            offset: self.pool_offset as u64,
            length: self.geometry.header_bytes as u64,
        };
        let alignment = self.geometry.map_alignment as u64;
        for mapping in [data, control] {
            if alignment == 0
                || mapping.length == 0
                || !mapping.offset.is_multiple_of(alignment)
                || !mapping.length.is_multiple_of(alignment)
                || mapping
                    .offset
                    .checked_add(mapping.length)
                    .filter(|end| *end <= self.map_len as u64)
                    .is_none()
            {
                return Err(Error::Io);
            }
        }
        if descriptor.range_length == 0
            || u64::from(data_offset)
                .checked_add(u64::from(descriptor.range_length))
                .filter(|end| *end <= data.length)
                .is_none()
            || (descriptor_offset as u64) < control.offset
            || (descriptor_offset as u64)
                .checked_add(CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
                .filter(|end| *end <= control.offset + control.length)
                .is_none()
        {
            return Err(Error::Io);
        }
        let words = unsafe { self.map_ptr.add(descriptor_offset) }.cast::<AtomicU64>();
        if !(words as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()) {
            return Err(Error::Io);
        }
        let sequence = unsafe { &*words };
        let even = sequence.load(Ordering::Acquire);
        if even & 1 != 0
            || sequence
                .compare_exchange(
                    even,
                    even.wrapping_add(1),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
        {
            return Ok(None);
        }
        // All fallible work precedes ownership of the sequence. Same stores
        // and release publication as the ordinary path, with exactly one CAS.
        unsafe { Self::finish_publication_write(words, even, descriptor) };
        Ok(Some(BackendArmedRead {
            data,
            data_offset,
            publication: BackendPublicationMapping {
                mapping: control,
                descriptor_offset: descriptor_offset as u64,
            },
        }))
    }

    fn device_path(&self) -> Option<&str> {
        Some(&self.device_path)
    }

    fn device_size(&self) -> u64 {
        self.map_len as u64
    }

    fn data_capacity_bytes(&self) -> u64 {
        self.geometry.logical_data_bytes as u64
    }

    fn map_alignment(&self) -> u64 {
        self.geometry.map_alignment as u64
    }

    fn persist_provider_kind(&self) -> &'static str {
        self.persist_provider.kind()
    }

    fn persist_stats(&self) -> BackendPersistStats {
        BackendPersistStats {
            barriers: self.persist_barriers.load(Ordering::Relaxed),
            bytes: self.persist_bytes.load(Ordering::Relaxed),
            persist_ns: self.persist_ns.load(Ordering::Relaxed),
            payload_barriers: self.persist_payload_barriers.load(Ordering::Relaxed),
            payload_bytes: self.persist_payload_bytes.load(Ordering::Relaxed),
            allocator_barriers: self.persist_allocator_barriers.load(Ordering::Relaxed),
            allocator_bytes: self.persist_allocator_bytes.load(Ordering::Relaxed),
        }
    }

    fn startup_stats(&self) -> BackendStartupStats {
        BackendStartupStats {
            fresh_format_scan_bytes: self.fresh_format_scan_bytes.load(Ordering::Relaxed),
            publication_slots_reset: self.publication_slots_reset.load(Ordering::Relaxed),
        }
    }

    fn install_range_persist_admission(
        &self,
        admission: Arc<dyn RangePersistAdmission>,
    ) -> Result<(), Error> {
        let mut current = self.persist_admission.write().map_err(|_| Error::Io)?;
        if current.is_some() {
            return Err(Error::Exists);
        }
        *current = Some(admission);
        Ok(())
    }

    fn allocated_bytes(&self) -> u64 {
        self.space_usage().allocated_bytes
    }

    fn packed_small_geometry(&self) -> Option<SmallSegmentGeometry> {
        self.geometry.small_segment_geometry()
    }

    fn packed_small_segment_mapping(
        &self,
        reference: SmallCellRef,
    ) -> Option<BackendDirectMapping> {
        CxlDaxBackend::packed_small_segment_mapping(self, reference)
    }

    fn packed_small_publication_mapping(
        &self,
        reference: SmallCellRef,
    ) -> Option<BackendPublicationMapping> {
        self.ensure_healthy().ok()?;
        let slot = self.small_publication_slot(reference)?;
        let descriptor_offset = u64::try_from(self.publication_descriptor_offset(slot)?).ok()?;
        let mapping = BackendDirectMapping {
            offset: u64::try_from(self.pool_offset).ok()?,
            length: u64::try_from(self.geometry.header_bytes).ok()?,
        };
        mapping
            .offset
            .checked_add(mapping.length)
            .filter(|end| *end <= self.map_len as u64)?;
        Some(BackendPublicationMapping {
            mapping,
            descriptor_offset,
        })
    }

    fn acquire_packed_small_ranges(&self, ranges: &[BackendSmallRange]) -> Result<(), Error> {
        const CACHE_LINE_BYTES: usize = 64;
        let physical = self.packed_small_physical_ranges(ranges, CACHE_LINE_BYTES)?;
        for (start, length) in physical {
            let end = start.checked_add(length).ok_or(Error::Invalid)?;
            let mut line = start;
            while line < end {
                unsafe {
                    std::ptr::read_volatile(self.map_ptr.add(line));
                }
                line += CACHE_LINE_BYTES;
            }
        }
        fence(Ordering::Acquire);
        Ok(())
    }

    fn persist_packed_small_ranges(&self, ranges: &[BackendSmallRange]) -> Result<(), Error> {
        let alignment = usize::try_from(self.persist_provider.request_alignment())
            .map_err(|_| Error::Invalid)?;
        let physical = self.packed_small_physical_ranges(ranges, alignment)?;
        for (offset, length) in physical {
            self.persist_bytes(offset, length, RangePersistPurpose::Payload, false)?;
        }
        Ok(())
    }

    fn read_packed_small_range(
        &self,
        reference: SmallCellRef,
        offset: usize,
        length: usize,
    ) -> Result<Vec<u8>, Error> {
        self.ensure_healthy()?;
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if length == 0 || end > CXL_EXTENT_PAGE_SIZE {
            return Err(Error::Invalid);
        }
        let start = self
            .packed_small_cell_offset(reference)?
            .checked_add(offset)
            .ok_or(Error::Invalid)?;
        let end = start.checked_add(length).ok_or(Error::Invalid)?;
        if end > self.map_len {
            return Err(Error::Invalid);
        }
        Ok(unsafe { std::slice::from_raw_parts(self.map_ptr.add(start), length) }.to_vec())
    }

    fn write_packed_small_range(
        &self,
        reference: SmallCellRef,
        offset: usize,
        data: &[u8],
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let end = offset.checked_add(data.len()).ok_or(Error::Invalid)?;
        if data.is_empty() || end > CXL_EXTENT_PAGE_SIZE {
            return Err(Error::Invalid);
        }
        let start = self
            .packed_small_cell_offset(reference)?
            .checked_add(offset)
            .ok_or(Error::Invalid)?;
        let end = start.checked_add(data.len()).ok_or(Error::Invalid)?;
        if end > self.map_len {
            return Err(Error::Invalid);
        }
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), self.map_ptr.add(start), data.len());
        }
        Ok(())
    }

    fn zero_packed_small_range(
        &self,
        reference: SmallCellRef,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if length == 0 || end > CXL_EXTENT_PAGE_SIZE {
            return Err(Error::Invalid);
        }
        let start = self
            .packed_small_cell_offset(reference)?
            .checked_add(offset)
            .ok_or(Error::Invalid)?;
        let end = start.checked_add(length).ok_or(Error::Invalid)?;
        if end > self.map_len {
            return Err(Error::Invalid);
        }
        unsafe {
            std::ptr::write_bytes(self.map_ptr.add(start), 0, length);
        }
        Ok(())
    }

    fn write_packed_small_publication(
        &self,
        reference: SmallCellRef,
        descriptor: LifecyclePublicationDescriptor,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let slot = self
            .small_publication_slot(reference)
            .ok_or(Error::Invalid)?;
        self.write_publication_slot(slot, descriptor)
    }

    fn sanitize_packed_small_segment(&self, segment_id: u64) -> Result<(), Error> {
        self.ensure_healthy()?;
        let geometry = self
            .geometry
            .small_segment_geometry()
            .ok_or(Error::NotSupported)?;
        let relative = usize::try_from(
            geometry
                .segment_offset(segment_id)
                .map_err(|_| Error::Invalid)?,
        )
        .map_err(|_| Error::Invalid)?;
        let offset = self
            .pool_offset
            .checked_add(relative)
            .ok_or(Error::Invalid)?;
        let length = usize::try_from(geometry.segment_bytes).map_err(|_| Error::Invalid)?;
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if end
            > self
                .pool_offset
                .checked_add(self.pool_len)
                .ok_or(Error::Invalid)?
        {
            return Err(Error::Invalid);
        }
        unsafe {
            std::ptr::write_bytes(self.map_ptr.add(offset), 0, length);
        }
        self.persist_bytes(offset, length, RangePersistPurpose::Sanitize, true)
    }

    fn live_window_ids(&self) -> Vec<u64> {
        let state = self.state.lock().unwrap();
        let mut ids: Vec<u64> = state.windows.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    fn ensure_window(&self, window_id: u64, block_count: usize) {
        debug_assert!(window_id != 0);
        debug_assert!(block_count <= self.window_size_blocks);
    }

    fn block_count(&self, window_id: u64) -> usize {
        let state = self.state.lock().unwrap();
        state
            .windows
            .get(&window_id)
            .and_then(|blocks| blocks.last())
            .map(|extent| extent.block_index + 1)
            .unwrap_or(0)
    }

    fn max_blocks_per_window(&self) -> usize {
        self.window_size_blocks
    }

    fn block_len(&self, window_id: u64, block_index: usize) -> usize {
        let state = self.state.lock().unwrap();
        Self::extent_for(&state, window_id, block_index)
            .map(|extent| extent.used_len)
            .unwrap_or(0)
    }

    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize) {
        let current = self.block_len(window_id, block_index);
        if used > current {
            let _ = self.try_reserve_block(window_id, block_index, current, used - current);
        }
    }

    fn reserve_block(
        &self,
        window_id: u64,
        block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<(), Error> {
        self.try_reserve_block(window_id, block_index, write_offset, write_length)
    }

    fn reserve_fresh_windows_batch(&self, windows: &[(u64, usize)]) -> Result<(), Error> {
        self.try_reserve_fresh_windows_batch(windows)
    }

    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8> {
        let state = self.state.lock().unwrap();
        let extent = match Self::extent_for(&state, window_id, block_index) {
            Some(extent) => extent,
            None => return Vec::new(),
        };
        if offset >= extent.used_len {
            return Vec::new();
        }
        let end = std::cmp::min(extent.used_len, offset.saturating_add(length));
        let n = end - offset;
        let mut out = vec![0u8; n];
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.map_ptr
                    .add(self.data_page_offset(extent.start_page) + offset),
                out.as_mut_ptr(),
                n,
            );
        }
        out
    }

    fn copy_range(
        &self,
        source_window_id: u64,
        source_block_index: usize,
        source_offset: usize,
        destination_window_id: u64,
        destination_block_index: usize,
        destination_offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if length == 0 {
            return Err(Error::Invalid);
        }
        let source_end = source_offset.checked_add(length).ok_or(Error::Invalid)?;
        let destination_end = destination_offset
            .checked_add(length)
            .ok_or(Error::Invalid)?;
        let state = self.state.lock().map_err(|_| Error::Io)?;
        let source = Self::extent_for(&state, source_window_id, source_block_index)
            .ok_or(Error::NotFound)?;
        let destination = Self::extent_for(&state, destination_window_id, destination_block_index)
            .ok_or(Error::NotFound)?;
        if source_end > source.used_len || destination_end > destination.used_len {
            return Err(Error::Invalid);
        }
        unsafe {
            std::ptr::copy(
                self.map_ptr
                    .add(self.data_page_offset(source.start_page) + source_offset),
                self.map_ptr
                    .add(self.data_page_offset(destination.start_page) + destination_offset),
                length,
            );
        }
        Ok(())
    }

    fn zero_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if length == 0 {
            return Err(Error::Invalid);
        }
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        let state = self.state.lock().map_err(|_| Error::Io)?;
        let extent = Self::extent_for(&state, window_id, block_index).ok_or(Error::NotFound)?;
        if end > extent.used_len {
            return Err(Error::Invalid);
        }
        self.zero_extent_range(&extent, offset, length);
        Ok(())
    }

    fn acquire_coherent_ranges(&self, ranges: &[BackendCoherentRange]) -> Result<(), Error> {
        const CACHE_LINE_BYTES: usize = 64;
        const LINES_PER_TASK: usize = 256;
        const MIN_LINES_PER_WORKER: usize = 256;

        if ranges.is_empty() {
            return Ok(());
        }
        let mut intervals = Vec::<(usize, usize)>::with_capacity(ranges.len());
        {
            let state = self.state.lock().map_err(|_| Error::Io)?;
            for range in ranges {
                let end = range
                    .offset
                    .checked_add(range.length)
                    .ok_or(Error::Invalid)?;
                if range.length == 0 {
                    return Err(Error::Invalid);
                }
                let extent = Self::extent_for(&state, range.window_id, range.block_index)
                    .ok_or(Error::NotFound)?;
                if end > extent.used_len || end > extent.page_count * CXL_EXTENT_PAGE_SIZE {
                    return Err(Error::Invalid);
                }
                let base = self.data_page_offset(extent.start_page);
                let first_line = range.offset / CACHE_LINE_BYTES * CACHE_LINE_BYTES;
                let line_end = end
                    .checked_add(CACHE_LINE_BYTES - 1)
                    .ok_or(Error::Invalid)?
                    / CACHE_LINE_BYTES
                    * CACHE_LINE_BYTES;
                let absolute_start = base.checked_add(first_line).ok_or(Error::Invalid)?;
                let absolute_end = base.checked_add(line_end).ok_or(Error::Invalid)?;
                if absolute_end > self.map_len {
                    return Err(Error::Invalid);
                }
                intervals.push((absolute_start, absolute_end));
            }
        }

        intervals.sort_unstable();
        let mut merged = Vec::<(usize, usize)>::with_capacity(intervals.len());
        for (start, end) in intervals {
            if let Some((_, previous_end)) = merged.last_mut() {
                if start <= *previous_end {
                    *previous_end = (*previous_end).max(end);
                    continue;
                }
            }
            merged.push((start, end));
        }

        let total_lines = merged
            .iter()
            .map(|(start, end)| (end - start) / CACHE_LINE_BYTES)
            .sum::<usize>();
        let mut tasks = Vec::<(usize, usize)>::new();
        for (start, end) in merged {
            let mut cursor = start;
            while cursor < end {
                let task_end = cursor
                    .saturating_add(LINES_PER_TASK * CACHE_LINE_BYTES)
                    .min(end);
                tasks.push((cursor, task_end));
                cursor = task_end;
            }
        }
        let available_workers = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let worker_count = available_workers
            .min(total_lines.div_ceil(MIN_LINES_PER_WORKER))
            .max(1);
        let map_ptr = self.map_ptr as usize;

        if worker_count == 1 {
            for (start, end) in &tasks {
                let mut line = *start;
                while line < *end {
                    unsafe {
                        std::ptr::read_volatile((map_ptr + line) as *const u8);
                    }
                    line += CACHE_LINE_BYTES;
                }
            }
        } else {
            let next_task = AtomicUsize::new(0);
            std::thread::scope(|scope| {
                for _ in 0..worker_count {
                    let tasks = &tasks;
                    let next_task = &next_task;
                    scope.spawn(move || loop {
                        let index = next_task.fetch_add(1, Ordering::Relaxed);
                        let Some(&(start, end)) = tasks.get(index) else {
                            break;
                        };
                        let mut line = start;
                        while line < end {
                            unsafe {
                                std::ptr::read_volatile((map_ptr + line) as *const u8);
                            }
                            line += CACHE_LINE_BYTES;
                        }
                    });
                }
            });
        }
        fence(Ordering::Acquire);
        Ok(())
    }

    fn acquire_coherent_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        self.acquire_coherent_ranges(&[BackendCoherentRange {
            window_id,
            block_index,
            offset,
            length,
        }])
    }

    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize {
        if offset >= BLOCK_SIZE || block_index >= self.window_size_blocks {
            return 0;
        }
        let length = std::cmp::min(data.len(), BLOCK_SIZE - offset);
        if length == 0
            || self
                .try_reserve_block(window_id, block_index, offset, length)
                .is_err()
        {
            return 0;
        }
        let state = self.state.lock().unwrap();
        let extent = match Self::extent_for(&state, window_id, block_index) {
            Some(extent) => extent,
            None => return 0,
        };
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.map_ptr
                    .add(self.data_page_offset(extent.start_page) + offset),
                length,
            );
        }
        length
    }

    fn truncate(&self, window_id: u64, new_size: usize) {
        let _ = self.try_truncate(window_id, new_size);
    }

    fn resize_window(&self, window_id: u64, new_size: usize) -> Result<(), Error> {
        self.try_truncate(window_id, new_size)
    }

    fn release(&self, window_id: u64) {
        let _ = self.release_checked(window_id);
    }

    fn release_checked(&self, window_id: u64) -> Result<(), Error> {
        self.ensure_healthy()?;
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        if let Some(blocks) = state.windows.get(&window_id).cloned() {
            for extent in &blocks {
                self.sanitize_extent_before_free(extent)?;
            }
            state.windows.remove(&window_id);
            for extent in &blocks {
                state
                    .allocator
                    .release(extent.start_page, extent.page_count)
                    .map_err(|_| Error::Io)?;
                self.clear_descriptor(extent.descriptor_slot);
                state.free_descriptor_slots.push(extent.descriptor_slot);
            }
            self.persist_usage_counters(&state);
            if let Some(last_slot) = blocks.iter().map(|extent| extent.descriptor_slot).max() {
                self.persist_header_through_descriptor(
                    last_slot,
                    RangePersistPurpose::ReleaseMetadata,
                )?;
            }
        }
        Ok(())
    }

    fn flush(&self, window_id: u64) {
        let extents = {
            let state = self.state.lock().unwrap();
            state.windows.get(&window_id).cloned().unwrap_or_default()
        };
        for extent in extents {
            let _ = self.persist_bytes(
                self.data_page_offset(extent.start_page),
                extent.used_len,
                RangePersistPurpose::Payload,
                false,
            );
            let _ = self.persist_bytes(
                self.descriptor_offset(extent.descriptor_slot),
                CXL_EXTENT_DESCRIPTOR_BYTES,
                RangePersistPurpose::ExtentDescriptor,
                true,
            );
        }
        let _ = self.persist_bytes(
            0,
            CXL_SUPERBLOCK_BYTES,
            RangePersistPurpose::AllocationMetadata,
            true,
        );
    }

    fn persist_range(
        &self,
        window_id: u64,
        block_index: usize,
        offset: usize,
        length: usize,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        if length == 0 {
            return Err(Error::Invalid);
        }
        let extent = {
            let state = self.state.lock().map_err(|_| Error::Io)?;
            let extent = Self::extent_for(&state, window_id, block_index).ok_or(Error::NotFound)?;
            if end > extent.used_len || end > extent.page_count * CXL_EXTENT_PAGE_SIZE {
                return Err(Error::Invalid);
            }
            extent
        };

        // Allocation made the extent descriptor and allocator superblock
        // durable before a writable mapping could be granted. Neither record
        // changes while the client fills that candidate, so persisting both
        // again here adds two barriers without creating a new recovery cut.
        // The lifecycle commit remains ordered after this payload barrier and
        // is the only publication authority.
        self.persist_bytes(
            self.data_page_offset(extent.start_page) + offset,
            length,
            RangePersistPurpose::Payload,
            false,
        )?;
        Ok(())
    }

    fn persist_ranges(&self, ranges: &[(u64, usize, usize, usize)]) -> Result<(), Error> {
        self.persist_ranges_coalesced(ranges)
    }

    fn direct_mapping(&self, window_id: u64, block_index: usize) -> Option<BackendDirectMapping> {
        self.ensure_healthy().ok()?;
        let state = self.state.lock().ok()?;
        let extent = Self::extent_for(&state, window_id, block_index)?;
        let offset = u64::try_from(self.data_page_offset(extent.start_page)).ok()?;
        let length = u64::try_from(extent.page_count.checked_mul(CXL_EXTENT_PAGE_SIZE)?).ok()?;
        offset
            .checked_add(length)
            .filter(|end| *end <= self.map_len as u64)?;
        if !offset.is_multiple_of(self.geometry.map_alignment as u64)
            || !length.is_multiple_of(self.geometry.map_alignment as u64)
        {
            return None;
        }
        Some(BackendDirectMapping { offset, length })
    }

    fn lifecycle_publication_mapping(&self, extent_id: u64) -> Option<BackendPublicationMapping> {
        self.ensure_healthy().ok()?;
        if !has_coherent_publication(self.geometry.layout_version) {
            return None;
        }
        let state = self.state.lock().ok()?;
        let extent = Self::extent_for(&state, extent_id, 0)?;
        let publication_slot = self.general_publication_slot(extent.descriptor_slot)?;
        let descriptor_offset =
            u64::try_from(self.publication_descriptor_offset(publication_slot)?).ok()?;
        let mapping = BackendDirectMapping {
            offset: u64::try_from(self.pool_offset).ok()?,
            length: u64::try_from(self.geometry.header_bytes).ok()?,
        };
        mapping
            .offset
            .checked_add(mapping.length)
            .filter(|end| *end <= self.map_len as u64)?;
        Some(BackendPublicationMapping {
            mapping,
            descriptor_offset,
        })
    }

    fn write_lifecycle_publication(
        &self,
        descriptor: LifecyclePublicationDescriptor,
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if !has_coherent_publication(self.geometry.layout_version) {
            return Ok(());
        }
        let state = self.state.lock().map_err(|_| Error::Io)?;
        let extent = Self::extent_for(&state, descriptor.extent_id, 0).ok_or(Error::NotFound)?;
        let publication_slot = self
            .general_publication_slot(extent.descriptor_slot)
            .ok_or(Error::Io)?;
        self.write_publication_slot(publication_slot, descriptor)
    }

    fn reset_lifecycle_publications(&self) -> Result<(), Error> {
        self.ensure_healthy()?;
        if !has_coherent_publication(self.geometry.layout_version) {
            return Ok(());
        }
        let slots = {
            let state = self.state.lock().map_err(|_| Error::Io)?;
            state
                .windows
                .values()
                .flat_map(|extents| extents.iter())
                .map(|extent| {
                    self.general_publication_slot(extent.descriptor_slot)
                        .ok_or(Error::Io)
                })
                .collect::<Result<HashSet<_>, _>>()?
        };
        for slot in slots {
            self.reset_publication_slot(slot)?;
        }
        Ok(())
    }

    fn reset_packed_small_publications(&self, references: &[SmallCellRef]) -> Result<(), Error> {
        self.ensure_healthy()?;
        if !has_packed_small_segments(self.geometry.layout_version) {
            return if references.is_empty() {
                Ok(())
            } else {
                Err(Error::NotSupported)
            };
        }
        let slots = references
            .iter()
            .copied()
            .map(|reference| self.small_publication_slot(reference).ok_or(Error::Invalid))
            .collect::<Result<HashSet<_>, _>>()?;
        for slot in slots {
            self.reset_publication_slot(slot)?;
        }
        Ok(())
    }

    fn device_offset(&self, window_id: u64, block_index: usize) -> u64 {
        let state = self.state.lock().unwrap();
        Self::extent_for(&state, window_id, block_index)
            .map(|extent| self.data_page_offset(extent.start_page) as u64)
            .unwrap_or(0)
    }
}

impl Drop for CxlDaxBackend {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.map_ptr as *mut libc::c_void, self.map_len);
        }
    }
}

/* -------------------------------------------------------------------------- */
/* CXLMemSim PGAS shared-memory protocol                                      */
/* -------------------------------------------------------------------------- */

/// Server-side CXLMemSim PGAS backend. This uses the request slots exported by
/// `cxlmemsim_server --comm-mode pgas-shm`; each LegoFS block read/write is
/// translated into cache-line PGAS read/write requests so CXLMemSim's counters
/// and latency model are exercised.
pub struct CxlPgasBackend {
    map_ptr: *mut u8,
    map_len: usize,
    memory_size: usize,
    slot_index: usize,
    window_size_blocks: usize,
    state: Mutex<CxlPgasState>,
    op_lock: Mutex<()>,
}

struct CxlPgasState {
    slot_to_window: Vec<Option<u64>>,
    window_to_slot: DashMap<u64, usize>,
    block_used_len: Vec<Vec<usize>>,
}

const CXL_SHM_MAGIC: u64 = 0x4358_4C53_484D_454D;
const CXL_SHM_RESP_NONE: u32 = 0;
const CXL_SHM_RESP_OK: u32 = 1;
const CXL_SHM_REQ_NONE: u32 = 0;
const CXL_SHM_REQ_READ: u32 = 1;
const CXL_SHM_REQ_WRITE: u32 = 2;
const CXL_SHM_REQ_FENCE: u32 = 5;
const CXL_SHM_CACHELINE_SIZE: usize = 64;
const CXL_SHM_SLOT_BYTES: usize = 256;
const CXL_SHM_HEADER_BYTES: usize = 256;
const CXL_SHM_TIMEOUT: Duration = Duration::from_secs(5);

#[repr(C)]
struct CxlShmHeader {
    magic: u64,
    version: u32,
    num_slots: u32,
    server_ready: AtomicU32,
    flags: u32,
    memory_base: u64,
    memory_size: u64,
    num_cachelines: u64,
    metadata_enabled: u32,
    entry_size: u32,
    padding: [u8; 8],
}

#[repr(C, align(256))]
struct CxlShmSlot {
    req_type: AtomicU32,
    resp_status: AtomicU32,
    addr: UnsafeCell<u64>,
    size: UnsafeCell<u64>,
    value: UnsafeCell<u64>,
    expected: UnsafeCell<u64>,
    latency_ns: UnsafeCell<u64>,
    timestamp: UnsafeCell<u64>,
    data: UnsafeCell<[u8; CXL_SHM_CACHELINE_SIZE]>,
    metadata: UnsafeCell<[u8; CXL_SHM_CACHELINE_SIZE]>,
    padding: [u8; 72],
}

unsafe impl Send for CxlPgasBackend {}
unsafe impl Sync for CxlPgasBackend {}
unsafe impl Sync for CxlShmSlot {}

impl CxlPgasBackend {
    pub fn open(
        device_path: &str,
        map_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
    ) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_SYNC)
            .open(device_path)?;
        let len = if map_size > 0 {
            map_size as usize
        } else {
            file.metadata()?.len() as usize
        };
        if len < CXL_SHM_HEADER_BYTES + CXL_SHM_SLOT_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("CXLMemSim PGAS mapping too small: {len} bytes"),
            ));
        }

        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        drop(file);

        let header = ptr as *mut CxlShmHeader;
        let start = Instant::now();
        loop {
            let ready = unsafe { (*header).server_ready.load(Ordering::Acquire) };
            let magic = unsafe { std::ptr::read_volatile(&(*header).magic) };
            if magic == CXL_SHM_MAGIC && ready != 0 {
                break;
            }
            if start.elapsed() > CXL_SHM_TIMEOUT {
                unsafe {
                    libc::munmap(ptr, len);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("CXLMemSim PGAS server not ready: magic=0x{magic:016x} ready={ready}"),
                ));
            }
            std::thread::yield_now();
        }

        let num_slots = unsafe { std::ptr::read_volatile(&(*header).num_slots) as usize };
        let memory_size = unsafe { std::ptr::read_volatile(&(*header).memory_size) as usize };
        if num_slots == 0 {
            unsafe {
                libc::munmap(ptr, len);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CXLMemSim PGAS header has zero slots",
            ));
        }
        let slots_bytes = CXL_SHM_HEADER_BYTES + num_slots * CXL_SHM_SLOT_BYTES;
        if len < slots_bytes {
            unsafe {
                libc::munmap(ptr, len);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("CXLMemSim PGAS mapping too small for {num_slots} slots: {len} bytes"),
            ));
        }

        let required = max_windows
            .checked_mul(window_size_blocks)
            .and_then(|blocks| blocks.checked_mul(BLOCK_SIZE))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXLMemSim PGAS pool layout overflows usize",
                )
            })?;
        if memory_size < required {
            unsafe {
                libc::munmap(ptr, len);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "CXLMemSim PGAS memory too small: {} bytes, need at least {} bytes for {} windows of {} blocks",
                    memory_size, required, max_windows, window_size_blocks
                ),
            ));
        }

        let slot_index = std::process::id() as usize % num_slots;
        Ok(Self {
            map_ptr: ptr as *mut u8,
            map_len: len,
            memory_size,
            slot_index,
            window_size_blocks,
            state: Mutex::new(CxlPgasState {
                slot_to_window: vec![None; max_windows],
                window_to_slot: DashMap::new(),
                block_used_len: vec![vec![0; window_size_blocks]; max_windows],
            }),
            op_lock: Mutex::new(()),
        })
    }

    fn slot(&self) -> &CxlShmSlot {
        unsafe {
            &*(self
                .map_ptr
                .add(CXL_SHM_HEADER_BYTES + self.slot_index * CXL_SHM_SLOT_BYTES)
                as *const CxlShmSlot)
        }
    }

    fn window_byte_offset(&self, slot: usize) -> usize {
        slot * self.window_size_blocks * BLOCK_SIZE
    }

    fn allocate_slot(&self, state: &mut CxlPgasState, window_id: u64) -> usize {
        if let Some(s) = state.window_to_slot.get(&window_id) {
            return *s;
        }
        let slot = state
            .slot_to_window
            .iter()
            .position(|s| s.is_none())
            .expect("CXLMemSim PGAS pool exhausted");
        state.slot_to_window[slot] = Some(window_id);
        state.window_to_slot.insert(window_id, slot);
        for b in 0..self.window_size_blocks {
            state.block_used_len[slot][b] = 0;
        }
        slot
    }

    fn slot_for(&self, window_id: u64) -> Option<usize> {
        let state = self.state.lock().unwrap();
        state.window_to_slot.get(&window_id).map(|v| *v)
    }

    fn submit(&self, req: u32, addr: u64, data: Option<&[u8]>, out: Option<&mut [u8]>) -> bool {
        let _guard = self.op_lock.lock().unwrap();
        let slot = self.slot();
        let start = Instant::now();
        while slot.req_type.load(Ordering::Acquire) != CXL_SHM_REQ_NONE {
            if start.elapsed() > CXL_SHM_TIMEOUT {
                return false;
            }
            std::thread::yield_now();
        }

        let size = data
            .as_ref()
            .map(|d| d.len())
            .or_else(|| out.as_ref().map(|d| d.len()))
            .unwrap_or(0)
            .min(CXL_SHM_CACHELINE_SIZE);
        slot.resp_status.store(CXL_SHM_RESP_NONE, Ordering::Release);
        unsafe {
            std::ptr::write_volatile(slot.addr.get(), addr);
            std::ptr::write_volatile(slot.size.get(), size as u64);
            std::ptr::write_volatile(slot.value.get(), 0);
            std::ptr::write_volatile(slot.expected.get(), 0);
            std::ptr::write_volatile(slot.timestamp.get(), timestamp_ns());
            if let Some(src) = data {
                let dst = (*slot.data.get()).as_mut_ptr();
                for (idx, byte) in src.iter().take(size).enumerate() {
                    std::ptr::write_volatile(dst.add(idx), *byte);
                }
            }
        }
        fence(Ordering::Release);
        slot.req_type.store(req, Ordering::Release);

        let start = Instant::now();
        loop {
            match slot.resp_status.load(Ordering::Acquire) {
                CXL_SHM_RESP_OK => {
                    if let Some(dst) = out {
                        unsafe {
                            let src = (*slot.data.get()).as_ptr();
                            for (idx, byte) in dst.iter_mut().take(size).enumerate() {
                                *byte = std::ptr::read_volatile(src.add(idx));
                            }
                        }
                    }
                    slot.resp_status.store(CXL_SHM_RESP_NONE, Ordering::Release);
                    return true;
                }
                CXL_SHM_RESP_NONE => {
                    if start.elapsed() > CXL_SHM_TIMEOUT {
                        return false;
                    }
                    std::thread::yield_now();
                }
                _ => {
                    slot.resp_status.store(CXL_SHM_RESP_NONE, Ordering::Release);
                    return false;
                }
            }
        }
    }

    fn pgas_read(&self, addr: usize, out: &mut [u8]) -> usize {
        let mut done = 0;
        while done < out.len() {
            let absolute = addr + done;
            if absolute >= self.memory_size {
                break;
            }
            let line_remaining = CXL_SHM_CACHELINE_SIZE - (absolute % CXL_SHM_CACHELINE_SIZE);
            let len = (out.len() - done)
                .min(line_remaining)
                .min(self.memory_size - absolute);
            if !self.submit(
                CXL_SHM_REQ_READ,
                absolute as u64,
                None,
                Some(&mut out[done..done + len]),
            ) {
                break;
            }
            done += len;
        }
        done
    }

    fn pgas_write(&self, addr: usize, data: &[u8]) -> usize {
        let mut done = 0;
        while done < data.len() {
            let absolute = addr + done;
            if absolute >= self.memory_size {
                break;
            }
            let line_remaining = CXL_SHM_CACHELINE_SIZE - (absolute % CXL_SHM_CACHELINE_SIZE);
            let len = (data.len() - done)
                .min(line_remaining)
                .min(self.memory_size - absolute);
            if !self.submit(
                CXL_SHM_REQ_WRITE,
                absolute as u64,
                Some(&data[done..done + len]),
                None,
            ) {
                break;
            }
            done += len;
        }
        done
    }
}

impl BlockBackend for CxlPgasBackend {
    fn device_size(&self) -> u64 {
        self.memory_size as u64
    }

    fn ensure_window(&self, window_id: u64, block_count: usize) {
        assert!(
            block_count <= self.window_size_blocks,
            "block_count {} exceeds CXLMemSim PGAS window size {}",
            block_count,
            self.window_size_blocks
        );
        let mut state = self.state.lock().unwrap();
        self.allocate_slot(&mut state, window_id);
    }

    fn max_blocks_per_window(&self) -> usize {
        self.window_size_blocks
    }

    fn block_count(&self, window_id: u64) -> usize {
        match self.slot_for(window_id) {
            None => 0,
            Some(_) => self.window_size_blocks,
        }
    }

    fn block_len(&self, window_id: u64, block_index: usize) -> usize {
        let slot = match self.slot_for(window_id) {
            None => return 0,
            Some(s) => s,
        };
        let state = self.state.lock().unwrap();
        state
            .block_used_len
            .get(slot)
            .and_then(|v| v.get(block_index).copied())
            .unwrap_or(0)
    }

    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize) {
        if block_index >= self.window_size_blocks {
            return;
        }
        let used = used.min(BLOCK_SIZE);
        let mut state = self.state.lock().unwrap();
        let slot = self.allocate_slot(&mut state, window_id);
        if state.block_used_len[slot][block_index] < used {
            state.block_used_len[slot][block_index] = used;
        }
    }

    fn reserve_block(
        &self,
        window_id: u64,
        block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<(), Error> {
        let write_end = write_offset
            .checked_add(write_length)
            .ok_or(Error::Invalid)?;
        if window_id == 0 || block_index >= self.window_size_blocks || write_end > BLOCK_SIZE {
            return Err(Error::Invalid);
        }
        if write_length == 0 {
            return Ok(());
        }
        let (slot, old_used) = {
            let mut state = self.state.lock().map_err(|_| Error::Io)?;
            let slot = self.allocate_slot(&mut state, window_id);
            (slot, state.block_used_len[slot][block_index])
        };
        if write_end > old_used {
            let zeros = vec![0u8; write_end - old_used];
            let offset = self.window_byte_offset(slot) + block_index * BLOCK_SIZE + old_used;
            if self.pgas_write(offset, &zeros) != zeros.len() {
                return Err(Error::Io);
            }
        }
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        state.block_used_len[slot][block_index] =
            state.block_used_len[slot][block_index].max(write_end);
        Ok(())
    }

    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8> {
        let slot = match self.slot_for(window_id) {
            None => return Vec::new(),
            Some(s) => s,
        };
        let used = {
            let state = self.state.lock().unwrap();
            state.block_used_len[slot]
                .get(block_index)
                .copied()
                .unwrap_or(0)
        };
        if offset >= used {
            return Vec::new();
        }
        let end = std::cmp::min(used, offset + length);
        let block_byte_offset = self.window_byte_offset(slot) + block_index * BLOCK_SIZE + offset;
        let n = end - offset;
        let mut out = vec![0u8; n];
        let got = self.pgas_read(block_byte_offset, &mut out);
        out.truncate(got);
        out
    }

    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize {
        if offset >= BLOCK_SIZE || block_index >= self.window_size_blocks {
            return 0;
        }
        let slot = {
            let mut state = self.state.lock().unwrap();
            self.allocate_slot(&mut state, window_id)
        };
        let length = std::cmp::min(data.len(), BLOCK_SIZE - offset);
        let block_byte_offset = self.window_byte_offset(slot) + block_index * BLOCK_SIZE + offset;
        let written = self.pgas_write(block_byte_offset, &data[..length]);
        if written > 0 {
            let mut state = self.state.lock().unwrap();
            let new_used = std::cmp::max(state.block_used_len[slot][block_index], offset + written);
            state.block_used_len[slot][block_index] = new_used;
        }
        written
    }

    fn truncate(&self, window_id: u64, new_size: usize) {
        if new_size == 0 {
            self.release(window_id);
            return;
        }
        let want_blocks = block_count_for(new_size);
        self.ensure_window(window_id, want_blocks);
        let slot = match self.slot_for(window_id) {
            Some(slot) => slot,
            None => return,
        };
        let full_blocks = new_size / BLOCK_SIZE;
        let tail = new_size % BLOCK_SIZE;
        let mut state = self.state.lock().unwrap();
        for idx in 0..self.window_size_blocks {
            state.block_used_len[slot][idx] = if idx < full_blocks {
                BLOCK_SIZE
            } else if idx == full_blocks {
                tail
            } else {
                0
            };
        }
    }

    fn release(&self, window_id: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(slot) = state.window_to_slot.remove(&window_id) {
            let slot = slot.1;
            state.slot_to_window[slot] = None;
            for b in 0..self.window_size_blocks {
                state.block_used_len[slot][b] = 0;
            }
        }
    }

    fn flush(&self, _window_id: u64) {
        let _ = self.submit(CXL_SHM_REQ_FENCE, 0, None, None);
    }

    fn device_offset(&self, window_id: u64, block_index: usize) -> u64 {
        match self.slot_for(window_id) {
            None => 0,
            Some(slot) => (self.window_byte_offset(slot) + block_index * BLOCK_SIZE) as u64,
        }
    }
}

impl Drop for CxlPgasBackend {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.map_ptr as *mut libc::c_void, self.map_len);
        }
    }
}

fn timestamp_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/* -------------------------------------------------------------------------- */
/* Helpers                                                                    */
/* -------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use super::*;

    fn functional_v7_intent(
        region_size: u64,
        pool_offset: u64,
        pool_size: u64,
        max_general_extents: usize,
        small_segments: u32,
        map_alignment: usize,
    ) -> CxlPoolOpenIntent {
        let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
            pool_size,
            max_general_extents,
            Some(small_segments),
            map_alignment,
        )
        .unwrap();
        CxlPoolOpenIntent::FormatProvisionedFresh(
            CxlFreshPoolAuthorization::functional_model_only(
                1,
                region_size,
                pool_offset,
                pool_size,
                &geometry,
            )
            .unwrap(),
        )
    }

    #[derive(Clone)]
    struct RecordingPersistProvider {
        calls: Arc<Mutex<Vec<RangePersistPurpose>>>,
        requests: Arc<Mutex<Vec<(RangePersistPurpose, u64, u64)>>>,
        fail_on: Option<RangePersistPurpose>,
    }

    impl RecordingPersistProvider {
        fn successful() -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                requests: Arc::new(Mutex::new(Vec::new())),
                fail_on: None,
            }
        }

        fn failing_on(purpose: RangePersistPurpose) -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                requests: Arc::new(Mutex::new(Vec::new())),
                fail_on: Some(purpose),
            }
        }

        fn take_calls(&self) -> Vec<RangePersistPurpose> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }

        fn take_requests(&self) -> Vec<(RangePersistPurpose, u64, u64)> {
            std::mem::take(&mut *self.requests.lock().unwrap())
        }
    }

    impl RangePersistProvider for RecordingPersistProvider {
        fn kind(&self) -> &'static str {
            "recording"
        }

        fn request_alignment(&self) -> u64 {
            CXL_EXTENT_PAGE_SIZE as u64
        }

        fn persist(
            &self,
            request: &RangePersistRequest,
            _mapping: MappedPersistRegion,
        ) -> Result<
            crate::range_persist::RangePersistReceipt,
            crate::range_persist::RangePersistError,
        > {
            self.calls.lock().unwrap().push(request.purpose);
            self.requests
                .lock()
                .unwrap()
                .push((request.purpose, request.offset, request.length));
            if self.fail_on == Some(request.purpose) {
                return Err(crate::range_persist::RangePersistError {
                    class: "injected-provider-failure",
                    raw_errno: Some(libc::EIO),
                    message: format!("failed {}", request.purpose.as_str()),
                });
            }
            Ok(crate::range_persist::RangePersistReceipt {
                request_id: request.request_id,
                device_identity: request.device_identity,
                requested_offset: request.offset,
                requested_length: request.length,
                effective_offset: request.offset,
                effective_length: request.length,
                purpose: request.purpose,
                mechanism: "recording-provider".to_owned(),
                raw_errno: 0,
                provider_evidence: serde_json::json!({}),
            })
        }
    }

    fn tempdir() -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "legofs-backend-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn mutate_extent_descriptor<F>(pool: &Path, slot: usize, repair_checksum: bool, mutate: F)
    where
        F: FnOnce(&mut [u8; CXL_EXTENT_DESCRIPTOR_BYTES]),
    {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(pool)
            .unwrap();
        let offset = (CXL_SUPERBLOCK_BYTES + slot * CXL_EXTENT_DESCRIPTOR_BYTES) as u64;
        file.seek(SeekFrom::Start(offset)).unwrap();
        let mut raw = [0u8; CXL_EXTENT_DESCRIPTOR_BYTES];
        file.read_exact(&mut raw).unwrap();
        mutate(&mut raw);
        if repair_checksum {
            let checksum = descriptor_checksum(&raw[..28]);
            raw[28..32].copy_from_slice(&checksum.to_le_bytes());
        }
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&raw).unwrap();
        file.sync_all().unwrap();
    }

    #[test]
    fn in_memory_roundtrip() {
        let b = InMemoryBackend::new();
        b.ensure_window(1, 1);
        let written = b.write(1, 0, 16, b"hello world!");
        assert_eq!(written, 12);
        let got = b.read(1, 0, 16, 12);
        assert_eq!(&got, b"hello world!");
    }

    #[test]
    fn mmap_persists_across_reopen() {
        let dir = tempdir();
        {
            let b = MmapFileBackend::new(&dir).unwrap();
            b.ensure_window(42, 1);
            let written = b.write(42, 0, 0, b"persistent");
            assert_eq!(written, 10);
            b.flush(42);
        }
        {
            let b = MmapFileBackend::new(&dir).unwrap();
            // Touch the same window id so the backend opens its file.
            b.ensure_window(42, 1);
            let got = b.read(42, 0, 0, 10);
            assert_eq!(&got, b"persistent");
            assert_eq!(b.block_len(42, 0), 10);
            assert_eq!(b.read(42, 0, 0, BLOCK_SIZE).len(), 10);
        }
    }

    #[test]
    fn cxl_pool_persists() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let window_size_blocks = 2;
        let max_windows = 4;
        let pool_size = 64 * 1024 * 1024u64;
        {
            let b = CxlDaxBackend::open(
                pool.to_str().unwrap(),
                pool_size,
                window_size_blocks,
                max_windows,
            )
            .unwrap();
            b.ensure_window(7, 1);
            assert_eq!(b.write(7, 0, 0, b"cxl-data"), 8);
            b.flush(7);
        }
        {
            let b = CxlDaxBackend::open(
                pool.to_str().unwrap(),
                pool_size,
                window_size_blocks,
                max_windows,
            )
            .unwrap();
            assert_eq!(b.read(7, 0, 0, 8), b"cxl-data");
        }
    }

    #[test]
    fn cxl_v2_geometry_reserves_one_descriptor_per_data_page() {
        let one_mib = CxlPoolGeometry::new(1, 1).unwrap();
        assert_eq!(one_mib.descriptor_count, 256);
        assert_eq!(one_mib.header_bytes, 12_288);
        assert_eq!(one_mib.data_bytes, 1_048_576);
        assert_eq!(one_mib.required_bytes, 1_060_864);

        let thirty_two_gib = CxlPoolGeometry::new(1, 32_768).unwrap();
        assert_eq!(thirty_two_gib.descriptor_count, 8_388_608);
        assert_eq!(thirty_two_gib.header_bytes, 268_439_552);
        assert_eq!(thirty_two_gib.data_bytes, 34_359_738_368);
        assert_eq!(thirty_two_gib.required_bytes, 34_628_177_920);
    }

    #[test]
    fn cxl_v2_geometry_rejects_zero_and_overflow() {
        assert!(CxlPoolGeometry::new(0, 1).is_err());
        assert!(CxlPoolGeometry::new(1, 0).is_err());
        assert!(CxlPoolGeometry::new(usize::MAX, 2).is_err());
    }

    #[test]
    fn cxl_v2_geometry_rejects_values_that_do_not_fit_descriptors() {
        let windows_for_too_many_pages = (u32::MAX as usize / 256) + 1;
        assert!(CxlPoolGeometry::new(1, windows_for_too_many_pages).is_err());
        assert!(CxlPoolGeometry::new(u32::MAX as usize + 1, 1).is_err());
    }

    #[test]
    fn cxl_v3_geometry_uses_exclusive_aligned_slots() {
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 32, alignment).unwrap();
        assert_eq!(geometry.layout_version, CXL_ALIGNED_LAYOUT_VERSION);
        assert_eq!(geometry.descriptor_count, 32);
        assert_eq!(geometry.header_bytes, alignment);
        assert_eq!(geometry.logical_block_size, BLOCK_SIZE);
        assert_eq!(geometry.slot_size, alignment);
        assert_eq!(geometry.logical_data_bytes, 32 * BLOCK_SIZE);
        assert_eq!(geometry.data_bytes, 32 * alignment);
        assert_eq!(geometry.required_bytes, 33 * alignment);
        assert!(CxlPoolGeometry::new_aligned(1, 1, alignment - 4096).is_err());
        assert!(CxlPoolGeometry::new_aligned(1, 1, 8193).is_err());
    }

    #[test]
    fn cxl_v5_geometry_adds_one_aligned_cacheline_per_extent() {
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_coherent_publication_aligned(1, 32, alignment).unwrap();
        assert_eq!(
            geometry.layout_version,
            CXL_COHERENT_PUBLICATION_LAYOUT_VERSION
        );
        assert_eq!(geometry.publication_descriptor_count, 32);
        assert_eq!(
            geometry.publication_descriptor_offset,
            CXL_SUPERBLOCK_BYTES + 32 * CXL_EXTENT_DESCRIPTOR_BYTES
        );
        assert!(geometry
            .publication_descriptor_offset
            .is_multiple_of(CXL_PUBLICATION_DESCRIPTOR_BYTES));
        assert_eq!(geometry.header_bytes, alignment);
        assert_eq!(geometry.required_bytes, 33 * alignment);
    }

    #[test]
    fn cxl_v6_geometry_keeps_logical_capacity_without_fixed_slots() {
        let alignment = 4 * 1024;
        let geometry =
            CxlPoolGeometry::new_variable_coherent_publication(1, 32, alignment).unwrap();
        assert_eq!(
            geometry.layout_version,
            CXL_VARIABLE_COHERENT_PUBLICATION_LAYOUT_VERSION
        );
        assert_eq!(geometry.descriptor_count, 32);
        assert_eq!(geometry.slot_size, 0);
        assert_eq!(geometry.logical_data_bytes, 32 * BLOCK_SIZE);
        assert_eq!(geometry.data_bytes, geometry.logical_data_bytes);
        assert_eq!(geometry.publication_descriptor_count, 32);
        assert!(geometry.header_bytes.is_multiple_of(alignment));
    }

    #[test]
    fn cxl_v6_pool_capacity_is_independent_of_extent_count() {
        let data_bytes = 2 * 1024 * 1024 * 1024usize;
        let max_extents = data_bytes / CXL_EXTENT_PAGE_SIZE;
        let header_bytes = align_up_checked(
            CXL_SUPERBLOCK_BYTES
                + max_extents * CXL_EXTENT_DESCRIPTOR_BYTES
                + max_extents * CXL_PUBLICATION_DESCRIPTOR_BYTES,
            4096,
        )
        .unwrap();
        let pool_size = header_bytes + data_bytes;
        let geometry = CxlPoolGeometry::new_variable_coherent_publication_for_pool(
            pool_size as u64,
            max_extents,
            4096,
        )
        .unwrap();
        assert_eq!(geometry.descriptor_count, max_extents);
        assert_eq!(geometry.data_bytes, data_bytes);
        assert_eq!(geometry.required_bytes, pool_size);
    }

    #[test]
    fn cxl_v7_geometry_separates_packed_cells_from_general_extents() {
        let pool_size = 256 * 1024 * 1024u64;
        let map_alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
            pool_size,
            4096,
            Some(32),
            map_alignment,
        )
        .unwrap();
        assert_eq!(
            geometry.layout_version,
            CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
        );
        assert_eq!(geometry.descriptor_count, 4096);
        assert_eq!(geometry.small_segment_count, 32);
        assert_eq!(geometry.small_segment_bytes, map_alignment);
        assert_eq!(geometry.small_cell_count, 32 * 512);
        assert_eq!(
            geometry.publication_descriptor_count,
            geometry.small_cell_count + geometry.descriptor_count
        );
        assert_eq!(geometry.small_area_offset, geometry.header_bytes);
        assert_eq!(geometry.small_area_bytes, 64 * 1024 * 1024);
        assert_eq!(
            geometry.general_data_offset,
            geometry.small_area_offset + geometry.small_area_bytes
        );
        assert_eq!(geometry.required_bytes, pool_size as usize);
        assert_eq!(
            geometry.general_data_offset + geometry.data_bytes,
            pool_size as usize
        );
        assert!(geometry
            .publication_descriptor_offset
            .checked_add(geometry.publication_descriptor_count * CXL_PUBLICATION_DESCRIPTOR_BYTES)
            .is_some_and(|end| end <= geometry.header_bytes));
    }

    #[test]
    fn cxl_v7_fresh_format_requires_exact_provisioning_authorization() {
        let dir = tempdir();
        let pool = dir.join("packed-v7-authorized.pool");
        let pool_size = 64 * 1024 * 1024u64;
        let map_alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
            pool_size,
            128,
            Some(4),
            map_alignment,
        )
        .unwrap();

        let existing_only = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            128,
            Some(4),
            map_alignment,
            CxlPoolOpenIntent::OpenExisting,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("zero header must not imply fresh provisioning");
        assert!(existing_only
            .to_string()
            .contains("fresh provisioning authorization"));

        let mut wrong =
            CxlFreshPoolAuthorization::functional_model_only(7, pool_size, 0, pool_size, &geometry)
                .unwrap();
        wrong.pool_size -= 4096;
        let wrong_error = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            128,
            Some(4),
            map_alignment,
            CxlPoolOpenIntent::FormatProvisionedFresh(wrong),
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("authorization for another range must be rejected");
        assert!(wrong_error
            .to_string()
            .contains("authorization does not match"));

        OpenOptions::new()
            .write(true)
            .open(&pool)
            .unwrap()
            .write_all_at(&[0xa5], 64)
            .unwrap();
        let torn =
            CxlFreshPoolAuthorization::functional_model_only(8, pool_size, 0, pool_size, &geometry)
                .unwrap();
        let torn_error = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            128,
            Some(4),
            map_alignment,
            CxlPoolOpenIntent::FormatProvisionedFresh(torn),
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("nonzero torn superblock must not be overwritten");
        assert!(torn_error
            .to_string()
            .contains("superblock is not fully zeroed"));
    }

    #[test]
    fn cxl_v7_fresh_start_work_does_not_scale_with_publication_capacity() {
        let dir = tempdir();
        let pool = dir.join("packed-v7-capacity-independent.pool");
        let pool_size = 6 * 1024 * 1024 * 1024u64;
        let map_alignment = 2 * 1024 * 1024;
        let max_general_extents = 32_760;
        let geometry = CxlPoolGeometry::new_packed_small_segments_for_pool(
            pool_size,
            max_general_extents,
            Some(2_048),
            map_alignment,
        )
        .unwrap();
        assert!(geometry.publication_descriptor_count > 1_000_000);
        let authorization =
            CxlFreshPoolAuthorization::functional_model_only(1, pool_size, 0, pool_size, &geometry)
                .unwrap();
        let backend = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            max_general_extents,
            Some(2_048),
            map_alignment,
            CxlPoolOpenIntent::FormatProvisionedFresh(authorization),
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();
        let startup = backend.startup_stats();
        assert_eq!(startup.fresh_format_scan_bytes, 0);
        assert_eq!(startup.publication_slots_reset, 0);
    }

    #[test]
    fn cxl_v7_open_reopen_and_small_mapping_do_not_allocate_general_extent() {
        let dir = tempdir();
        let pool = dir.join("packed-v7.pool");
        let pool_size = 64 * 1024 * 1024u64;
        let map_alignment = 2 * 1024 * 1024;
        let provider = RecordingPersistProvider::successful();
        let open = |intent| {
            CxlDaxBackend::open_packed_coherent_publication_at(
                pool.to_str().unwrap(),
                pool_size,
                0,
                pool_size,
                128,
                Some(4),
                map_alignment,
                intent,
                Arc::new(provider.clone()),
            )
            .unwrap()
        };

        {
            let backend = open(functional_v7_intent(
                pool_size,
                0,
                pool_size,
                128,
                4,
                map_alignment,
            ));
            assert_eq!(
                backend.layout_version(),
                CXL_PACKED_SMALL_SEGMENT_LAYOUT_VERSION
            );
            provider.take_calls();
            provider.take_requests();
            let reference = SmallCellRef {
                segment_id: 1,
                segment_generation: 7,
                cell_index: 9,
                cell_generation: 11,
            };
            let mapping = backend.packed_small_segment_mapping(reference).unwrap();
            assert_eq!(mapping.length, map_alignment as u64);
            assert_eq!(
                mapping.offset,
                (backend.geometry().small_area_offset + map_alignment) as u64
            );
            assert!(provider.take_calls().is_empty());

            backend.try_reserve_block(1, 0, 0, 4096).unwrap();
            let general = backend.direct_mapping(1, 0).unwrap();
            assert!(general.offset >= backend.geometry().general_data_offset as u64);
            assert!(mapping.offset + mapping.length <= general.offset);
        }
        let reopened = open(CxlPoolOpenIntent::OpenExisting);
        assert_eq!(reopened.geometry().small_segment_count, 4);
        drop(reopened);
        assert!(CxlDaxBackend::open_variable_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            1,
            128,
            map_alignment,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .is_err());
    }

    #[test]
    fn cxl_v7_adjacent_small_cells_share_one_payload_barrier() {
        let dir = tempdir();
        let pool = dir.join("packed-v7-persist.pool");
        let pool_size = 64 * 1024 * 1024u64;
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            128,
            Some(4),
            2 * 1024 * 1024,
            functional_v7_intent(pool_size, 0, pool_size, 128, 4, 2 * 1024 * 1024),
            Arc::new(provider.clone()),
        )
        .unwrap();
        provider.take_calls();
        provider.take_requests();
        let stats_before = backend.persist_stats();
        let reference = |cell_index| SmallCellRef {
            segment_id: 0,
            segment_generation: 1,
            cell_index,
            cell_generation: 1,
        };
        backend
            .persist_packed_small_ranges(&[
                BackendSmallRange {
                    reference: reference(0),
                    offset: 0,
                    length: 3901,
                },
                BackendSmallRange {
                    reference: reference(1),
                    offset: 0,
                    length: 3901,
                },
            ])
            .unwrap();
        assert_eq!(provider.take_calls(), vec![RangePersistPurpose::Payload]);
        let requests = provider.take_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].2, 2 * 4096);
        let stats = backend.persist_stats();
        assert_eq!(stats.payload_barriers - stats_before.payload_barriers, 1);
        assert_eq!(stats.allocator_barriers, stats_before.allocator_barriers);
    }

    #[test]
    fn cxl_v7_reopen_rejects_changed_durable_geometry() {
        let dir = tempdir();
        let pool = dir.join("packed-v7-corrupt.pool");
        let pool_size = 64 * 1024 * 1024u64;
        {
            CxlDaxBackend::open_packed_coherent_publication_at(
                pool.to_str().unwrap(),
                pool_size,
                0,
                pool_size,
                128,
                Some(4),
                2 * 1024 * 1024,
                functional_v7_intent(pool_size, 0, pool_size, 128, 4, 2 * 1024 * 1024),
                Arc::new(RecordingPersistProvider::successful()),
            )
            .unwrap();
        }
        OpenOptions::new()
            .write(true)
            .open(&pool)
            .unwrap()
            .write_at(&5u64.to_le_bytes(), CXL_SUPER_SMALL_SEGMENT_COUNT as u64)
            .unwrap();
        let error = CxlDaxBackend::open_packed_coherent_publication_at(
            pool.to_str().unwrap(),
            pool_size,
            0,
            pool_size,
            128,
            Some(4),
            2 * 1024 * 1024,
            CxlPoolOpenIntent::OpenExisting,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("changed durable geometry must fail closed");
        assert!(error.to_string().contains("geometry does not match"));
    }

    #[test]
    fn partitioned_cxl_backends_share_one_region_without_overlapping() {
        let dir = tempdir();
        let pool = dir.join("partitioned-pool.bin");
        let region_size = 16 * 1024 * 1024u64;
        let partition_size = region_size / 2;
        let open = |offset| {
            CxlDaxBackend::open_variable_coherent_publication_at(
                pool.to_str().unwrap(),
                region_size,
                offset,
                partition_size,
                1,
                32,
                4096,
                Arc::new(MsyncRangePersistProvider::new(None, 4096)),
            )
            .unwrap()
        };

        {
            let first = open(0);
            let second = open(partition_size);
            assert_eq!(first.device_size(), region_size);
            assert_eq!(second.device_size(), region_size);
            assert_eq!(first.pool_offset(), 0);
            assert_eq!(second.pool_offset(), partition_size);
            assert_eq!(first.pool_size(), partition_size);
            assert_eq!(second.pool_size(), partition_size);

            first.try_reserve_block(1, 0, 0, 4096).unwrap();
            second.try_reserve_block(1, 0, 0, 4096).unwrap();
            let first_mapping = first.direct_mapping(1, 0).unwrap();
            let second_mapping = second.direct_mapping(1, 0).unwrap();
            assert!(first_mapping.offset + first_mapping.length <= partition_size);
            assert!(second_mapping.offset >= partition_size);
            assert!(second_mapping.offset + second_mapping.length <= region_size);
            assert_eq!(first.write(1, 0, 0, b"server-zero"), 11);
            assert_eq!(second.write(1, 0, 0, b"server-one!"), 11);
            first.flush(1);
            second.flush(1);
        }

        let first = open(0);
        let second = open(partition_size);
        assert_eq!(first.read(1, 0, 0, 11), b"server-zero");
        assert_eq!(second.read(1, 0, 0, 11), b"server-one!");
    }

    #[test]
    fn cxl_v6_allocates_only_each_semantic_range_envelope() {
        let dir = tempdir();
        let pool = dir.join("pool-variable-ranges.bin");
        let geometry = CxlPoolGeometry::new_variable_coherent_publication(1, 3, 4096).unwrap();
        let backend = CxlDaxBackend::open_variable_coherent_publication(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            3,
            4096,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();

        for (extent_id, range_length) in [(1, 4_096), (2, 65_536), (3, BLOCK_SIZE)] {
            backend
                .try_reserve_block(extent_id, 0, 0, range_length)
                .unwrap();
            let mapping = backend.direct_mapping(extent_id, 0).unwrap();
            assert_eq!(mapping.length, range_length as u64);
            assert!(mapping.offset.is_multiple_of(4096));
        }
        assert_eq!(
            backend.space_usage().allocated_bytes,
            (4_096 + 65_536 + BLOCK_SIZE) as u64
        );
    }

    #[test]
    fn cxl_v6_materializes_reserved_ranges_without_temporary_payloads() {
        let dir = tempdir();
        let pool = dir.join("pool-direct-materialize.bin");
        let geometry = CxlPoolGeometry::new_variable_coherent_publication(1, 2, 4096).unwrap();
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_variable_coherent_publication(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            4096,
            Arc::new(provider.clone()),
        )
        .unwrap();
        backend
            .try_reserve_fresh_windows_batch(&[(1, 4096), (2, 4096)])
            .unwrap();
        provider.take_calls();
        assert_eq!(backend.write(1, 0, 64, b"source-data"), 11);
        assert_eq!(backend.write(2, 0, 0, &[0xa5; 32]), 32);

        backend.copy_range(1, 0, 64, 2, 0, 8, 11).unwrap();
        backend.zero_range(2, 0, 16, 3).unwrap();
        assert_eq!(&backend.read(2, 0, 0, 32)[8..19], b"source-d\0\0\0");
        assert!(matches!(
            backend.copy_range(1, 0, 4090, 2, 0, 0, 16),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            backend.zero_range(2, 0, 4095, 2),
            Err(Error::Invalid)
        ));
        assert!(provider.take_calls().is_empty());
    }

    #[test]
    fn cxl_v6_batches_owner_arena_allocation_into_one_metadata_barrier() {
        let dir = tempdir();
        let pool = dir.join("pool-owner-arena.bin");
        let geometry = CxlPoolGeometry::new_variable_coherent_publication(1, 8, 4096).unwrap();
        let provider = RecordingPersistProvider::successful();
        {
            let backend = CxlDaxBackend::open_variable_coherent_publication(
                pool.to_str().unwrap(),
                geometry.required_bytes as u64,
                1,
                8,
                4096,
                Arc::new(provider.clone()),
            )
            .unwrap();
            provider.take_calls();
            backend
                .try_reserve_fresh_windows_batch(&[(1, 4096), (2, 4096), (3, 4096), (4, 4096)])
                .unwrap();
            assert_eq!(
                provider.take_calls(),
                vec![RangePersistPurpose::AllocationMetadata]
            );
            assert_eq!(backend.space_usage().allocated_bytes, 4 * 4096);
            for extent_id in 1..=4 {
                assert_eq!(backend.read(extent_id, 0, 0, 4096), vec![0; 4096]);
                assert_eq!(backend.direct_mapping(extent_id, 0).unwrap().length, 4096);
                assert_eq!(backend.write(extent_id, 0, 0, &[extent_id as u8]), 1);
            }
            let backend_trait: &dyn BlockBackend = &backend;
            backend_trait
                .persist_ranges(&[
                    (1, 0, 0, 4096),
                    (2, 0, 0, 4096),
                    (3, 0, 0, 4096),
                    (4, 0, 0, 4096),
                ])
                .unwrap();
            assert_eq!(provider.take_calls(), vec![RangePersistPurpose::Payload]);
        }
        let reopened = CxlDaxBackend::open_variable_coherent_publication(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            8,
            4096,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();
        assert_eq!(reopened.live_window_ids(), vec![1, 2, 3, 4]);
    }

    #[test]
    fn cxl_v6_coalesces_page_padded_operation_sized_payloads() {
        let dir = tempdir();
        let pool = dir.join("pool-operation-sized-persist.bin");
        let geometry = CxlPoolGeometry::new_variable_coherent_publication(1, 8, 4096).unwrap();
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_variable_coherent_publication(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            8,
            4096,
            Arc::new(provider.clone()),
        )
        .unwrap();
        backend
            .try_reserve_fresh_windows_batch(&[(1, 47_008), (2, 47_008), (3, 47_008), (4, 47_008)])
            .unwrap();
        provider.take_calls();
        provider.take_requests();

        let backend_trait: &dyn BlockBackend = &backend;
        backend_trait
            .persist_ranges(&[
                (1, 0, 0, 47_008),
                (2, 0, 0, 47_008),
                (3, 0, 0, 47_008),
                (4, 0, 0, 47_008),
            ])
            .unwrap();

        assert_eq!(provider.take_calls(), vec![RangePersistPurpose::Payload]);
        let requests = provider.take_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, RangePersistPurpose::Payload);
        assert_eq!(requests[0].2, 4 * 12 * 4096);
    }

    #[test]
    fn cxl_v6_payload_persistence_uses_provider_not_mmap_alignment() {
        let dir = tempdir();
        let pool = dir.join("pool-persist-vs-map-alignment.bin");
        let map_alignment = 2 * 1024 * 1024;
        let geometry =
            CxlPoolGeometry::new_variable_coherent_publication(1, 2, map_alignment).unwrap();
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_variable_coherent_publication(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            map_alignment,
            Arc::new(provider.clone()),
        )
        .unwrap();
        backend
            .try_reserve_fresh_windows_batch(&[(1, 47_008)])
            .unwrap();
        provider.take_calls();
        provider.take_requests();

        let backend_trait: &dyn BlockBackend = &backend;
        let stats_before = backend_trait.persist_stats();
        backend_trait.persist_ranges(&[(1, 0, 0, 47_008)]).unwrap();

        let requests = provider.take_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, RangePersistPurpose::Payload);
        assert_eq!(requests[0].2, 12 * 4096);
        assert_ne!(requests[0].2, map_alignment as u64);
        let stats = backend_trait.persist_stats();
        assert_eq!(stats.barriers - stats_before.barriers, 1);
        assert_eq!(stats.payload_barriers - stats_before.payload_barriers, 1);
        assert_eq!(stats.payload_bytes - stats_before.payload_bytes, 12 * 4096);
        assert_eq!(stats.allocator_barriers, stats_before.allocator_barriers);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cxl_v5_publication_record_roundtrips_and_reset_recovers_odd_sequence() {
        use crate::fabric_mapping::{FabricMapAccess, FabricRegionMapping};

        let dir = tempdir();
        let pool = dir.join("coherent.pool");
        let geometry = CxlPoolGeometry::new_coherent_publication_aligned(1, 2, 4096).unwrap();
        let backend = CxlDaxBackend::open_coherent_publication_aligned(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            4096,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();
        backend.reserve_block(7, 0, 0, 64).unwrap();
        let publication = backend.lifecycle_publication_mapping(7).unwrap();
        let mapping = FabricRegionMapping::open_aligned(
            &pool,
            publication.mapping.offset,
            publication.mapping.length,
            FabricMapAccess::ReadOnly,
            4096,
        )
        .unwrap();
        let expected = LifecyclePublicationDescriptor {
            server_epoch: 3,
            file_id: 9,
            range_start: 4096,
            range_length: 64,
            published: true,
            extent_id: 7,
            extent_generation: 11,
            layout_epoch: 13,
        };
        backend.write_lifecycle_publication(expected).unwrap();
        assert_eq!(
            mapping
                .read_lifecycle_publication_descriptor(publication.descriptor_offset)
                .unwrap(),
            expected
        );

        let location = BackendReadLocation::Window {
            window_id: 7,
            block_index: 0,
        };
        let before = backend.persist_stats().barriers;
        {
            let _state = backend.state.lock().unwrap();
            assert!(backend.try_arm_read(location, expected).unwrap().is_none());
        }
        assert_eq!(
            mapping
                .read_lifecycle_publication_descriptor(publication.descriptor_offset)
                .unwrap(),
            expected
        );
        let next = LifecyclePublicationDescriptor {
            layout_epoch: 14,
            ..expected
        };
        let armed = backend.try_arm_read(location, next).unwrap().unwrap();
        assert_eq!(armed.data, backend.direct_mapping(7, 0).unwrap());
        assert_eq!(armed.publication, publication);
        assert_eq!(
            mapping
                .read_lifecycle_publication_descriptor(publication.descriptor_offset)
                .unwrap(),
            next
        );
        let invalid = LifecyclePublicationDescriptor {
            range_length: u32::MAX,
            ..next
        };
        assert!(backend.try_arm_read(location, invalid).is_err());
        assert_eq!(
            mapping
                .read_lifecycle_publication_descriptor(publication.descriptor_offset)
                .unwrap(),
            next
        );
        assert_eq!(backend.persist_stats().barriers, before);

        // Model a server dying after it marks the record writer-active.
        let sequence = unsafe {
            &*(backend
                .map_ptr
                .add(publication.descriptor_offset as usize)
                .cast::<AtomicU64>())
        };
        let current = sequence.load(Ordering::Acquire);
        sequence.store(current | 1, Ordering::Release);
        assert!(backend.try_arm_read(location, expected).unwrap().is_none());
        assert_eq!(sequence.load(Ordering::Acquire), current | 1);
        backend.reset_lifecycle_publications().unwrap();
        let reset = mapping
            .read_lifecycle_publication_descriptor(publication.descriptor_offset)
            .unwrap();
        assert!(!reset.published);
        assert_eq!(reset.extent_id, 0);
    }

    #[test]
    fn cxl_v3_mapping_error_identifies_device_and_geometry() {
        let error = CxlDaxBackend::open_aligned(
            "/dev/null",
            8 * 1024 * 1024,
            1,
            1,
            2 * 1024 * 1024,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("/dev/null must not be accepted as a CXL pool");
        let message = error.to_string();
        assert!(message.contains("map CXL pool /dev/null"), "{}", message);
        assert!(message.contains("length=8388608"), "{}", message);
        assert!(message.contains("alignment=2097152"), "{}", message);
    }

    #[test]
    fn cxl_v3_fresh_pool_checks_defined_metadata_not_alignment_padding() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        let dir = tempdir();
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 2, alignment).unwrap();
        let metadata_bytes =
            CXL_SUPERBLOCK_BYTES + geometry.descriptor_count * CXL_EXTENT_DESCRIPTOR_BYTES;

        let padding_pool = dir.join("pool-padding.bin");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&padding_pool)
                .unwrap();
            file.set_len(geometry.required_bytes as u64).unwrap();
            file.seek(SeekFrom::Start(metadata_bytes as u64)).unwrap();
            file.write_all(&[0xa5]).unwrap();
        }
        CxlDaxBackend::open_aligned(
            padding_pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();

        let metadata_pool = dir.join("pool-metadata.bin");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&metadata_pool)
                .unwrap();
            file.set_len(geometry.required_bytes as u64).unwrap();
            file.seek(SeekFrom::Start(CXL_SUPERBLOCK_BYTES as u64))
                .unwrap();
            file.write_all(&[0xa5]).unwrap();
        }
        let error = CxlDaxBackend::open_aligned(
            metadata_pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .expect("non-zero format metadata must be rejected");
        assert!(error.to_string().contains("metadata is not fully zeroed"));
    }

    #[test]
    fn cxl_v3_initializes_logical_bytes_without_touching_slot_padding() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        let dir = tempdir();
        let pool = dir.join("pool-logical-init.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 2, alignment).unwrap();
        let padding_offset = geometry.header_bytes + 4096;
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&pool)
                .unwrap();
            file.set_len(geometry.required_bytes as u64).unwrap();
            file.seek(SeekFrom::Start(geometry.header_bytes as u64))
                .unwrap();
            file.write_all(&[0xa5; 4]).unwrap();
            file.seek(SeekFrom::Start(padding_offset as u64)).unwrap();
            file.write_all(&[0x5a]).unwrap();
        }

        let backend = CxlDaxBackend::open_aligned(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .unwrap();
        backend.try_reserve_block(1, 0, 0, 4).unwrap();
        assert_eq!(backend.read(1, 0, 0, 4), [0; 4]);
        assert_eq!(unsafe { *backend.map_ptr.add(padding_offset) }, 0x5a);
    }

    #[test]
    fn cxl_v4_allocates_clean_extent_without_hot_path_zero_and_scrubs_before_free() {
        let dir = tempdir();
        let pool = dir.join("pool-clean-free.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_clean_aligned(1, 2, alignment).unwrap();
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_clean_aligned(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(provider.clone()),
        )
        .unwrap();
        assert_eq!(backend.layout_version(), CXL_CLEAN_ALIGNED_LAYOUT_VERSION);
        provider.take_calls();

        backend.try_reserve_block(1, 0, 0, 4096).unwrap();
        assert_eq!(backend.read(1, 0, 0, 4096), vec![0; 4096]);
        let allocation_calls = provider.take_calls();
        assert_eq!(
            allocation_calls,
            vec![RangePersistPurpose::AllocationMetadata]
        );
        assert_eq!(backend.write(1, 0, 0, &[0xa5; 4096]), 4096);
        assert!(provider.take_calls().is_empty());

        backend.release_checked(1).unwrap();
        assert_eq!(
            provider.take_calls(),
            vec![
                RangePersistPurpose::Sanitize,
                RangePersistPurpose::ReleaseMetadata,
            ]
        );
        backend.try_reserve_block(2, 0, 0, 4096).unwrap();
        assert_eq!(backend.read(2, 0, 0, 4096), vec![0; 4096]);
    }

    #[test]
    fn cxl_v3_direct_ranges_are_aligned_exclusive_and_reopenable() {
        let dir = tempdir();
        let pool = dir.join("pool-aligned.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 4, alignment).unwrap();
        let provider = RecordingPersistProvider::successful();
        {
            let backend = CxlDaxBackend::open_aligned(
                pool.to_str().unwrap(),
                geometry.required_bytes as u64,
                1,
                4,
                alignment,
                Arc::new(provider.clone()),
            )
            .unwrap();
            assert_eq!(backend.layout_version(), CXL_ALIGNED_LAYOUT_VERSION);
            assert_eq!(backend.map_alignment(), alignment as u64);
            assert_eq!(backend.slot_size(), alignment as u64);
            backend.try_reserve_block(1, 0, 0, 4).unwrap();
            backend.try_reserve_block(2, 0, 0, 4).unwrap();
            assert_eq!(backend.write(1, 0, 0, b"one!"), 4);
            backend.persist_range(1, 0, 0, 4).unwrap();

            let first = backend.direct_mapping(1, 0).unwrap();
            let second = backend.direct_mapping(2, 0).unwrap();
            assert_eq!(first.length, alignment as u64);
            assert_eq!(second.length, alignment as u64);
            assert!(first.offset.is_multiple_of(alignment as u64));
            assert!(second.offset.is_multiple_of(alignment as u64));
            assert!(first.offset + first.length <= second.offset);
        }
        {
            let backend = CxlDaxBackend::open_aligned(
                pool.to_str().unwrap(),
                geometry.required_bytes as u64,
                1,
                4,
                alignment,
                Arc::new(provider),
            )
            .unwrap();
            assert_eq!(backend.read(1, 0, 0, 4), b"one!");
            assert_eq!(
                backend.direct_mapping(1, 0).unwrap().length,
                alignment as u64
            );
        }
    }

    #[test]
    fn cxl_v3_persist_does_not_repeat_durable_allocation_metadata() {
        let dir = tempdir();
        let pool = dir.join("pool-persist-order.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 2, alignment).unwrap();
        let provider = RecordingPersistProvider::successful();
        let backend = CxlDaxBackend::open_aligned(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(provider.clone()),
        )
        .unwrap();
        backend.try_reserve_block(1, 0, 0, 4).unwrap();
        assert_eq!(backend.write(1, 0, 0, b"data"), 4);
        provider.take_calls();

        backend.persist_range(1, 0, 0, 4).unwrap();
        assert_eq!(provider.take_calls(), vec![RangePersistPurpose::Payload]);
    }

    #[test]
    fn cxl_v3_metadata_provider_failure_latches_the_backend() {
        let dir = tempdir();
        let pool = dir.join("pool-metadata-failure.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 2, alignment).unwrap();
        let provider =
            RecordingPersistProvider::failing_on(RangePersistPurpose::AllocationMetadata);
        let backend = CxlDaxBackend::open_aligned(
            pool.to_str().unwrap(),
            geometry.required_bytes as u64,
            1,
            2,
            alignment,
            Arc::new(provider.clone()),
        )
        .unwrap();
        assert!(matches!(
            backend.try_reserve_block(1, 0, 0, 4),
            Err(Error::Io)
        ));
        assert!(backend.is_failed());
        let call_count = provider.calls.lock().unwrap().len();
        assert!(matches!(
            backend.try_reserve_block(2, 0, 0, 4),
            Err(Error::Io)
        ));
        assert_eq!(provider.calls.lock().unwrap().len(), call_count);
    }

    #[test]
    fn cxl_v2_and_v3_layouts_are_never_reinterpreted() {
        let dir = tempdir();
        let v2_pool = dir.join("pool-v2.bin");
        let v2 = CxlPoolGeometry::new(1, 1).unwrap();
        drop(
            CxlDaxBackend::open(v2_pool.to_str().unwrap(), v2.required_bytes as u64, 1, 1).unwrap(),
        );
        let v3_attempt = CxlDaxBackend::open_aligned(
            v2_pool.to_str().unwrap(),
            8 * 1024 * 1024,
            1,
            1,
            2 * 1024 * 1024,
            Arc::new(RecordingPersistProvider::successful()),
        )
        .err()
        .unwrap();
        assert!(v3_attempt.to_string().contains("layout version mismatch"));

        let v3_pool = dir.join("pool-v3.bin");
        let v3 = CxlPoolGeometry::new_aligned(1, 1, 2 * 1024 * 1024).unwrap();
        drop(
            CxlDaxBackend::open_aligned(
                v3_pool.to_str().unwrap(),
                v3.required_bytes as u64,
                1,
                1,
                2 * 1024 * 1024,
                Arc::new(RecordingPersistProvider::successful()),
            )
            .unwrap(),
        );
        let v2_attempt =
            CxlDaxBackend::open(v3_pool.to_str().unwrap(), v3.required_bytes as u64, 1, 1)
                .err()
                .unwrap();
        assert!(v2_attempt.to_string().contains("layout version mismatch"));
    }

    #[test]
    fn cxl_v1_pool_is_rejected_without_reformatting() {
        let dir = tempdir();
        let pool = dir.join("pool-v1.bin");
        let pool_size = 2 * 1024 * 1024u64;
        let mut prefix = [0u8; 24];
        prefix[0..4].copy_from_slice(&CXL_MAGIC.to_le_bytes());
        prefix[4..8].copy_from_slice(&1u32.to_le_bytes());
        prefix[8..12].copy_from_slice(&1u32.to_le_bytes());
        prefix[12..16].copy_from_slice(&1u32.to_le_bytes());
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&pool)
                .unwrap();
            file.set_len(pool_size).unwrap();
            file.write_all(&prefix).unwrap();
        }

        let error = CxlDaxBackend::open(pool.to_str().unwrap(), pool_size, 1, 1)
            .err()
            .expect("v1 pool must be rejected");
        assert!(error.to_string().contains("version 1"));
        assert_eq!(&std::fs::read(&pool).unwrap()[..24], &prefix);
    }

    #[test]
    fn cxl_v1_rejection_does_not_grow_the_old_pool() {
        let dir = tempdir();
        let pool = dir.join("pool-v1-short.bin");
        let old_pool_size = (4_096 + BLOCK_SIZE) as u64;
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let mut prefix = [0u8; 24];
        prefix[0..4].copy_from_slice(&CXL_MAGIC.to_le_bytes());
        prefix[4..8].copy_from_slice(&1u32.to_le_bytes());
        prefix[8..12].copy_from_slice(&1u32.to_le_bytes());
        prefix[12..16].copy_from_slice(&1u32.to_le_bytes());
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&pool)
                .unwrap();
            file.set_len(old_pool_size).unwrap();
            file.write_all(&prefix).unwrap();
        }

        assert!(
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1,)
                .is_err()
        );
        assert_eq!(std::fs::metadata(&pool).unwrap().len(), old_pool_size);
    }

    #[test]
    fn cxl_v2_packs_256_small_blocks_into_one_mib() {
        let dir = tempdir();
        let pool = dir.join("pool-small-blocks.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        let mut offsets = std::collections::BTreeSet::new();
        for window_id in 1..=256 {
            backend.try_reserve_block(window_id, 0, 0, 3_901).unwrap();
            offsets.insert(backend.device_offset(window_id, 0));
        }
        let usage = backend.space_usage();
        assert_eq!(offsets.len(), 256);
        assert_eq!(usage.data_capacity_bytes, BLOCK_SIZE as u64);
        assert_eq!(usage.allocated_bytes, BLOCK_SIZE as u64);
        assert_eq!(usage.logical_used_bytes, 256 * 3_901);
        assert_eq!(usage.allocation_count, 256);
        assert!(matches!(
            backend.try_reserve_block(257, 0, 0, 3_901),
            Err(crate::error::Error::NoSpace)
        ));
    }

    #[test]
    fn cxl_v2_direct_mapping_is_the_exact_extent_and_persist_is_fallible() {
        let dir = tempdir();
        let pool = dir.join("pool-direct-range.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
        backend.try_reserve_block(2, 0, 0, 4_097).unwrap();
        let first = backend.direct_mapping(1, 0).unwrap();
        let second = backend.direct_mapping(2, 0).unwrap();
        assert_eq!(first.offset, backend.device_offset(1, 0));
        assert_eq!(first.length, CXL_EXTENT_PAGE_SIZE as u64);
        assert_eq!(second.length, (2 * CXL_EXTENT_PAGE_SIZE) as u64);
        assert!(
            first.offset + first.length <= second.offset
                || second.offset + second.length <= first.offset
        );
        assert!(first.offset + first.length <= backend.device_size());
        assert!(backend.direct_mapping(3, 0).is_none());

        backend.persist_range(1, 0, 0, 3_901).unwrap();
        assert!(matches!(
            backend.persist_range(1, 0, 3_900, 2),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            backend.persist_range(1, 0, 0, 0),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn cxl_v2_release_reuses_the_freed_extent() {
        let dir = tempdir();
        let pool = dir.join("pool-reuse.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
        let released_offset = backend.device_offset(1, 0);
        backend.release(1);
        backend.try_reserve_block(2, 0, 0, 3_901).unwrap();

        assert_eq!(backend.device_offset(2, 0), released_offset);
        assert_eq!(backend.space_usage().allocated_bytes, 4_096);
    }

    #[test]
    fn cxl_v2_reused_extent_does_not_expose_deleted_bytes() {
        let dir = tempdir();
        let pool = dir.join("pool-reuse-zero.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        let deleted_payload = vec![0xa5; 4_096];
        assert_eq!(
            backend.write(1, 0, 0, &deleted_payload),
            deleted_payload.len()
        );
        backend.release(1);

        backend.try_reserve_block(2, 0, 0, 4_096).unwrap();
        assert_eq!(backend.read(2, 0, 0, 4_096), vec![0; 4_096]);
    }

    #[test]
    fn cxl_v2_superblock_tracks_allocated_pages_and_live_extents() {
        let dir = tempdir();
        let pool = dir.join("pool-counters.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
        backend.try_reserve_block(2, 0, 0, 3_901).unwrap();
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_ALLOCATED_PAGES) }, 2);
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_LIVE_EXTENTS) }, 2);

        backend.try_reserve_block(1, 0, 4_096, 4_096).unwrap();
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_ALLOCATED_PAGES) }, 3);
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_LIVE_EXTENTS) }, 2);

        backend.release(2);
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_ALLOCATED_PAGES) }, 2);
        assert_eq!(unsafe { backend.read_u64(CXL_SUPER_LIVE_EXTENTS) }, 1);
    }

    #[test]
    fn cxl_v2_growth_preserves_existing_bytes() {
        let dir = tempdir();
        let pool = dir.join("pool-growth.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
        assert_eq!(backend.write(1, 0, 0, b"persistent-prefix"), 17);
        backend.try_reserve_block(1, 0, 65_533, 3).unwrap();

        assert_eq!(backend.read(1, 0, 0, 17), b"persistent-prefix");
        let usage = backend.space_usage();
        assert_eq!(usage.allocated_bytes, 65_536);
        assert_eq!(usage.logical_used_bytes, 65_536);
    }

    #[test]
    fn cxl_v2_truncate_shrink_reclaims_pages() {
        let dir = tempdir();
        let pool = dir.join("pool-truncate.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap();

        backend.try_reserve_block(1, 0, 0, BLOCK_SIZE).unwrap();
        assert_eq!(backend.write(1, 0, 0, b"keep-me"), 7);
        backend.try_truncate(1, 3_901).unwrap();

        assert_eq!(backend.read(1, 0, 0, 7), b"keep-me");
        let usage = backend.space_usage();
        assert_eq!(usage.allocated_bytes, 4_096);
        assert_eq!(usage.logical_used_bytes, 3_901);
    }

    #[test]
    fn cxl_v2_reopens_small_extent_layout() {
        let dir = tempdir();
        let pool = dir.join("pool-reopen-v2.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.try_reserve_block(9, 0, 0, 3_901).unwrap();
            assert_eq!(backend.write(9, 0, 0, b"reopen-v2"), 9);
            backend.flush(9);
        }
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            assert_eq!(backend.read(9, 0, 0, 9), b"reopen-v2");
            assert_eq!(backend.space_usage().allocated_bytes, 4_096);
        }
    }

    #[test]
    fn cxl_v2_rejects_descriptor_checksum_corruption() {
        let dir = tempdir();
        let pool = dir.join("pool-checksum.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
            backend.flush(1);
        }
        mutate_extent_descriptor(&pool, 0, false, |raw| raw[12] ^= 1);

        let error =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .err()
                .unwrap();
        assert!(error.to_string().contains("checksum mismatch"));
    }

    #[test]
    fn cxl_v2_rejects_out_of_bounds_extent() {
        let dir = tempdir();
        let pool = dir.join("pool-bounds.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
            backend.flush(1);
        }
        mutate_extent_descriptor(&pool, 0, true, |raw| {
            raw[16..20].copy_from_slice(&256u32.to_le_bytes());
        });

        let error =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .err()
                .unwrap();
        assert!(error.to_string().contains("invalid CXL extent descriptor"));
    }

    #[test]
    fn cxl_v2_rejects_overlapping_extents() {
        let dir = tempdir();
        let pool = dir.join("pool-overlap.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
            backend.try_reserve_block(2, 0, 0, 3_901).unwrap();
            backend.flush(1);
            backend.flush(2);
        }
        mutate_extent_descriptor(&pool, 1, true, |raw| {
            raw[16..20].copy_from_slice(&0u32.to_le_bytes());
        });

        let error =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .err()
                .unwrap();
        assert!(error.to_string().contains("overlapping CXL extent"));
    }

    #[test]
    fn cxl_v2_rejects_duplicate_window_block_keys() {
        let dir = tempdir();
        let pool = dir.join("pool-duplicate.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.try_reserve_block(1, 0, 0, 3_901).unwrap();
            backend.try_reserve_block(2, 0, 0, 3_901).unwrap();
            backend.flush(1);
            backend.flush(2);
        }
        mutate_extent_descriptor(&pool, 1, true, |raw| {
            raw[0..8].copy_from_slice(&1u64.to_le_bytes());
            raw[8..12].copy_from_slice(&0u32.to_le_bytes());
        });

        let error =
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .err()
                .unwrap();
        assert!(error.to_string().contains("duplicate CXL extent"));
    }

    #[test]
    fn cxl_pgas_protocol_layout_matches_cxlmemsim() {
        assert_eq!(CXL_SHM_HEADER_BYTES, 256);
        assert_eq!(std::mem::size_of::<CxlShmSlot>(), CXL_SHM_SLOT_BYTES);
    }
}

/// Round size up to the next BLOCK_SIZE multiple, returning block count.
pub fn block_count_for(size: usize) -> usize {
    if size == 0 {
        0
    } else {
        (size - 1) / BLOCK_SIZE + 1
    }
}

/// Fsync helper used by the WAL.
pub fn fsync_file(file: &File) -> std::io::Result<()> {
    let rc = unsafe { libc::fsync(file.as_raw_fd()) };
    if rc != 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AtomicWriteFailPoint {
    BeforeTempFsync,
    BeforeRename,
    BeforeParentFsync,
}

/// Atomic write to a file, fsync the new contents, rename it into place, and
/// fsync the containing directory so the name replacement itself is durable.
pub fn atomic_write<P: AsRef<Path>>(path: P, bytes: &[u8]) -> std::io::Result<()> {
    atomic_write_with_failpoint(path, bytes, None)
}

pub fn atomic_write_with_failpoint<P: AsRef<Path>>(
    path: P,
    bytes: &[u8],
    failpoint: Option<AtomicWriteFailPoint>,
) -> std::io::Result<()> {
    let path = path.as_ref();
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "atomic path has no file name",
        )
    })?;
    static TEMP_SEQUENCE: AtomicU32 = AtomicU32::new(0);
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(
        ".{}.tmp-{}-{}",
        file_name.to_string_lossy(),
        std::process::id(),
        sequence
    ));
    let result = (|| {
        let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        f.write_all(bytes)?;
        if failpoint == Some(AtomicWriteFailPoint::BeforeTempFsync) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "injected failure before temp fsync",
            ));
        }
        fsync_file(&f)?;
        drop(f);
        if failpoint == Some(AtomicWriteFailPoint::BeforeRename) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "injected failure before rename",
            ));
        }
        std::fs::rename(&tmp, path)?;
        if failpoint == Some(AtomicWriteFailPoint::BeforeParentFsync) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "injected failure before parent fsync",
            ));
        }
        let directory = File::open(parent)?;
        fsync_file(&directory)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

#[cfg(test)]
mod atomic_write_contract_tests {
    use super::*;

    #[test]
    fn atomic_replace_fsyncs_parent_directory() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "legofs-atomic-write-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.bin");
        atomic_write(&path, b"old").unwrap();

        let error = atomic_write_with_failpoint(
            &path,
            b"new",
            Some(AtomicWriteFailPoint::BeforeParentFsync),
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        atomic_write(&path, b"durable").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"durable");
    }
}
