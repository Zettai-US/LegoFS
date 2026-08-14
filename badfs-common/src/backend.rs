//! Server-side block storage backends.
//!
//! Three implementations live behind one trait so the server picks at startup
//! between an in-memory model (the original behaviour), a memory-mapped file
//! pool (durable), or a real CXL/DAX memory device whose exact ranges can be
//! exposed through the server-authoritative lifecycle protocol.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::convert::{TryFrom, TryInto};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;

use crate::data::data::BLOCK_SIZE;
use crate::error::Error;
use crate::extent_allocator::{ExtentAllocError, ExtentAllocator};
use crate::fabric::{FabricBlockHandle, FabricKind};
use crate::range_persist::{
    MappedPersistRegion, MsyncRangePersistProvider, RangePersistDeviceIdentity,
    RangePersistProvider, RangePersistPurpose, RangePersistRequest,
};

pub const CXL_EXTENT_PAGE_SIZE: usize = 4096;
pub const CXL_EXTENT_DESCRIPTOR_BYTES: usize = 32;
const CXL_SUPERBLOCK_BYTES: usize = 4096;
const CXL_PACKED_LAYOUT_VERSION: u32 = 2;
const CXL_ALIGNED_LAYOUT_VERSION: u32 = 3;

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
        if map_alignment < CXL_EXTENT_PAGE_SIZE
            || !map_alignment.is_power_of_two()
            || !map_alignment.is_multiple_of(CXL_EXTENT_PAGE_SIZE)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL map alignment must be a power-of-two multiple of 4 KiB",
            ));
        }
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
        let slot_size = align_up_checked(BLOCK_SIZE, map_alignment)?;
        let data_bytes = descriptor_count.checked_mul(slot_size).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned physical capacity overflows usize",
            )
        })?;
        let descriptor_bytes = descriptor_count
            .checked_mul(CXL_EXTENT_DESCRIPTOR_BYTES)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL aligned descriptor table overflows usize",
                )
            })?;
        let header_raw = CXL_SUPERBLOCK_BYTES
            .checked_add(descriptor_bytes)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL aligned header overflows usize",
                )
            })?;
        let header_bytes = align_up_checked(header_raw, map_alignment)?;
        let required_bytes = header_bytes.checked_add(data_bytes).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL aligned pool size overflows usize",
            )
        })?;
        Ok(Self {
            layout_version: CXL_ALIGNED_LAYOUT_VERSION,
            descriptor_count,
            header_bytes,
            data_bytes,
            logical_data_bytes,
            required_bytes,
            map_alignment,
            logical_block_size: BLOCK_SIZE,
            slot_size,
        })
    }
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
    fn allocated_bytes(&self) -> u64 {
        0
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
    /// Lifecycle direct writes use this to prepare a server-owned candidate
    /// before granting the client a bounded mapping.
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
    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8>;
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
    /// Return the exact physical pages backing one block when this backend can
    /// safely support a bounded direct-final mapping.
    fn direct_mapping(&self, _window_id: u64, _block_index: usize) -> Option<BackendDirectMapping> {
        None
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
    map_len: usize,
    window_size_blocks: usize,
    max_windows: usize,
    geometry: CxlPoolGeometry,
    persist_provider: Arc<dyn RangePersistProvider>,
    next_persist_request_id: AtomicU64,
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
            window_size_blocks,
            max_windows,
            geometry,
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
            window_size_blocks,
            max_windows,
            geometry,
            persist_provider,
        )
    }

    fn open_with_geometry(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
        geometry: CxlPoolGeometry,
        persist_provider: Arc<dyn RangePersistProvider>,
    ) -> std::io::Result<Self> {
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
            if file.read_at(&mut prefix, 0)? != prefix.len() {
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
        if pool_size > 0 && metadata.file_type().is_file() && original_len == 0 {
            file.set_len(pool_size)?;
        }
        let len = if metadata.file_type().is_file() {
            file.metadata()?.len() as usize
        } else if pool_size > 0 {
            pool_size as usize
        } else {
            original_len as usize
        };

        let required_len = geometry.required_bytes;
        if len < required_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "CXL pool too small: {} bytes, need at least {} bytes for {} windows of {} blocks",
                    len, required_len, max_windows, window_size_blocks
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
            window_size_blocks,
            max_windows,
            geometry,
            persist_provider,
            next_persist_request_id: AtomicU64::new(1),
            failed: AtomicBool::new(false),
            state: Mutex::new(CxlState {
                allocator,
                windows: HashMap::new(),
                free_descriptor_slots: Vec::new(),
                next_descriptor_slot: 0,
            }),
        };

        let initialized = backend.load_or_init_header()?;
        if initialized {
            backend
                .persist_bytes(
                    0,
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
        std::ptr::copy_nonoverlapping(self.map_ptr.add(off), raw.as_mut_ptr(), raw.len());
        u32::from_le_bytes(raw)
    }

    unsafe fn write_u32(&self, off: usize, v: u32) {
        let raw = v.to_le_bytes();
        std::ptr::copy_nonoverlapping(raw.as_ptr(), self.map_ptr.add(off), raw.len());
    }

    unsafe fn read_u64(&self, off: usize) -> u64 {
        let mut raw = [0u8; 8];
        std::ptr::copy_nonoverlapping(self.map_ptr.add(off), raw.as_mut_ptr(), raw.len());
        u64::from_le_bytes(raw)
    }

    unsafe fn write_u64(&self, off: usize, v: u64) {
        let raw = v.to_le_bytes();
        std::ptr::copy_nonoverlapping(raw.as_ptr(), self.map_ptr.add(off), raw.len());
    }

    fn load_or_init_header(&self) -> std::io::Result<bool> {
        let magic = unsafe { self.read_u32(0) };
        let version = unsafe { self.read_u32(4) };
        if magic == 0 && version == 0 {
            if self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION {
                // Only the superblock and descriptor table are format-owned
                // metadata.  The rest of header_bytes is alignment padding;
                // reading it is unnecessary and can be very expensive on a
                // device whose mappings are serviced a cacheline at a time.
                let metadata_bytes = CXL_SUPERBLOCK_BYTES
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
                let metadata = unsafe { std::slice::from_raw_parts(self.map_ptr, metadata_bytes) };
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
                if self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION {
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
                }
            }
            return Ok(true);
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
        if saved_page_size != CXL_EXTENT_PAGE_SIZE
            || saved_descriptor_size != CXL_EXTENT_DESCRIPTOR_BYTES
            || saved_descriptor_count != self.geometry.descriptor_count
            || saved_header_bytes != self.geometry.header_bytes
            || saved_data_bytes != self.geometry.data_bytes
            || (self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION
                && (saved_map_alignment != self.geometry.map_alignment
                    || saved_logical_block_size != self.geometry.logical_block_size
                    || saved_slot_size != self.geometry.slot_size
                    || saved_logical_data_bytes != self.geometry.logical_data_bytes))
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
        let expected_page_count = if self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION {
            self.geometry.slot_size / CXL_EXTENT_PAGE_SIZE
        } else {
            pages_for_bytes(used_len)
        };
        if window_id == 0
            || block_index >= self.window_size_blocks
            || used_len == 0
            || used_len > BLOCK_SIZE
            || page_count != expected_page_count
            || (self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION
                && !start_page.is_multiple_of(expected_page_count))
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
        CXL_SUPERBLOCK_BYTES + slot * CXL_EXTENT_DESCRIPTOR_BYTES
    }

    fn data_page_offset(&self, start_page: usize) -> usize {
        self.geometry.header_bytes + start_page * CXL_EXTENT_PAGE_SIZE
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
        let request = RangePersistRequest {
            request_id: self.next_persist_request_id.fetch_add(1, Ordering::Relaxed),
            device_path: PathBuf::from(&self.device_path),
            device_identity: self.device_identity,
            offset: offset as u64,
            length: length as u64,
            region_length: self.map_len as u64,
            purpose,
        };
        let result = self.persist_provider.persist(
            &request,
            MappedPersistRegion {
                base: self.map_ptr,
                length: self.map_len as u64,
            },
        );
        match result {
            Ok(_) => Ok(()),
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
        if self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION {
            self.geometry.slot_size / CXL_EXTENT_PAGE_SIZE
        } else {
            pages_for_bytes(used_len)
        }
    }

    pub fn layout_version(&self) -> u32 {
        self.geometry.layout_version
    }

    pub fn geometry(&self) -> CxlPoolGeometry {
        self.geometry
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
                    .allocate(target_pages)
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
                .allocate(target_pages)
                .map_err(map_extent_allocation_error)?;
            if self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION
                && !start_page.is_multiple_of(target_pages)
            {
                let _ = state.allocator.release(start_page, target_pages);
                return Err(Error::Io);
            }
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

        if newly_allocated && self.geometry.layout_version == CXL_ALIGNED_LAYOUT_VERSION {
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
        self.persist_bytes(
            self.descriptor_offset(extent.descriptor_slot),
            CXL_EXTENT_DESCRIPTOR_BYTES,
            RangePersistPurpose::ExtentDescriptor,
            true,
        )?;
        self.persist_bytes(
            0,
            CXL_SUPERBLOCK_BYTES,
            RangePersistPurpose::AllocationMetadata,
            true,
        )?;
        Ok(())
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
        self.persist_bytes(
            self.descriptor_offset(extent.descriptor_slot),
            CXL_EXTENT_DESCRIPTOR_BYTES,
            RangePersistPurpose::ExtentDescriptor,
            true,
        )?;
        self.persist_bytes(
            0,
            CXL_SUPERBLOCK_BYTES,
            RangePersistPurpose::ReleaseMetadata,
            true,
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
        self.persist_bytes(
            self.descriptor_offset(extent.descriptor_slot),
            CXL_EXTENT_DESCRIPTOR_BYTES,
            RangePersistPurpose::ExtentDescriptor,
            true,
        )?;
        self.persist_bytes(
            0,
            CXL_SUPERBLOCK_BYTES,
            RangePersistPurpose::ReleaseMetadata,
            true,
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

    fn allocated_bytes(&self) -> u64 {
        self.space_usage().allocated_bytes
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
        if let Some(blocks) = state.windows.remove(&window_id) {
            for extent in &blocks {
                state
                    .allocator
                    .release(extent.start_page, extent.page_count)
                    .map_err(|_| Error::Io)?;
                self.clear_descriptor(extent.descriptor_slot);
                state.free_descriptor_slots.push(extent.descriptor_slot);
            }
            self.persist_usage_counters(&state);
            for extent in &blocks {
                self.persist_bytes(
                    self.descriptor_offset(extent.descriptor_slot),
                    CXL_EXTENT_DESCRIPTOR_BYTES,
                    RangePersistPurpose::ExtentDescriptor,
                    true,
                )?;
            }
            self.persist_bytes(
                0,
                CXL_SUPERBLOCK_BYTES,
                RangePersistPurpose::ReleaseMetadata,
                true,
            )?;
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

        // Preserve data-before-descriptor/superblock ordering and surface all
        // provider failures to the lifecycle persist gate.
        self.persist_bytes(
            self.data_page_offset(extent.start_page) + offset,
            length,
            RangePersistPurpose::Payload,
            false,
        )?;
        self.persist_bytes(
            self.descriptor_offset(extent.descriptor_slot),
            CXL_EXTENT_DESCRIPTOR_BYTES,
            RangePersistPurpose::ExtentDescriptor,
            true,
        )?;
        self.persist_bytes(
            0,
            CXL_SUPERBLOCK_BYTES,
            RangePersistPurpose::AllocationMetadata,
            true,
        )?;
        Ok(())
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
/// `cxlmemsim_server --comm-mode pgas-shm`; each BadFS block read/write is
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

    #[derive(Clone)]
    struct RecordingPersistProvider {
        calls: Arc<Mutex<Vec<RangePersistPurpose>>>,
        fail_on: Option<RangePersistPurpose>,
    }

    impl RecordingPersistProvider {
        fn successful() -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                fail_on: None,
            }
        }

        fn failing_on(purpose: RangePersistPurpose) -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                fail_on: Some(purpose),
            }
        }

        fn take_calls(&self) -> Vec<RangePersistPurpose> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }
    }

    impl RangePersistProvider for RecordingPersistProvider {
        fn kind(&self) -> &'static str {
            "recording"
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
            "badfs-backend-test-{}-{}",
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
    fn cxl_v3_persist_orders_payload_before_descriptor_and_allocation_metadata() {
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
        assert_eq!(
            provider.take_calls(),
            vec![
                RangePersistPurpose::Payload,
                RangePersistPurpose::ExtentDescriptor,
                RangePersistPurpose::AllocationMetadata,
            ]
        );
    }

    #[test]
    fn cxl_v3_metadata_provider_failure_latches_the_backend() {
        let dir = tempdir();
        let pool = dir.join("pool-metadata-failure.bin");
        let alignment = 2 * 1024 * 1024;
        let geometry = CxlPoolGeometry::new_aligned(1, 2, alignment).unwrap();
        let provider = RecordingPersistProvider::failing_on(RangePersistPurpose::ExtentDescriptor);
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
            "badfs-atomic-write-{}-{}",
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
