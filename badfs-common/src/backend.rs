//! Server-side block storage backends.
//!
//! Three implementations live behind one trait so the server picks at startup
//! between an in-memory model (the original behaviour), a memory-mapped file
//! pool (durable), or a real CXL/DAX memory device (one-sided when the client
//! maps the same device).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::cell::UnsafeCell;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;

use crate::data::data::BLOCK_SIZE;
use crate::fabric::{FabricBlockHandle, FabricKind};

/// Snapshot of a window's location in a fabric pool. Recorded so a client that
/// has mapped the same fabric device can talk to it directly.
pub trait BlockBackend: Send + Sync {
    /// Optional fabric device path. Returned to clients on `connect_fabric`.
    fn device_path(&self) -> Option<&str> {
        None
    }
    fn device_size(&self) -> u64 {
        0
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
    /// Reserve `used` bytes at the start of a block. Clients that bypass
    /// `write()` (e.g. one-sided CXL writes) call this so subsequent reads
    /// can see the correct block length without a server round-trip per byte.
    fn set_block_used(&self, window_id: u64, block_index: usize, used: usize);
    fn read(&self, window_id: u64, block_index: usize, offset: usize, length: usize) -> Vec<u8>;
    fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize;
    fn truncate(&self, window_id: u64, new_size: usize);
    fn release(&self, window_id: u64);
    /// Force durability (msync, fsync, or no-op).
    fn flush(&self, window_id: u64);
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

    fn open_or_create(&self, window_id: u64, blocks: usize) -> std::io::Result<MmapWindow> {
        let path = self.window_path(window_id);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;
        let want_len = (blocks.max(1) * BLOCK_SIZE) as u64;
        let existing = file.metadata()?.len();
        if existing < want_len {
            file.set_len(want_len)?;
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
        let used_block_count = (existing as usize) / BLOCK_SIZE;
        let mut block_used_len = vec![0usize; blocks.max(used_block_count)];
        for i in 0..used_block_count.min(block_used_len.len()) {
            block_used_len[i] = BLOCK_SIZE;
        }
        Ok(MmapWindow {
            file,
            map_ptr: ptr as *mut u8,
            map_len,
            used_block_count: used_block_count.max(blocks),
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
        let mut window = window.lock().unwrap();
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
    }

    fn release(&self, window_id: u64) {
        if let Some((_, w)) = self.windows.remove(&window_id) {
            let w = w.into_inner().unwrap();
            unsafe {
                libc::munmap(w.map_ptr as *mut libc::c_void, w.map_len);
            }
            let _ = std::fs::remove_file(self.window_path(window_id));
        }
    }

    fn flush(&self, window_id: u64) {
        if let Some(w) = self.windows.get(&window_id) {
            let w = w.lock().unwrap();
            unsafe {
                libc::msync(w.map_ptr as *mut libc::c_void, w.map_len, libc::MS_SYNC);
            }
        }
    }

    fn device_offset(&self, _window_id: u64, _block_index: usize) -> u64 {
        0
    }
}

/* -------------------------------------------------------------------------- */
/* CXL / DAX device pool                                                      */
/* -------------------------------------------------------------------------- */

/// One contiguous CXL pool, partitioned into fixed-size windows.
///
/// The first `HEADER_BYTES` of the pool hold a directory describing live
/// windows so the layout survives restarts.
///
/// Layout:
///
/// ```text
/// 0           : u32 magic (0xBADF5CX1)
/// 4           : u32 version
/// 8           : u32 window_size_blocks
/// 12          : u32 max_windows
/// 16          : u32 next_window_id
/// 20          : u32 used_windows
/// 24...       : repeated WindowDirEntry { id:u32, block_used_len[window_size_blocks]:u32 }
/// HEADER_BYTES: window 0
/// ...
/// ```
pub struct CxlDaxBackend {
    device_path: String,
    map_ptr: *mut u8,
    map_len: usize,
    window_size_blocks: usize,
    max_windows: usize,
    header_bytes: usize,
    state: Mutex<CxlState>,
    next_window_id: AtomicU64,
}

struct CxlState {
    /// `slot[i] = Some(window_id)` when slot i is in use.
    slot_to_window: Vec<Option<u64>>,
    window_to_slot: DashMap<u64, usize>,
    block_used_len: Vec<Vec<usize>>,
}

const CXL_MAGIC: u32 = 0xBADF_5C01u32;
const CXL_VERSION: u32 = 1;

unsafe impl Send for CxlDaxBackend {}
unsafe impl Sync for CxlDaxBackend {}

impl CxlDaxBackend {
    /// Open a CXL or DAX-backed pool. `pool_size` must be at least
    /// `max_windows * window_size_blocks * BLOCK_SIZE + header_bytes`. Pass
    /// `pool_size = 0` to use the existing device length (DAX devices have a
    /// fixed size).
    pub fn open(
        device_path: &str,
        pool_size: u64,
        window_size_blocks: usize,
        max_windows: usize,
    ) -> std::io::Result<Self> {
        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        if !Path::new(device_path).exists() {
            opts.create(true);
        }
        let file = opts.open(device_path)?;
        if pool_size > 0 {
            // Only grow regular files; ignore EINVAL from device files.
            let _ = file.set_len(pool_size);
        }
        let len = if pool_size > 0 {
            pool_size as usize
        } else {
            file.metadata()?.len() as usize
        };

        let per_entry_bytes = 4 + 4 * window_size_blocks;
        let header_bytes = ((24 + per_entry_bytes * max_windows + 4095) / 4096) * 4096;
        let data_bytes = max_windows
            .checked_mul(window_size_blocks)
            .and_then(|blocks| blocks.checked_mul(BLOCK_SIZE))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "CXL pool layout overflows usize",
                )
            })?;
        let required_len = header_bytes.checked_add(data_bytes).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CXL pool layout overflows usize",
            )
        })?;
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
            return Err(std::io::Error::last_os_error());
        }
        // The File can be dropped after mmap; the mapping owns the fd.
        drop(file);

        let backend = Self {
            device_path: device_path.to_owned(),
            map_ptr: ptr as *mut u8,
            map_len: len,
            window_size_blocks,
            max_windows,
            header_bytes,
            state: Mutex::new(CxlState {
                slot_to_window: vec![None; max_windows],
                window_to_slot: DashMap::new(),
                block_used_len: vec![vec![0; window_size_blocks]; max_windows],
            }),
            next_window_id: AtomicU64::new(1),
        };

        unsafe {
            backend.load_or_init_header()?;
        }
        Ok(backend)
    }

    unsafe fn read_u32(&self, off: usize) -> u32 {
        let mut v: u32 = 0;
        std::ptr::copy_nonoverlapping(self.map_ptr.add(off), &mut v as *mut u32 as *mut u8, 4);
        v
    }
    unsafe fn write_u32(&self, off: usize, v: u32) {
        std::ptr::copy_nonoverlapping(&v as *const u32 as *const u8, self.map_ptr.add(off), 4);
    }

    unsafe fn load_or_init_header(&self) -> std::io::Result<()> {
        let magic = self.read_u32(0);
        if magic != CXL_MAGIC {
            // Fresh pool: stamp the header.
            self.write_u32(0, CXL_MAGIC);
            self.write_u32(4, CXL_VERSION);
            self.write_u32(8, self.window_size_blocks as u32);
            self.write_u32(12, self.max_windows as u32);
            self.write_u32(16, 1); // next_window_id
            self.write_u32(20, 0); // used_windows
            for slot in 0..self.max_windows {
                let entry_off = self.entry_offset(slot);
                self.write_u32(entry_off, 0); // id=0 means empty
            }
            return Ok(());
        }
        let version = self.read_u32(4);
        if version != CXL_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unsupported CXL pool version {version}"),
            ));
        }
        let saved_ws = self.read_u32(8) as usize;
        let saved_max = self.read_u32(12) as usize;
        if saved_ws != self.window_size_blocks || saved_max != self.max_windows {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "CXL pool layout mismatch: existing {} blocks/window and {} windows, requested {} blocks/window and {} windows",
                    saved_ws, saved_max, self.window_size_blocks, self.max_windows
                ),
            ));
        }
        let next_id = self.read_u32(16) as u64;
        self.next_window_id.store(next_id.max(1), Ordering::Relaxed);

        let mut state = self.state.lock().unwrap();
        for slot in 0..self.max_windows {
            let entry_off = self.entry_offset(slot);
            let id = self.read_u32(entry_off);
            if id == 0 {
                continue;
            }
            state.slot_to_window[slot] = Some(id as u64);
            state.window_to_slot.insert(id as u64, slot);
            for b in 0..self.window_size_blocks {
                let used = self.read_u32(entry_off + 4 + b * 4) as usize;
                state.block_used_len[slot][b] = used;
            }
        }
        Ok(())
    }

    fn entry_offset(&self, slot: usize) -> usize {
        let per_entry_bytes = 4 + 4 * self.window_size_blocks;
        24 + slot * per_entry_bytes
    }

    fn window_byte_offset(&self, slot: usize) -> usize {
        self.header_bytes + slot * self.window_size_blocks * BLOCK_SIZE
    }

    fn allocate_slot(&self, state: &mut CxlState, window_id: u64) -> usize {
        if let Some(s) = state.window_to_slot.get(&window_id) {
            return *s;
        }
        let slot = state
            .slot_to_window
            .iter()
            .position(|s| s.is_none())
            .expect("CXL pool exhausted");
        state.slot_to_window[slot] = Some(window_id);
        state.window_to_slot.insert(window_id, slot);
        for b in 0..self.window_size_blocks {
            state.block_used_len[slot][b] = 0;
        }
        unsafe {
            let entry_off = self.entry_offset(slot);
            self.write_u32(entry_off, window_id as u32);
            for b in 0..self.window_size_blocks {
                self.write_u32(entry_off + 4 + b * 4, 0);
            }
            // Bump next_window_id when needed.
            let cur_next = self.read_u32(16) as u64;
            if window_id + 1 > cur_next {
                self.write_u32(16, (window_id + 1) as u32);
            }
        }
        slot
    }

    fn slot_for(&self, window_id: u64) -> Option<usize> {
        let state = self.state.lock().unwrap();
        state.window_to_slot.get(&window_id).map(|v| *v)
    }

    unsafe fn msync_range(&self, offset: usize, len: usize) {
        if len == 0 || offset >= self.map_len {
            return;
        }
        let page = libc::sysconf(libc::_SC_PAGESIZE).max(1) as usize;
        let start = offset / page * page;
        let end = offset.saturating_add(len).min(self.map_len);
        let end = (end + page - 1) / page * page;
        let end = end.min(self.map_len);
        if end > start {
            libc::msync(
                self.map_ptr.add(start) as *mut libc::c_void,
                end - start,
                libc::MS_SYNC,
            );
        }
    }
}

impl BlockBackend for CxlDaxBackend {
    fn device_path(&self) -> Option<&str> {
        Some(&self.device_path)
    }

    fn device_size(&self) -> u64 {
        self.map_len as u64
    }

    fn ensure_window(&self, window_id: u64, block_count: usize) {
        assert!(
            block_count <= self.window_size_blocks,
            "block_count {} exceeds CXL window size {}",
            block_count,
            self.window_size_blocks
        );
        let mut state = self.state.lock().unwrap();
        self.allocate_slot(&mut state, window_id);
    }

    fn block_count(&self, window_id: u64) -> usize {
        match self.slot_for(window_id) {
            None => 0,
            Some(_) => self.window_size_blocks,
        }
    }

    fn max_blocks_per_window(&self) -> usize {
        self.window_size_blocks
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
        let slot = {
            let mut state = self.state.lock().unwrap();
            self.allocate_slot(&mut state, window_id)
        };
        let mut state = self.state.lock().unwrap();
        if state.block_used_len[slot][block_index] < used {
            state.block_used_len[slot][block_index] = used;
            unsafe {
                self.write_u32(self.entry_offset(slot) + 4 + block_index * 4, used as u32);
            }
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
        unsafe {
            std::ptr::copy_nonoverlapping(self.map_ptr.add(block_byte_offset), out.as_mut_ptr(), n);
        }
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
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.map_ptr.add(block_byte_offset),
                length,
            );
        }
        let mut state = self.state.lock().unwrap();
        let new_used = std::cmp::max(state.block_used_len[slot][block_index], offset + length);
        state.block_used_len[slot][block_index] = new_used;
        unsafe {
            self.write_u32(
                self.entry_offset(slot) + 4 + block_index * 4,
                new_used as u32,
            );
        }
        length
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
            let used = if idx < full_blocks {
                BLOCK_SIZE
            } else if idx == full_blocks {
                tail
            } else {
                0
            };
            state.block_used_len[slot][idx] = used;
            unsafe {
                self.write_u32(self.entry_offset(slot) + 4 + idx * 4, used as u32);
            }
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
            unsafe {
                self.write_u32(self.entry_offset(slot), 0);
            }
        }
    }

    fn flush(&self, window_id: u64) {
        let slot = match self.slot_for(window_id) {
            Some(slot) => slot,
            None => return,
        };
        let entry_len = 4 + 4 * self.window_size_blocks;
        unsafe {
            self.msync_range(self.entry_offset(slot), entry_len);
            self.msync_range(
                self.window_byte_offset(slot),
                self.window_size_blocks * BLOCK_SIZE,
            );
        }
    }

    fn device_offset(&self, window_id: u64, block_index: usize) -> u64 {
        match self.slot_for(window_id) {
            None => 0,
            Some(slot) => (self.window_byte_offset(slot) + block_index * BLOCK_SIZE) as u64,
        }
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
                    format!(
                        "CXLMemSim PGAS server not ready: magic=0x{magic:016x} ready={ready}"
                    ),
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
        slot.resp_status
            .store(CXL_SHM_RESP_NONE, Ordering::Release);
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
                    slot.resp_status
                        .store(CXL_SHM_RESP_NONE, Ordering::Release);
                    return true;
                }
                CXL_SHM_RESP_NONE => {
                    if start.elapsed() > CXL_SHM_TIMEOUT {
                        return false;
                    }
                    std::thread::yield_now();
                }
                _ => {
                    slot.resp_status
                        .store(CXL_SHM_RESP_NONE, Ordering::Release);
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
            let new_used =
                std::cmp::max(state.block_used_len[slot][block_index], offset + written);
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

/// Atomic write to a file then fsync, used for snapshots.
pub fn atomic_write<P: AsRef<Path>>(path: P, bytes: &[u8]) -> std::io::Result<()> {
    let path = path.as_ref();
    let tmp = path.with_extension("tmp");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        fsync_file(&f)?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}
