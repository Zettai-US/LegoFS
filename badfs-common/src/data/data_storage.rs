use super::data::BLOCK_SIZE;
use crate::backend::{block_count_for, BlockBackend, InMemoryBackend};
use crate::fabric::{FabricBlockHandle, FabricKind};
use std::cmp::min;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;

pub trait DataStorage {
    fn new() -> Self;
    fn read_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<FabricBlockHandle>);
    fn write_access(&self, filename: &str, offset: usize, length: usize) -> Vec<FabricBlockHandle>;
    fn read_fabric_block(
        &self,
        handle: &FabricBlockHandle,
        offset: usize,
        length: usize,
    ) -> Vec<u8>;
    fn write_fabric_block(&self, handle: &FabricBlockHandle, offset: usize, data: &[u8]) -> usize;
    fn remove(&self, filename: &str);
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DataStorageStats {
    pub read_access_ops: u64,
    pub read_access_bytes: u64,
    pub write_access_ops: u64,
    pub write_access_bytes: u64,
    pub read_fabric_ops: u64,
    pub read_fabric_bytes: u64,
    pub write_fabric_ops: u64,
    pub write_fabric_bytes: u64,
}

/// Concurrent index keyed by file path; the actual bytes live in the
/// [`BlockBackend`].
pub struct DashMapDataStorage {
    backend: Arc<dyn BlockBackend>,
    path_windows: DashMap<String, u64>,
    window_paths: DashMap<u64, String>,
    next_window_id: AtomicU64,
    read_access_ops: AtomicU64,
    read_access_bytes: AtomicU64,
    write_access_ops: AtomicU64,
    write_access_bytes: AtomicU64,
    read_fabric_ops: AtomicU64,
    read_fabric_bytes: AtomicU64,
    write_fabric_ops: AtomicU64,
    write_fabric_bytes: AtomicU64,
}

impl DataStorage for DashMapDataStorage {
    fn new() -> Self {
        Self::with_backend(Arc::new(InMemoryBackend::new()))
    }

    fn read_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<FabricBlockHandle>) {
        let window_id = match self.path_windows.get(filename) {
            None => {
                self.read_access_ops.fetch_add(1, Ordering::Relaxed);
                return (0, vec![]);
            }
            Some(w) => *w,
        };
        let total_blocks = self.backend.block_count(window_id);
        let start_block_id = offset / BLOCK_SIZE;
        if start_block_id >= total_blocks {
            self.read_access_ops.fetch_add(1, Ordering::Relaxed);
            return (0, vec![]);
        }
        let requested_stop_block = block_count_for(offset + length).saturating_sub(1);
        let stop_block_id = min(requested_stop_block, total_blocks - 1);

        let mut bytes_able_to_read = 0;
        let mut handles = Vec::new();
        for block_index in start_block_id..=stop_block_id {
            let block_len = self.backend.block_len(window_id, block_index);
            let block_offset = if block_index == start_block_id {
                offset % BLOCK_SIZE
            } else {
                0
            };
            let readable = block_len.saturating_sub(block_offset);
            let remaining = length.saturating_sub(bytes_able_to_read);
            let block_read = min(readable, remaining);
            if block_read == 0 {
                continue;
            }
            bytes_able_to_read += block_read;
            handles.push(self.backend.make_handle(window_id, block_index));
        }
        bytes_able_to_read = min(bytes_able_to_read, length);
        self.read_access_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.read_access_bytes, bytes_able_to_read);
        (bytes_able_to_read, handles)
    }

    fn write_access(&self, filename: &str, offset: usize, length: usize) -> Vec<FabricBlockHandle> {
        self.write_access_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.write_access_bytes, length);
        let window_id = self.window_id_for(filename);
        let start_block_id = offset / BLOCK_SIZE;
        let stop_block_id = block_count_for(offset + length).saturating_sub(1);
        self.backend.ensure_window(window_id, stop_block_id + 1);
        // Stamp the per-block used length so a client that writes via the
        // one-sided fast path can still be read back by anyone who only goes
        // through the server. The expected used length is computed from the
        // (offset, length) span the client asked for.
        for block_index in start_block_id..=stop_block_id {
            let block_start = block_index * BLOCK_SIZE;
            let block_end = block_start + BLOCK_SIZE;
            let used_end = std::cmp::min(offset + length, block_end) - block_start;
            self.backend
                .set_block_used(window_id, block_index, used_end);
        }
        (start_block_id..=stop_block_id)
            .map(|i| self.backend.make_handle(window_id, i))
            .collect()
    }

    fn read_fabric_block(
        &self,
        handle: &FabricBlockHandle,
        offset: usize,
        length: usize,
    ) -> Vec<u8> {
        if handle.kind != FabricKind::Cxl {
            return Vec::new();
        }
        let out = self
            .backend
            .read(handle.window_id, handle.block_index, offset, length);
        self.read_fabric_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.read_fabric_bytes, out.len());
        out
    }

    fn write_fabric_block(&self, handle: &FabricBlockHandle, offset: usize, data: &[u8]) -> usize {
        if handle.kind != FabricKind::Cxl {
            return 0;
        }
        let written = self
            .backend
            .write(handle.window_id, handle.block_index, offset, data);
        self.write_fabric_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.write_fabric_bytes, written);
        written
    }

    fn remove(&self, filename: &str) {
        if let Some((_, window_id)) = self.path_windows.remove(filename) {
            self.window_paths.remove(&window_id);
            self.backend.release(window_id);
        }
    }
}

impl DashMapDataStorage {
    pub fn with_backend(backend: Arc<dyn BlockBackend>) -> Self {
        Self {
            backend,
            path_windows: DashMap::new(),
            window_paths: DashMap::new(),
            next_window_id: AtomicU64::new(1),
            read_access_ops: AtomicU64::new(0),
            read_access_bytes: AtomicU64::new(0),
            write_access_ops: AtomicU64::new(0),
            write_access_bytes: AtomicU64::new(0),
            read_fabric_ops: AtomicU64::new(0),
            read_fabric_bytes: AtomicU64::new(0),
            write_fabric_ops: AtomicU64::new(0),
            write_fabric_bytes: AtomicU64::new(0),
        }
    }

    pub fn backend(&self) -> &Arc<dyn BlockBackend> {
        &self.backend
    }

    fn window_id_for(&self, filename: &str) -> u64 {
        match self.path_windows.entry(filename.to_owned()) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let window_id = self.next_window_id.fetch_add(1, Ordering::Relaxed);
                entry.insert(window_id);
                self.window_paths.insert(window_id, filename.to_owned());
                window_id
            }
        }
    }

    /// Map an externally-known window id to a path. Used during recovery so
    /// that recovered windows do not clash with newly allocated ones.
    pub fn restore_window(&self, filename: &str, window_id: u64) {
        self.path_windows.insert(filename.to_owned(), window_id);
        self.window_paths.insert(window_id, filename.to_owned());
        let cur = self.next_window_id.load(Ordering::Relaxed);
        if window_id >= cur {
            self.next_window_id.store(window_id + 1, Ordering::Relaxed);
        }
    }

    pub fn window_paths(&self) -> Vec<(u64, String)> {
        self.window_paths
            .iter()
            .map(|kv| (*kv.key(), kv.value().clone()))
            .collect()
    }

    pub fn truncate(&self, filename: &str, new_size: usize) {
        if new_size == 0 {
            self.remove(filename);
            return;
        }
        let window_id = self.window_id_for(filename);
        self.backend.truncate(window_id, new_size);
    }

    pub fn flush(&self, filename: &str) {
        if let Some(w) = self.path_windows.get(filename) {
            self.backend.flush(*w);
        }
    }

    pub fn stats(&self) -> DataStorageStats {
        DataStorageStats {
            read_access_ops: self.read_access_ops.load(Ordering::Relaxed),
            read_access_bytes: self.read_access_bytes.load(Ordering::Relaxed),
            write_access_ops: self.write_access_ops.load(Ordering::Relaxed),
            write_access_bytes: self.write_access_bytes.load(Ordering::Relaxed),
            read_fabric_ops: self.read_fabric_ops.load(Ordering::Relaxed),
            read_fabric_bytes: self.read_fabric_bytes.load(Ordering::Relaxed),
            write_fabric_ops: self.write_fabric_ops.load(Ordering::Relaxed),
            write_fabric_bytes: self.write_fabric_bytes.load(Ordering::Relaxed),
        }
    }
}

fn add_usize(counter: &AtomicU64, value: usize) {
    counter.fetch_add(value as u64, Ordering::Relaxed);
}
