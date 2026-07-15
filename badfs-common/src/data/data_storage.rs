use super::data::BLOCK_SIZE;
use crate::backend::{block_count_for, BlockBackend, InMemoryBackend};
use crate::error::Error;
use crate::fabric::{FabricBlockHandle, FabricKind};
use std::cmp::min;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use dashmap::{DashMap, DashSet};

pub trait DataStorage {
    fn new() -> Self;
    fn read_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<FabricBlockHandle>);
    fn write_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> Result<Vec<FabricBlockHandle>, Error>;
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
    chunked_files: DashSet<String>,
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
        if length == 0 {
            self.read_access_ops.fetch_add(1, Ordering::Relaxed);
            return (0, vec![]);
        }
        let chunk_blocks = self.chunk_blocks();
        let start_block_id = offset / BLOCK_SIZE;
        let requested_stop_block = block_count_for(offset + length).saturating_sub(1);

        let mut bytes_able_to_read = 0;
        let mut handles = Vec::new();
        for block_index in start_block_id..=requested_stop_block {
            let chunk_index = block_index / chunk_blocks;
            let local_block_index = block_index % chunk_blocks;
            let chunk_key = Self::chunk_key(filename, chunk_index);
            let window_id = match self.path_windows.get(&chunk_key) {
                None => break,
                Some(w) => *w,
            };
            let total_blocks = self.backend.block_count(window_id);
            if local_block_index >= total_blocks {
                break;
            }
            let block_len = self.backend.block_len(window_id, local_block_index);
            let block_offset = if block_index == start_block_id {
                offset % BLOCK_SIZE
            } else {
                0
            };
            let readable = block_len.saturating_sub(block_offset);
            let remaining = length.saturating_sub(bytes_able_to_read);
            let block_read = min(readable, remaining);
            if block_read == 0 {
                break;
            }
            bytes_able_to_read += block_read;
            handles.push(self.backend.make_handle(window_id, local_block_index));
        }
        bytes_able_to_read = min(bytes_able_to_read, length);
        self.read_access_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.read_access_bytes, bytes_able_to_read);
        (bytes_able_to_read, handles)
    }

    fn write_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> Result<Vec<FabricBlockHandle>, Error> {
        if length == 0 {
            self.write_access_ops.fetch_add(1, Ordering::Relaxed);
            return Ok(Vec::new());
        }
        let write_end = offset.checked_add(length).ok_or(Error::Invalid)?;
        self.write_access_ops.fetch_add(1, Ordering::Relaxed);
        add_usize(&self.write_access_bytes, length);
        let chunk_blocks = self.chunk_blocks();
        let start_block_id = offset / BLOCK_SIZE;
        let stop_block_id = block_count_for(write_end).saturating_sub(1);
        // Stamp the per-block used length so a client that writes via the
        // one-sided fast path can still be read back by anyone who only goes
        // through the server. The expected used length is computed from the
        // (offset, length) span the client asked for.
        let mut handles = Vec::new();
        for block_index in start_block_id..=stop_block_id {
            let chunk_index = block_index / chunk_blocks;
            let local_block_index = block_index % chunk_blocks;
            let window_id = self.window_id_for_chunk(filename, chunk_index);
            let block_start = block_index * BLOCK_SIZE;
            let block_end = block_start + BLOCK_SIZE;
            let block_write_start = offset.max(block_start) - block_start;
            let block_write_end = write_end.min(block_end) - block_start;
            if let Err(error) = self.backend.reserve_block(
                window_id,
                local_block_index,
                block_write_start,
                block_write_end - block_write_start,
            ) {
                if self.backend.block_count(window_id) == 0 {
                    let key = Self::chunk_key(filename, chunk_index);
                    self.path_windows.remove(&key);
                    self.window_paths.remove(&window_id);
                }
                return Err(error);
            }
            handles.push(self.backend.make_handle(window_id, local_block_index));
        }
        Ok(handles)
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
        for key in self.chunk_keys_for_file(filename) {
            if let Some((_, window_id)) = self.path_windows.remove(&key) {
                self.window_paths.remove(&window_id);
                self.backend.release(window_id);
            }
        }
        self.chunked_files.remove(filename);
    }
}

impl DashMapDataStorage {
    pub fn with_backend(backend: Arc<dyn BlockBackend>) -> Self {
        Self {
            backend,
            path_windows: DashMap::new(),
            window_paths: DashMap::new(),
            chunked_files: DashSet::new(),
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

    fn window_id_for_chunk(&self, filename: &str, chunk_index: usize) -> u64 {
        if chunk_index > 0 {
            self.chunked_files.insert(filename.to_owned());
        }
        let key = Self::chunk_key(filename, chunk_index);
        match self.path_windows.entry(key.clone()) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let window_id = self.next_window_id.fetch_add(1, Ordering::Relaxed);
                entry.insert(window_id);
                self.window_paths.insert(window_id, key);
                window_id
            }
        }
    }

    fn chunk_blocks(&self) -> usize {
        self.backend.max_blocks_per_window().max(1)
    }

    fn chunk_key(filename: &str, chunk_index: usize) -> String {
        if chunk_index == 0 {
            filename.to_owned()
        } else {
            format!("{filename}\0{chunk_index}")
        }
    }

    fn chunk_prefix(filename: &str) -> String {
        format!("{filename}\0")
    }

    fn chunk_keys_for_file(&self, filename: &str) -> Vec<String> {
        let mut keys = Vec::new();
        if self.path_windows.contains_key(filename) {
            keys.push(filename.to_owned());
        }
        if !self.chunked_files.contains(filename) {
            return keys;
        }
        let prefix = Self::chunk_prefix(filename);
        keys.extend(
            self.path_windows
                .iter()
                .filter(|entry| entry.key().starts_with(&prefix))
                .map(|entry| entry.key().clone()),
        );
        keys
    }

    /// Map an externally-known window id to a path. Used during recovery so
    /// that recovered windows do not clash with newly allocated ones.
    pub fn restore_window(&self, filename: &str, window_id: u64) {
        self.path_windows.insert(filename.to_owned(), window_id);
        self.window_paths.insert(window_id, filename.to_owned());
        if let Some((base, suffix)) = filename.rsplit_once('\0') {
            if suffix
                .parse::<usize>()
                .map(|index| index > 0)
                .unwrap_or(false)
            {
                self.chunked_files.insert(base.to_owned());
            }
        }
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

    pub fn truncate(&self, filename: &str, new_size: usize) -> Result<(), Error> {
        if new_size == 0 {
            self.remove(filename);
            return Ok(());
        }
        let chunk_blocks = self.chunk_blocks();
        let total_blocks = block_count_for(new_size);
        let last_chunk = total_blocks.saturating_sub(1) / chunk_blocks;

        for key in self.chunk_keys_for_file(filename) {
            let keep = if key == filename {
                true
            } else {
                key.strip_prefix(&Self::chunk_prefix(filename))
                    .and_then(|suffix| suffix.parse::<usize>().ok())
                    .map(|chunk_index| chunk_index <= last_chunk)
                    .unwrap_or(false)
            };
            if !keep {
                if let Some((_, window_id)) = self.path_windows.remove(&key) {
                    self.window_paths.remove(&window_id);
                    self.backend.release(window_id);
                }
            }
        }

        for chunk_index in 0..=last_chunk {
            let chunk_start = chunk_index * chunk_blocks * BLOCK_SIZE;
            let chunk_size = if chunk_index == last_chunk {
                new_size - chunk_start
            } else {
                chunk_blocks * BLOCK_SIZE
            };
            let window_id = self.window_id_for_chunk(filename, chunk_index);
            self.backend.resize_window(window_id, chunk_size)?;
        }
        if last_chunk == 0 {
            self.chunked_files.remove(filename);
        }
        Ok(())
    }

    pub fn flush(&self, filename: &str) {
        for key in self.chunk_keys_for_file(filename) {
            if let Some(w) = self.path_windows.get(&key) {
                self.backend.flush(*w);
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{CxlDaxBackend, CxlPoolGeometry};

    struct TinyWindowBackend {
        inner: InMemoryBackend,
        max_blocks: usize,
    }

    impl TinyWindowBackend {
        fn new(max_blocks: usize) -> Self {
            Self {
                inner: InMemoryBackend::new(),
                max_blocks,
            }
        }
    }

    impl BlockBackend for TinyWindowBackend {
        fn ensure_window(&self, window_id: u64, block_count: usize) {
            assert!(block_count <= self.max_blocks);
            self.inner.ensure_window(window_id, block_count);
        }

        fn max_blocks_per_window(&self) -> usize {
            self.max_blocks
        }

        fn block_count(&self, window_id: u64) -> usize {
            self.inner.block_count(window_id)
        }

        fn block_len(&self, window_id: u64, block_index: usize) -> usize {
            self.inner.block_len(window_id, block_index)
        }

        fn set_block_used(&self, window_id: u64, block_index: usize, used: usize) {
            self.inner.set_block_used(window_id, block_index, used)
        }

        fn read(
            &self,
            window_id: u64,
            block_index: usize,
            offset: usize,
            length: usize,
        ) -> Vec<u8> {
            self.inner.read(window_id, block_index, offset, length)
        }

        fn write(&self, window_id: u64, block_index: usize, offset: usize, data: &[u8]) -> usize {
            self.inner.write(window_id, block_index, offset, data)
        }

        fn truncate(&self, window_id: u64, new_size: usize) {
            self.inner.truncate(window_id, new_size)
        }

        fn release(&self, window_id: u64) {
            self.inner.release(window_id)
        }

        fn flush(&self, window_id: u64) {
            self.inner.flush(window_id)
        }

        fn device_offset(&self, window_id: u64, block_index: usize) -> u64 {
            self.inner.device_offset(window_id, block_index)
        }
    }

    #[test]
    fn chunks_large_file_offsets_across_backend_windows() {
        let storage = DashMapDataStorage::with_backend(Arc::new(TinyWindowBackend::new(2)));
        let offset = 2 * BLOCK_SIZE;
        let handles = storage.write_access("/file", offset, BLOCK_SIZE).unwrap();

        assert_eq!(handles.len(), 1);
        assert_eq!(handles[0].block_index, 0);
        let data = vec![7; BLOCK_SIZE];
        assert_eq!(
            storage.write_fabric_block(&handles[0], 0, &data),
            BLOCK_SIZE
        );

        let (available, read_handles) = storage.read_access("/file", offset, BLOCK_SIZE);
        assert_eq!(available, BLOCK_SIZE);
        assert_eq!(read_handles.len(), 1);
        assert_eq!(read_handles[0].window_id, handles[0].window_id);
        assert_eq!(read_handles[0].block_index, 0);
        assert_eq!(
            storage.read_fabric_block(&read_handles[0], 0, 4),
            vec![7; 4]
        );
    }

    #[test]
    fn remove_releases_all_file_chunks() {
        let storage = DashMapDataStorage::with_backend(Arc::new(TinyWindowBackend::new(2)));
        storage.write_access("/file", 0, BLOCK_SIZE).unwrap();
        storage
            .write_access("/file", 3 * BLOCK_SIZE, BLOCK_SIZE)
            .unwrap();

        assert_eq!(storage.window_paths().len(), 2);
        storage.remove("/file");
        assert!(storage.window_paths().is_empty());
    }

    #[test]
    fn marks_only_files_with_additional_chunks_for_scanned_cleanup() {
        let storage = DashMapDataStorage::with_backend(Arc::new(TinyWindowBackend::new(2)));
        storage.write_access("/small", 0, 3901).unwrap();
        assert!(!storage.chunked_files.contains("/small"));

        storage
            .write_access("/large", 3 * BLOCK_SIZE, BLOCK_SIZE)
            .unwrap();
        assert!(storage.chunked_files.contains("/large"));
        storage.remove("/large");
        assert!(!storage.chunked_files.contains("/large"));
    }

    #[test]
    fn cxl_no_space_is_returned_without_a_header_handle() {
        let mut pool = std::env::temp_dir();
        pool.push(format!(
            "badfs-data-storage-v2-{}-{}.bin",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend = Arc::new(
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap(),
        );
        let data_offset = geometry.header_bytes as u64;
        let storage = DashMapDataStorage::with_backend(backend);

        for file_id in 0..256 {
            let handles = storage
                .write_access(&format!("/small-{file_id}"), 0, 3_901)
                .unwrap();
            assert_eq!(handles.len(), 1);
            assert!(handles[0].device_offset >= data_offset);
        }
        assert!(matches!(
            storage.write_access("/one-too-many", 0, 3_901),
            Err(crate::error::Error::NoSpace)
        ));

        let _ = std::fs::remove_file(pool);
    }
}
