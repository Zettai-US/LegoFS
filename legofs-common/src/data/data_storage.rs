use super::data::BLOCK_SIZE;
use crate::backend::{atomic_write, block_count_for, BlockBackend, InMemoryBackend};
use crate::error::Error;
use crate::fabric::{FabricBlockHandle, FabricKind};
use crate::persistence::{MetaOp, WalRecord};
use std::cmp::min;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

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
    fn remove(&self, filename: &str) -> Result<(), Error>;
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

#[derive(Debug, Clone)]
struct LayoutState {
    path_files: HashMap<String, u64>,
    file_windows: HashMap<(u64, usize), u64>,
    next_file_id: u64,
    next_window_id: u64,
    last_applied_lsn: u64,
}

impl Default for LayoutState {
    fn default() -> Self {
        Self {
            path_files: HashMap::new(),
            file_windows: HashMap::new(),
            next_file_id: 1,
            next_window_id: 1,
            last_applied_lsn: 0,
        }
    }
}

const LAYOUT_MAGIC: [u8; 8] = *b"BDFSLYT2";
const LAYOUT_VERSION: u16 = 2;

#[derive(Debug, Serialize, Deserialize)]
struct LayoutEnvelope {
    magic: [u8; 8],
    version: u16,
    snapshot: LayoutSnapshot,
}

#[derive(Debug, Serialize, Deserialize)]
struct LayoutSnapshot {
    next_file_id: u64,
    next_window_id: u64,
    last_applied_lsn: u64,
    paths: Vec<(String, u64)>,
    windows: Vec<(u64, usize, u64)>,
}

/// Stable path -> file identity and file/chunk -> backend-window mapping. The
/// actual bytes and allocator descriptors remain owned by [`BlockBackend`].
pub struct DashMapDataStorage {
    backend: Arc<dyn BlockBackend>,
    layout: RwLock<LayoutState>,
    layout_path: Option<PathBuf>,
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
            let window_id = match self.window_id(filename, chunk_index) {
                None => break,
                Some(window_id) => window_id,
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
        // Stamp the per-block used length during allocation so the later Blob
        // or staged payload write and every server-mediated reader agree on
        // the visible byte range. The expected used length is computed from
        // the (offset, length) span the client asked for.
        let mut handles = Vec::new();
        for block_index in start_block_id..=stop_block_id {
            let chunk_index = block_index / chunk_blocks;
            let local_block_index = block_index % chunk_blocks;
            let block_start = block_index * BLOCK_SIZE;
            let block_end = block_start + BLOCK_SIZE;
            let block_write_start = offset.max(block_start) - block_start;
            let block_write_end = write_end.min(block_end) - block_start;
            let window_id = self.reserve_block_for_chunk(
                filename,
                chunk_index,
                local_block_index,
                block_write_start,
                block_write_end - block_write_start,
            )?;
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

    fn remove(&self, filename: &str) -> Result<(), Error> {
        let released =
            self.mutate_layout(|layout| Ok(Self::remove_path_state(layout, filename)))?;
        for window_id in released {
            self.backend.release_checked(window_id)?;
        }
        Ok(())
    }
}

impl DashMapDataStorage {
    pub fn with_backend(backend: Arc<dyn BlockBackend>) -> Self {
        Self {
            backend,
            layout: RwLock::new(LayoutState::default()),
            layout_path: None,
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

    pub fn with_persistent_layout<P: AsRef<Path>>(
        backend: Arc<dyn BlockBackend>,
        path: P,
    ) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let (layout, migrated_legacy) = Self::load_layout(&path)?;
        let storage = Self {
            backend,
            layout: RwLock::new(layout),
            layout_path: Some(path),
            read_access_ops: AtomicU64::new(0),
            read_access_bytes: AtomicU64::new(0),
            write_access_ops: AtomicU64::new(0),
            write_access_bytes: AtomicU64::new(0),
            read_fabric_ops: AtomicU64::new(0),
            read_fabric_bytes: AtomicU64::new(0),
            write_fabric_ops: AtomicU64::new(0),
            write_fabric_bytes: AtomicU64::new(0),
        };
        storage.reconcile_backend()?;
        if migrated_legacy {
            let layout = storage.layout.read().unwrap();
            storage.persist_layout(&layout)?;
        }
        Ok(storage)
    }

    pub fn backend(&self) -> &Arc<dyn BlockBackend> {
        &self.backend
    }

    pub fn has_persistent_windows(&self) -> bool {
        self.layout
            .read()
            .map(|layout| !layout.file_windows.is_empty())
            .unwrap_or(false)
    }

    pub fn has_persistent_windows_for_path(&self, filename: &str) -> bool {
        self.layout
            .read()
            .map(|layout| {
                let Some(file_id) = layout.path_files.get(filename) else {
                    return false;
                };
                layout
                    .file_windows
                    .keys()
                    .any(|(candidate, _)| candidate == file_id)
            })
            .unwrap_or(false)
    }

    pub fn read_logical_range(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> Result<Vec<u8>, Error> {
        let end = offset.checked_add(length).ok_or(Error::Invalid)?;
        let mut out = vec![0u8; length];
        if length == 0 {
            return Ok(out);
        }
        let chunk_blocks = self.chunk_blocks();
        let start_block_id = offset / BLOCK_SIZE;
        let stop_block_id = block_count_for(end).saturating_sub(1);
        let layout = self.layout.read().map_err(|_| Error::Io)?;
        let Some(file_id) = layout.path_files.get(filename).copied() else {
            return Ok(out);
        };
        for block_index in start_block_id..=stop_block_id {
            let chunk_index = block_index / chunk_blocks;
            let local_block_index = block_index % chunk_blocks;
            let Some(window_id) = layout.file_windows.get(&(file_id, chunk_index)).copied() else {
                continue;
            };
            let block_start = block_index * BLOCK_SIZE;
            let block_end = block_start + BLOCK_SIZE;
            let copy_start = offset.max(block_start);
            let copy_end = end.min(block_end);
            if copy_start >= copy_end {
                continue;
            }
            let block_offset = copy_start - block_start;
            let copy_len = copy_end - copy_start;
            let block_len = self.backend.block_len(window_id, local_block_index);
            if block_offset >= block_len {
                continue;
            }
            let read_len = copy_len.min(block_len - block_offset);
            let data = self
                .backend
                .read(window_id, local_block_index, block_offset, read_len);
            let out_offset = copy_start - offset;
            let actual = data.len().min(read_len);
            out[out_offset..out_offset + actual].copy_from_slice(&data[..actual]);
        }
        Ok(out)
    }

    /// Reserve backend state before publishing a new durable layout mapping.
    /// A crash between those steps leaves a backend-only orphan, which startup
    /// recovery can reclaim. Publishing the layout first would instead create
    /// an unrecoverable reference to a window that never existed.
    fn reserve_block_for_chunk(
        &self,
        filename: &str,
        chunk_index: usize,
        local_block_index: usize,
        write_offset: usize,
        write_length: usize,
    ) -> Result<u64, Error> {
        let mut current = self.layout.write().map_err(|_| Error::Io)?;
        if let Some(file_id) = current.path_files.get(filename).copied() {
            if let Some(window_id) = current.file_windows.get(&(file_id, chunk_index)).copied() {
                self.backend.reserve_block(
                    window_id,
                    local_block_index,
                    write_offset,
                    write_length,
                )?;
                return Ok(window_id);
            }
        }

        let mut proposed = current.clone();
        let file_id = Self::ensure_file_id(&mut proposed, filename);
        let window_id = proposed.next_window_id.max(1);
        proposed.next_window_id = window_id.checked_add(1).ok_or(Error::NoSpace)?;
        proposed
            .file_windows
            .insert((file_id, chunk_index), window_id);

        if let Err(error) =
            self.backend
                .reserve_block(window_id, local_block_index, write_offset, write_length)
        {
            let _ = self.backend.release_checked(window_id);
            return Err(error);
        }
        if self.persist_layout(&proposed).is_err() {
            let _ = self.backend.release_checked(window_id);
            return Err(Error::Io);
        }
        *current = proposed;
        Ok(window_id)
    }

    fn resize_window_for_chunk(
        &self,
        filename: &str,
        chunk_index: usize,
        new_size: usize,
    ) -> Result<u64, Error> {
        let mut current = self.layout.write().map_err(|_| Error::Io)?;
        if let Some(file_id) = current.path_files.get(filename).copied() {
            if let Some(window_id) = current.file_windows.get(&(file_id, chunk_index)).copied() {
                self.backend.resize_window(window_id, new_size)?;
                return Ok(window_id);
            }
        }

        let mut proposed = current.clone();
        let file_id = Self::ensure_file_id(&mut proposed, filename);
        let window_id = proposed.next_window_id.max(1);
        proposed.next_window_id = window_id.checked_add(1).ok_or(Error::NoSpace)?;
        proposed
            .file_windows
            .insert((file_id, chunk_index), window_id);

        if let Err(error) = self.backend.resize_window(window_id, new_size) {
            let _ = self.backend.release_checked(window_id);
            return Err(error);
        }
        if self.persist_layout(&proposed).is_err() {
            let _ = self.backend.release_checked(window_id);
            return Err(Error::Io);
        }
        *current = proposed;
        Ok(window_id)
    }

    fn window_id(&self, filename: &str, chunk_index: usize) -> Option<u64> {
        let layout = self.layout.read().ok()?;
        let file_id = *layout.path_files.get(filename)?;
        layout.file_windows.get(&(file_id, chunk_index)).copied()
    }

    fn ensure_file_id(layout: &mut LayoutState, filename: &str) -> u64 {
        if let Some(file_id) = layout.path_files.get(filename) {
            return *file_id;
        }
        let file_id = layout.next_file_id.max(1);
        layout.next_file_id = file_id.saturating_add(1).max(1);
        layout.path_files.insert(filename.to_owned(), file_id);
        file_id
    }

    fn mutate_layout<T>(
        &self,
        mutation: impl FnOnce(&mut LayoutState) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut current = self.layout.write().map_err(|_| Error::Io)?;
        let mut proposed = current.clone();
        let result = mutation(&mut proposed)?;
        self.persist_layout(&proposed).map_err(|_| Error::Io)?;
        *current = proposed;
        Ok(result)
    }

    fn persist_layout(&self, layout: &LayoutState) -> std::io::Result<()> {
        let path = match &self.layout_path {
            Some(path) => path,
            None => return Ok(()),
        };
        let mut paths: Vec<(String, u64)> = layout
            .path_files
            .iter()
            .map(|(path, file_id)| (path.clone(), *file_id))
            .collect();
        paths.sort_by(|left, right| left.0.cmp(&right.0));
        let mut windows: Vec<(u64, usize, u64)> = layout
            .file_windows
            .iter()
            .map(|((file_id, chunk_index), window_id)| (*file_id, *chunk_index, *window_id))
            .collect();
        windows.sort_unstable();
        let envelope = LayoutEnvelope {
            magic: LAYOUT_MAGIC,
            version: LAYOUT_VERSION,
            snapshot: LayoutSnapshot {
                next_file_id: layout.next_file_id,
                next_window_id: layout.next_window_id,
                last_applied_lsn: layout.last_applied_lsn,
                paths,
                windows,
            },
        };
        let bytes = bincode::serialize(&envelope)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "layout encode"))?;
        atomic_write(path, &bytes)
    }

    fn load_layout(path: &Path) -> std::io::Result<(LayoutState, bool)> {
        if !path.exists() {
            return Ok((LayoutState::default(), false));
        }
        let bytes = std::fs::read(path)?;
        if bytes.is_empty() {
            return Ok((LayoutState::default(), false));
        }
        if let Ok(envelope) = bincode::deserialize::<LayoutEnvelope>(&bytes) {
            if envelope.magic == LAYOUT_MAGIC && envelope.version == LAYOUT_VERSION {
                return Self::state_from_snapshot(envelope.snapshot).map(|state| (state, false));
            }
        }
        let legacy: Vec<(u64, String)> = bincode::deserialize(&bytes)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "layout decode"))?;
        let mut state = LayoutState::default();
        for (window_id, key) in legacy {
            if window_id == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "legacy layout contains window zero",
                ));
            }
            let (path, chunk_index) = Self::split_chunk_key(&key);
            let file_id = Self::ensure_file_id(&mut state, path);
            if state
                .file_windows
                .insert((file_id, chunk_index), window_id)
                .is_some()
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "duplicate legacy layout chunk",
                ));
            }
            state.next_window_id = state.next_window_id.max(window_id.saturating_add(1));
        }
        Ok((state, true))
    }

    fn state_from_snapshot(snapshot: LayoutSnapshot) -> std::io::Result<LayoutState> {
        let mut state = LayoutState {
            path_files: HashMap::new(),
            file_windows: HashMap::new(),
            next_file_id: snapshot.next_file_id.max(1),
            next_window_id: snapshot.next_window_id.max(1),
            last_applied_lsn: snapshot.last_applied_lsn,
        };
        for (path, file_id) in snapshot.paths {
            if file_id == 0 || state.path_files.insert(path, file_id).is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid duplicate layout path",
                ));
            }
            state.next_file_id = state.next_file_id.max(file_id.saturating_add(1));
        }
        let known_files: HashSet<u64> = state.path_files.values().copied().collect();
        for (file_id, chunk_index, window_id) in snapshot.windows {
            if file_id == 0
                || window_id == 0
                || !known_files.contains(&file_id)
                || state
                    .file_windows
                    .insert((file_id, chunk_index), window_id)
                    .is_some()
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid duplicate layout window",
                ));
            }
            state.next_window_id = state.next_window_id.max(window_id.saturating_add(1));
        }
        Ok(state)
    }

    fn reconcile_backend(&self) -> std::io::Result<()> {
        let referenced: HashSet<u64> = self
            .layout
            .read()
            .unwrap()
            .file_windows
            .values()
            .copied()
            .collect();
        let live_ids = self.backend.live_window_ids();
        let live: HashSet<u64> = live_ids.iter().copied().collect();
        for window_id in &referenced {
            if !live.contains(window_id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("durable layout references missing window {window_id}"),
                ));
            }
            self.backend.recover_window(*window_id).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to recover durable window {window_id}"),
                )
            })?;
        }
        for window_id in live_ids {
            if !referenced.contains(&window_id) {
                self.backend.release_checked(window_id).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::Other, "reclaim orphan window")
                })?;
            }
        }
        Ok(())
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

    fn split_chunk_key(key: &str) -> (&str, usize) {
        match key.rsplit_once('\0') {
            Some((path, suffix)) => suffix
                .parse::<usize>()
                .ok()
                .filter(|index| *index > 0)
                .map(|index| (path, index))
                .unwrap_or((key, 0)),
            None => (key, 0),
        }
    }

    /// Map an externally-known window id to a path. Used during recovery so
    /// that recovered windows do not clash with newly allocated ones.
    pub fn restore_window(&self, filename: &str, window_id: u64) {
        let (path, chunk_index) = Self::split_chunk_key(filename);
        let mut layout = self.layout.write().unwrap();
        let file_id = Self::ensure_file_id(&mut layout, path);
        layout
            .file_windows
            .insert((file_id, chunk_index), window_id);
        layout.next_window_id = layout.next_window_id.max(window_id.saturating_add(1));
    }

    pub fn window_paths(&self) -> Vec<(u64, String)> {
        let layout = self.layout.read().unwrap();
        let mut aliases: HashMap<u64, String> = HashMap::new();
        for (path, file_id) in &layout.path_files {
            aliases
                .entry(*file_id)
                .and_modify(|current| {
                    if path < current {
                        *current = path.clone();
                    }
                })
                .or_insert_with(|| path.clone());
        }
        let mut pairs: Vec<(u64, String)> = layout
            .file_windows
            .iter()
            .filter_map(|((file_id, chunk_index), window_id)| {
                aliases
                    .get(file_id)
                    .map(|path| (*window_id, Self::chunk_key(path, *chunk_index)))
            })
            .collect();
        pairs.sort_by_key(|(window_id, _)| *window_id);
        pairs
    }

    pub fn is_chunked(&self, filename: &str) -> bool {
        let layout = self.layout.read().unwrap();
        let file_id = match layout.path_files.get(filename) {
            Some(file_id) => *file_id,
            None => return false,
        };
        layout
            .file_windows
            .keys()
            .any(|(candidate, chunk_index)| *candidate == file_id && *chunk_index > 0)
    }

    pub fn ensure_path(&self, path: &str) -> Result<(), Error> {
        self.mutate_layout(|layout| {
            Self::ensure_file_id(layout, path);
            Ok(())
        })
    }

    pub fn link_path(&self, existing: &str, new_path: &str) -> Result<(), Error> {
        self.mutate_layout(|layout| Self::link_path_state(layout, existing, new_path))
    }

    pub fn rename_path(&self, from: &str, to: &str, flags: u32) -> Result<(), Error> {
        const RENAME_NOREPLACE: u32 = 1;
        const RENAME_EXCHANGE: u32 = 2;
        const RENAME_WHITEOUT: u32 = 4;
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE | RENAME_WHITEOUT) != 0
            || flags & RENAME_NOREPLACE != 0 && flags & RENAME_EXCHANGE != 0
        {
            return Err(Error::Invalid);
        }
        if flags & RENAME_WHITEOUT != 0 {
            return Err(Error::NotSupported);
        }
        let released =
            self.mutate_layout(|layout| Self::rename_path_state(layout, from, to, flags))?;
        for window_id in released {
            self.backend.release_checked(window_id)?;
        }
        Ok(())
    }

    /// Apply namespace-affecting WAL records to the durable layout. Recording
    /// the same LSN in `layout.bin` makes restart replay idempotent and lets a
    /// server repair a crash between metadata publication and layout update.
    pub fn apply_wal_record(&self, record: &WalRecord) -> Result<(), Error> {
        if let MetaOp::TruncateWithMetadata { path, metadata } = &record.op {
            return self.apply_truncate_wal_record(record, path, metadata.size);
        }
        let released = self.mutate_layout(|layout| {
            if record.lsn <= layout.last_applied_lsn {
                return Ok(Vec::new());
            }
            let released = match &record.op {
                MetaOp::Create { path, .. } => {
                    Self::ensure_file_id(layout, path);
                    Vec::new()
                }
                MetaOp::Link { existing, new_path } => {
                    Self::link_path_state(layout, existing, new_path)?;
                    Vec::new()
                }
                MetaOp::Remove { path } => Self::remove_path_state(layout, path),
                MetaOp::RemoveWithMetadata { path, .. } => Self::remove_path_state(layout, path),
                MetaOp::Rename { from, to } => Self::rename_path_state(layout, from, to, 0)?,
                MetaOp::RenameWithFlags { from, to, flags } => {
                    Self::rename_path_state(layout, from, to, *flags)?
                }
                MetaOp::RenameWithMetadata {
                    from, to, flags, ..
                } => Self::rename_path_state(layout, from, to, *flags)?,
                _ => Vec::new(),
            };
            layout.last_applied_lsn = record.lsn;
            Ok(released)
        })?;
        for window_id in released {
            self.backend.release_checked(window_id)?;
        }
        Ok(())
    }

    /// Apply a destructive truncate in two durable layout phases. Structural
    /// mapping changes and backend resize/release happen while the old layout
    /// LSN is retained. Only after every still-referenced window has the new
    /// size do we persist the record LSN. A crash or resize EIO therefore
    /// leaves the WAL record replayable instead of allowing checkpoint trim to
    /// hide an incomplete backend transition.
    fn apply_truncate_wal_record(
        &self,
        record: &WalRecord,
        filename: &str,
        new_size: usize,
    ) -> Result<(), Error> {
        if record.lsn <= self.last_applied_lsn() {
            return Ok(());
        }
        let chunk_blocks = self.chunk_blocks();
        let total_blocks = block_count_for(new_size);
        let last_chunk = total_blocks
            .checked_sub(1)
            .map(|block| block / chunk_blocks);
        self.mutate_layout(|layout| {
            if record.lsn <= layout.last_applied_lsn {
                return Ok(());
            }
            let file_id = Self::ensure_file_id(layout, filename);
            let keys: Vec<(u64, usize)> = layout
                .file_windows
                .keys()
                .filter(|(candidate, chunk_index)| {
                    *candidate == file_id
                        && last_chunk
                            .map(|last_chunk| *chunk_index > last_chunk)
                            .unwrap_or(true)
                })
                .copied()
                .collect();
            for key in keys {
                layout.file_windows.remove(&key);
            }
            Ok(())
        })?;

        // The layout-first transition may leave backend-only orphans. Reconcile
        // the complete live set before advancing the LSN so a failed release is
        // retried by the same WAL record instead of becoming a permanent leak.
        self.reconcile_backend().map_err(|_| Error::Io)?;
        if let Some(last_chunk) = last_chunk {
            for chunk_index in 0..=last_chunk {
                let chunk_start = chunk_index * chunk_blocks * BLOCK_SIZE;
                let chunk_size = if chunk_index == last_chunk {
                    new_size - chunk_start
                } else {
                    chunk_blocks * BLOCK_SIZE
                };
                self.resize_window_for_chunk(filename, chunk_index, chunk_size)?;
            }
        }
        self.mutate_layout(|layout| {
            if record.lsn > layout.last_applied_lsn {
                layout.last_applied_lsn = record.lsn;
            }
            Ok(())
        })
    }

    pub fn last_applied_lsn(&self) -> u64 {
        self.layout
            .read()
            .map(|layout| layout.last_applied_lsn)
            .unwrap_or(0)
    }

    fn link_path_state(
        layout: &mut LayoutState,
        existing: &str,
        new_path: &str,
    ) -> Result<(), Error> {
        let source_id = Self::ensure_file_id(layout, existing);
        if let Some(destination_id) = layout.path_files.get(new_path) {
            return if *destination_id == source_id {
                Ok(())
            } else {
                Err(Error::Exists)
            };
        }
        layout.path_files.insert(new_path.to_owned(), source_id);
        Ok(())
    }

    fn remove_path_state(layout: &mut LayoutState, filename: &str) -> Vec<u64> {
        let file_id = match layout.path_files.remove(filename) {
            Some(file_id) => file_id,
            None => return Vec::new(),
        };
        if layout
            .path_files
            .values()
            .any(|candidate| *candidate == file_id)
        {
            return Vec::new();
        }
        let keys: Vec<(u64, usize)> = layout
            .file_windows
            .keys()
            .filter(|(candidate, _)| *candidate == file_id)
            .copied()
            .collect();
        keys.into_iter()
            .filter_map(|key| layout.file_windows.remove(&key))
            .collect()
    }

    fn rename_path_state(
        layout: &mut LayoutState,
        from: &str,
        to: &str,
        flags: u32,
    ) -> Result<Vec<u64>, Error> {
        const RENAME_NOREPLACE: u32 = 1;
        const RENAME_EXCHANGE: u32 = 2;
        if flags & RENAME_NOREPLACE != 0 && layout.path_files.contains_key(to) {
            return Err(Error::Exists);
        }
        let source_id = match layout.path_files.get(from) {
            Some(source_id) => *source_id,
            None => return Ok(Vec::new()),
        };
        if flags & RENAME_EXCHANGE != 0 {
            let destination_id = Self::ensure_file_id(layout, to);
            layout.path_files.insert(from.to_owned(), destination_id);
            layout.path_files.insert(to.to_owned(), source_id);
            return Ok(Vec::new());
        }
        if layout.path_files.get(to) == Some(&source_id) {
            return Ok(Vec::new());
        }
        layout.path_files.remove(from);
        let replaced = layout.path_files.insert(to.to_owned(), source_id);
        let replaced = match replaced {
            Some(replaced)
                if !layout
                    .path_files
                    .values()
                    .any(|candidate| *candidate == replaced) =>
            {
                replaced
            }
            _ => return Ok(Vec::new()),
        };
        let keys: Vec<(u64, usize)> = layout
            .file_windows
            .keys()
            .filter(|(file_id, _)| *file_id == replaced)
            .copied()
            .collect();
        Ok(keys
            .into_iter()
            .filter_map(|key| layout.file_windows.remove(&key))
            .collect())
    }

    pub fn truncate(&self, filename: &str, new_size: usize) -> Result<(), Error> {
        let chunk_blocks = self.chunk_blocks();
        let total_blocks = block_count_for(new_size);
        let last_chunk = total_blocks
            .checked_sub(1)
            .map(|block| block / chunk_blocks);
        let released = self.mutate_layout(|layout| {
            let file_id = Self::ensure_file_id(layout, filename);
            let keys: Vec<(u64, usize)> = layout
                .file_windows
                .keys()
                .filter(|(candidate, chunk_index)| {
                    *candidate == file_id
                        && last_chunk
                            .map(|last_chunk| *chunk_index > last_chunk)
                            .unwrap_or(true)
                })
                .copied()
                .collect();
            Ok(keys
                .into_iter()
                .filter_map(|key| layout.file_windows.remove(&key))
                .collect::<Vec<u64>>())
        })?;
        for window_id in released {
            self.backend.release_checked(window_id)?;
        }
        let last_chunk = match last_chunk {
            Some(last_chunk) => last_chunk,
            None => return Ok(()),
        };
        for chunk_index in 0..=last_chunk {
            let chunk_start = chunk_index * chunk_blocks * BLOCK_SIZE;
            let chunk_size = if chunk_index == last_chunk {
                new_size - chunk_start
            } else {
                chunk_blocks * BLOCK_SIZE
            };
            self.resize_window_for_chunk(filename, chunk_index, chunk_size)?;
        }
        Ok(())
    }

    pub fn flush(&self, filename: &str) {
        let window_ids = {
            let layout = self.layout.read().unwrap();
            let file_id = match layout.path_files.get(filename) {
                Some(file_id) => *file_id,
                None => return,
            };
            layout
                .file_windows
                .iter()
                .filter(|((candidate, _), _)| *candidate == file_id)
                .map(|(_, window_id)| *window_id)
                .collect::<Vec<_>>()
        };
        for window_id in window_ids {
            self.backend.flush(window_id);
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
    use crate::backend::{CxlDaxBackend, CxlPoolGeometry, MmapFileBackend};

    struct TinyWindowBackend {
        inner: InMemoryBackend,
        max_blocks: usize,
        fail_resize: std::sync::atomic::AtomicBool,
        fail_release: std::sync::atomic::AtomicBool,
    }

    impl TinyWindowBackend {
        fn new(max_blocks: usize) -> Self {
            Self {
                inner: InMemoryBackend::new(),
                max_blocks,
                fail_resize: std::sync::atomic::AtomicBool::new(false),
                fail_release: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn fail_next_resize(&self) {
            self.fail_resize.store(true, Ordering::SeqCst);
        }

        fn fail_next_release(&self) {
            self.fail_release.store(true, Ordering::SeqCst);
        }
    }

    impl BlockBackend for TinyWindowBackend {
        fn live_window_ids(&self) -> Vec<u64> {
            self.inner.live_window_ids()
        }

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

        fn resize_window(&self, window_id: u64, new_size: usize) -> Result<(), Error> {
            if self.fail_resize.swap(false, Ordering::SeqCst) {
                return Err(Error::Io);
            }
            self.inner.resize_window(window_id, new_size)
        }

        fn release(&self, window_id: u64) {
            self.inner.release(window_id)
        }

        fn release_checked(&self, window_id: u64) -> Result<(), Error> {
            if self.fail_release.swap(false, Ordering::SeqCst) {
                return Err(Error::Io);
            }
            self.inner.release_checked(window_id)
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
        storage.remove("/file").unwrap();
        assert!(storage.window_paths().is_empty());
    }

    #[test]
    fn truncate_wal_watermark_advances_only_after_backend_resize() {
        let backend = Arc::new(TinyWindowBackend::new(2));
        let storage = DashMapDataStorage::with_backend(backend.clone());
        let handle = storage.write_access("/file", 0, 8).unwrap()[0];
        assert_eq!(storage.write_fabric_block(&handle, 0, b"12345678"), 8);
        let mut metadata = crate::metadata::metadata::Metadata::new_file(0o644, 0, 0, 1);
        metadata.size = 2;
        let record = WalRecord {
            lsn: 1,
            operation_id: 1,
            op: MetaOp::TruncateWithMetadata {
                path: "/file".to_owned(),
                metadata,
            },
        };

        backend.fail_next_resize();
        assert!(matches!(storage.apply_wal_record(&record), Err(Error::Io)));
        assert_eq!(storage.last_applied_lsn(), 0);
        storage.apply_wal_record(&record).unwrap();
        assert_eq!(storage.last_applied_lsn(), 1);
        assert_eq!(storage.read_access("/file", 0, 8).0, 2);
    }

    #[test]
    fn truncate_wal_watermark_retries_backend_release() {
        let backend = Arc::new(TinyWindowBackend::new(1));
        let storage = DashMapDataStorage::with_backend(backend.clone());
        storage.write_access("/file", 0, 2 * BLOCK_SIZE).unwrap();
        assert_eq!(backend.live_window_ids().len(), 2);
        let mut metadata = crate::metadata::metadata::Metadata::new_file(0o644, 0, 0, 1);
        metadata.size = BLOCK_SIZE;
        let record = WalRecord {
            lsn: 1,
            operation_id: 1,
            op: MetaOp::TruncateWithMetadata {
                path: "/file".to_owned(),
                metadata,
            },
        };

        backend.fail_next_release();
        assert!(matches!(storage.apply_wal_record(&record), Err(Error::Io)));
        assert_eq!(storage.last_applied_lsn(), 0);
        assert_eq!(backend.live_window_ids().len(), 2);
        storage.apply_wal_record(&record).unwrap();
        assert_eq!(storage.last_applied_lsn(), 1);
        assert_eq!(backend.live_window_ids().len(), 1);
    }

    #[test]
    fn marks_only_files_with_additional_chunks_for_scanned_cleanup() {
        let storage = DashMapDataStorage::with_backend(Arc::new(TinyWindowBackend::new(2)));
        storage.write_access("/small", 0, 3901).unwrap();
        assert!(!storage.is_chunked("/small"));

        storage
            .write_access("/large", 3 * BLOCK_SIZE, BLOCK_SIZE)
            .unwrap();
        assert!(storage.is_chunked("/large"));
        storage.remove("/large").unwrap();
        assert!(!storage.is_chunked("/large"));
    }

    #[test]
    fn cxl_no_space_is_returned_without_a_header_handle() {
        let mut pool = std::env::temp_dir();
        pool.push(format!(
            "legofs-data-storage-v2-{}-{}.bin",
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

    #[test]
    fn cxl_layout_mapping_survives_reopen_without_snapshot() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let layout = dir.join("layout.bin");
        let geometry = CxlPoolGeometry::new(1, 2).unwrap();
        {
            let backend = Arc::new(
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 2)
                    .unwrap(),
            );
            let storage = DashMapDataStorage::with_persistent_layout(backend, &layout).unwrap();
            let handle = storage.write_access("/file", 0, 4).unwrap()[0].clone();
            assert_eq!(storage.write_fabric_block(&handle, 0, b"data"), 4);
            storage.flush("/file");
        }
        {
            let backend = Arc::new(
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 2)
                    .unwrap(),
            );
            let storage = DashMapDataStorage::with_persistent_layout(backend, &layout).unwrap();
            let (readable, handles) = storage.read_access("/file", 0, 4);
            assert_eq!(readable, 4);
            assert_eq!(storage.read_fabric_block(&handles[0], 0, 4), b"data");
        }
    }

    #[test]
    fn layout_persist_failure_rolls_back_allocation() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let layout_dir = dir.join("layout-dir");
        let moved_layout_dir = dir.join("layout-dir-moved");
        std::fs::create_dir_all(&layout_dir).unwrap();
        let layout = layout_dir.join("layout.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        let backend = Arc::new(
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap(),
        );
        let storage = DashMapDataStorage::with_persistent_layout(backend.clone(), &layout).unwrap();

        std::fs::rename(&layout_dir, &moved_layout_dir).unwrap();
        std::fs::write(&layout_dir, b"not a directory").unwrap();
        assert!(matches!(
            storage.write_access("/file", 0, 4),
            Err(Error::Io)
        ));
        assert_eq!(backend.allocated_bytes(), 0);
        assert!(storage.window_paths().is_empty());
    }

    #[test]
    fn recovery_reconciles_backend_only_extent() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let layout = dir.join("layout.bin");
        let geometry = CxlPoolGeometry::new(1, 1).unwrap();
        {
            let backend =
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                    .unwrap();
            backend.reserve_block(77, 0, 0, 4).unwrap();
            backend.flush(77);
            assert!(backend.allocated_bytes() > 0);
        }

        let backend = Arc::new(
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 1)
                .unwrap(),
        );
        assert!(backend.live_window_ids().contains(&77));
        let storage = DashMapDataStorage::with_persistent_layout(backend.clone(), &layout).unwrap();
        assert_eq!(backend.allocated_bytes(), 0);
        assert!(!backend.live_window_ids().contains(&77));
        assert!(storage.window_paths().is_empty());
    }

    #[test]
    fn recovery_rejects_layout_reference_to_missing_backend_window() {
        let dir = tempdir();
        let blocks = dir.join("blocks");
        let layout = dir.join("layout.bin");
        std::fs::create_dir_all(&blocks).unwrap();
        let window_id = {
            let backend = Arc::new(MmapFileBackend::new(&blocks).unwrap());
            let storage = DashMapDataStorage::with_persistent_layout(backend, &layout).unwrap();
            storage.write_access("/file", 0, 4).unwrap();
            storage.window_paths()[0].0
        };
        std::fs::remove_file(blocks.join(format!("window-{window_id}.dat"))).unwrap();

        let backend = Arc::new(MmapFileBackend::new(&blocks).unwrap());
        let error = DashMapDataStorage::with_persistent_layout(backend, &layout)
            .err()
            .unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn rename_moves_durable_layout_identity() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let layout = dir.join("layout.bin");
        let geometry = CxlPoolGeometry::new(1, 2).unwrap();
        {
            let backend = Arc::new(
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 2)
                    .unwrap(),
            );
            let storage = DashMapDataStorage::with_persistent_layout(backend, &layout).unwrap();
            let handle = storage.write_access("/from", 0, 4).unwrap()[0].clone();
            assert_eq!(storage.write_fabric_block(&handle, 0, b"move"), 4);
            storage.flush("/from");
            storage.rename_path("/from", "/to", 0).unwrap();
        }
        {
            let backend = Arc::new(
                CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 2)
                    .unwrap(),
            );
            let storage = DashMapDataStorage::with_persistent_layout(backend, &layout).unwrap();
            assert_eq!(storage.read_access("/from", 0, 4).0, 0);
            let (readable, handles) = storage.read_access("/to", 0, 4);
            assert_eq!(readable, 4);
            assert_eq!(storage.read_fabric_block(&handles[0], 0, 4), b"move");
        }
    }

    #[test]
    fn hardlink_aliases_share_layout_until_last_unlink() {
        let dir = tempdir();
        let pool = dir.join("pool.bin");
        let layout = dir.join("layout.bin");
        let geometry = CxlPoolGeometry::new(1, 2).unwrap();
        let backend = Arc::new(
            CxlDaxBackend::open(pool.to_str().unwrap(), geometry.required_bytes as u64, 1, 2)
                .unwrap(),
        );
        let storage = DashMapDataStorage::with_persistent_layout(backend.clone(), &layout).unwrap();
        let handle = storage.write_access("/original", 0, 4).unwrap()[0].clone();
        assert_eq!(storage.write_fabric_block(&handle, 0, b"link"), 4);
        storage.flush("/original");
        storage.link_path("/original", "/alias").unwrap();
        storage.remove("/original").unwrap();
        assert!(backend.allocated_bytes() > 0);
        let (readable, handles) = storage.read_access("/alias", 0, 4);
        assert_eq!(readable, 4);
        assert_eq!(storage.read_fabric_block(&handles[0], 0, 4), b"link");
        storage.remove("/alias").unwrap();
        assert_eq!(backend.allocated_bytes(), 0);
    }

    #[test]
    fn rename_exchange_swaps_names_and_layouts() {
        let storage = DashMapDataStorage::new();
        let left = storage.write_access("/left", 0, 1).unwrap()[0].clone();
        let right = storage.write_access("/right", 0, 1).unwrap()[0].clone();
        storage.write_fabric_block(&left, 0, b"L");
        storage.write_fabric_block(&right, 0, b"R");
        storage.rename_path("/left", "/right", 2).unwrap();

        let (_, left) = storage.read_access("/left", 0, 1);
        let (_, right) = storage.read_access("/right", 0, 1);
        assert_eq!(storage.read_fabric_block(&left[0], 0, 1), b"R");
        assert_eq!(storage.read_fabric_block(&right[0], 0, 1), b"L");
    }

    fn tempdir() -> std::path::PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "legofs-layout-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }
}
