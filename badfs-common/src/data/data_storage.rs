use super::data::Data;
use super::data::BLOCK_SIZE;
use crate::fabric::{FabricBlockHandle, FabricKind};
use std::cmp::min;
use std::sync::atomic::{AtomicU64, Ordering};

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

pub struct DashMapDataStorage {
    data: DashMap<String, Data>,
    path_windows: DashMap<String, u64>,
    window_paths: DashMap<u64, String>,
    next_window_id: AtomicU64,
}

impl DataStorage for DashMapDataStorage {
    fn new() -> Self {
        DashMapDataStorage {
            data: DashMap::new(),
            path_windows: DashMap::new(),
            window_paths: DashMap::new(),
            next_window_id: AtomicU64::new(1),
        }
    }

    fn read_access(
        &self,
        filename: &str,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<FabricBlockHandle>) {
        let value = self.data.get(&filename.to_owned());
        let value = match value {
            None => return (0, vec![]),
            Some(value) => value,
        };
        let window_id = self.window_id_for(filename);
        let data_vec = value.value().read().unwrap();
        let start_block_id = (offset) / BLOCK_SIZE;
        if start_block_id >= data_vec.len() {
            return (0, vec![]);
        }

        let requested_stop_block =
            Data::cast_data_length_to_total_block_count(offset + length).saturating_sub(1);
        let stop_block_id = min(requested_stop_block, data_vec.len() - 1);
        let mut bytes_able_to_read = 0;
        let handles = data_vec[start_block_id..=stop_block_id]
            .iter()
            .zip(start_block_id..=stop_block_id)
            .filter_map(|(data, block_index)| {
                let block_offset = if block_index == start_block_id {
                    offset % BLOCK_SIZE
                } else {
                    0
                };
                let readable = data.len().saturating_sub(block_offset);
                let remaining = length.saturating_sub(bytes_able_to_read);
                let block_read = min(readable, remaining);
                if block_read == 0 {
                    return None;
                }

                bytes_able_to_read += block_read;
                Some(Self::handle(window_id, block_index, data.len()))
            })
            .collect();
        bytes_able_to_read = min(bytes_able_to_read, length);
        (bytes_able_to_read, handles)
    }

    fn write_access(&self, filename: &str, offset: usize, length: usize) -> Vec<FabricBlockHandle> {
        let window_id = self.window_id_for(filename);
        let value = self.data.get(&filename.to_owned());
        let value = match value {
            None => self
                .data
                .entry(filename.to_owned())
                .or_insert_with(|| Data::with_capacity(offset + length))
                .downgrade(),
            Some(value) => {
                value.value().resize(offset + length);
                value
            }
        };
        let data_vec = value.value().read().unwrap();
        let start_block_id = offset / BLOCK_SIZE;
        let stop_block_id = Data::cast_data_length_to_total_block_count(offset + length) - 1;
        data_vec[start_block_id..=stop_block_id]
            .iter()
            .zip(start_block_id..=stop_block_id)
            .map(|(data, block_index)| Self::handle(window_id, block_index, data.len()))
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

        let path = match self.path_for(handle) {
            None => return Vec::new(),
            Some(path) => path,
        };
        let value = match self.data.get(&path) {
            None => return Vec::new(),
            Some(value) => value,
        };

        value.value().read_block(handle.block_index, offset, length)
    }

    fn write_fabric_block(&self, handle: &FabricBlockHandle, offset: usize, data: &[u8]) -> usize {
        if handle.kind != FabricKind::Cxl {
            return 0;
        }

        let path = match self.path_for(handle) {
            None => return 0,
            Some(path) => path,
        };
        let value = match self.data.get(&path) {
            None => return 0,
            Some(value) => value,
        };

        value.value().write_block(handle.block_index, offset, data)
    }

    fn remove(&self, filename: &str) {
        self.data.remove(filename);
        if let Some((_, window_id)) = self.path_windows.remove(filename) {
            self.window_paths.remove(&window_id);
        }
    }
}

impl DashMapDataStorage {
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

    fn path_for(&self, handle: &FabricBlockHandle) -> Option<String> {
        self.window_paths
            .get(&handle.window_id)
            .map(|path| path.value().to_owned())
    }

    fn handle(window_id: u64, block_index: usize, block_len: usize) -> FabricBlockHandle {
        FabricBlockHandle {
            kind: FabricKind::Cxl,
            window_id,
            block_index,
            block_len,
        }
    }
}
