use std::cmp::min;
use std::ops::Deref;
use std::sync::RwLock;

pub const BLOCK_SIZE: usize = 1 * 1024 * 1024;

#[derive(Debug)]
pub struct Block {
    data: Vec<u8>,
}

impl Block {
    pub fn new() -> Self {
        Self { data: Vec::new() }
    }

    pub fn resize(&mut self, length: usize) {
        debug_assert!(length <= BLOCK_SIZE);
        if self.data.len() < length {
            self.data.resize(length, 0);
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn read_at(&self, offset: usize, length: usize) -> Vec<u8> {
        if offset >= self.data.len() {
            return Vec::new();
        }

        let end = min(self.data.len(), offset + length);
        self.data[offset..end].to_vec()
    }

    pub fn write_at(&mut self, offset: usize, data: &[u8]) -> usize {
        if offset >= BLOCK_SIZE {
            return 0;
        }

        let length = min(data.len(), BLOCK_SIZE - offset);
        let end = offset + length;
        self.resize(end);
        self.data[offset..end].copy_from_slice(&data[..length]);
        length
    }
}

pub struct Data(RwLock<Vec<Block>>);

impl Data {
    pub fn cast_data_length_to_total_block_count(data_full_size: usize) -> usize {
        if data_full_size == 0 {
            0
        } else {
            (data_full_size - 1) / BLOCK_SIZE + 1
        }
    }

    pub fn with_capacity(data_size: usize) -> Self {
        let block_count = Self::cast_data_length_to_total_block_count(data_size);
        let data = Data {
            0: RwLock::new(Vec::with_capacity(block_count)),
        };
        data.resize(data_size);
        data
    }

    pub fn resize(&self, new_size: usize) {
        if new_size == 0 {
            return;
        }

        let mut guard = self.write().unwrap();
        let current_size = guard
            .last()
            .map(|last| (guard.len() - 1) * BLOCK_SIZE + last.len())
            .unwrap_or(0);
        if current_size >= new_size {
            return;
        }

        let target_block_count = Self::cast_data_length_to_total_block_count(new_size);
        guard.resize_with(target_block_count, Block::new);
        for (block_index, block) in guard.iter_mut().enumerate() {
            let block_start = block_index * BLOCK_SIZE;
            if block_start >= new_size {
                break;
            }

            let target_len = min(BLOCK_SIZE, new_size - block_start);
            block.resize(target_len);
        }
    }

    pub fn len(&self) -> usize {
        self.0.read().unwrap().len()
    }

    pub fn read_block(&self, block_index: usize, offset: usize, length: usize) -> Vec<u8> {
        let guard = self.0.read().unwrap();
        guard
            .get(block_index)
            .map(|block| block.read_at(offset, length))
            .unwrap_or_default()
    }

    pub fn write_block(&self, block_index: usize, offset: usize, data: &[u8]) -> usize {
        let mut guard = self.0.write().unwrap();
        guard
            .get_mut(block_index)
            .map(|block| block.write_at(offset, data))
            .unwrap_or(0)
    }
}

impl Deref for Data {
    type Target = RwLock<Vec<Block>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
