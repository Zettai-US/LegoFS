//! Derived runtime index for retained general arena allocations. Logical size
//! is supplied by the backend, never inferred from a DAX mapping envelope.
//! Lifecycle state owns eligibility and serializes every index mutation.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
pub(super) struct ArenaReuseIndex {
    classes: BTreeMap<usize, BTreeSet<u64>>,
    lengths: BTreeMap<u64, usize>,
}

impl ArenaReuseIndex {
    pub(super) fn update(&mut self, extent: u64, length: Option<usize>) {
        self.remove(extent);
        if let Some(length) = length {
            self.lengths.insert(extent, length);
            self.classes.entry(length).or_default().insert(extent);
        }
    }

    pub(super) fn remove(&mut self, extent: u64) {
        if let Some(length) = self.lengths.remove(&extent) {
            let class = self.classes.get_mut(&length).expect("indexed extent class");
            class.remove(&extent);
            if class.is_empty() {
                self.classes.remove(&length);
            }
        }
    }

    /// One size-class lookup and at most count entries; unrelated free extents
    /// are never visited. The caller revalidates selected canonical records.
    pub(super) fn candidates(&self, length: usize, count: usize) -> Vec<u64> {
        self.classes.get(&length).map_or_else(Vec::new, |class| {
            class.iter().take(count).copied().collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_is_bounded_and_reclassification_removes_old_entries() {
        let mut index = ArenaReuseIndex::default();
        for id in 1..=10_000 {
            index.update(id, Some(4096));
        }
        for id in [20_003, 20_001, 20_002] {
            index.update(id, Some(65536));
        }
        assert_eq!(index.candidates(65536, 2), vec![20_001, 20_002]);
        assert!(index.candidates(65536, 0).is_empty());
        assert!(index.candidates(16384, 64).is_empty());
        index.update(20_001, Some(4096));
        index.update(20_002, None);
        assert_eq!(index.candidates(65536, 64), vec![20_003]);
        index.remove(20_003);
        index.remove(20_003);
        assert!(index.candidates(65536, 1).is_empty());
        assert!(!index.classes.contains_key(&65536));
        assert_eq!(index.lengths.len(), 10_001);
    }
}
