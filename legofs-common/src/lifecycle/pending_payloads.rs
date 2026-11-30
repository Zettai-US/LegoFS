//! Process-local indexes for immutable, not-yet-durable payload dependencies.
use super::{DeferredPayloadDependency, Error, PayloadPersistDependencyId};
use std::collections::{BTreeMap, HashMap, HashSet};

type ProofKey = (u64, PayloadPersistDependencyId);

#[derive(Default)]
pub(super) struct PendingPayloads {
    by_proof: HashMap<ProofKey, DeferredPayloadDependency>,
    by_epoch: BTreeMap<u64, Vec<ProofKey>>,
}

impl PendingPayloads {
    pub(super) fn len(&self) -> usize {
        self.by_proof.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.by_proof.is_empty()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &DeferredPayloadDependency> {
        self.through(u64::MAX)
    }

    pub(super) fn through(&self, epoch: u64) -> impl Iterator<Item = &DeferredPayloadDependency> {
        self.by_epoch
            .range(..=epoch)
            .flat_map(|(_, keys)| keys)
            .map(move |key| &self.by_proof[key])
    }

    pub(super) fn find_proof(
        &self,
        writer: u64,
        id: PayloadPersistDependencyId,
    ) -> Option<&DeferredPayloadDependency> {
        self.by_proof.get(&(writer, id))
    }

    /// Validate the entire fresh batch before changing either index. Replay is
    /// handled by the lifecycle operation table, never by replacing a pending
    /// dependency with the same identity and possibly different dirty ranges.
    pub(super) fn extend(&mut self, batch: Vec<DeferredPayloadDependency>) -> Result<(), Error> {
        let mut keys = HashSet::with_capacity(batch.len());
        for dependency in &batch {
            let key = (dependency.writer_domain_id, dependency.dependency_id());
            if self.by_proof.contains_key(&key) || !keys.insert(key) {
                return Err(Error::Invalid);
            }
        }
        for dependency in batch {
            let key = (dependency.writer_domain_id, dependency.dependency_id());
            self.by_epoch
                .entry(dependency.layout_epoch)
                .or_default()
                .push(key);
            self.by_proof.insert(key, dependency);
        }
        Ok(())
    }

    /// Caller validates persistence ownership for the whole prefix first.
    /// Move completed entries; neither copy dirty ranges nor scan the suffix.
    pub(super) fn take_through(&mut self, epoch: u64) -> Vec<DeferredPayloadDependency> {
        let mut completed = Vec::new();
        while self
            .by_epoch
            .first_key_value()
            .is_some_and(|(key, _)| *key <= epoch)
        {
            let (_, keys) = self.by_epoch.pop_first().expect("prefix exists");
            completed.extend(keys.into_iter().map(|key| {
                self.by_proof
                    .remove(&key)
                    .expect("epoch/proof indexes agree")
            }));
        }
        completed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fabric::FabricRegionId;
    use crate::lifecycle::{LifecyclePhysicalRef, PayloadPublicationIdentity};

    fn dependency(epoch: u64, op: u64) -> DeferredPayloadDependency {
        DeferredPayloadDependency {
            region_id: FabricRegionId::from_u128(1),
            allocation_generation: 1,
            writer_domain_id: 7,
            file_id: 9,
            publication_identity: PayloadPublicationIdentity::LayoutEpoch(epoch),
            layout_epoch: epoch,
            op_id: op,
            extent_id: op,
            extent_generation: 1,
            mapping_offset: 0,
            mapping_length: 4096,
            data_offset: 0,
            data_length: 4096,
            range_count: 1,
            range_bytes: 4,
            range_set_digest: [1; 32],
            physical: LifecyclePhysicalRef::LegacyWindow {
                window_id: 1,
                block_index: 0,
            },
            persist_ranges: vec![(0, 4)],
        }
    }

    #[test]
    fn indexed_prefix_matches_filter_with_out_of_order_epochs_and_retains_suffix() {
        let input = vec![
            dependency(20, 1),
            dependency(3, 2),
            dependency(8, 3),
            dependency(3, 4),
        ];
        let mut pending = PendingPayloads::default();
        pending.extend(input.clone()).unwrap();
        for epoch in [0, 3, 7, 8, 19, 20, u64::MAX] {
            let mut expected: Vec<_> = input
                .iter()
                .filter(|d| d.layout_epoch <= epoch)
                .cloned()
                .collect();
            expected.sort_by_key(|d| d.layout_epoch);
            assert_eq!(
                pending.through(epoch).cloned().collect::<Vec<_>>(),
                expected
            );
        }
        let ranges = pending
            .find_proof(7, input[1].dependency_id())
            .unwrap()
            .persist_ranges
            .as_ptr();
        let completed = pending.take_through(3);
        assert_eq!(completed.len(), 2);
        assert_eq!(
            completed[0].persist_ranges.as_ptr(),
            ranges,
            "completion moves dirty ranges"
        );
        assert!(pending.find_proof(7, input[1].dependency_id()).is_none());
        assert_eq!(
            pending.find_proof(7, input[0].dependency_id()),
            Some(&input[0])
        );
        assert_eq!(pending.len(), 2);
        assert_eq!(pending.take_through(u64::MAX).len(), 2);
        assert!(pending.is_empty());
    }

    #[test]
    fn duplicate_batch_is_atomic_and_proof_lookup_requires_exact_writer_and_publication() {
        let dep = dependency(1, 1);
        let mut pending = PendingPayloads::default();
        pending.extend(vec![dep.clone()]).unwrap();
        assert!(matches!(
            pending.extend(vec![dependency(2, 2), dep.clone()]),
            Err(Error::Invalid)
        ));
        assert_eq!(pending.len(), 1);
        assert!(matches!(
            pending.extend(vec![dependency(2, 2), dependency(2, 2)]),
            Err(Error::Invalid)
        ));
        assert_eq!(pending.len(), 1);
        assert!(pending.find_proof(8, dep.dependency_id()).is_none());
        let mut wrong = dep.dependency_id();
        wrong.publication_identity = PayloadPublicationIdentity::LayoutEpoch(2);
        assert!(pending.find_proof(7, wrong).is_none());
        assert_eq!(pending.find_proof(7, dep.dependency_id()), Some(&dep));
    }
}
