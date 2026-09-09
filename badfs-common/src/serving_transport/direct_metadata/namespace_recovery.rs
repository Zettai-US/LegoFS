//! Runtime index reuse after an explicitly authorized clean stop. Durable
//! namespace records remain the only source of truth; payload is never cleared.
use super::*;
use crate::namespace::{NamespaceJournal, NamespaceManifest};
mod intent;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryStage {
    IntentPersisted,
    RootClaimed,
    RecordsCleared,
    RootPublished,
}
use crate::serving_transport::clean_restart::CxlCleanRestartStore;

impl CxlDirectMetadataStore {
    /// Open an exclusively owned clean successor publisher on the same region.
    /// The caller must rebuild the accepted shard before opening Serving.
    pub fn open_namespace_successor(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        manifest: NamespaceManifest,
        journal: &mut NamespaceJournal,
    ) -> io::Result<Self> {
        Self::open_namespace_successor_with_replay(
            mapping,
            layout,
            authority_id,
            manifest,
            journal,
            |_| Ok(()),
        )
    }

    /// Run data replay only after exact clean-successor admission and durable
    /// rebuild-prefix acceptance, but before touching runtime metadata records.
    /// Replay must be restartable; failure leaves the gate Recovering.
    pub fn open_namespace_successor_with_replay(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        manifest: NamespaceManifest,
        journal: &mut NamespaceJournal,
        replay: impl FnOnce(&NamespaceJournal) -> io::Result<()>,
    ) -> io::Result<Self> {
        Self::open_namespace_successor_inner(
            mapping,
            layout,
            authority_id,
            manifest,
            journal,
            replay,
            |_| Ok(()),
        )
    }

    fn open_namespace_successor_inner(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        manifest: NamespaceManifest,
        journal: &mut NamespaceJournal,
        replay: impl FnOnce(&NamespaceJournal) -> io::Result<()>,
        mut progress: impl FnMut(RecoveryStage) -> io::Result<()>,
    ) -> io::Result<Self> {
        let shard = journal.state()?;
        if shard.manifest() != &manifest || shard.authority() != authority_id {
            return Err(invalid("namespace recovery WAL identity mismatch"));
        }
        let wal_sequence = shard.sequence();
        validate_direct_metadata_geometry(layout)?;
        if !manifest.authorities().contains(&authority_id) {
            return Err(invalid("namespace successor is not a manifest member"));
        }
        let format = manifest.format_generation();
        let gate = CxlServingGate::open(mapping.clone(), layout, authority_id, format)
            .map_err(|_| invalid("namespace successor gate unavailable"))?;
        let current = gate
            .current()
            .map_err(|_| invalid("namespace successor gate invalid"))?;
        let records = CxlCleanRestartStore::open(mapping.clone(), layout, authority_id, format)
            .map_err(|_| invalid("namespace successor records unavailable"))?;
        let certificate = records
            .read_certificate()
            .map_err(|_| invalid("namespace stop certificate invalid"))?
            .ok_or_else(|| invalid("namespace stop certificate missing"))?;
        let authorization = records
            .read_authorization(&certificate)
            .map_err(|_| invalid("namespace successor authorization invalid"))?
            .ok_or_else(|| invalid("namespace successor authorization missing"))?;
        let expected = certificate
            .closed_gate
            .transition(
                ServingGateState::CleanStopped,
                certificate.closed_gate.serving_incarnation,
            )
            .and_then(|stopped| {
                stopped.transition_recovering(
                    authorization.target_serving_incarnation,
                    authorization.controller_term,
                    authorization.controller_token,
                )
            })
            .map_err(|_| invalid("namespace successor transition invalid"))?;
        if current != expected
            || current.publication_generation != authorization.target_recovering_gate_generation
        {
            return Err(invalid(
                "namespace successor requires exact Recovering publication",
            ));
        }
        let raw_sequence = mapping.load_u64(
            layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            Ordering::Acquire,
        )?;
        let visible = load_root(&mapping, layout)?;
        let previous = match intent::read(&mapping, layout) {
            Ok(previous) => previous,
            // A torn very first intent cannot have authorized a reset. Repair
            // only when the old, complete runtime root is still untouched.
            Err(error)
                if error.kind() != io::ErrorKind::Unsupported
                    && visible.is_some_and(|r| {
                        r.state == DirectMetadataRootState::Ready
                            && r.segment_generation < current.serving_incarnation
                    }) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        if previous.is_some_and(|r| {
            r.gate.authority_id != authority_id
                || r.gate.format_generation != format
                || r.gate.layout_digest != layout.layout_digest()
                || r.old.namespace_fingerprint != Some(manifest.fingerprint())
        }) {
            return Err(invalid(
                "namespace rebuild intent belongs to another identity",
            ));
        }
        if let Some(saved) = previous {
            if journal.prefix_digest(saved.wal_sequence)? != saved.wal_digest {
                return Err(invalid(
                    "namespace WAL differs from the recorded rebuild prefix",
                ));
            }
        }
        let wal_digest = journal.prefix_digest(wal_sequence)?;
        let generation = previous.map_or(Ok(1), |r| {
            r.generation
                .checked_add(1)
                .ok_or_else(|| invalid("namespace rebuild generation exhausted"))
        })?;
        let old = if let Some(saved) = previous.filter(|r| r.gate == current) {
            if wal_sequence < saved.wal_sequence {
                return Err(invalid("namespace WAL precedes the recorded rebuild cut"));
            }
            // A torn descriptor is irrelevant after a durable, exact intent.
            // Reserve beyond every earlier planned cut, including attempts
            // that stopped before publishing it.
            DirectMetadataRootSnapshot {
                publication_sequence: (raw_sequence & !1).max(saved.next.publication_sequence),
                grace_sequence: saved
                    .next
                    .grace_sequence
                    .max(visible.map_or(0, |r| r.grace_sequence)),
                ..saved.next
            }
        } else {
            let old = visible
                .ok_or_else(|| invalid("namespace successor root missing without intent"))?;
            if old.state != DirectMetadataRootState::Ready
                || old.segment_generation >= current.serving_incarnation
                || previous.is_some_and(|r| {
                    r.gate.serving_incarnation >= current.serving_incarnation
                        || r.wal_sequence > wal_sequence
                })
            {
                return Err(invalid(
                    "namespace successor has no applicable rebuild intent",
                ));
            }
            old
        };
        if old.authority_id != authority_id
            || old.format_generation != format
            || old.layout_digest != layout.layout_digest()
            || old.namespace_fingerprint != Some(manifest.fingerprint())
            || old.root_file_id != manifest.root()
            || old.dentry_capacity != layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES
            || old.inode_capacity != layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES
            || old.segment_generation > current.serving_incarnation
        {
            return Err(invalid(
                "namespace successor root identity mismatch or already recovered",
            ));
        }
        // Readers publish admission before loading Gate. Once Recovering is
        // visible, new readers cannot touch records; all earlier readers must
        // have left. A busy or entering slot rejects recovery without mutation.
        for id in 0..layout.max_clients {
            let lane = layout
                .lane(id)
                .map_err(|_| invalid("namespace reader slot invalid"))?;
            if mapping.load_u64(lane.direct_reader_active_offset, Ordering::Acquire)? != 0 {
                return Err(invalid("namespace successor still has admitted readers"));
            }
        }
        let odd = old
            .publication_sequence
            .checked_add(1)
            .ok_or_else(|| invalid("namespace publication exhausted"))?;
        let root = DirectMetadataRootSnapshot {
            segment_generation: current.serving_incarnation,
            publication_sequence: old
                .publication_sequence
                .checked_add(2)
                .ok_or_else(|| invalid("namespace publication exhausted"))?,
            grace_sequence: old
                .grace_sequence
                .checked_add(1)
                .filter(|value| *value != u64::MAX)
                .ok_or_else(|| invalid("namespace grace exhausted"))?,
            state: DirectMetadataRootState::Ready,
            ..old
        };
        let payload = root.encode_le()?;
        if gate
            .current()
            .map_err(|_| invalid("namespace successor gate changed"))?
            != current
        {
            return Err(invalid("namespace successor gate changed"));
        }
        intent::persist(
            &mapping,
            layout,
            intent::RebuildIntent {
                generation,
                wal_sequence,
                wal_digest,
                gate: current,
                old,
                next: root,
            },
        )?;
        progress(RecoveryStage::IntentPersisted)?;
        replay(journal)?;
        if gate
            .current()
            .map_err(|_| invalid("namespace successor gate changed"))?
            != current
        {
            return Err(invalid(
                "namespace successor gate changed during data replay",
            ));
        }
        mapping
            .compare_exchange_u64(
                layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                raw_sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .map_err(|_| invalid("namespace successor root already claimed"))?;
        progress(RecoveryStage::RootClaimed)?;
        // Errors stay closed. A later holder of the WAL lock can resume using
        // the persisted intent; the odd root alone never authorizes that reset.
        for (offset, length) in [
            (layout.metadata_dentry_offset, layout.metadata_dentry_length),
            (layout.metadata_inode_offset, layout.metadata_inode_length),
            (layout.metadata_layout_offset, layout.metadata_layout_length),
        ] {
            mapping.zero(
                offset,
                usize::try_from(length).map_err(|_| invalid("namespace range too large"))?,
            )?;
        }
        progress(RecoveryStage::RecordsCleared)?;
        if gate
            .current()
            .map_err(|_| invalid("namespace successor gate changed"))?
            != current
        {
            return Err(invalid("namespace successor gate changed"));
        }
        mapping.write(
            layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            &payload,
        )?;
        mapping.store_u64(
            layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            root.publication_sequence,
            Ordering::Release,
        )?;
        progress(RecoveryStage::RootPublished)?;
        Self::from_root(mapping, layout, root, Some(manifest))
    }
}

#[cfg(test)]
mod tests;
