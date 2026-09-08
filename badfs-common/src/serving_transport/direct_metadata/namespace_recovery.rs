//! Runtime index reuse after an explicitly authorized clean stop. Durable
//! namespace records remain the only source of truth; payload is never cleared.
use super::*;
use crate::namespace::NamespaceManifest;
use crate::serving_transport::clean_restart::CxlCleanRestartStore;

impl CxlDirectMetadataStore {
    /// Open an exclusively owned clean successor publisher on the same region.
    /// The caller must rebuild the accepted shard before opening Serving.
    pub fn open_namespace_successor(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        manifest: NamespaceManifest,
    ) -> io::Result<Self> {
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
        let old = load_root(&mapping, layout)?
            .ok_or_else(|| invalid("namespace successor root missing"))?;
        if old.authority_id != authority_id
            || old.format_generation != format
            || old.layout_digest != layout.layout_digest()
            || old.namespace_fingerprint != Some(manifest.fingerprint())
            || old.root_file_id != manifest.root()
            || old.dentry_capacity != layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES
            || old.inode_capacity != layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES
            || old.segment_generation >= current.serving_incarnation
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
        mapping
            .compare_exchange_u64(
                layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                old.publication_sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .map_err(|_| invalid("namespace successor root already claimed"))?;
        // Any error after the claim leaves an odd root: never publish partial
        // reset state or infer recovery completion from an interrupted attempt.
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
        Self::from_root(mapping, layout, root, Some(manifest))
    }
}
