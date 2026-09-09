//! Topology is reusable only after every fixed member has durably settled the
//! same original decision. Imported release never clears a different move.
use super::*;

impl AuthorityTransactionStore {
    pub fn move_release_evidence(
        &self,
        tx: TxId,
    ) -> Result<Option<DurableStreamRef>, AuthorityTransactionError> {
        if tx.coordinator_authority != self.authority {
            return Err(AuthorityTransactionError::Invalid);
        }
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        Ok(state
            .move_releases
            .get(&tx)
            .map(|(_, sequence)| self.stream_ref(*sequence)))
    }
    pub(super) fn validate_move_release(
        &self,
        state: &TransactionState,
        tx: TxId,
        digest: [u8; 32],
        settlements: &[DurableStreamRef],
        coordinator_release: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        let (local, local_sequence) = state
            .move_settlements
            .get(&tx)
            .ok_or(AuthorityTransactionError::NotDurable)?;
        if local.digest != digest
            || settlements.len() != self.participant_journals.len()
            || settlements
                .iter()
                .map(|reference| reference.authority)
                .ne(self.participant_journals.keys().copied())
        {
            return Err(AuthorityTransactionError::DependencyOpen);
        }
        for reference in settlements {
            let reader = self
                .participant_journals
                .get(&reference.authority)
                .ok_or(AuthorityTransactionError::DependencyOpen)?;
            reader
                .validate_durable_ref(*reference)
                .map_err(|_| AuthorityTransactionError::NotDurable)?;
            let DurableTxnRecord::MoveSettled {
                durable_seq,
                settlement,
            } = move_framing::read(reader, reference.durable_seq)?
            else {
                return Err(AuthorityTransactionError::NotDurable);
            };
            if reference.format_generation != self.format_generation
                || durable_seq != reference.durable_seq
                || settlement.transaction != tx
                || settlement.digest != digest
                || settlement.outcome != local.outcome
                || settlement.decision != local.decision
                || settlement.namespace_digest == [0; 32]
                || (reference.authority == self.authority
                    && (*reference != self.stream_ref(*local_sequence) || settlement != *local))
            {
                return Err(AuthorityTransactionError::NotDurable);
            }
        }
        if self.authority == tx.coordinator_authority {
            if coordinator_release.is_some()
                || (!state.move_releases.contains_key(&tx) && state.pending_topology != Some(tx))
            {
                return Err(AuthorityTransactionError::Conflict);
            }
        } else {
            let proof = coordinator_release.ok_or(AuthorityTransactionError::NotDurable)?;
            if proof.authority != tx.coordinator_authority
                || proof.format_generation != self.format_generation
            {
                return Err(AuthorityTransactionError::Invalid);
            }
            let reader = self
                .participant_journals
                .get(&proof.authority)
                .ok_or(AuthorityTransactionError::DependencyOpen)?;
            reader
                .validate_durable_ref(proof)
                .map_err(|_| AuthorityTransactionError::NotDurable)?;
            match move_framing::read(reader, proof.durable_seq)? {
                DurableTxnRecord::MoveRelease {
                    durable_seq,
                    txid,
                    mutation_digest,
                    settlements: original,
                    coordinator_release: None,
                } if durable_seq == proof.durable_seq
                    && txid == tx
                    && mutation_digest == digest
                    && original == settlements =>
                {
                    ()
                }
                _ => return Err(AuthorityTransactionError::NotDurable),
            }
        }
        Ok(())
    }

    /// Coordinator-only. Caller may present receipts in any order; the durable
    /// record is canonical and contains exactly one receipt for every member.
    pub fn release_directory_move(
        &self,
        tx: TxId,
        mut settlements: Vec<DurableStreamRef>,
    ) -> Result<DurableStreamRef, AuthorityTransactionError> {
        if self.authority != tx.coordinator_authority {
            return Err(AuthorityTransactionError::Invalid);
        }
        settlements.sort_by_key(|reference| reference.authority);
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let digest = state
            .move_settlements
            .get(&tx)
            .ok_or(AuthorityTransactionError::NotDurable)?
            .0
            .digest;
        self.validate_move_release(&state, tx, digest, &settlements, None)?;
        if let Some((_, sequence)) = state.move_releases.get(&tx) {
            return Ok(self.stream_ref(*sequence));
        }
        let record = DurableTxnRecord::MoveRelease {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            txid: tx,
            mutation_digest: digest,
            settlements,
            coordinator_release: None,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        Ok(self.stream_ref(record.durable_seq()))
    }

    pub fn import_move_release(
        &self,
        tx: TxId,
        proof: DurableStreamRef,
    ) -> Result<(), AuthorityTransactionError> {
        if proof.authority != tx.coordinator_authority
            || self.authority == tx.coordinator_authority
            || proof.format_generation != self.format_generation
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let reader = self
            .participant_journals
            .get(&proof.authority)
            .ok_or(AuthorityTransactionError::DependencyOpen)?;
        reader
            .validate_durable_ref(proof)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let DurableTxnRecord::MoveRelease {
            durable_seq,
            txid,
            mutation_digest,
            settlements,
            coordinator_release: None,
        } = move_framing::read(reader, proof.durable_seq)?
        else {
            return Err(AuthorityTransactionError::NotDurable);
        };
        if durable_seq != proof.durable_seq || txid != tx {
            return Err(AuthorityTransactionError::NotDurable);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        self.validate_move_release(&state, tx, mutation_digest, &settlements, Some(proof))?;
        if let Some((digest, _)) = state.move_releases.get(&tx) {
            return if *digest == mutation_digest {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Conflict)
            };
        }
        let record = DurableTxnRecord::MoveRelease {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            txid: tx,
            mutation_digest,
            settlements,
            coordinator_release: Some(proof),
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        Ok(())
    }
}
