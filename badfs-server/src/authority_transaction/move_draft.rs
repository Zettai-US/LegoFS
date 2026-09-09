//! A coordinator may abandon an incomplete move intent without its lost body.
//! This decides only cancellation, never application or topology-slot release.
use super::*;
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct MoveDraftCancellation {
    pub transaction: TxId,
    pub mutation_digest: [u8; 32],
    pub decision: DurableStreamRef,
}
impl AuthorityTransactionStore {
    pub fn cancel_move_draft(
        &self,
        tx: TxId,
    ) -> Result<MoveDraftCancellation, AuthorityTransactionError> {
        if tx.coordinator_authority != self.authority
            || tx.coordinator_generation != self.format_generation
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        // An I/O error might have accepted the final PREPARE fragment without
        // updating live state. Never use that stale state as absence evidence.
        if self
            .journal
            .durable_prefix()
            .map_err(map_journal_runtime_error)?
            != state.durable_prefix
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        if let Some((digest, sequence)) = state.move_draft_aborts.get(&tx) {
            return Ok(self.draft_cancellation(tx, *digest, *sequence));
        }
        if state.pending_topology != Some(tx)
            || state.entries.contains_key(&tx)
            || state.has_typed_abort(tx)
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        let digest = state
            .pending_topology_intent
            .ok_or(AuthorityTransactionError::Invalid)?;
        let record = DurableTxnRecord::MoveDraftAbort {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            txid: tx,
            mutation_digest: digest,
            coordinator_decision: None,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        Ok(self.draft_cancellation(tx, digest, record.durable_seq()))
    }
    fn draft_cancellation(
        &self,
        transaction: TxId,
        mutation_digest: [u8; 32],
        sequence: u64,
    ) -> MoveDraftCancellation {
        MoveDraftCancellation {
            transaction,
            mutation_digest,
            decision: DurableStreamRef {
                authority: self.authority,
                format_generation: self.format_generation,
                log_stream_generation: self.log_stream_generation,
                durable_seq: sequence,
            },
        }
    }
    pub(super) fn validate_move_draft_decision(
        &self,
        tx: TxId,
        digest: [u8; 32],
        decision: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        tx.validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        if tx.coordinator_generation != self.format_generation
            || digest == [0; 32]
            || !self
                .participant_journals
                .contains_key(&tx.coordinator_authority)
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        if self.authority == tx.coordinator_authority {
            return if decision.is_none() {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Invalid)
            };
        }
        let proof = decision.ok_or(AuthorityTransactionError::NotDurable)?;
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
            DurableTxnRecord::MoveDraftAbort {
                durable_seq,
                txid,
                mutation_digest,
                coordinator_decision: None,
            } if durable_seq == proof.durable_seq && txid == tx && mutation_digest == digest => {
                Ok(())
            }
            _ => Err(AuthorityTransactionError::NotDurable),
        }
    }
    pub fn import_move_draft_cancellation(
        &self,
        cancellation: MoveDraftCancellation,
    ) -> Result<(), AuthorityTransactionError> {
        let MoveDraftCancellation {
            transaction: tx,
            mutation_digest: digest,
            decision,
        } = cancellation;
        self.validate_move_draft_decision(tx, digest, Some(decision))?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if let Some((previous, _)) = state.move_draft_aborts.get(&tx) {
            return if *previous == digest {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Conflict)
            };
        }
        check(&state, tx, digest, true)?;
        let record = DurableTxnRecord::MoveDraftAbort {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            txid: tx,
            mutation_digest: digest,
            coordinator_decision: Some(decision),
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        if let Some(entry) = state.entries.get(&tx) {
            self.publish_marker(tx, entry)?;
        }
        Ok(())
    }
}
pub(super) fn check(
    state: &TransactionState,
    tx: TxId,
    digest: [u8; 32],
    imported: bool,
) -> Result<(), AuthorityTransactionError> {
    if digest == [0; 32]
        || state.has_typed_abort(tx)
        || (state.pending_topology == Some(tx) && state.pending_topology_intent != Some(digest))
    {
        return Err(AuthorityTransactionError::Conflict);
    }
    match state.entries.get(&tx) {
        Some(entry)
            if imported
                && entry.directory_move.is_some()
                && entry.mutation_digest == digest
                && entry.state == TxnMarkerState::PREPARED =>
        {
            ()
        }
        None if imported
            || state.pending_topology.is_none()
            || (state.pending_topology == Some(tx)
                && state.pending_topology_intent == Some(digest)) =>
        {
            ()
        }
        _ => return Err(AuthorityTransactionError::Conflict),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancellation_record_retains_slot_without_accepted_fragment() {
        let mut state = TransactionState {
            directory_aborts: HashMap::new(),
            file_aborts: HashMap::new(),
            rename_aborts: HashMap::new(),
            move_aborts: HashMap::new(),
            move_draft_aborts: HashMap::new(),
            move_settlements: HashMap::new(),
            move_releases: HashMap::new(),
            pending_topology: None,
            pending_topology_intent: None,
            directory_barriers: HashMap::new(),
            durable_prefix: 0,
            next_marker_offset: 0,
            entries: HashMap::new(),
            active_dentries: HashMap::new(),
            active_files: HashMap::new(),
        };
        let tx = TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 1,
        };
        apply_record(
            &mut state,
            &DurableTxnRecord::MoveDraftAbort {
                durable_seq: 1,
                txid: tx,
                mutation_digest: [9; 32],
                coordinator_decision: None,
            },
        )
        .unwrap();
        assert_eq!(state.pending_topology, Some(tx));
        assert_eq!(state.pending_topology_intent, Some([9; 32]));
        assert!(state.has_typed_abort(tx));
        // Appending settlement/release kinds must not renumber retained logs.
        let encoded = log_codec()
            .serialize(&DurableTxnRecord::MoveDraftAbort {
                durable_seq: 1,
                txid: tx,
                mutation_digest: [9; 32],
                coordinator_decision: None,
            })
            .unwrap();
        assert_eq!(&encoded[..4], &16u32.to_le_bytes());
        let other = TxId { sequence: 2, ..tx };
        assert!(apply_record(
            &mut state,
            &DurableTxnRecord::MoveDraftAbort {
                durable_seq: 2,
                txid: other,
                mutation_digest: [8; 32],
                coordinator_decision: None
            }
        )
        .is_err());
        assert_eq!(state.pending_topology, Some(tx));
    }
}
