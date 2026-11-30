//! Directory topology decisions retain their occupied slot through COMMIT/ABORT.
//! Namespace settlement and durable release must precede a subsequent move.
//! Application authorization and reservations are owned by NamespaceAuthority.
use super::*;

#[derive(Debug, Clone)]
pub struct RecoveredDirectoryMove {
    pub intent: DirectoryMoveIntent,
    pub prepared: PreparedParticipant,
    pub committed: bool,
    pub aborted: bool,
}

impl AuthorityTransactionStore {
    pub fn pending_topology(&self) -> Result<Option<TxId>, AuthorityTransactionError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?
            .pending_topology)
    }

    /// Startup enumeration, not a request-path scan. Include released identities:
    /// the root's empty pending slot does not prove peers imported its release.
    pub fn directory_move_recovery_transactions(
        &self,
    ) -> Result<Vec<TxId>, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let mut transactions: Vec<_> = state
            .entries
            .iter()
            .filter_map(|(tx, entry)| entry.directory_move.as_ref().map(|_| *tx))
            .chain(state.move_draft_aborts.keys().copied())
            .chain(state.move_releases.keys().copied())
            .chain(state.pending_topology)
            .filter(|tx| tx.coordinator_authority == self.authority)
            .collect();
        transactions.sort_by_key(|tx| (tx.coordinator_generation, tx.sequence));
        transactions.dedup();
        Ok(transactions)
    }

    pub(super) fn validate_move_membership(
        &self,
        intent: &DirectoryMoveIntent,
    ) -> Result<(), AuthorityTransactionError> {
        let manifest = intent
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        self.validate_directory_manifest(&manifest)?;
        if !manifest.authorities().contains(&self.authority) {
            return Err(AuthorityTransactionError::Invalid);
        }
        Ok(())
    }

    /// Caller must first drain and reserve its exact local participant roles.
    pub fn prepare_directory_move(
        &self,
        intent: DirectoryMoveIntent,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.prepare_directory_move_with_admission(intent, || {})
    }

    /// Recovery must resume every retained transaction: participants can differ
    /// between two operations on the same inode.
    pub fn directory_moves(
        &self,
    ) -> Result<Vec<RecoveredDirectoryMove>, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let mut result: Vec<_> = state
            .entries
            .iter()
            .filter_map(|(tx, entry)| {
                entry
                    .directory_move
                    .as_ref()
                    .map(|intent| RecoveredDirectoryMove {
                        intent: intent.clone(),
                        prepared: self.prepared_participant(*tx, entry),
                        committed: entry.state == TxnMarkerState::COMMITTED,
                        aborted: entry.state == TxnMarkerState::ABORTED,
                    })
            })
            .collect();
        result.sort_by_key(|entry| {
            (
                entry.intent.transaction.coordinator_authority,
                entry.intent.transaction.coordinator_generation,
                entry.intent.transaction.sequence,
            )
        });
        Ok(result)
    }
    pub(super) fn validate_move_decision(
        &self,
        txid: TxId,
        digest: [u8; 32],
        dependency_digest: [u8; 32],
        evidence: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        if self.authority == txid.coordinator_authority {
            return if evidence.is_none() {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Invalid)
            };
        }
        let checked = self.read_typed_decision(
            DecisionKind::DirectoryMove,
            txid,
            digest,
            evidence.ok_or(AuthorityTransactionError::NotDurable)?,
        )?;
        if checked.dependency_digest != dependency_digest {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }

    pub(crate) fn prepare_directory_move_with_admission(
        &self,
        intent: DirectoryMoveIntent,
        freeze: impl FnOnce(),
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.validate_move_membership(&intent)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state
            .pending_topology
            .is_some_and(|pending| pending != intent.transaction)
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        if state
            .pending_topology_intent
            .is_some_and(|digest| intent.digest().ok() != Some(digest))
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        if state.has_typed_abort(intent.transaction) {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some(entry) = state.entries.get(&intent.transaction) {
            if entry.directory_move.as_ref() != Some(&intent)
                || entry.state == TxnMarkerState::ABORTED
            {
                return Err(AuthorityTransactionError::Conflict);
            }
            freeze();
            return Ok(self.prepared_participant(intent.transaction, entry));
        }
        let marker_offset = state.next_marker_offset;
        if marker_offset
            .checked_add(TXN_MARKER_BYTES)
            .is_none_or(|end| end > self.marker_segment.length)
        {
            return Err(AuthorityTransactionError::Io);
        }
        let mut record = DurableTxnRecord::MovePrepare {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            intent: intent.clone(),
            origin_serving_incarnation: self.serving_incarnation,
            marker_offset,
        };
        freeze();
        // Reserve before I/O: failure may occur after the record/anchor write.
        // Only closed recovery or evidenced settlement may relinquish topology.
        move_framing::reserve(
            &mut state,
            intent.transaction,
            intent
                .digest()
                .map_err(|_| AuthorityTransactionError::Invalid)?,
        )?;
        self.append_move(&mut state, &mut record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        let entry = state
            .entries
            .get(&intent.transaction)
            .ok_or(AuthorityTransactionError::Io)?;
        self.publish_marker(intent.transaction, entry)?;
        Ok(self.prepared_participant(intent.transaction, entry))
    }

    pub fn directory_move(
        &self,
        txid: TxId,
    ) -> Result<RecoveredDirectoryMove, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        Ok(RecoveredDirectoryMove {
            intent: entry
                .directory_move
                .clone()
                .ok_or(AuthorityTransactionError::Invalid)?,
            prepared: self.prepared_participant(txid, entry),
            committed: entry.state == TxnMarkerState::COMMITTED,
            aborted: entry.state == TxnMarkerState::ABORTED,
        })
    }

    pub fn move_commit_evidence(
        &self,
        txid: TxId,
    ) -> Result<DurableStreamRef, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        if txid.coordinator_authority != self.authority
            || entry.directory_move.is_none()
            || entry.state != TxnMarkerState::COMMITTED
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(DurableStreamRef {
            authority: self.authority,
            format_generation: self.format_generation,
            log_stream_generation: self.log_stream_generation,
            durable_seq: entry.latest_seq,
        })
    }

    pub fn import_move_commit(
        &self,
        txid: TxId,
        evidence: DurableStreamRef,
    ) -> Result<(), AuthorityTransactionError> {
        if evidence.authority != txid.coordinator_authority
            || evidence.format_generation != self.format_generation
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let digest = {
            let state = self
                .state
                .lock()
                .map_err(|_| AuthorityTransactionError::Io)?;
            let entry = state
                .entries
                .get(&txid)
                .ok_or(AuthorityTransactionError::NotFound)?;
            if entry.directory_move.is_none() {
                return Err(AuthorityTransactionError::Invalid);
            }
            entry.mutation_digest
        };
        let checked =
            self.read_typed_decision(DecisionKind::DirectoryMove, txid, digest, evidence)?;
        // This also checks every exact typed prepare record before append.
        self.commit_validated(txid, digest, checked.dependencies, Some(evidence))
    }

    pub(super) fn validate_move_abort(
        &self,
        intent: &DirectoryMoveIntent,
        evidence: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        if self.authority == intent.transaction.coordinator_authority {
            return if evidence.is_none() {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Invalid)
            };
        }
        let reference = evidence.ok_or(AuthorityTransactionError::NotDurable)?;
        let decided = self.read_move_abort(
            intent.transaction,
            intent
                .digest()
                .map_err(|_| AuthorityTransactionError::Invalid)?,
            reference,
        )?;
        if decided == *intent {
            Ok(())
        } else {
            Err(AuthorityTransactionError::NotDurable)
        }
    }

    pub fn move_is_aborted(&self, txid: TxId) -> Result<bool, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        Ok(state.move_aborts.contains_key(&txid) || state.move_draft_aborts.contains_key(&txid))
    }

    pub fn record_move_abort(
        &self,
        intent: DirectoryMoveIntent,
        evidence: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        self.validate_move_membership(&intent)?;
        self.validate_move_abort(&intent, evidence)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state.move_draft_aborts.contains_key(&intent.transaction)
            || state.rename_aborts.contains_key(&intent.transaction)
            || state.directory_aborts.contains_key(&intent.transaction)
            || state.file_aborts.contains_key(&intent.transaction)
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some((previous, _)) = state.move_aborts.get(&intent.transaction) {
            return if previous == &intent {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Conflict)
            };
        }
        match state.entries.get(&intent.transaction) {
            Some(entry)
                if entry.directory_move.as_ref() == Some(&intent)
                    && entry.state == TxnMarkerState::PREPARED => {}
            None if evidence.is_some() => {}
            _ => return Err(AuthorityTransactionError::Conflict),
        }
        let mut record = DurableTxnRecord::MoveAbort {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            intent: intent.clone(),
            coordinator_decision: evidence,
        };
        self.append_move(&mut state, &mut record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        if let Some(entry) = state.entries.get(&intent.transaction) {
            self.publish_marker(intent.transaction, entry)?;
        }
        Ok(())
    }

    pub fn move_abort_evidence(
        &self,
        txid: TxId,
    ) -> Result<DurableStreamRef, AuthorityTransactionError> {
        if self.authority != txid.coordinator_authority {
            return Err(AuthorityTransactionError::Invalid);
        }
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let (_, sequence) = state
            .move_aborts
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotDurable)?;
        Ok(DurableStreamRef {
            authority: self.authority,
            format_generation: self.format_generation,
            log_stream_generation: self.log_stream_generation,
            durable_seq: *sequence,
        })
    }
}
