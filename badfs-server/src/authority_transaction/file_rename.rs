//! Typed file transactions retain every intent, not only the latest per inode.
//! Application authorization and reservations are owned by NamespaceAuthority.
use super::*;

#[derive(Debug, Clone)]
pub struct RecoveredFileRename {
    pub intent: FileRenameIntent,
    pub prepared: PreparedParticipant,
    pub committed: bool,
    pub aborted: bool,
}

impl AuthorityTransactionStore {
    pub(super) fn validate_rename_membership(
        &self,
        intent: &FileRenameIntent,
    ) -> Result<(), AuthorityTransactionError> {
        let manifest = intent
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        self.validate_directory_manifest(&manifest)?;
        if !intent
            .participants()
            .map_err(|_| AuthorityTransactionError::Invalid)?
            .contains_key(&self.authority)
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        Ok(())
    }

    /// Caller must first drain and reserve its exact local participant roles.
    pub fn prepare_file_rename(
        &self,
        intent: FileRenameIntent,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.prepare_file_rename_with_admission(intent, || {})
    }

    /// Recovery must resume every retained transaction: participants can differ
    /// between two operations on the same inode.
    pub fn file_renames(&self) -> Result<Vec<RecoveredFileRename>, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let mut result: Vec<_> = state
            .entries
            .iter()
            .filter_map(|(tx, entry)| {
                entry
                    .file_rename
                    .as_ref()
                    .map(|intent| RecoveredFileRename {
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
    pub(super) fn validate_rename_decision(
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
            DecisionKind::FileRename,
            txid,
            digest,
            evidence.ok_or(AuthorityTransactionError::NotDurable)?,
        )?;
        if checked.dependency_digest != dependency_digest {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }

    pub(crate) fn prepare_file_rename_with_admission(
        &self,
        intent: FileRenameIntent,
        freeze: impl FnOnce(),
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.validate_rename_membership(&intent)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state.has_typed_abort(intent.transaction) {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some(entry) = state.entries.get(&intent.transaction) {
            if entry.file_rename.as_ref() != Some(&intent) || entry.state == TxnMarkerState::ABORTED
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
        let record = DurableTxnRecord::RenamePrepare {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            intent: intent.clone(),
            origin_serving_incarnation: self.serving_incarnation,
            marker_offset,
        };
        freeze();
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        let entry = state
            .entries
            .get(&intent.transaction)
            .ok_or(AuthorityTransactionError::Io)?;
        self.publish_marker(intent.transaction, entry)?;
        Ok(self.prepared_participant(intent.transaction, entry))
    }

    pub fn file_rename(
        &self,
        txid: TxId,
    ) -> Result<RecoveredFileRename, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        Ok(RecoveredFileRename {
            intent: entry
                .file_rename
                .clone()
                .ok_or(AuthorityTransactionError::Invalid)?,
            prepared: self.prepared_participant(txid, entry),
            committed: entry.state == TxnMarkerState::COMMITTED,
            aborted: entry.state == TxnMarkerState::ABORTED,
        })
    }

    pub fn rename_commit_evidence(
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
            || entry.file_rename.is_none()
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

    pub fn import_rename_commit(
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
            if entry.file_rename.is_none() {
                return Err(AuthorityTransactionError::Invalid);
            }
            entry.mutation_digest
        };
        let checked = self.read_typed_decision(DecisionKind::FileRename, txid, digest, evidence)?;
        // This also checks every exact typed prepare record before append.
        self.commit_validated(txid, digest, checked.dependencies, Some(evidence))
    }

    pub(super) fn validate_rename_abort(
        &self,
        intent: &FileRenameIntent,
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
        if reference.authority != intent.transaction.coordinator_authority
            || reference.format_generation != self.format_generation
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let reader = self
            .participant_journals
            .get(&reference.authority)
            .ok_or(AuthorityTransactionError::DependencyOpen)?;
        reader
            .validate_durable_ref(reference)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let body = reader
            .read_record(reference.durable_seq)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let record: DurableTxnRecord = log_codec()
            .deserialize(&body)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        match record {
            DurableTxnRecord::RenameAbort {
                durable_seq,
                intent: decided,
                coordinator_decision: None,
            } if durable_seq == reference.durable_seq && decided == *intent => Ok(()),
            _ => Err(AuthorityTransactionError::NotDurable),
        }
    }

    pub fn rename_is_aborted(&self, txid: TxId) -> Result<bool, AuthorityTransactionError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?
            .rename_aborts
            .contains_key(&txid))
    }

    pub fn record_rename_abort(
        &self,
        intent: FileRenameIntent,
        evidence: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        self.validate_rename_membership(&intent)?;
        self.validate_rename_abort(&intent, evidence)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state.move_draft_aborts.contains_key(&intent.transaction)
            || state.move_aborts.contains_key(&intent.transaction)
            || state.directory_aborts.contains_key(&intent.transaction)
            || state.file_aborts.contains_key(&intent.transaction)
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some((previous, _)) = state.rename_aborts.get(&intent.transaction) {
            return if previous == &intent {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Conflict)
            };
        }
        match state.entries.get(&intent.transaction) {
            Some(entry)
                if entry.file_rename.as_ref() == Some(&intent)
                    && entry.state == TxnMarkerState::PREPARED => {}
            None if evidence.is_some() => {}
            _ => return Err(AuthorityTransactionError::Conflict),
        }
        let record = DurableTxnRecord::RenameAbort {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            intent: intent.clone(),
            coordinator_decision: evidence,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        if let Some(entry) = state.entries.get(&intent.transaction) {
            self.publish_marker(intent.transaction, entry)?;
        }
        Ok(())
    }

    pub fn rename_abort_evidence(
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
            .rename_aborts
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
