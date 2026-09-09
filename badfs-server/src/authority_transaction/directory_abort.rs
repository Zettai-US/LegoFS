//! A coordinator ABORT excludes COMMIT under the same durable-store mutex.
//! Participants retain a cancellation tombstone even if PREPARE never arrived.
use super::*;

impl AuthorityTransactionStore {
    pub(super) fn validate_directory_abort(
        &self,
        intent: &DirectoryBarrierIntent,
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
            DurableTxnRecord::DirectoryAbort {
                durable_seq,
                intent: decided,
                coordinator_decision: None,
            } if durable_seq == reference.durable_seq && decided == *intent => Ok(()),
            _ => Err(AuthorityTransactionError::NotDurable),
        }
    }

    pub fn directory_is_aborted(&self, txid: TxId) -> Result<bool, AuthorityTransactionError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?
            .directory_aborts
            .contains_key(&txid))
    }

    /// No timeout calls this method. An explicit coordinator cancellation or
    /// verified import chooses the irreversible terminal decision.
    pub fn record_directory_abort(
        &self,
        intent: DirectoryBarrierIntent,
        evidence: Option<DurableStreamRef>,
    ) -> Result<(), AuthorityTransactionError> {
        self.validate_directory_membership(&intent)?;
        self.validate_directory_abort(&intent, evidence)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state.move_draft_aborts.contains_key(&intent.transaction)
            || state.move_aborts.contains_key(&intent.transaction)
            || state.file_aborts.contains_key(&intent.transaction)
            || state.rename_aborts.contains_key(&intent.transaction)
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some((previous, _)) = state.directory_aborts.get(&intent.transaction) {
            return if previous == &intent {
                Ok(())
            } else {
                Err(AuthorityTransactionError::Conflict)
            };
        }
        match state.entries.get(&intent.transaction) {
            Some(entry)
                if entry.directory_barrier.as_ref() == Some(&intent)
                    && entry.state == TxnMarkerState::PREPARED => {}
            None if evidence.is_some() => {}
            _ => return Err(AuthorityTransactionError::Conflict),
        }
        let record = DurableTxnRecord::DirectoryAbort {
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

    pub fn directory_abort_evidence(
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
            .directory_aborts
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
