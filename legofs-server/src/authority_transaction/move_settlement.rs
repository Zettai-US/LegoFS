//! Local namespace completion is distinct from a transaction decision. Only
//! the attached namespace adapter can persist it after releasing local roles.
use super::*;
use legofs_common::namespace::NamespaceJournal;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum MoveOutcome {
    Commit,
    Abort,
    DraftAbort,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct MoveSettlement {
    pub transaction: TxId,
    pub digest: [u8; 32],
    pub outcome: MoveOutcome,
    pub decision: DurableStreamRef,
    pub namespace_sequence: u64,
    pub namespace_digest: [u8; 32],
}

impl AuthorityTransactionStore {
    pub(super) fn stream_ref(&self, sequence: u64) -> DurableStreamRef {
        DurableStreamRef {
            authority: self.authority,
            format_generation: self.format_generation,
            log_stream_generation: self.log_stream_generation,
            durable_seq: sequence,
        }
    }

    fn local_move_decision(
        &self,
        state: &TransactionState,
        tx: TxId,
    ) -> Result<(MoveOutcome, [u8; 32], DurableStreamRef), AuthorityTransactionError> {
        let (outcome, digest, sequence) =
            if let Some((digest, seq)) = state.move_draft_aborts.get(&tx) {
                (MoveOutcome::DraftAbort, *digest, *seq)
            } else if let Some((intent, seq)) = state.move_aborts.get(&tx) {
                (
                    MoveOutcome::Abort,
                    intent
                        .digest()
                        .map_err(|_| AuthorityTransactionError::Invalid)?,
                    *seq,
                )
            } else {
                let entry = state
                    .entries
                    .get(&tx)
                    .ok_or(AuthorityTransactionError::NotFound)?;
                if entry.directory_move.is_none() || entry.state != TxnMarkerState::COMMITTED {
                    return Err(AuthorityTransactionError::Conflict);
                }
                (MoveOutcome::Commit, entry.mutation_digest, entry.latest_seq)
            };
        let record = move_framing::read(&self.journal.reader(), sequence)?;
        let original = match (outcome, record) {
            (
                MoveOutcome::Commit,
                DurableTxnRecord::MoveCommit {
                    coordinator_decision,
                    ..
                },
            )
            | (
                MoveOutcome::Abort,
                DurableTxnRecord::MoveAbort {
                    coordinator_decision,
                    ..
                },
            )
            | (
                MoveOutcome::DraftAbort,
                DurableTxnRecord::MoveDraftAbort {
                    coordinator_decision,
                    ..
                },
            ) => coordinator_decision.unwrap_or_else(|| self.stream_ref(sequence)),
            _ => return Err(AuthorityTransactionError::NotDurable),
        };
        if original.authority != tx.coordinator_authority {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok((outcome, digest, original))
    }

    pub(super) fn validate_move_settlement(
        &self,
        state: &TransactionState,
        settled: &MoveSettlement,
    ) -> Result<(), AuthorityTransactionError> {
        let expected = self.local_move_decision(state, settled.transaction)?;
        if expected != (settled.outcome, settled.digest, settled.decision)
            || settled.namespace_digest == [0; 32]
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }

    fn check_namespace_settlement(
        &self,
        journal: &NamespaceJournal,
        settled: &MoveSettlement,
    ) -> Result<(), AuthorityTransactionError> {
        let shard = journal.state().map_err(|_| AuthorityTransactionError::Io)?;
        self.validate_directory_manifest(shard.manifest())?;
        if shard.authority() != self.authority
            || settled.transaction.coordinator_authority != shard.manifest().root().home_authority
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let expected = (settled.outcome == MoveOutcome::Commit).then_some(settled.digest);
        if shard.applied_control(settled.transaction) != expected {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }

    /// Caller holds the namespace application mutex and has checked that this
    /// transaction owns no remaining local admission keys or frozen views.
    pub(crate) fn record_move_settlement(
        &self,
        tx: TxId,
        journal: &NamespaceJournal,
    ) -> Result<DurableStreamRef, AuthorityTransactionError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let (outcome, digest, decision) = self.local_move_decision(&state, tx)?;
        if let Some((prior, sequence)) = state.move_settlements.get(&tx) {
            self.check_namespace_settlement(journal, prior)?;
            if journal
                .prefix_digest(prior.namespace_sequence)
                .map_err(|_| AuthorityTransactionError::NotDurable)?
                != prior.namespace_digest
            {
                return Err(AuthorityTransactionError::NotDurable);
            }
            return Ok(self.stream_ref(*sequence));
        }
        let (namespace_sequence, namespace_digest) = journal
            .accepted_cut()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let settlement = MoveSettlement {
            transaction: tx,
            digest,
            outcome,
            decision,
            namespace_sequence,
            namespace_digest,
        };
        self.check_namespace_settlement(journal, &settlement)?;
        // The intent's full cluster/map identity is checked independently of
        // member IDs. A draft has no complete intent, but its adapter was bound
        // to this store's manifest before it acquired any namespace reservation.
        let intent = state
            .entries
            .get(&tx)
            .and_then(|e| e.directory_move.as_ref())
            .or_else(|| state.move_aborts.get(&tx).map(|(intent, _)| intent));
        if intent.is_some_and(|intent| {
            intent.manifest
                != journal
                    .state()
                    .expect("checked journal")
                    .manifest()
                    .encode()
        }) {
            return Err(AuthorityTransactionError::Invalid);
        }
        let record = DurableTxnRecord::MoveSettled {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            settlement,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = record.durable_seq();
        Ok(self.stream_ref(record.durable_seq()))
    }

    /// Called before replay can repair a missing application. A recorded local
    /// completion must retain its exact namespace prefix and control marker.
    pub(crate) fn validate_namespace_move_settlements(
        &self,
        journal: &NamespaceJournal,
    ) -> Result<(), AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let mut cuts: Vec<_> = state
            .move_settlements
            .values()
            .map(|(settled, _)| settled)
            .collect();
        cuts.sort_by_key(|settled| settled.namespace_sequence);
        for settled in &cuts {
            self.check_namespace_settlement(journal, settled)?;
        }
        let sequences: Vec<_> = cuts
            .iter()
            .map(|settled| settled.namespace_sequence)
            .collect();
        let actual = journal
            .prefix_digests(&sequences)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        if actual
            .into_iter()
            .zip(cuts)
            .any(|(digest, settled)| digest != settled.namespace_digest)
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }
}
