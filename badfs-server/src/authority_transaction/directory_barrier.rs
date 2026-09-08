//! Typed directory decisions share the existing authority durable stream.
//! The caller must first drain/freeze local directory admission. This module
//! supplies recoverable intent and exact decision evidence, not that drain.
use super::*;

#[derive(Debug, Clone)]
pub struct RecoveredDirectoryBarrier {
    pub intent: DirectoryBarrierIntent,
    pub prepared: PreparedParticipant,
    pub committed: bool,
    pub aborted: bool,
}

pub(super) fn directory_barrier_conflicts(
    state: &TransactionState,
    intent: &DirectoryBarrierIntent,
) -> bool {
    let Some(previous) = state.directory_barriers.get(&intent.before.handle.file()) else {
        return false;
    };
    let Some(entry) = state.entries.get(previous) else {
        return true;
    };
    !matches!(
        entry.state,
        TxnMarkerState::COMMITTED | TxnMarkerState::ABORTED
    ) || entry.directory_barrier.as_ref().is_none_or(|prior| {
        (if entry.state == TxnMarkerState::ABORTED {
            &prior.before
        } else {
            &prior.after
        }) != &intent.before
            || prior.manifest != intent.manifest
    })
}

impl AuthorityTransactionStore {
    pub(super) fn validate_directory_membership(
        &self,
        intent: &DirectoryBarrierIntent,
    ) -> Result<(), AuthorityTransactionError> {
        let manifest = intent
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        self.validate_directory_manifest(&manifest)
    }

    pub fn validate_directory_manifest(
        &self,
        manifest: &badfs_common::namespace::NamespaceManifest,
    ) -> Result<(), AuthorityTransactionError> {
        if manifest.format_generation() != self.format_generation
            || !manifest.authorities().contains(&self.authority)
            || self
                .participant_journals
                .keys()
                .copied()
                .ne(manifest.authorities().iter().copied())
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        Ok(())
    }

    /// On recovery, a participant's local COMMIT is valid only while the exact
    /// coordinator decision remains in its continuous durable prefix.
    pub(super) fn validate_directory_decision(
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
        let evidence = evidence.ok_or(AuthorityTransactionError::NotDurable)?;
        if evidence.authority != txid.coordinator_authority
            || evidence.format_generation != self.format_generation
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let reader = self
            .participant_journals
            .get(&evidence.authority)
            .ok_or(AuthorityTransactionError::DependencyOpen)?;
        reader
            .validate_durable_ref(evidence)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let bytes = reader
            .read_record(evidence.durable_seq)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let record: DurableTxnRecord = log_codec()
            .deserialize(&bytes)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        match record {
            DurableTxnRecord::DirectoryCommit {
                durable_seq,
                txid: decided,
                mutation_digest,
                dependency_digest: recorded,
                coordinator_decision: None,
                dependencies,
            } if durable_seq == evidence.durable_seq
                && decided == txid
                && mutation_digest == digest
                && recorded == dependency_digest =>
            {
                let bytes = encode_internal(&dependencies)
                    .map_err(|_| AuthorityTransactionError::NotDurable)?;
                let actual: [u8; 32] = Sha256::digest(bytes).into();
                if actual != recorded {
                    return Err(AuthorityTransactionError::NotDurable);
                }
                Ok(())
            }
            _ => Err(AuthorityTransactionError::NotDurable),
        }
    }

    /// Call only after local epoch admission is closed and earlier operations
    /// have drained. The receipt binds that actor's incarnation and the complete
    /// manifest/permission transition. Repetition returns the original durable
    /// receipt, including after restart; it never invents a fresh PREPARE proof.
    pub fn prepare_directory_barrier(
        &self,
        intent: DirectoryBarrierIntent,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.validate_directory_membership(&intent)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if state.directory_aborts.contains_key(&intent.transaction) {
            return Err(AuthorityTransactionError::Conflict);
        }
        if let Some(entry) = state.entries.get(&intent.transaction) {
            if entry.directory_barrier.as_ref() != Some(&intent)
                || entry.state == TxnMarkerState::ABORTED
            {
                return Err(AuthorityTransactionError::Conflict);
            }
            return Ok(self.prepared_participant(intent.transaction, entry));
        }
        if directory_barrier_conflicts(&state, &intent) {
            return Err(AuthorityTransactionError::Conflict);
        }
        let marker_offset = state.next_marker_offset;
        if marker_offset
            .checked_add(TXN_MARKER_BYTES)
            .is_none_or(|end| end > self.marker_segment.length)
        {
            return Err(AuthorityTransactionError::Io);
        }
        let record = DurableTxnRecord::DirectoryPrepare {
            durable_seq: state
                .durable_prefix
                .checked_add(1)
                .ok_or(AuthorityTransactionError::Io)?,
            intent: intent.clone(),
            origin_serving_incarnation: self.serving_incarnation,
            marker_offset,
        };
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

    pub fn authority(&self) -> u32 {
        self.authority
    }

    pub fn directory_barrier(
        &self,
        txid: TxId,
    ) -> Result<RecoveredDirectoryBarrier, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        Ok(RecoveredDirectoryBarrier {
            intent: entry
                .directory_barrier
                .clone()
                .ok_or(AuthorityTransactionError::Invalid)?,
            prepared: self.prepared_participant(txid, entry),
            committed: entry.state == TxnMarkerState::COMMITTED,
            aborted: entry.state == TxnMarkerState::ABORTED,
        })
    }

    /// Recovery input, not permission to reopen admission. PREPARED remains
    /// frozen until the coordinator's exact durable decision is imported.
    /// Only the latest transition per directory is needed for local recovery.
    pub fn directory_barriers(
        &self,
    ) -> Result<Vec<RecoveredDirectoryBarrier>, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        state
            .directory_barriers
            .values()
            .map(|txid| {
                let entry = state
                    .entries
                    .get(txid)
                    .ok_or(AuthorityTransactionError::Io)?;
                Ok(RecoveredDirectoryBarrier {
                    intent: entry
                        .directory_barrier
                        .clone()
                        .ok_or(AuthorityTransactionError::Io)?,
                    prepared: self.prepared_participant(*txid, entry),
                    committed: entry.state == TxnMarkerState::COMMITTED,
                    aborted: entry.state == TxnMarkerState::ABORTED,
                })
            })
            .collect()
    }

    /// Exact coordinator record locator; markers and elapsed time do not grant
    /// commit authority. A participant cannot export a substitute decision.
    pub fn directory_commit_evidence(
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
            || entry.directory_barrier.is_none()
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

    pub fn import_directory_commit(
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
            if entry.directory_barrier.is_none() {
                return Err(AuthorityTransactionError::Invalid);
            }
            entry.mutation_digest
        };
        let reader = self
            .participant_journals
            .get(&evidence.authority)
            .ok_or(AuthorityTransactionError::DependencyOpen)?;
        reader
            .validate_durable_ref(evidence)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let bytes = reader
            .read_record(evidence.durable_seq)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let record: DurableTxnRecord = log_codec()
            .deserialize(&bytes)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        match record {
            DurableTxnRecord::DirectoryCommit {
                durable_seq,
                txid: decided,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision: None,
            } if durable_seq == evidence.durable_seq
                && decided == txid
                && mutation_digest == digest =>
            {
                // Validate the coordinator record's dependency checksum too,
                // then commit_validated checks every exact participant record.
                let encoded =
                    encode_internal(&dependencies).map_err(|_| AuthorityTransactionError::Io)?;
                let actual: [u8; 32] = Sha256::digest(encoded).into();
                if actual != dependency_digest {
                    return Err(AuthorityTransactionError::NotDurable);
                }
                self.commit_validated(txid, digest, dependencies, Some(evidence))
            }
            _ => Err(AuthorityTransactionError::NotDurable),
        }
    }
}
