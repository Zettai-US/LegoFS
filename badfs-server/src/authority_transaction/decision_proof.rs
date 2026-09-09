//! One evidence reader for typed namespace decisions. A caller selects the exact
//! record kind; equal digests never turn a different record kind into authority.
use super::*;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum DecisionKind {
    Directory,
    FileLink,
    FileRename,
    DirectoryMove,
}
pub(super) struct CheckedDecision {
    pub dependencies: Vec<ParticipantPrepareReceipt>,
    pub dependency_digest: [u8; 32],
}
impl AuthorityTransactionStore {
    pub(super) fn read_typed_decision(
        &self,
        kind: DecisionKind,
        txid: TxId,
        digest: [u8; 32],
        evidence: DurableStreamRef,
    ) -> Result<CheckedDecision, AuthorityTransactionError> {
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
        let matches_kind = matches!(
            (&record, kind),
            (
                DurableTxnRecord::DirectoryCommit { .. },
                DecisionKind::Directory
            ) | (DurableTxnRecord::FileCommit { .. }, DecisionKind::FileLink)
                | (
                    DurableTxnRecord::RenameCommit { .. },
                    DecisionKind::FileRename
                )
                | (
                    DurableTxnRecord::MoveCommit { .. },
                    DecisionKind::DirectoryMove
                )
        );
        if !matches_kind {
            return Err(AuthorityTransactionError::NotDurable);
        }
        let (sequence, decided, mutation, dependencies, dependency_digest, imported) = match record
        {
            DurableTxnRecord::DirectoryCommit {
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision,
            }
            | DurableTxnRecord::FileCommit {
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision,
            }
            | DurableTxnRecord::RenameCommit {
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision,
            }
            | DurableTxnRecord::MoveCommit {
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision,
            } => (
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
                coordinator_decision,
            ),
            _ => return Err(AuthorityTransactionError::NotDurable),
        };
        if sequence != evidence.durable_seq
            || decided != txid
            || mutation != digest
            || imported.is_some()
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        let encoded =
            encode_internal(&dependencies).map_err(|_| AuthorityTransactionError::NotDurable)?;
        let actual: [u8; 32] = Sha256::digest(encoded).into();
        if actual != dependency_digest {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(CheckedDecision {
            dependencies,
            dependency_digest,
        })
    }
}
