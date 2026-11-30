//! Resolve bounded coordinator references without sending ancestry in a cell.
//! Reading an intent is not local namespace admission or permission to apply it.
use super::*;

#[derive(Clone, Copy)]
enum IntentRecord {
    Prepare,
    Abort,
}

impl AuthorityTransactionStore {
    /// Reconstruct only the original coordinator's complete durable PREPARE.
    /// The namespace adapter must still validate its manifest and local views,
    /// reserve its roles, and persist its own participant PREPARE.
    pub fn read_move_prepare(
        &self,
        tx: TxId,
        digest: [u8; 32],
        reference: DurableStreamRef,
    ) -> Result<DirectoryMoveIntent, AuthorityTransactionError> {
        self.read_move_intent(tx, digest, reference, IntentRecord::Prepare)
    }

    /// Reconstruct only an original coordinator ABORT, never an imported copy
    /// or a draft cancellation. Does not release any local reservation.
    pub fn read_move_abort(
        &self,
        tx: TxId,
        digest: [u8; 32],
        reference: DurableStreamRef,
    ) -> Result<DirectoryMoveIntent, AuthorityTransactionError> {
        self.read_move_intent(tx, digest, reference, IntentRecord::Abort)
    }

    fn read_move_intent(
        &self,
        tx: TxId,
        digest: [u8; 32],
        reference: DurableStreamRef,
        kind: IntentRecord,
    ) -> Result<DirectoryMoveIntent, AuthorityTransactionError> {
        tx.validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        if tx.coordinator_generation != self.format_generation
            || reference.authority != tx.coordinator_authority
            || reference.format_generation != self.format_generation
            || digest == [0; 32]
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
        let record = move_framing::read(reader, reference.durable_seq)?;
        if record.durable_seq() != reference.durable_seq {
            return Err(AuthorityTransactionError::NotDurable);
        }
        let intent = match (kind, record) {
            (IntentRecord::Prepare, DurableTxnRecord::MovePrepare { intent, .. })
            | (
                IntentRecord::Abort,
                DurableTxnRecord::MoveAbort {
                    intent,
                    coordinator_decision: None,
                    ..
                },
            ) => intent,
            _ => return Err(AuthorityTransactionError::NotDurable),
        };
        self.validate_move_membership(&intent)?;
        if intent.transaction != tx
            || intent
                .digest()
                .map_err(|_| AuthorityTransactionError::Invalid)?
                != digest
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(intent)
    }
}
