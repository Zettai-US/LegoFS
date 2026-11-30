//! Large move intents occupy contiguous journal slots. Only the last fragment
//! reconstructs a semantic PREPARE/ABORT; earlier fragments reserve topology but
//! cannot supply a participant receipt or decision reference.
use super::*;
const CHUNK: usize = 3000;
const MAX_BODY: usize = 4096 - 64;
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum MoveFragmentKind {
    Prepare,
    Abort,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct MoveFragment {
    pub transaction: TxId,
    kind: MoveFragmentKind,
    first: u64,
    parts: u32,
    index: u32,
    total: u64,
    digest: [u8; 32],
    pub intent_digest: [u8; 32],
    bytes: Vec<u8>,
}
impl MoveFragment {
    fn validate(&self, seq: u64) -> Result<(), AuthorityTransactionError> {
        self.transaction
            .validate()
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let total =
            usize::try_from(self.total).map_err(|_| AuthorityTransactionError::NotDurable)?;
        if self.parts < 2
            || self.index >= self.parts
            || self.first == 0
            || self.first.checked_add(u64::from(self.index)) != Some(seq)
            || total <= MAX_BODY
            || total.div_ceil(CHUNK) != self.parts as usize
            || self.intent_digest == [0; 32]
            || self.digest == [0; 32]
            || self.bytes.len()
                != if self.index + 1 == self.parts {
                    total - (self.parts as usize - 1) * CHUNK
                } else {
                    CHUNK
                }
        {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }
    fn same_stream(&self, other: &Self) -> bool {
        (
            self.transaction,
            self.kind,
            self.first,
            self.parts,
            self.total,
            self.digest,
            self.intent_digest,
        ) == (
            other.transaction,
            other.kind,
            other.first,
            other.parts,
            other.total,
            other.digest,
            other.intent_digest,
        )
    }
}
fn identity(
    record: &DurableTxnRecord,
) -> Result<(MoveFragmentKind, [u8; 32]), AuthorityTransactionError> {
    match record {
        DurableTxnRecord::MovePrepare { intent, .. } => Ok((
            MoveFragmentKind::Prepare,
            intent
                .digest()
                .map_err(|_| AuthorityTransactionError::Invalid)?,
        )),
        DurableTxnRecord::MoveAbort { intent, .. } => Ok((
            MoveFragmentKind::Abort,
            intent
                .digest()
                .map_err(|_| AuthorityTransactionError::Invalid)?,
        )),
        _ => Err(AuthorityTransactionError::Invalid),
    }
}
fn raw(
    reader: &DurableJournalReader,
    seq: u64,
) -> Result<DurableTxnRecord, AuthorityTransactionError> {
    let bytes = reader
        .read_record(seq)
        .map_err(|_| AuthorityTransactionError::NotDurable)?;
    log_codec()
        .deserialize(&bytes)
        .map_err(|_| AuthorityTransactionError::NotDurable)
}
/// Use for replay and participant proof reads; a non-final fragment remains a
/// fragment and is therefore not a semantic receipt of any transaction kind.
pub(super) fn decode(
    reader: &DurableJournalReader,
    seq: u64,
    body: &[u8],
) -> Result<DurableTxnRecord, AuthorityTransactionError> {
    let record: DurableTxnRecord = log_codec()
        .deserialize(body)
        .map_err(|_| AuthorityTransactionError::NotDurable)?;
    let DurableTxnRecord::MoveFragment {
        durable_seq,
        fragment,
    } = &record
    else {
        return Ok(record);
    };
    if *durable_seq != seq {
        return Err(AuthorityTransactionError::NotDurable);
    }
    fragment.validate(seq)?;
    if fragment.index > 0 {
        let DurableTxnRecord::MoveFragment {
            fragment: prior, ..
        } = raw(reader, seq - 1)?
        else {
            return Err(AuthorityTransactionError::NotDurable);
        };
        prior.validate(seq - 1)?;
        if !fragment.same_stream(&prior) || prior.index + 1 != fragment.index {
            return Err(AuthorityTransactionError::NotDurable);
        }
    }
    if fragment.index + 1 != fragment.parts {
        return Ok(record);
    }
    let mut bytes = Vec::new();
    // Allocate only as each verified slot is read, never from an unchecked size.
    for index in 0..fragment.parts {
        let current_seq = fragment.first + u64::from(index);
        let DurableTxnRecord::MoveFragment {
            durable_seq,
            fragment: part,
        } = raw(reader, current_seq)?
        else {
            return Err(AuthorityTransactionError::NotDurable);
        };
        part.validate(current_seq)?;
        if durable_seq != current_seq || part.index != index || !fragment.same_stream(&part) {
            return Err(AuthorityTransactionError::NotDurable);
        }
        bytes.extend_from_slice(&part.bytes);
    }
    if bytes.len() as u64 != fragment.total
        || <[u8; 32]>::from(Sha256::digest(&bytes)) != fragment.digest
    {
        return Err(AuthorityTransactionError::NotDurable);
    }
    let semantic: DurableTxnRecord = log_codec()
        .deserialize(&bytes)
        .map_err(|_| AuthorityTransactionError::NotDurable)?;
    if semantic.durable_seq() != seq
        || semantic.transaction() != fragment.transaction
        || identity(&semantic).map_err(|_| AuthorityTransactionError::NotDurable)?
            != (fragment.kind, fragment.intent_digest)
    {
        return Err(AuthorityTransactionError::NotDurable);
    }
    Ok(semantic)
}
pub(super) fn read(
    reader: &DurableJournalReader,
    seq: u64,
) -> Result<DurableTxnRecord, AuthorityTransactionError> {
    let bytes = reader
        .read_record(seq)
        .map_err(|_| AuthorityTransactionError::NotDurable)?;
    decode(reader, seq, &bytes)
}
impl AuthorityTransactionStore {
    pub(super) fn append_move(
        &self,
        state: &mut TransactionState,
        record: &mut DurableTxnRecord,
    ) -> Result<(), AuthorityTransactionError> {
        let (kind, intent_digest) = identity(record)?;
        let bytes = log_codec()
            .serialize(record)
            .map_err(|_| AuthorityTransactionError::Io)?;
        if bytes.len() <= MAX_BODY {
            return self.append_durable(state, record);
        }
        let parts = u32::try_from(bytes.len().div_ceil(CHUNK))
            .map_err(|_| AuthorityTransactionError::Io)?;
        let first = state
            .durable_prefix
            .checked_add(1)
            .ok_or(AuthorityTransactionError::Io)?;
        let last = state
            .durable_prefix
            .checked_add(u64::from(parts))
            .ok_or(AuthorityTransactionError::Io)?;
        match record {
            DurableTxnRecord::MovePrepare { durable_seq, .. }
            | DurableTxnRecord::MoveAbort { durable_seq, .. } => *durable_seq = last,
            _ => return Err(AuthorityTransactionError::Invalid),
        }
        let bytes = log_codec()
            .serialize(record)
            .map_err(|_| AuthorityTransactionError::Io)?;
        let digest = Sha256::digest(&bytes).into();
        let transaction = record.transaction();
        // Preserve identity even if an I/O failure accepts only a prefix.
        reserve(state, transaction, intent_digest)?;
        for (index, payload) in bytes.chunks(CHUNK).enumerate() {
            let durable_seq = first + index as u64;
            let framed = DurableTxnRecord::MoveFragment {
                durable_seq,
                fragment: MoveFragment {
                    transaction,
                    kind,
                    first,
                    parts,
                    index: index as u32,
                    total: bytes.len() as u64,
                    digest,
                    intent_digest,
                    bytes: payload.to_vec(),
                },
            };
            self.append_durable(state, &framed)?;
            state.durable_prefix = durable_seq;
        }
        Ok(())
    }
}
pub(super) fn reserve(
    state: &mut TransactionState,
    tx: TxId,
    digest: [u8; 32],
) -> Result<(), AuthorityTransactionError> {
    if state.pending_topology.is_some_and(|p| p != tx)
        || state.pending_topology_intent.is_some_and(|p| p != digest)
    {
        return Err(AuthorityTransactionError::Conflict);
    }
    state.pending_topology = Some(tx);
    state.pending_topology_intent = Some(digest);
    Ok(())
}
