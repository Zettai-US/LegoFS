use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use badfs_common::fabric_mapping::FabricRegionMapping;
use badfs_common::serving_transport::durable_journal::{
    CxlDurableJournal, DurableJournalError, DurableJournalReader, DurablePrefixEvidence,
};
use badfs_common::serving_transport::internal::{
    encode_internal, DurableStreamRef, InternalOperationError, MarkerSegmentDescriptor,
    NamespaceMutationIntent, NamespaceParticipantPublication, ParticipantPrepareReceipt,
    PreparedParticipant, TxId, TxnMarker, TxnMarkerState, TxnRef, TXN_MARKER_BYTES,
};
use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub enum AuthorityTransactionError {
    Invalid,
    Conflict,
    NotFound,
    NotDurable,
    DependencyOpen,
    Io,
}

impl From<AuthorityTransactionError> for InternalOperationError {
    fn from(error: AuthorityTransactionError) -> Self {
        match error {
            AuthorityTransactionError::Invalid => Self::Invalid,
            AuthorityTransactionError::Conflict => Self::Conflict,
            AuthorityTransactionError::NotFound => Self::NotFound,
            AuthorityTransactionError::NotDurable => Self::NotDurable,
            AuthorityTransactionError::DependencyOpen => Self::DependencyOpen,
            AuthorityTransactionError::Io => Self::Io,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum DurableTxnRecord {
    Prepare {
        durable_seq: u64,
        txid: TxId,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        marker_offset: u64,
        namespace_intent: Option<NamespaceMutationIntent>,
        coordinator_marker: Option<TxnRef>,
        namespace_publication: Option<NamespaceParticipantPublication>,
    },
    Commit {
        durable_seq: u64,
        txid: TxId,
        mutation_digest: [u8; 32],
        dependencies: Vec<ParticipantPrepareReceipt>,
        dependency_digest: [u8; 32],
    },
    Abort {
        durable_seq: u64,
        txid: TxId,
        mutation_digest: [u8; 32],
    },
}

impl DurableTxnRecord {
    fn durable_seq(&self) -> u64 {
        match self {
            Self::Prepare { durable_seq, .. }
            | Self::Commit { durable_seq, .. }
            | Self::Abort { durable_seq, .. } => *durable_seq,
        }
    }
}

#[derive(Debug, Clone)]
struct TxnEntry {
    mutation_digest: [u8; 32],
    participants: Vec<u32>,
    origin_serving_incarnation: u64,
    prepare_seq: u64,
    latest_seq: u64,
    marker_offset: u64,
    state: TxnMarkerState,
    dependency_digest: [u8; 32],
    namespace_intent: Option<NamespaceMutationIntent>,
    coordinator_marker: Option<TxnRef>,
    namespace_publication: Option<NamespaceParticipantPublication>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparedNamespacePublication {
    pub txid: TxId,
    pub mutation_digest: [u8; 32],
    pub coordinator_marker: TxnRef,
    pub publication: NamespaceParticipantPublication,
}

struct TransactionState {
    durable_prefix: u64,
    next_marker_offset: u64,
    entries: HashMap<TxId, TxnEntry>,
    active_dentries: HashMap<badfs_common::serving_transport::internal::DentryKey, TxId>,
    active_files: HashMap<badfs_common::serving_transport::internal::FileId, TxId>,
}

pub struct AuthorityTransactionStore {
    authority: u32,
    format_generation: u32,
    log_stream_generation: u64,
    serving_incarnation: u64,
    marker_segment: MarkerSegmentDescriptor,
    marker_mapping: Option<Arc<FabricRegionMapping>>,
    journal: CxlDurableJournal,
    participant_journals: BTreeMap<u32, DurableJournalReader>,
    marker_publications: AtomicU64,
    state: Mutex<TransactionState>,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct AuthorityTransactionStats {
    pub durable_prefix: u64,
    pub prepare_receipts: u64,
    pub committed_transactions: u64,
    pub aborted_transactions: u64,
    pub marker_publications: u64,
    pub journal_record_persists: u64,
    pub journal_anchor_persists: u64,
}

impl AuthorityTransactionStore {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        authority: u32,
        format_generation: u32,
        log_stream_generation: u64,
        serving_incarnation: u64,
        marker_segment: MarkerSegmentDescriptor,
        marker_mapping: Option<Arc<FabricRegionMapping>>,
        journal: CxlDurableJournal,
        participant_journals: BTreeMap<u32, DurableJournalReader>,
    ) -> Result<Self, AuthorityTransactionError> {
        if marker_segment.authority != authority
            || marker_segment.format_generation != format_generation
            || format_generation == 0
            || log_stream_generation == 0
            || serving_incarnation == 0
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        marker_segment
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        let own_prefix = journal
            .reader()
            .read_prefix()
            .map_err(map_journal_open_error)?;
        if own_prefix.authority != authority
            || own_prefix.format_generation != format_generation
            || own_prefix.log_stream_generation != log_stream_generation
            || participant_journals
                .get(&authority)
                .and_then(|reader| reader.read_prefix().ok())
                != Some(own_prefix)
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let records = journal
            .read_records()
            .map_err(map_journal_open_error)?
            .into_iter()
            .map(|body| {
                log_codec()
                    .deserialize(&body)
                    .map_err(|_| AuthorityTransactionError::NotDurable)
            })
            .collect::<Result<Vec<DurableTxnRecord>, AuthorityTransactionError>>()?;
        let state = TransactionState {
            durable_prefix: 0,
            next_marker_offset: 0,
            entries: HashMap::new(),
            active_dentries: HashMap::new(),
            active_files: HashMap::new(),
        };
        let result = Self {
            authority,
            format_generation,
            log_stream_generation,
            serving_incarnation,
            marker_segment,
            marker_mapping,
            journal,
            participant_journals,
            marker_publications: AtomicU64::new(0),
            state: Mutex::new(state),
        };
        {
            let mut state = result
                .state
                .lock()
                .map_err(|_| AuthorityTransactionError::Io)?;
            for record in records {
                if record.durable_seq() != state.durable_prefix + 1 {
                    return Err(AuthorityTransactionError::NotDurable);
                }
                if let DurableTxnRecord::Commit {
                    txid,
                    mutation_digest,
                    dependencies,
                    dependency_digest,
                    ..
                } = &record
                {
                    let entry = state
                        .entries
                        .get(txid)
                        .ok_or(AuthorityTransactionError::NotDurable)?;
                    if result.validate_dependencies(
                        *txid,
                        *mutation_digest,
                        &entry.participants,
                        entry.namespace_intent.as_ref(),
                        dependencies,
                    )? != *dependency_digest
                    {
                        return Err(AuthorityTransactionError::NotDurable);
                    }
                }
                apply_record(&mut state, &record)?;
                state.durable_prefix = record.durable_seq();
            }
            if state.durable_prefix != own_prefix.durable_seq {
                return Err(AuthorityTransactionError::NotDurable);
            }
        }
        result.rebuild_visible_markers()?;
        Ok(result)
    }

    pub fn durable_prefix(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.durable_prefix)
            .unwrap_or(0)
    }

    pub fn durable_prefix_evidence(
        &self,
    ) -> Result<DurablePrefixEvidence, AuthorityTransactionError> {
        self.journal
            .reader()
            .read_prefix()
            .map_err(|_| AuthorityTransactionError::NotDurable)
    }

    pub fn serving_incarnation(&self) -> u64 {
        self.serving_incarnation
    }

    pub fn format_generation(&self) -> u32 {
        self.format_generation
    }

    pub fn stats(&self) -> AuthorityTransactionStats {
        let Ok(state) = self.state.lock() else {
            return AuthorityTransactionStats::default();
        };
        AuthorityTransactionStats {
            durable_prefix: state.durable_prefix,
            prepare_receipts: u64::try_from(state.entries.len()).unwrap_or(u64::MAX),
            committed_transactions: u64::try_from(
                state
                    .entries
                    .values()
                    .filter(|entry| entry.state == TxnMarkerState::COMMITTED)
                    .count(),
            )
            .unwrap_or(u64::MAX),
            aborted_transactions: u64::try_from(
                state
                    .entries
                    .values()
                    .filter(|entry| entry.state == TxnMarkerState::ABORTED)
                    .count(),
            )
            .unwrap_or(u64::MAX),
            marker_publications: self.marker_publications.load(Ordering::Relaxed),
            journal_record_persists: self.journal.persist_stats().record_persists,
            journal_anchor_persists: self.journal.persist_stats().anchor_persists,
        }
    }

    pub fn is_committed(&self, txid: TxId, digest: [u8; 32]) -> bool {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.entries.get(&txid).cloned())
            .is_some_and(|entry| {
                entry.mutation_digest == digest && entry.state == TxnMarkerState::COMMITTED
            })
    }

    pub fn prepare(
        &self,
        txid: TxId,
        participant_authority: u32,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.prepare_inner(
            txid,
            participant_authority,
            participants,
            origin_serving_incarnation,
            mutation_digest,
            None,
            None,
            None,
        )
    }

    pub fn prepare_namespace(
        &self,
        txid: TxId,
        participant_authority: u32,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        namespace_intent: NamespaceMutationIntent,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        self.prepare_namespace_publication(
            txid,
            participant_authority,
            participants,
            origin_serving_incarnation,
            mutation_digest,
            namespace_intent,
            None,
            NamespaceParticipantPublication {
                participant_authority,
                dentries: Vec::new(),
                inodes: Vec::new(),
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_namespace_publication(
        &self,
        txid: TxId,
        participant_authority: u32,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        namespace_intent: NamespaceMutationIntent,
        coordinator_marker: Option<TxnRef>,
        namespace_publication: NamespaceParticipantPublication,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        if namespace_intent
            .digest()
            .map_err(|_| AuthorityTransactionError::Invalid)?
            != mutation_digest
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        namespace_publication
            .validate(&namespace_intent)
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        self.prepare_inner(
            txid,
            participant_authority,
            participants,
            origin_serving_incarnation,
            mutation_digest,
            Some(namespace_intent),
            coordinator_marker,
            Some(namespace_publication),
        )
    }

    fn prepare_inner(
        &self,
        txid: TxId,
        participant_authority: u32,
        mut participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        namespace_intent: Option<NamespaceMutationIntent>,
        coordinator_marker: Option<TxnRef>,
        namespace_publication: Option<NamespaceParticipantPublication>,
    ) -> Result<PreparedParticipant, AuthorityTransactionError> {
        txid.validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        participants.sort_unstable();
        participants.dedup();
        if participant_authority != self.authority
            || origin_serving_incarnation != self.serving_incarnation
            || mutation_digest == [0; 32]
            || !participants.contains(&self.authority)
            || participants
                .iter()
                .any(|authority| !self.participant_journals.contains_key(authority))
            || namespace_intent.is_some() != namespace_publication.is_some()
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        if let Some(entry) = state.entries.get(&txid) {
            if entry.mutation_digest != mutation_digest
                || entry.origin_serving_incarnation != origin_serving_incarnation
                || entry.participants != participants
                || entry.namespace_intent != namespace_intent
                || entry.coordinator_marker != coordinator_marker
                || entry.namespace_publication != namespace_publication
                || entry.state == TxnMarkerState::ABORTED
            {
                return Err(AuthorityTransactionError::Conflict);
            }
            return Ok(self.prepared_participant(txid, entry));
        }
        if namespace_intent
            .as_ref()
            .is_some_and(|candidate| namespace_intent_conflicts(&state, candidate))
        {
            return Err(AuthorityTransactionError::Conflict);
        }
        let marker_offset = state.next_marker_offset;
        if marker_offset
            .checked_add(TXN_MARKER_BYTES)
            .filter(|end| *end <= self.marker_segment.length)
            .is_none()
        {
            return Err(AuthorityTransactionError::Io);
        }
        let own_marker = TxnRef {
            authority: self.authority,
            format_generation: self.format_generation,
            segment_generation: self.marker_segment.segment_generation,
            marker_offset,
            txid,
            digest: mutation_digest,
        };
        let coordinator_marker = match namespace_intent.as_ref() {
            None if coordinator_marker.is_none() => None,
            None => return Err(AuthorityTransactionError::Invalid),
            Some(_) if txid.coordinator_authority == self.authority => {
                if coordinator_marker.is_some_and(|marker| marker != own_marker) {
                    return Err(AuthorityTransactionError::Invalid);
                }
                Some(own_marker)
            }
            Some(_) => {
                let marker = coordinator_marker.ok_or(AuthorityTransactionError::Invalid)?;
                marker
                    .validate()
                    .map_err(|_| AuthorityTransactionError::Invalid)?;
                if marker.authority != txid.coordinator_authority
                    || marker.txid != txid
                    || marker.digest != mutation_digest
                    || marker.format_generation != self.format_generation
                {
                    return Err(AuthorityTransactionError::Invalid);
                }
                Some(marker)
            }
        };
        let durable_seq = state.durable_prefix + 1;
        let record = DurableTxnRecord::Prepare {
            durable_seq,
            txid,
            participants,
            origin_serving_incarnation,
            mutation_digest,
            marker_offset,
            namespace_intent,
            coordinator_marker,
            namespace_publication,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = durable_seq;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::Io)?;
        self.publish_marker(txid, entry)?;
        Ok(self.prepared_participant(txid, entry))
    }

    pub fn namespace_intent(
        &self,
        txid: TxId,
    ) -> Result<Option<NamespaceMutationIntent>, AuthorityTransactionError> {
        self.state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?
            .entries
            .get(&txid)
            .map(|entry| entry.namespace_intent.clone())
            .ok_or(AuthorityTransactionError::NotFound)
    }

    pub fn namespace_publications(&self) -> Vec<PreparedNamespacePublication> {
        self.state
            .lock()
            .map(|state| {
                state
                    .entries
                    .iter()
                    .filter_map(|(txid, entry)| {
                        Some(PreparedNamespacePublication {
                            txid: *txid,
                            mutation_digest: entry.mutation_digest,
                            coordinator_marker: entry.coordinator_marker?,
                            publication: entry.namespace_publication.clone()?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn namespace_publication(
        &self,
        txid: TxId,
    ) -> Result<Option<PreparedNamespacePublication>, AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        Ok(
            match (entry.coordinator_marker, &entry.namespace_publication) {
                (Some(coordinator_marker), Some(publication)) => {
                    Some(PreparedNamespacePublication {
                        txid,
                        mutation_digest: entry.mutation_digest,
                        coordinator_marker,
                        publication: publication.clone(),
                    })
                }
                (None, None) => None,
                _ => return Err(AuthorityTransactionError::Invalid),
            },
        )
    }

    pub fn commit(
        &self,
        txid: TxId,
        mutation_digest: [u8; 32],
        mut dependencies: Vec<ParticipantPrepareReceipt>,
    ) -> Result<(), AuthorityTransactionError> {
        dependencies.sort_by_key(|receipt| receipt.authority);
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        if entry.mutation_digest != mutation_digest {
            return Err(AuthorityTransactionError::Conflict);
        }
        if entry.state == TxnMarkerState::ABORTED {
            return Err(AuthorityTransactionError::Conflict);
        }
        let dependency_digest = self.validate_dependencies(
            txid,
            mutation_digest,
            &entry.participants,
            entry.namespace_intent.as_ref(),
            &dependencies,
        )?;
        if entry.state == TxnMarkerState::COMMITTED {
            return (entry.dependency_digest == dependency_digest)
                .then_some(())
                .ok_or(AuthorityTransactionError::Conflict);
        }
        let durable_seq = state.durable_prefix + 1;
        let record = DurableTxnRecord::Commit {
            durable_seq,
            txid,
            mutation_digest,
            dependencies,
            dependency_digest,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = durable_seq;
        self.publish_marker(
            txid,
            state
                .entries
                .get(&txid)
                .ok_or(AuthorityTransactionError::Io)?,
        )
    }

    /// Import an already dependency-closed coordinator COMMIT after this
    /// participant lost the eager COMMIT message.
    ///
    /// The runtime marker is only a locator and visibility hint.  Recovery
    /// authority comes from the exact coordinator journal record addressed by
    /// the marker's durable stream position; the complete receipt set is then
    /// revalidated against every participant's continuous durable prefix
    /// before this authority appends its own COMMIT.
    pub fn commit_from_coordinator_marker(
        &self,
        reference: TxnRef,
        marker: TxnMarker,
    ) -> Result<(), AuthorityTransactionError> {
        reference
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        marker
            .validate()
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        if marker.state != TxnMarkerState::COMMITTED
            || marker.authority != reference.authority
            || marker.format_generation != reference.format_generation
            || marker.segment_generation != reference.segment_generation
            || marker.txid != reference.txid
            || marker.digest != reference.digest
            || reference.authority != reference.txid.coordinator_authority
            || marker.dependency_digest == [0; 32]
        {
            return Err(AuthorityTransactionError::Invalid);
        }
        {
            let state = self
                .state
                .lock()
                .map_err(|_| AuthorityTransactionError::Io)?;
            let entry = state
                .entries
                .get(&reference.txid)
                .ok_or(AuthorityTransactionError::NotFound)?;
            if entry.mutation_digest != reference.digest
                || entry.coordinator_marker != Some(reference)
                || entry.state == TxnMarkerState::ABORTED
            {
                return Err(AuthorityTransactionError::Conflict);
            }
            if entry.state == TxnMarkerState::COMMITTED {
                return (entry.dependency_digest == marker.dependency_digest)
                    .then_some(())
                    .ok_or(AuthorityTransactionError::Conflict);
            }
        }

        let reader = self
            .participant_journals
            .get(&marker.authority)
            .ok_or(AuthorityTransactionError::DependencyOpen)?;
        let durable = DurableStreamRef {
            authority: marker.authority,
            format_generation: marker.format_generation,
            log_stream_generation: marker.log_stream_generation,
            durable_seq: marker.durable_seq,
        };
        reader
            .validate_durable_ref(durable)
            .map_err(|_| AuthorityTransactionError::DependencyOpen)?;
        let body = reader
            .read_record(marker.durable_seq)
            .map_err(|_| AuthorityTransactionError::DependencyOpen)?;
        let record: DurableTxnRecord = log_codec()
            .deserialize(&body)
            .map_err(|_| AuthorityTransactionError::NotDurable)?;
        let dependencies = match record {
            DurableTxnRecord::Commit {
                durable_seq,
                txid,
                mutation_digest,
                dependencies,
                dependency_digest,
            } if durable_seq == marker.durable_seq
                && txid == reference.txid
                && mutation_digest == reference.digest
                && dependency_digest == marker.dependency_digest =>
            {
                dependencies
            }
            _ => return Err(AuthorityTransactionError::NotDurable),
        };
        self.commit(reference.txid, reference.digest, dependencies)
    }

    pub fn abort(
        &self,
        txid: TxId,
        mutation_digest: [u8; 32],
    ) -> Result<(), AuthorityTransactionError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        let entry = state
            .entries
            .get(&txid)
            .ok_or(AuthorityTransactionError::NotFound)?;
        if entry.mutation_digest != mutation_digest || entry.state == TxnMarkerState::COMMITTED {
            return Err(AuthorityTransactionError::Conflict);
        }
        if entry.state == TxnMarkerState::ABORTED {
            return Ok(());
        }
        let durable_seq = state.durable_prefix + 1;
        let record = DurableTxnRecord::Abort {
            durable_seq,
            txid,
            mutation_digest,
        };
        self.append_durable(&state, &record)?;
        apply_record(&mut state, &record)?;
        state.durable_prefix = durable_seq;
        self.publish_marker(
            txid,
            state
                .entries
                .get(&txid)
                .ok_or(AuthorityTransactionError::Io)?,
        )
    }

    pub fn read_marker(&self, reference: TxnRef) -> Result<TxnMarker, AuthorityTransactionError> {
        let absolute = reference
            .resolve(self.marker_segment)
            .map_err(|_| AuthorityTransactionError::Invalid)?;
        let mapping = self
            .marker_mapping
            .as_ref()
            .ok_or(AuthorityTransactionError::NotFound)?;
        let bytes = mapping
            .read(absolute, TXN_MARKER_BYTES as usize)
            .map_err(|_| AuthorityTransactionError::Io)?;
        let marker = TxnMarker::decode_le(
            &bytes
                .try_into()
                .map_err(|_| AuthorityTransactionError::Io)?,
        )
        .map_err(|_| AuthorityTransactionError::Invalid)?;
        if marker.txid != reference.txid || marker.digest != reference.digest {
            return Err(AuthorityTransactionError::Conflict);
        }
        Ok(marker)
    }

    fn validate_dependencies(
        &self,
        txid: TxId,
        mutation_digest: [u8; 32],
        participants: &[u32],
        namespace_intent: Option<&NamespaceMutationIntent>,
        dependencies: &[ParticipantPrepareReceipt],
    ) -> Result<[u8; 32], AuthorityTransactionError> {
        if mutation_digest == [0; 32]
            || dependencies.len() != participants.len()
            || dependencies
                .iter()
                .map(|receipt| receipt.authority)
                .ne(participants.iter().copied())
        {
            return Err(AuthorityTransactionError::DependencyOpen);
        }
        let mut previous = None;
        for receipt in dependencies {
            receipt
                .validate()
                .map_err(|_| AuthorityTransactionError::Invalid)?;
            if receipt.txid != txid
                || receipt.digest != mutation_digest
                || receipt.durable.format_generation != self.format_generation
                || previous == Some(receipt.authority)
            {
                return Err(AuthorityTransactionError::DependencyOpen);
            }
            let reader = self
                .participant_journals
                .get(&receipt.authority)
                .ok_or(AuthorityTransactionError::DependencyOpen)?;
            reader
                .validate_durable_ref(receipt.durable)
                .map_err(|_| AuthorityTransactionError::DependencyOpen)?;
            let body = reader
                .read_record(receipt.durable.durable_seq)
                .map_err(|_| AuthorityTransactionError::DependencyOpen)?;
            let record: DurableTxnRecord = log_codec()
                .deserialize(&body)
                .map_err(|_| AuthorityTransactionError::DependencyOpen)?;
            match record {
                DurableTxnRecord::Prepare {
                    durable_seq,
                    txid: prepared_txid,
                    participants: prepared_participants,
                    origin_serving_incarnation,
                    mutation_digest: prepared_digest,
                    namespace_intent: prepared_intent,
                    namespace_publication,
                    ..
                } if durable_seq == receipt.durable.durable_seq
                    && prepared_txid == txid
                    && prepared_participants == participants
                    && origin_serving_incarnation == receipt.origin_serving_incarnation
                    && prepared_digest == mutation_digest
                    && prepared_intent.as_ref() == namespace_intent
                    && publication_digest(
                        prepared_intent.as_ref(),
                        namespace_publication.as_ref(),
                    )? == receipt.publication_digest => {}
                _ => return Err(AuthorityTransactionError::DependencyOpen),
            }
            previous = Some(receipt.authority);
        }
        let bytes = encode_internal(&dependencies).map_err(|_| AuthorityTransactionError::Io)?;
        Ok(Sha256::digest(bytes).into())
    }

    fn prepared_participant(&self, txid: TxId, entry: &TxnEntry) -> PreparedParticipant {
        PreparedParticipant {
            receipt: ParticipantPrepareReceipt {
                authority: self.authority,
                durable: DurableStreamRef {
                    authority: self.authority,
                    format_generation: self.format_generation,
                    log_stream_generation: self.log_stream_generation,
                    durable_seq: entry.prepare_seq,
                },
                origin_serving_incarnation: entry.origin_serving_incarnation,
                txid,
                digest: entry.mutation_digest,
                publication_digest: publication_digest(
                    entry.namespace_intent.as_ref(),
                    entry.namespace_publication.as_ref(),
                )
                .unwrap_or([0; 32]),
            },
            marker: TxnRef {
                authority: self.authority,
                format_generation: self.format_generation,
                segment_generation: self.marker_segment.segment_generation,
                marker_offset: entry.marker_offset,
                txid,
                digest: entry.mutation_digest,
            },
        }
    }

    fn append_durable(
        &self,
        state: &TransactionState,
        record: &DurableTxnRecord,
    ) -> Result<(), AuthorityTransactionError> {
        if record.durable_seq() != state.durable_prefix + 1 {
            return Err(AuthorityTransactionError::Conflict);
        }
        let body = log_codec()
            .serialize(record)
            .map_err(|_| AuthorityTransactionError::Io)?;
        let evidence = self
            .journal
            .append(state.durable_prefix, &body)
            .map_err(map_journal_runtime_error)?;
        if evidence.durable_seq != record.durable_seq() {
            return Err(AuthorityTransactionError::NotDurable);
        }
        Ok(())
    }

    fn publish_marker(
        &self,
        txid: TxId,
        entry: &TxnEntry,
    ) -> Result<(), AuthorityTransactionError> {
        let Some(mapping) = &self.marker_mapping else {
            return Ok(());
        };
        let marker = TxnMarker {
            state: entry.state,
            authority: self.authority,
            format_generation: self.format_generation,
            segment_generation: self.marker_segment.segment_generation,
            txid,
            log_stream_generation: self.log_stream_generation,
            durable_seq: entry.latest_seq,
            digest: entry.mutation_digest,
            dependency_digest: entry.dependency_digest,
        };
        let offset = self
            .marker_segment
            .region_offset
            .checked_add(entry.marker_offset)
            .ok_or(AuthorityTransactionError::Io)?;
        mapping
            .write(
                offset,
                &marker
                    .encode_le()
                    .map_err(|_| AuthorityTransactionError::Io)?,
            )
            .map_err(|_| AuthorityTransactionError::Io)?;
        self.marker_publications.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn rebuild_visible_markers(&self) -> Result<(), AuthorityTransactionError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AuthorityTransactionError::Io)?;
        for (txid, entry) in &state.entries {
            self.publish_marker(*txid, entry)?;
        }
        Ok(())
    }
}

fn namespace_intent_conflicts(state: &TransactionState, intent: &NamespaceMutationIntent) -> bool {
    std::iter::once(&intent.source)
        .chain(intent.destination.iter())
        .any(|key| state.active_dentries.contains_key(key))
        || std::iter::once(intent.source_file)
            .chain(intent.destination_file)
            .any(|file| state.active_files.contains_key(&file))
}

fn acquire_namespace_intent(
    state: &mut TransactionState,
    txid: TxId,
    intent: &NamespaceMutationIntent,
) -> Result<(), AuthorityTransactionError> {
    if namespace_intent_conflicts(state, intent) {
        return Err(AuthorityTransactionError::Conflict);
    }
    state.active_dentries.insert(intent.source.clone(), txid);
    if let Some(destination) = &intent.destination {
        state.active_dentries.insert(destination.clone(), txid);
    }
    state.active_files.insert(intent.source_file, txid);
    if let Some(file) = intent.destination_file {
        state.active_files.insert(file, txid);
    }
    Ok(())
}

fn release_namespace_intent(
    state: &mut TransactionState,
    txid: TxId,
    intent: &NamespaceMutationIntent,
) {
    for key in std::iter::once(&intent.source).chain(intent.destination.iter()) {
        if state.active_dentries.get(key) == Some(&txid) {
            state.active_dentries.remove(key);
        }
    }
    for file in std::iter::once(intent.source_file).chain(intent.destination_file) {
        if state.active_files.get(&file) == Some(&txid) {
            state.active_files.remove(&file);
        }
    }
}

fn publication_digest(
    intent: Option<&NamespaceMutationIntent>,
    publication: Option<&NamespaceParticipantPublication>,
) -> Result<[u8; 32], AuthorityTransactionError> {
    match (intent, publication) {
        (None, None) => Ok([0; 32]),
        (Some(intent), Some(publication)) => publication
            .digest(intent)
            .map_err(|_| AuthorityTransactionError::Invalid),
        _ => Err(AuthorityTransactionError::Invalid),
    }
}

fn apply_record(
    state: &mut TransactionState,
    record: &DurableTxnRecord,
) -> Result<(), AuthorityTransactionError> {
    match record {
        DurableTxnRecord::Prepare {
            durable_seq,
            txid,
            participants,
            origin_serving_incarnation,
            mutation_digest,
            marker_offset,
            namespace_intent,
            coordinator_marker,
            namespace_publication,
        } => {
            if state.entries.contains_key(txid) {
                return Err(AuthorityTransactionError::Conflict);
            }
            if let Some(intent) = namespace_intent {
                acquire_namespace_intent(state, *txid, intent)?;
            }
            state.next_marker_offset = state
                .next_marker_offset
                .max(marker_offset.saturating_add(TXN_MARKER_BYTES));
            state.entries.insert(
                *txid,
                TxnEntry {
                    mutation_digest: *mutation_digest,
                    participants: participants.clone(),
                    origin_serving_incarnation: *origin_serving_incarnation,
                    prepare_seq: *durable_seq,
                    latest_seq: *durable_seq,
                    marker_offset: *marker_offset,
                    state: TxnMarkerState::PREPARED,
                    dependency_digest: [0; 32],
                    namespace_intent: namespace_intent.clone(),
                    coordinator_marker: *coordinator_marker,
                    namespace_publication: namespace_publication.clone(),
                },
            );
        }
        DurableTxnRecord::Commit {
            durable_seq,
            txid,
            mutation_digest,
            dependency_digest,
            ..
        } => {
            let intent = {
                let entry = state
                    .entries
                    .get_mut(txid)
                    .ok_or(AuthorityTransactionError::NotFound)?;
                if entry.mutation_digest != *mutation_digest
                    || entry.state != TxnMarkerState::PREPARED
                {
                    return Err(AuthorityTransactionError::Conflict);
                }
                entry.state = TxnMarkerState::COMMITTED;
                entry.latest_seq = *durable_seq;
                entry.dependency_digest = *dependency_digest;
                entry.namespace_intent.clone()
            };
            if let Some(intent) = intent {
                release_namespace_intent(state, *txid, &intent);
            }
        }
        DurableTxnRecord::Abort {
            durable_seq,
            txid,
            mutation_digest,
        } => {
            let intent = {
                let entry = state
                    .entries
                    .get_mut(txid)
                    .ok_or(AuthorityTransactionError::NotFound)?;
                if entry.mutation_digest != *mutation_digest
                    || entry.state != TxnMarkerState::PREPARED
                {
                    return Err(AuthorityTransactionError::Conflict);
                }
                entry.state = TxnMarkerState::ABORTED;
                entry.latest_seq = *durable_seq;
                entry.namespace_intent.clone()
            };
            if let Some(intent) = intent {
                release_namespace_intent(state, *txid, &intent);
            }
        }
    }
    Ok(())
}

fn log_codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .reject_trailing_bytes()
}

fn map_journal_open_error(error: DurableJournalError) -> AuthorityTransactionError {
    match error {
        DurableJournalError::GenerationMismatch | DurableJournalError::Invalid => {
            AuthorityTransactionError::Invalid
        }
        DurableJournalError::Io => AuthorityTransactionError::Io,
        _ => AuthorityTransactionError::NotDurable,
    }
}

fn map_journal_runtime_error(error: DurableJournalError) -> AuthorityTransactionError {
    match error {
        DurableJournalError::Conflict => AuthorityTransactionError::Conflict,
        DurableJournalError::DependencyOpen => AuthorityTransactionError::DependencyOpen,
        DurableJournalError::Invalid | DurableJournalError::GenerationMismatch => {
            AuthorityTransactionError::Invalid
        }
        DurableJournalError::Io => AuthorityTransactionError::Io,
        _ => AuthorityTransactionError::NotDurable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use badfs_common::fabric_mapping::FabricMapAccess;
    use badfs_common::metadata::metadata::Metadata;
    use badfs_common::serving_transport::internal::{
        DentryKey, DentryPublication, FileId, NamespaceMutationKind,
        NamespaceParticipantPublication,
    };
    use badfs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
    use std::fs::OpenOptions;

    const PARTITION_BYTES: u64 = 256 * 1024 * 1024;

    struct Fixture {
        path: std::path::PathBuf,
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        peer_mapping: Arc<FabricRegionMapping>,
        peer_journal: CxlDurableJournal,
        segment: MarkerSegmentDescriptor,
    }

    impl Fixture {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "legofs-authority-txn-{name}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            file.set_len(PARTITION_BYTES * 2).unwrap();
            drop(file);
            let layout =
                ServingRegionLayout::new(0, PARTITION_BYTES, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
            let peer_layout = ServingRegionLayout::new(
                PARTITION_BYTES,
                PARTITION_BYTES,
                2,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let mapping = Arc::new(
                FabricRegionMapping::open(
                    &path,
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            );
            let peer_mapping = Arc::new(
                FabricRegionMapping::open(
                    &path,
                    peer_layout.region_offset,
                    peer_layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            );
            let peer_journal = CxlDurableJournal::open(
                Arc::clone(&peer_mapping),
                peer_layout.txn_journal_offset,
                peer_layout.txn_journal_length,
                2,
                3,
                12,
            )
            .unwrap();
            let segment = MarkerSegmentDescriptor {
                authority: 1,
                format_generation: 3,
                segment_generation: 4,
                region_offset: layout.marker_segment_offset,
                length: layout.marker_segment_length,
            };
            Self {
                path,
                mapping,
                layout,
                peer_mapping,
                peer_journal,
                segment,
            }
        }

        fn open_result(&self) -> Result<AuthorityTransactionStore, AuthorityTransactionError> {
            let journal = CxlDurableJournal::open(
                Arc::clone(&self.mapping),
                self.layout.txn_journal_offset,
                self.layout.txn_journal_length,
                1,
                3,
                11,
            )
            .unwrap();
            let participant_journals =
                BTreeMap::from([(1, journal.reader()), (2, self.peer_journal.reader())]);
            AuthorityTransactionStore::open(
                1,
                3,
                11,
                17,
                self.segment,
                Some(Arc::clone(&self.mapping)),
                journal,
                participant_journals,
            )
        }

        fn open(&self) -> AuthorityTransactionStore {
            self.open_result().unwrap()
        }

        fn peer_receipt(&self, digest: [u8; 32]) -> ParticipantPrepareReceipt {
            if self.peer_journal.durable_prefix().unwrap() == 0 {
                let record = DurableTxnRecord::Prepare {
                    durable_seq: 1,
                    txid: txid(),
                    participants: vec![1, 2],
                    origin_serving_incarnation: 19,
                    mutation_digest: digest,
                    marker_offset: 0,
                    namespace_intent: None,
                    coordinator_marker: None,
                    namespace_publication: None,
                };
                let body = log_codec().serialize(&record).unwrap();
                self.peer_journal.append(0, &body).unwrap();
            }
            let body = self.peer_journal.reader().read_record(1).unwrap();
            let record: DurableTxnRecord = log_codec().deserialize(&body).unwrap();
            assert!(matches!(
                record,
                DurableTxnRecord::Prepare {
                    mutation_digest,
                    ..
                } if mutation_digest == digest
            ));
            ParticipantPrepareReceipt {
                authority: 2,
                durable: DurableStreamRef {
                    authority: 2,
                    format_generation: 3,
                    log_stream_generation: 12,
                    durable_seq: 1,
                },
                origin_serving_incarnation: 19,
                txid: txid(),
                digest,
                publication_digest: [0; 32],
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn txid() -> TxId {
        TxId {
            coordinator_authority: 1,
            coordinator_generation: 5,
            sequence: 7,
        }
    }

    fn namespace_intent() -> NamespaceMutationIntent {
        NamespaceMutationIntent {
            kind: NamespaceMutationKind::Rename,
            source: DentryKey::new(
                FileId {
                    home_authority: 1,
                    home_generation: 3,
                    local_ino: 10,
                },
                b"old",
            )
            .unwrap(),
            destination: Some(
                DentryKey::new(
                    FileId {
                        home_authority: 2,
                        home_generation: 3,
                        local_ino: 20,
                    },
                    b"new",
                )
                .unwrap(),
            ),
            source_file: FileId {
                home_authority: 1,
                home_generation: 3,
                local_ino: 42,
            },
            destination_file: None,
            rename_flags: 1,
        }
    }

    #[test]
    fn namespace_prepare_persists_complete_intent_and_rejects_digest_forgery() {
        let fixture = Fixture::new("namespace-intent");
        let store = fixture.open();
        let intent = namespace_intent();
        let digest = intent.digest().unwrap();
        assert!(matches!(
            store.prepare_namespace(txid(), 1, vec![1, 2], 17, [9; 32], intent.clone()),
            Err(AuthorityTransactionError::Invalid)
        ));
        assert_eq!(store.durable_prefix(), 0);
        store
            .prepare_namespace(txid(), 1, vec![1, 2], 17, digest, intent.clone())
            .unwrap();
        assert_eq!(
            store.namespace_intent(txid()).unwrap(),
            Some(intent.clone())
        );
        drop(store);

        let recovered = fixture.open();
        assert_eq!(recovered.namespace_intent(txid()).unwrap(), Some(intent));
        assert!(!recovered.is_committed(txid(), digest));
    }

    #[test]
    fn namespace_conflict_index_tracks_only_prepared_keys() {
        let fixture = Fixture::new("namespace-active-conflicts");
        let store = fixture.open();
        let intent = namespace_intent();
        let digest = intent.digest().unwrap();
        let first = txid();
        let second = TxId {
            sequence: first.sequence + 1,
            ..first
        };
        let third = TxId {
            sequence: first.sequence + 2,
            ..first
        };

        store
            .prepare_namespace(first, 1, vec![1], 17, digest, intent.clone())
            .unwrap();
        assert!(matches!(
            store.prepare_namespace(second, 1, vec![1], 17, digest, intent.clone()),
            Err(AuthorityTransactionError::Conflict)
        ));
        store.abort(first, digest).unwrap();

        let prepared = store
            .prepare_namespace(second, 1, vec![1], 17, digest, intent.clone())
            .unwrap();
        store
            .commit(second, digest, vec![prepared.receipt])
            .unwrap();
        store
            .prepare_namespace(third, 1, vec![1], 17, digest, intent)
            .unwrap();
    }

    #[test]
    fn namespace_publication_and_coordinator_ref_survive_marker_rebuild() {
        let fixture = Fixture::new("namespace-publication");
        let store = fixture.open();
        let intent = namespace_intent();
        let digest = intent.digest().unwrap();
        let publication = NamespaceParticipantPublication {
            participant_authority: 1,
            dentries: vec![DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(intent.source_file),
                after_file: None,
                after_metadata: None,
            }],
            inodes: vec![],
        };
        let prepared = store
            .prepare_namespace_publication(
                txid(),
                1,
                vec![1],
                17,
                digest,
                intent,
                None,
                publication.clone(),
            )
            .unwrap();
        assert_ne!(prepared.receipt.publication_digest, [0; 32]);
        drop(store);

        let recovered = fixture.open();
        assert_eq!(
            recovered.namespace_publications(),
            vec![PreparedNamespacePublication {
                txid: txid(),
                mutation_digest: digest,
                coordinator_marker: prepared.marker,
                publication,
            }]
        );
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::PREPARED
        );
    }

    #[test]
    fn participant_imports_dependency_closed_coordinator_commit_after_lost_eager_commit() {
        let fixture = Fixture::new("participant-import-commit");
        let store = fixture.open();
        let txid = TxId {
            coordinator_authority: 2,
            coordinator_generation: 5,
            sequence: 9,
        };
        let mut intent = namespace_intent();
        intent.source_file.home_authority = 1;
        let digest = intent.digest().unwrap();
        let coordinator_marker = TxnRef {
            authority: 2,
            format_generation: 3,
            segment_generation: 12,
            marker_offset: 0,
            txid,
            digest,
        };
        let coordinator_publication = NamespaceParticipantPublication {
            participant_authority: 2,
            dentries: vec![DentryPublication {
                dentry: intent.destination.clone().unwrap(),
                before_file: None,
                after_file: Some(intent.source_file),
                after_metadata: Some(Metadata {
                    ino: intent.source_file.local_ino,
                    home_authority: Some(intent.source_file.home_authority),
                    home_generation: intent.source_file.home_generation,
                    ..Metadata::new_file(0o644, 0, 0, 1)
                }),
            }],
            inodes: vec![],
        };
        let coordinator_prepare = DurableTxnRecord::Prepare {
            durable_seq: 1,
            txid,
            participants: vec![1, 2],
            origin_serving_incarnation: 19,
            mutation_digest: digest,
            marker_offset: 0,
            namespace_intent: Some(intent.clone()),
            coordinator_marker: Some(coordinator_marker),
            namespace_publication: Some(coordinator_publication.clone()),
        };
        fixture
            .peer_journal
            .append(0, &log_codec().serialize(&coordinator_prepare).unwrap())
            .unwrap();
        let coordinator_receipt = ParticipantPrepareReceipt {
            authority: 2,
            durable: DurableStreamRef {
                authority: 2,
                format_generation: 3,
                log_stream_generation: 12,
                durable_seq: 1,
            },
            origin_serving_incarnation: 19,
            txid,
            digest,
            publication_digest: coordinator_publication.digest(&intent).unwrap(),
        };
        let participant_publication = NamespaceParticipantPublication {
            participant_authority: 1,
            dentries: vec![DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(intent.source_file),
                after_file: None,
                after_metadata: None,
            }],
            inodes: vec![],
        };
        let participant = store
            .prepare_namespace_publication(
                txid,
                1,
                vec![1, 2],
                17,
                digest,
                intent,
                Some(coordinator_marker),
                participant_publication,
            )
            .unwrap();
        let dependencies = vec![participant.receipt, coordinator_receipt];
        let dependency_digest: [u8; 32] =
            Sha256::digest(encode_internal(&dependencies).unwrap()).into();
        let coordinator_commit = DurableTxnRecord::Commit {
            durable_seq: 2,
            txid,
            mutation_digest: digest,
            dependencies,
            dependency_digest,
        };
        fixture
            .peer_journal
            .append(1, &log_codec().serialize(&coordinator_commit).unwrap())
            .unwrap();
        let marker = TxnMarker {
            state: TxnMarkerState::COMMITTED,
            authority: 2,
            format_generation: 3,
            segment_generation: 12,
            txid,
            log_stream_generation: 12,
            durable_seq: 2,
            digest,
            dependency_digest,
        };

        store
            .commit_from_coordinator_marker(coordinator_marker, marker)
            .unwrap();
        assert!(store.is_committed(txid, digest));
        assert_eq!(store.durable_prefix(), 2);
        drop(store);

        let recovered = fixture.open();
        assert!(recovered.is_committed(txid, digest));
        assert_eq!(recovered.durable_prefix(), 2);
    }

    #[test]
    fn durable_prepare_commit_is_idempotent_and_rebuilds_runtime_marker() {
        let fixture = Fixture::new("replay");
        let store = fixture.open();
        let digest = [0x5a; 32];
        let peer = fixture.peer_receipt(digest);
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        assert_eq!(
            store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap(),
            prepared
        );
        assert_eq!(store.durable_prefix(), 1);
        store
            .commit(txid(), digest, vec![prepared.receipt, peer])
            .unwrap();
        assert_eq!(store.durable_prefix(), 2);
        assert_eq!(
            store.stats(),
            AuthorityTransactionStats {
                durable_prefix: 2,
                prepare_receipts: 1,
                committed_transactions: 1,
                aborted_transactions: 0,
                marker_publications: 2,
                journal_record_persists: 2,
                journal_anchor_persists: 3,
            }
        );
        assert_eq!(
            store.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::COMMITTED
        );
        drop(store);

        fixture
            .mapping
            .zero(fixture.segment.region_offset, TXN_MARKER_BYTES as usize)
            .unwrap();
        let recovered = fixture.open();
        assert_eq!(recovered.durable_prefix(), 2);
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::COMMITTED
        );
        recovered
            .commit(txid(), digest, vec![prepared.receipt, peer])
            .unwrap();
        assert_eq!(recovered.durable_prefix(), 2);
    }

    #[test]
    fn prepared_transition_reopens_invisible_and_can_finish_dependency_closed() {
        let fixture = Fixture::new("prepared-crash-boundary");
        let digest = [0x31; 32];
        let store = fixture.open();
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        assert_eq!(store.durable_prefix(), 1);
        assert!(!store.is_committed(txid(), digest));
        drop(store);

        // Runtime markers are not recovery authority.  Destroy the marker to
        // model a process loss after the durable PREPARE and require reopen to
        // reconstruct PREPARED, never manufacture visibility from it.
        fixture
            .mapping
            .zero(fixture.segment.region_offset, TXN_MARKER_BYTES as usize)
            .unwrap();
        let recovered = fixture.open();
        assert_eq!(recovered.durable_prefix(), 1);
        assert!(!recovered.is_committed(txid(), digest));
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::PREPARED
        );

        // A locally durable PREPARE is still insufficient.  A rejected
        // dependency-open COMMIT must append no record and survive another
        // restart as PREPARED.
        assert!(matches!(
            recovered.commit(txid(), digest, vec![prepared.receipt]),
            Err(AuthorityTransactionError::DependencyOpen)
        ));
        assert_eq!(recovered.durable_prefix(), 1);
        drop(recovered);
        fixture
            .mapping
            .zero(fixture.segment.region_offset, TXN_MARKER_BYTES as usize)
            .unwrap();
        let recovered = fixture.open();
        assert!(!recovered.is_committed(txid(), digest));
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::PREPARED
        );

        let peer = fixture.peer_receipt(digest);
        recovered
            .commit(txid(), digest, vec![prepared.receipt, peer])
            .unwrap();
        drop(recovered);
        fixture
            .mapping
            .zero(fixture.segment.region_offset, TXN_MARKER_BYTES as usize)
            .unwrap();
        let recovered = fixture.open();
        assert_eq!(recovered.durable_prefix(), 2);
        assert!(recovered.is_committed(txid(), digest));
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::COMMITTED
        );
    }

    #[test]
    fn aborted_transition_reopens_invisible_after_runtime_marker_loss() {
        let fixture = Fixture::new("aborted-crash-boundary");
        let digest = [0x42; 32];
        let store = fixture.open();
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        store.abort(txid(), digest).unwrap();
        assert_eq!(store.durable_prefix(), 2);
        assert!(!store.is_committed(txid(), digest));
        drop(store);

        fixture
            .mapping
            .zero(fixture.segment.region_offset, TXN_MARKER_BYTES as usize)
            .unwrap();
        let recovered = fixture.open();
        assert_eq!(recovered.durable_prefix(), 2);
        assert!(!recovered.is_committed(txid(), digest));
        assert_eq!(
            recovered.read_marker(prepared.marker).unwrap().state,
            TxnMarkerState::ABORTED
        );
        assert!(matches!(
            recovered.commit(txid(), digest, vec![]),
            Err(AuthorityTransactionError::Conflict)
        ));
    }

    #[test]
    fn commit_rejects_open_or_wrong_stream_dependencies() {
        let fixture = Fixture::new("dependencies");
        let store = fixture.open();
        let digest = [3; 32];
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        assert!(matches!(
            store.commit(txid(), digest, vec![prepared.receipt]),
            Err(AuthorityTransactionError::DependencyOpen)
        ));
        let mut wrong = fixture.peer_receipt(digest);
        wrong.durable.log_stream_generation = 99;
        assert!(matches!(
            store.commit(txid(), digest, vec![prepared.receipt, wrong]),
            Err(AuthorityTransactionError::DependencyOpen)
        ));
        assert_eq!(store.durable_prefix(), 1);
    }

    #[test]
    fn commit_rejects_receipt_past_participant_continuous_prefix() {
        let fixture = Fixture::new("dependency-prefix");
        let store = fixture.open();
        let digest = [7; 32];
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        let mut past_prefix = fixture.peer_receipt(digest);
        past_prefix.durable.durable_seq = 2;
        assert!(matches!(
            store.commit(txid(), digest, vec![prepared.receipt, past_prefix]),
            Err(AuthorityTransactionError::DependencyOpen)
        ));
        assert_eq!(store.durable_prefix(), 1);
    }

    #[test]
    fn mismatched_digest_and_abort_after_commit_fail_closed() {
        let fixture = Fixture::new("conflict");
        let store = fixture.open();
        let digest = [4; 32];
        let peer = fixture.peer_receipt(digest);
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        assert!(matches!(
            store.prepare(txid(), 1, vec![1, 2], 17, [5; 32]),
            Err(AuthorityTransactionError::Conflict)
        ));
        store
            .commit(txid(), digest, vec![prepared.receipt, peer])
            .unwrap();
        assert!(matches!(
            store.abort(txid(), digest),
            Err(AuthorityTransactionError::Conflict)
        ));
    }

    #[test]
    fn recovery_rejects_commit_when_peer_prepare_record_is_missing() {
        let fixture = Fixture::new("peer-hole");
        let store = fixture.open();
        let digest = [6; 32];
        let peer = fixture.peer_receipt(digest);
        let prepared = store.prepare(txid(), 1, vec![1, 2], 17, digest).unwrap();
        store
            .commit(txid(), digest, vec![prepared.receipt, peer])
            .unwrap();
        drop(store);

        let record_offset = fixture.peer_journal.record_offset(1).unwrap();
        fixture.peer_mapping.zero(record_offset, 4096).unwrap();
        fixture
            .peer_mapping
            .persist_absolute_ranges(&[(record_offset, 4096)])
            .unwrap();
        assert!(matches!(
            fixture.open_result(),
            Err(AuthorityTransactionError::DependencyOpen)
        ));
    }
}
