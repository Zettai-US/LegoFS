use std::convert::TryInto;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::internal::DurableStreamRef;

pub const DURABLE_JOURNAL_SLOT_BYTES: u64 = 4096;
pub const DURABLE_JOURNAL_ANCHOR_SLOTS: u64 = 2;
pub const DURABLE_PREFIX_EVIDENCE_BYTES: usize = 96;
const RECORD_HEADER_BYTES: usize = 64;
const PREFIX_MAGIC: u64 = 0x3158_4650_4c58_4c43; // "CLXLPFX1"
const RECORD_MAGIC: u64 = 0x3143_4552_4c4e_4a43; // "CJN LREC1"
const JOURNAL_SCHEMA: u32 = 1;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DurableJournalError {
    Invalid,
    Uninitialized,
    GenerationMismatch,
    DependencyOpen,
    Conflict,
    Full,
    Corrupt,
    Io,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DurablePrefixEvidence {
    pub authority: u32,
    pub format_generation: u32,
    pub log_stream_generation: u64,
    pub durable_seq: u64,
    pub anchor_generation: u64,
    pub journal_offset: u64,
    pub journal_length: u64,
    pub digest: [u8; 32],
}

impl DurablePrefixEvidence {
    fn new(
        authority: u32,
        format_generation: u32,
        log_stream_generation: u64,
        durable_seq: u64,
        anchor_generation: u64,
        journal_offset: u64,
        journal_length: u64,
    ) -> Self {
        let mut result = Self {
            authority,
            format_generation,
            log_stream_generation,
            durable_seq,
            anchor_generation,
            journal_offset,
            journal_length,
            digest: [0; 32],
        };
        result.digest = Sha256::digest(result.identity_bytes()).into();
        result
    }

    fn identity_bytes(self) -> [u8; 64] {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&PREFIX_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&JOURNAL_SCHEMA.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.authority.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.log_stream_generation.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.durable_seq.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.anchor_generation.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.journal_offset.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.journal_length.to_le_bytes());
        bytes
    }

    pub fn encode_le(self) -> [u8; DURABLE_PREFIX_EVIDENCE_BYTES] {
        let mut bytes = [0u8; DURABLE_PREFIX_EVIDENCE_BYTES];
        bytes[..64].copy_from_slice(&self.identity_bytes());
        bytes[64..96].copy_from_slice(&self.digest);
        bytes
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, DurableJournalError> {
        if bytes.len() != DURABLE_PREFIX_EVIDENCE_BYTES {
            return Err(DurableJournalError::Corrupt);
        }
        let read_u32 =
            |range: std::ops::Range<usize>| u32::from_le_bytes(bytes[range].try_into().unwrap());
        let read_u64 =
            |range: std::ops::Range<usize>| u64::from_le_bytes(bytes[range].try_into().unwrap());
        if read_u64(0..8) != PREFIX_MAGIC || read_u32(8..12) != JOURNAL_SCHEMA {
            return Err(DurableJournalError::Corrupt);
        }
        let result = Self {
            authority: read_u32(12..16),
            format_generation: read_u32(16..20),
            log_stream_generation: read_u64(24..32),
            durable_seq: read_u64(32..40),
            anchor_generation: read_u64(40..48),
            journal_offset: read_u64(48..56),
            journal_length: read_u64(56..64),
            digest: bytes[64..96].try_into().unwrap(),
        };
        let expected_digest: [u8; 32] = Sha256::digest(result.identity_bytes()).into();
        if result.format_generation == 0
            || result.log_stream_generation == 0
            || result.anchor_generation == 0
            || result.digest != expected_digest
        {
            return Err(DurableJournalError::Corrupt);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone)]
pub struct DurableJournalReader {
    mapping: Arc<FabricRegionMapping>,
    journal_offset: u64,
    journal_length: u64,
    authority: u32,
    format_generation: u32,
    log_stream_generation: u64,
}

impl DurableJournalReader {
    pub fn new(
        mapping: Arc<FabricRegionMapping>,
        journal_offset: u64,
        journal_length: u64,
        authority: u32,
        format_generation: u32,
        log_stream_generation: u64,
    ) -> Result<Self, DurableJournalError> {
        let result = Self::map(
            mapping,
            journal_offset,
            journal_length,
            authority,
            format_generation,
            log_stream_generation,
        )?;
        result.read_prefix()?;
        Ok(result)
    }

    pub fn map(
        mapping: Arc<FabricRegionMapping>,
        journal_offset: u64,
        journal_length: u64,
        authority: u32,
        format_generation: u32,
        log_stream_generation: u64,
    ) -> Result<Self, DurableJournalError> {
        if journal_length < DURABLE_JOURNAL_SLOT_BYTES * 3
            || !journal_offset.is_multiple_of(DURABLE_JOURNAL_SLOT_BYTES)
            || !journal_length.is_multiple_of(DURABLE_JOURNAL_SLOT_BYTES)
            || format_generation == 0
            || log_stream_generation == 0
        {
            return Err(DurableJournalError::Invalid);
        }
        mapping
            .read(journal_offset, 1)
            .and_then(|_| mapping.read(journal_offset + journal_length - 1, 1))
            .map_err(|_| DurableJournalError::Invalid)?;
        Ok(Self {
            mapping,
            journal_offset,
            journal_length,
            authority,
            format_generation,
            log_stream_generation,
        })
    }

    pub fn read_prefix(&self) -> Result<DurablePrefixEvidence, DurableJournalError> {
        let mut valid = Vec::new();
        let mut any_nonzero = false;
        for slot in 0..DURABLE_JOURNAL_ANCHOR_SLOTS {
            let bytes = self
                .mapping
                .read(
                    self.journal_offset + slot * DURABLE_JOURNAL_SLOT_BYTES,
                    DURABLE_PREFIX_EVIDENCE_BYTES,
                )
                .map_err(|_| DurableJournalError::Io)?;
            any_nonzero |= bytes.iter().any(|byte| *byte != 0);
            if let Ok(evidence) = DurablePrefixEvidence::decode_le(&bytes) {
                valid.push(evidence);
            }
        }
        if valid.is_empty() {
            return Err(if any_nonzero {
                DurableJournalError::Corrupt
            } else {
                DurableJournalError::Uninitialized
            });
        }
        if valid.iter().any(|evidence| {
            evidence.authority != self.authority
                || evidence.format_generation != self.format_generation
                || evidence.log_stream_generation != self.log_stream_generation
                || evidence.journal_offset != self.journal_offset
                || evidence.journal_length != self.journal_length
        }) {
            return Err(DurableJournalError::GenerationMismatch);
        }
        valid
            .into_iter()
            .max_by_key(|evidence| evidence.anchor_generation)
            .ok_or(DurableJournalError::Corrupt)
    }

    pub fn validate_durable_ref(
        &self,
        reference: DurableStreamRef,
    ) -> Result<DurablePrefixEvidence, DurableJournalError> {
        reference
            .validate()
            .map_err(|_| DurableJournalError::Invalid)?;
        let evidence = self.read_prefix()?;
        if reference.authority != evidence.authority
            || reference.format_generation != evidence.format_generation
            || reference.log_stream_generation != evidence.log_stream_generation
        {
            return Err(DurableJournalError::GenerationMismatch);
        }
        if reference.durable_seq > evidence.durable_seq {
            return Err(DurableJournalError::DependencyOpen);
        }
        self.read_record(reference.durable_seq)?;
        Ok(evidence)
    }

    pub fn read_records(&self) -> Result<Vec<Vec<u8>>, DurableJournalError> {
        let prefix = self.read_prefix()?.durable_seq;
        (1..=prefix)
            .map(|sequence| self.read_record(sequence))
            .collect()
    }

    pub fn read_record(&self, sequence: u64) -> Result<Vec<u8>, DurableJournalError> {
        if sequence == 0 || sequence > self.capacity() {
            return Err(DurableJournalError::Invalid);
        }
        let bytes = self
            .mapping
            .read(
                self.record_offset(sequence)?,
                DURABLE_JOURNAL_SLOT_BYTES as usize,
            )
            .map_err(|_| DurableJournalError::Io)?;
        if u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != RECORD_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) != JOURNAL_SCHEMA
            || u64::from_le_bytes(bytes[16..24].try_into().unwrap()) != sequence
            || u64::from_le_bytes(bytes[24..32].try_into().unwrap()) != self.log_stream_generation
        {
            return Err(DurableJournalError::Corrupt);
        }
        let body_length = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        if body_length == 0
            || body_length > DURABLE_JOURNAL_SLOT_BYTES as usize - RECORD_HEADER_BYTES
        {
            return Err(DurableJournalError::Corrupt);
        }
        let body = bytes[RECORD_HEADER_BYTES..RECORD_HEADER_BYTES + body_length].to_vec();
        let expected_digest: [u8; 32] = Sha256::digest(&body).into();
        if bytes[32..64] != expected_digest {
            return Err(DurableJournalError::Corrupt);
        }
        Ok(body)
    }

    pub fn record_offset(&self, sequence: u64) -> Result<u64, DurableJournalError> {
        if sequence == 0 || sequence > self.capacity() {
            return Err(DurableJournalError::Full);
        }
        self.journal_offset
            .checked_add(DURABLE_JOURNAL_ANCHOR_SLOTS * DURABLE_JOURNAL_SLOT_BYTES)
            .and_then(|offset| offset.checked_add((sequence - 1) * DURABLE_JOURNAL_SLOT_BYTES))
            .ok_or(DurableJournalError::Invalid)
    }

    pub fn anchor_offset(&self, anchor_generation: u64) -> Result<u64, DurableJournalError> {
        if anchor_generation == 0 {
            return Err(DurableJournalError::Invalid);
        }
        self.journal_offset
            .checked_add(
                (anchor_generation % DURABLE_JOURNAL_ANCHOR_SLOTS) * DURABLE_JOURNAL_SLOT_BYTES,
            )
            .ok_or(DurableJournalError::Invalid)
    }

    fn capacity(&self) -> u64 {
        self.journal_length / DURABLE_JOURNAL_SLOT_BYTES - DURABLE_JOURNAL_ANCHOR_SLOTS
    }
}

#[derive(Debug)]
pub struct CxlDurableJournal {
    reader: DurableJournalReader,
    record_persists: AtomicU64,
    anchor_persists: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct DurableJournalPersistStats {
    pub record_persists: u64,
    pub anchor_persists: u64,
}

impl CxlDurableJournal {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        journal_offset: u64,
        journal_length: u64,
        authority: u32,
        format_generation: u32,
        log_stream_generation: u64,
    ) -> Result<Self, DurableJournalError> {
        let reader = DurableJournalReader::map(
            mapping,
            journal_offset,
            journal_length,
            authority,
            format_generation,
            log_stream_generation,
        )?;
        let initialized = match reader.read_prefix() {
            Ok(_) => false,
            Err(DurableJournalError::Uninitialized) => {
                let initial = DurablePrefixEvidence::new(
                    authority,
                    format_generation,
                    log_stream_generation,
                    0,
                    1,
                    journal_offset,
                    journal_length,
                );
                Self::write_anchor(&reader, initial)?;
                true
            }
            Err(error) => return Err(error),
        };
        reader.read_records()?;
        Ok(Self {
            reader,
            record_persists: AtomicU64::new(0),
            anchor_persists: AtomicU64::new(u64::from(initialized)),
        })
    }

    pub fn append(
        &self,
        expected_previous: u64,
        body: &[u8],
    ) -> Result<DurablePrefixEvidence, DurableJournalError> {
        if body.is_empty() || body.len() > DURABLE_JOURNAL_SLOT_BYTES as usize - RECORD_HEADER_BYTES
        {
            return Err(DurableJournalError::Invalid);
        }
        let current = self.reader.read_prefix()?;
        if current.durable_seq != expected_previous {
            return Err(DurableJournalError::Conflict);
        }
        let sequence = expected_previous
            .checked_add(1)
            .filter(|sequence| *sequence <= self.reader.capacity())
            .ok_or(DurableJournalError::Full)?;
        let mut slot = [0u8; DURABLE_JOURNAL_SLOT_BYTES as usize];
        slot[0..8].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
        slot[8..12].copy_from_slice(&JOURNAL_SCHEMA.to_le_bytes());
        slot[12..16].copy_from_slice(&(body.len() as u32).to_le_bytes());
        slot[16..24].copy_from_slice(&sequence.to_le_bytes());
        slot[24..32].copy_from_slice(&self.reader.log_stream_generation.to_le_bytes());
        slot[32..64].copy_from_slice(Sha256::digest(body).as_slice());
        slot[RECORD_HEADER_BYTES..RECORD_HEADER_BYTES + body.len()].copy_from_slice(body);
        let record_offset = self.reader.record_offset(sequence)?;
        self.reader
            .mapping
            .write(record_offset, &slot)
            .and_then(|_| {
                self.reader
                    .mapping
                    .persist_absolute_ranges(&[(record_offset, DURABLE_JOURNAL_SLOT_BYTES)])
            })
            .map_err(|_| DurableJournalError::Io)?;
        self.record_persists.fetch_add(1, Ordering::Relaxed);

        let evidence = DurablePrefixEvidence::new(
            self.reader.authority,
            self.reader.format_generation,
            self.reader.log_stream_generation,
            sequence,
            current.anchor_generation + 1,
            self.reader.journal_offset,
            self.reader.journal_length,
        );
        Self::write_anchor(&self.reader, evidence)?;
        self.anchor_persists.fetch_add(1, Ordering::Relaxed);
        Ok(evidence)
    }

    pub fn durable_prefix(&self) -> Result<u64, DurableJournalError> {
        Ok(self.reader.read_prefix()?.durable_seq)
    }

    pub fn read_records(&self) -> Result<Vec<Vec<u8>>, DurableJournalError> {
        self.reader.read_records()
    }

    pub fn reader(&self) -> DurableJournalReader {
        self.reader.clone()
    }

    pub fn persist_stats(&self) -> DurableJournalPersistStats {
        DurableJournalPersistStats {
            record_persists: self.record_persists.load(Ordering::Relaxed),
            anchor_persists: self.anchor_persists.load(Ordering::Relaxed),
        }
    }

    pub fn record_offset(&self, sequence: u64) -> Result<u64, DurableJournalError> {
        self.reader.record_offset(sequence)
    }

    pub fn anchor_offset(&self, anchor_generation: u64) -> Result<u64, DurableJournalError> {
        self.reader.anchor_offset(anchor_generation)
    }

    fn write_anchor(
        reader: &DurableJournalReader,
        evidence: DurablePrefixEvidence,
    ) -> Result<(), DurableJournalError> {
        let offset = reader.anchor_offset(evidence.anchor_generation)?;
        let mut page = [0u8; DURABLE_JOURNAL_SLOT_BYTES as usize];
        page[..DURABLE_PREFIX_EVIDENCE_BYTES].copy_from_slice(&evidence.encode_le());
        reader
            .mapping
            .write(offset, &page)
            .and_then(|_| {
                reader
                    .mapping
                    .persist_absolute_ranges(&[(offset, DURABLE_JOURNAL_SLOT_BYTES)])
            })
            .map_err(|_| DurableJournalError::Io)
    }
}
