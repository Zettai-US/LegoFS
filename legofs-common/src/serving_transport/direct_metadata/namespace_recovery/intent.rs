use super::*;
use crate::serving_transport::gate::ServingGateSnapshot;

const FIRST_SLOT: u64 = 512;
const SLOT_STRIDE: u64 = 640;
const RECORD_BYTES: usize = 576;
const HASH_OFFSET: usize = 544;
const MAGIC: &[u8; 8] = b"LGNRST02";

#[derive(Clone, Copy)]
pub(super) struct RebuildIntent {
    pub generation: u64,
    pub wal_sequence: u64,
    pub wal_digest: [u8; 32],
    pub gate: ServingGateSnapshot,
    pub old: DirectMetadataRootSnapshot,
    pub next: DirectMetadataRootSnapshot,
}

impl RebuildIntent {
    fn encode(self) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0u8; RECORD_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..16].copy_from_slice(&2u64.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.wal_sequence.to_le_bytes());
        bytes[32..128].copy_from_slice(&self.gate.encode_le());
        bytes[128..320].copy_from_slice(&self.old.encode_le()?);
        bytes[320..512].copy_from_slice(&self.next.encode_le()?);
        bytes[512..544].copy_from_slice(&self.wal_digest);
        let digest = Sha256::digest(&bytes[..HASH_OFFSET]);
        bytes[HASH_OFFSET..].copy_from_slice(&digest);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != RECORD_BYTES
            || &bytes[..8] != MAGIC
            || u64::from_le_bytes(bytes[8..16].try_into().unwrap()) != 2
            || Sha256::digest(&bytes[..HASH_OFFSET]).as_slice() != &bytes[HASH_OFFSET..]
        {
            return Err(invalid("invalid namespace rebuild intent"));
        }
        let result = Self {
            generation: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            wal_sequence: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            wal_digest: bytes[512..544].try_into().unwrap(),
            gate: ServingGateSnapshot::decode_le(&bytes[32..128])
                .map_err(|_| invalid("invalid rebuild gate"))?,
            old: DirectMetadataRootSnapshot::decode_le(&bytes[128..320])?,
            next: DirectMetadataRootSnapshot::decode_le(&bytes[320..512])?,
        };
        if result.generation == 0
            || result.gate.state != ServingGateState::Recovering
            || result.next.segment_generation != result.gate.serving_incarnation
            || result.next.publication_sequence <= result.old.publication_sequence
            || result.next.grace_sequence <= result.old.grace_sequence
            || result.old.state != DirectMetadataRootState::Ready
            || result.next.state != DirectMetadataRootState::Ready
            || result.old.namespace_fingerprint.is_none()
            || result.old.namespace_fingerprint != result.next.namespace_fingerprint
            || result.old.authority_id != result.next.authority_id
            || result.old.format_generation != result.next.format_generation
            || result.old.layout_digest != result.next.layout_digest
            || result.old.root_file_id != result.next.root_file_id
        {
            return Err(invalid("namespace rebuild intent identity mismatch"));
        }
        Ok(result)
    }
}

fn slot(layout: ServingRegionLayout, generation: u64) -> io::Result<u64> {
    if layout.metadata_anchor_length < FIRST_SLOT + 2 * SLOT_STRIDE {
        return Err(invalid("namespace rebuild intent area unavailable"));
    }
    Ok(layout.metadata_anchor_offset + FIRST_SLOT + (generation % 2) * SLOT_STRIDE)
}

pub(super) fn read(
    mapping: &FabricRegionMapping,
    layout: ServingRegionLayout,
) -> io::Result<Option<RebuildIntent>> {
    let mut latest: Option<RebuildIntent> = None;
    let mut nonzero = false;
    for index in 0..2 {
        let bytes = mapping.read(slot(layout, index)?, RECORD_BYTES)?;
        if &bytes[..8] == b"LGNRST01" {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "namespace rebuild intent lacks a journal prefix binding",
            ));
        }
        nonzero |= bytes.iter().any(|b| *b != 0);
        if let Ok(record) = RebuildIntent::decode(&bytes) {
            if latest
                .as_ref()
                .map_or(true, |old| record.generation > old.generation)
            {
                latest = Some(record);
            }
        }
    }
    if latest.is_none() && nonzero {
        return Err(invalid("namespace rebuild intents corrupt"));
    }
    Ok(latest)
}

pub(super) fn persist(
    mapping: &FabricRegionMapping,
    layout: ServingRegionLayout,
    record: RebuildIntent,
) -> io::Result<()> {
    let bytes = record.encode()?;
    // Decode before mutation: encoding alone must not accept inconsistent intent.
    RebuildIntent::decode(&bytes)?;
    let offset = slot(layout, record.generation)?;
    mapping.write(offset, &bytes)?;
    mapping.persist_absolute_ranges(&[(offset, RECORD_BYTES as u64)])
}
