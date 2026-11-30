//! Runtime CXL ServingGate identity and legal forward transitions.
//!
//! A Gate controls admission and publication visibility. It is deliberately
//! not recovery authority: restart still rebuilds from durable records.

use std::convert::TryInto;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::layout::ServingRegionLayout;

pub const CLEAN_SERVING_GATE_BYTES: usize = 96;
const GATE_IDENTITY_BYTES: usize = 64;
const GATE_MAGIC: u64 = 0x3145_5441_4746_534c; // "LSFGATE1"
const GATE_VERSION: u32 = 1;
const GATE_SEQUENCE_RELATIVE: u64 = 0;
const GATE_SNAPSHOT_RELATIVE: u64 = 64;
const MAX_GATE_READ_ATTEMPTS: usize = 128;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub enum ServingGateState {
    AdmissionClosed = 1,
    CleanStopped = 2,
    Recovering = 3,
    Serving = 4,
}

impl ServingGateState {
    fn decode(value: u32) -> Result<Self, ServingGateError> {
        match value {
            1 => Ok(Self::AdmissionClosed),
            2 => Ok(Self::CleanStopped),
            3 => Ok(Self::Recovering),
            4 => Ok(Self::Serving),
            _ => Err(ServingGateError::Corrupt),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ServingGateError {
    Invalid,
    Corrupt,
    Generation,
    Stale,
    Busy,
    Io,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ServingGateSnapshot {
    pub authority_id: u32,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub publication_generation: u64,
    pub state: ServingGateState,
    pub serving_incarnation: u64,
    pub controller_term: u64,
    pub controller_token: u64,
    pub digest: [u8; 32],
}

/// Shared CXL Gate publisher/reader. The sequence word and snapshot occupy
/// separate cache lines inside the layout's dedicated Gate range. A writer
/// crash leaves an odd sequence and readers fail closed.
#[derive(Debug)]
pub struct CxlServingGate {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    // The local layout is immutable; the shared snapshot is still validated on every load.
    layout_digest: u64,
    authority_id: u32,
    format_generation: u32,
    writer: Mutex<()>,
}

impl CxlServingGate {
    #[allow(clippy::too_many_arguments)]
    pub fn initialize_genesis(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
    ) -> Result<Self, ServingGateError> {
        validate_layout(layout)?;
        let sequence_offset = layout.gate_offset + GATE_SEQUENCE_RELATIVE;
        mapping
            .compare_exchange_u64(sequence_offset, 0, 1, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| ServingGateError::Io)?
            .map_err(|_| ServingGateError::Busy)?;
        let snapshot = ServingGateSnapshot::genesis_closed(
            authority_id,
            format_generation,
            layout.layout_digest(),
            serving_incarnation,
            controller_term,
            controller_token,
        )?;
        mapping
            .write(
                layout.gate_offset + GATE_SNAPSHOT_RELATIVE,
                &snapshot.encode_le(),
            )
            .map_err(|_| ServingGateError::Io)?;
        mapping
            .store_u64(sequence_offset, 2, Ordering::Release)
            .map_err(|_| ServingGateError::Io)?;
        Ok(Self {
            mapping,
            layout,
            layout_digest: layout.layout_digest(),
            authority_id,
            format_generation,
            writer: Mutex::new(()),
        })
    }

    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
    ) -> Result<Self, ServingGateError> {
        validate_layout(layout)?;
        let result = Self {
            mapping,
            layout,
            layout_digest: layout.layout_digest(),
            authority_id,
            format_generation,
            writer: Mutex::new(()),
        };
        result.validate_identity(result.current()?)?;
        Ok(result)
    }

    pub fn current(&self) -> Result<ServingGateSnapshot, ServingGateError> {
        Ok(self.load_stable()?.1)
    }

    pub fn transition(
        &self,
        expected: ServingGateSnapshot,
        state: ServingGateState,
        serving_incarnation: u64,
    ) -> Result<ServingGateSnapshot, ServingGateError> {
        self.transition_inner(expected, |current| {
            current.transition(state, serving_incarnation)
        })
    }

    pub fn transition_recovering(
        &self,
        expected: ServingGateSnapshot,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
    ) -> Result<ServingGateSnapshot, ServingGateError> {
        self.transition_inner(expected, |current| {
            current.transition_recovering(serving_incarnation, controller_term, controller_token)
        })
    }

    fn transition_inner(
        &self,
        expected: ServingGateSnapshot,
        build: impl FnOnce(ServingGateSnapshot) -> Result<ServingGateSnapshot, ServingGateError>,
    ) -> Result<ServingGateSnapshot, ServingGateError> {
        let _writer = self.writer.lock().map_err(|_| ServingGateError::Busy)?;
        let (sequence, current) = self.load_stable()?;
        self.validate_identity(current)?;
        if current != expected {
            return Err(ServingGateError::Stale);
        }
        let odd = sequence
            .checked_add(1)
            .filter(|value| value & 1 == 1)
            .ok_or(ServingGateError::Generation)?;
        let even = sequence
            .checked_add(2)
            .filter(|value| value & 1 == 0)
            .ok_or(ServingGateError::Generation)?;
        self.mapping
            .compare_exchange_u64(
                self.layout.gate_offset + GATE_SEQUENCE_RELATIVE,
                sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| ServingGateError::Io)?
            .map_err(|_| ServingGateError::Stale)?;
        let next = match build(current) {
            Ok(next) => next,
            Err(error) => {
                let _ = self.mapping.store_u64(
                    self.layout.gate_offset + GATE_SEQUENCE_RELATIVE,
                    sequence,
                    Ordering::Release,
                );
                return Err(error);
            }
        };
        self.mapping
            .write(
                self.layout.gate_offset + GATE_SNAPSHOT_RELATIVE,
                &next.encode_le(),
            )
            .map_err(|_| ServingGateError::Io)?;
        self.mapping
            .store_u64(
                self.layout.gate_offset + GATE_SEQUENCE_RELATIVE,
                even,
                Ordering::Release,
            )
            .map_err(|_| ServingGateError::Io)?;
        Ok(next)
    }

    fn load_stable(&self) -> Result<(u64, ServingGateSnapshot), ServingGateError> {
        let sequence_offset = self.layout.gate_offset + GATE_SEQUENCE_RELATIVE;
        for _ in 0..MAX_GATE_READ_ATTEMPTS {
            let before = self
                .mapping
                .load_u64(sequence_offset, Ordering::Acquire)
                .map_err(|_| ServingGateError::Io)?;
            if before == 0 || before & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let bytes = self
                .mapping
                .read(
                    self.layout.gate_offset + GATE_SNAPSHOT_RELATIVE,
                    CLEAN_SERVING_GATE_BYTES,
                )
                .map_err(|_| ServingGateError::Io)?;
            let after = self
                .mapping
                .load_u64(sequence_offset, Ordering::Acquire)
                .map_err(|_| ServingGateError::Io)?;
            if before == after && after & 1 == 0 {
                let snapshot = ServingGateSnapshot::decode_le(&bytes)?;
                self.validate_identity(snapshot)?;
                return Ok((after, snapshot));
            }
        }
        Err(ServingGateError::Busy)
    }

    fn validate_identity(&self, snapshot: ServingGateSnapshot) -> Result<(), ServingGateError> {
        if snapshot.authority_id != self.authority_id
            || snapshot.format_generation != self.format_generation
            || snapshot.layout_digest != self.layout_digest
        {
            return Err(ServingGateError::Invalid);
        }
        Ok(())
    }
}

fn validate_layout(layout: ServingRegionLayout) -> Result<(), ServingGateError> {
    let required = GATE_SNAPSHOT_RELATIVE
        .checked_add(CLEAN_SERVING_GATE_BYTES as u64)
        .ok_or(ServingGateError::Invalid)?;
    if layout.gate_offset != layout.region_offset
        || layout.gate_length < required
        || !layout
            .gate_offset
            .is_multiple_of(layout.protection_granularity)
        || !layout
            .gate_length
            .is_multiple_of(layout.protection_granularity)
        || layout.gate_offset.checked_add(layout.gate_length) != Some(layout.clean_restart_offset)
    {
        return Err(ServingGateError::Invalid);
    }
    Ok(())
}

impl ServingGateSnapshot {
    pub fn genesis_closed(
        authority_id: u32,
        format_generation: u32,
        layout_digest: u64,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
    ) -> Result<Self, ServingGateError> {
        let mut result = Self {
            authority_id,
            format_generation,
            layout_digest,
            publication_generation: 1,
            state: ServingGateState::AdmissionClosed,
            serving_incarnation,
            controller_term,
            controller_token,
            digest: [0; 32],
        };
        result.validate_fields()?;
        result.digest = result.expected_digest();
        Ok(result)
    }

    pub fn transition(
        self,
        state: ServingGateState,
        serving_incarnation: u64,
    ) -> Result<Self, ServingGateError> {
        self.validate()?;
        let legal = match (self.state, state) {
            (ServingGateState::AdmissionClosed, ServingGateState::Serving)
            | (ServingGateState::Serving, ServingGateState::AdmissionClosed)
            | (ServingGateState::AdmissionClosed, ServingGateState::CleanStopped) => {
                serving_incarnation == self.serving_incarnation
            }
            (ServingGateState::Recovering, ServingGateState::Serving) => {
                serving_incarnation == self.serving_incarnation
            }
            _ => false,
        };
        if !legal {
            return Err(ServingGateError::Generation);
        }
        let publication_generation = self
            .publication_generation
            .checked_add(1)
            .ok_or(ServingGateError::Generation)?;
        let mut result = Self {
            publication_generation,
            state,
            serving_incarnation,
            digest: [0; 32],
            ..self
        };
        result.validate_fields()?;
        result.digest = result.expected_digest();
        Ok(result)
    }

    pub fn transition_recovering(
        self,
        serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
    ) -> Result<Self, ServingGateError> {
        self.validate()?;
        if self.state != ServingGateState::CleanStopped
            || serving_incarnation <= self.serving_incarnation
            || controller_term <= self.controller_term
            || controller_token == 0
        {
            return Err(ServingGateError::Generation);
        }
        let publication_generation = self
            .publication_generation
            .checked_add(1)
            .ok_or(ServingGateError::Generation)?;
        let mut result = Self {
            publication_generation,
            state: ServingGateState::Recovering,
            serving_incarnation,
            controller_term,
            controller_token,
            digest: [0; 32],
            ..self
        };
        result.validate_fields()?;
        result.digest = result.expected_digest();
        Ok(result)
    }

    pub fn validate(self) -> Result<(), ServingGateError> {
        self.validate_fields()?;
        if self.digest != self.expected_digest() {
            return Err(ServingGateError::Corrupt);
        }
        Ok(())
    }

    pub fn encode_le(self) -> [u8; CLEAN_SERVING_GATE_BYTES] {
        debug_assert!(self.validate().is_ok());
        let mut bytes = [0u8; CLEAN_SERVING_GATE_BYTES];
        bytes[..GATE_IDENTITY_BYTES].copy_from_slice(&self.identity_bytes());
        bytes[GATE_IDENTITY_BYTES..].copy_from_slice(&self.digest);
        bytes
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, ServingGateError> {
        if bytes.len() != CLEAN_SERVING_GATE_BYTES {
            return Err(ServingGateError::Corrupt);
        }
        let read_u32 =
            |start: usize| u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap());
        let read_u64 =
            |start: usize| u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
        if read_u64(0) != GATE_MAGIC || read_u32(8) != GATE_VERSION {
            return Err(ServingGateError::Corrupt);
        }
        let result = Self {
            state: ServingGateState::decode(read_u32(12))?,
            authority_id: read_u32(16),
            format_generation: read_u32(20),
            layout_digest: read_u64(24),
            publication_generation: read_u64(32),
            serving_incarnation: read_u64(40),
            controller_term: read_u64(48),
            controller_token: read_u64(56),
            digest: bytes[64..96].try_into().unwrap(),
        };
        result.validate()?;
        Ok(result)
    }

    fn validate_fields(self) -> Result<(), ServingGateError> {
        if self.format_generation == 0
            || self.layout_digest == 0
            || self.publication_generation == 0
            || self.serving_incarnation == 0
            || self.controller_term == 0
            || self.controller_token == 0
        {
            return Err(ServingGateError::Invalid);
        }
        Ok(())
    }

    fn identity_bytes(self) -> [u8; GATE_IDENTITY_BYTES] {
        let mut bytes = [0u8; GATE_IDENTITY_BYTES];
        bytes[0..8].copy_from_slice(&GATE_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&GATE_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&(self.state as u32).to_le_bytes());
        bytes[16..20].copy_from_slice(&self.authority_id.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_digest.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.publication_generation.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.serving_incarnation.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.controller_term.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.controller_token.to_le_bytes());
        bytes
    }

    fn expected_digest(self) -> [u8; 32] {
        Sha256::digest(self.identity_bytes()).into()
    }
}
