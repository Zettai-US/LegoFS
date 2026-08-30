//! Durable cooperative clean-stop and one-successor authorization records.
//!
//! These records cannot authorize physical takeover. They require a
//! cooperative, quiescent authority and remain distinct from every physical
//! isolation object in both Rust and the wire format.

use std::convert::TryInto;
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::gate::{ServingGateSnapshot, ServingGateState};
use crate::serving_transport::layout::ServingRegionLayout;
use crate::serving_transport::recovery::{
    RecoveryCheckpoint, RecoveryControlCodecError, RecoveryDataDomain,
};

pub const CLEAN_STOP_CERTIFICATE_BYTES: usize = 288;
pub const CLEAN_RESTART_AUTHORIZATION_BYTES: usize = 192;
const CERTIFICATE_IDENTITY_BYTES: usize = 256;
const AUTHORIZATION_IDENTITY_BYTES: usize = 160;
const CERTIFICATE_MAGIC: u64 = 0x3154_5245_434e_4c43; // "CLNCERT1"
const AUTHORIZATION_MAGIC: u64 = 0x315a_4952_4854_5541; // "AUTHRIZ1"
const CLEAN_RESTART_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CleanRestartError {
    Invalid,
    Corrupt,
    Identity,
    Generation,
    NotQuiescent,
    Io,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CleanDurablePrefixCut {
    pub log_stream_generation: u64,
    pub durable_seq: u64,
    pub anchor_generation: u64,
    pub digest: [u8; 32],
}

impl CleanDurablePrefixCut {
    pub fn validate(self) -> Result<(), CleanRestartError> {
        if self.log_stream_generation == 0 || self.anchor_generation == 0 || self.digest == [0; 32]
        {
            return Err(CleanRestartError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CleanStopCertificate {
    pub closed_gate: ServingGateSnapshot,
    pub checkpoint: RecoveryCheckpoint,
    pub transaction_prefix: CleanDurablePrefixCut,
    pub retired_client_lanes: u32,
    pub active_client_lanes: u32,
    pub issuer_term: u64,
    pub issuer_token: u64,
    pub certificate_generation: u64,
    pub digest: [u8; 32],
}

impl CleanStopCertificate {
    #[allow(clippy::too_many_arguments)]
    pub fn seal(
        closed_gate: ServingGateSnapshot,
        checkpoint: RecoveryCheckpoint,
        transaction_prefix: CleanDurablePrefixCut,
        retired_client_lanes: u32,
        active_client_lanes: u32,
        issuer_term: u64,
        issuer_token: u64,
        certificate_generation: u64,
    ) -> Result<Self, CleanRestartError> {
        let mut result = Self {
            closed_gate,
            checkpoint,
            transaction_prefix,
            retired_client_lanes,
            active_client_lanes,
            issuer_term,
            issuer_token,
            certificate_generation,
            digest: [0; 32],
        };
        result.validate_fields()?;
        result.digest = result.expected_digest();
        Ok(result)
    }

    pub fn validate(self) -> Result<(), CleanRestartError> {
        self.validate_fields()?;
        if self.digest != self.expected_digest() {
            return Err(CleanRestartError::Corrupt);
        }
        Ok(())
    }

    pub fn encode_le(self) -> [u8; CLEAN_STOP_CERTIFICATE_BYTES] {
        debug_assert!(self.validate().is_ok());
        let mut bytes = [0u8; CLEAN_STOP_CERTIFICATE_BYTES];
        bytes[..CERTIFICATE_IDENTITY_BYTES].copy_from_slice(&self.identity_bytes());
        bytes[CERTIFICATE_IDENTITY_BYTES..].copy_from_slice(&self.digest);
        bytes
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, CleanRestartError> {
        if bytes.len() != CLEAN_STOP_CERTIFICATE_BYTES {
            return Err(CleanRestartError::Corrupt);
        }
        let read_u32 =
            |start: usize| u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap());
        let read_u64 =
            |start: usize| u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
        if read_u64(0) != CERTIFICATE_MAGIC
            || read_u32(8) != CLEAN_RESTART_VERSION
            || bytes[12..16].iter().any(|byte| *byte != 0)
            || bytes[240..256].iter().any(|byte| *byte != 0)
        {
            return Err(CleanRestartError::Corrupt);
        }
        let closed_gate = ServingGateSnapshot::decode_le(&bytes[16..112])
            .map_err(|_| CleanRestartError::Corrupt)?;
        let data_domain = match read_u32(116) {
            1 => RecoveryDataDomain::Legacy,
            2 => RecoveryDataDomain::Lifecycle,
            _ => return Err(CleanRestartError::Corrupt),
        };
        let checkpoint = RecoveryCheckpoint {
            identity: crate::serving_transport::recovery::RecoveryControlIdentity {
                authority: read_u32(112),
                serving_incarnation: read_u64(120),
            },
            data_domain,
            metadata_lsn: read_u64(128),
            data_lsn: read_u64(136),
            lifecycle_lsn: read_u64(144),
        };
        let result = Self {
            closed_gate,
            checkpoint,
            transaction_prefix: CleanDurablePrefixCut {
                log_stream_generation: read_u64(152),
                durable_seq: read_u64(160),
                anchor_generation: read_u64(168),
                digest: bytes[176..208].try_into().unwrap(),
            },
            retired_client_lanes: read_u32(208),
            active_client_lanes: read_u32(212),
            issuer_term: read_u64(216),
            issuer_token: read_u64(224),
            certificate_generation: read_u64(232),
            digest: bytes[256..288].try_into().unwrap(),
        };
        result.validate()?;
        Ok(result)
    }

    fn validate_fields(self) -> Result<(), CleanRestartError> {
        self.closed_gate
            .validate()
            .map_err(|_| CleanRestartError::Corrupt)?;
        self.checkpoint.validate().map_err(|error| match error {
            RecoveryControlCodecError::Invalid | RecoveryControlCodecError::TooLarge => {
                CleanRestartError::Invalid
            }
        })?;
        self.transaction_prefix.validate()?;
        if self.closed_gate.state != ServingGateState::AdmissionClosed {
            return Err(CleanRestartError::Invalid);
        }
        if self.checkpoint.identity.authority != self.closed_gate.authority_id
            || self.checkpoint.identity.serving_incarnation != self.closed_gate.serving_incarnation
        {
            return Err(CleanRestartError::Identity);
        }
        if self.retired_client_lanes == 0 || self.active_client_lanes != 0 {
            return Err(CleanRestartError::NotQuiescent);
        }
        if self.issuer_term != self.closed_gate.controller_term
            || self.issuer_token != self.closed_gate.controller_token
        {
            return Err(CleanRestartError::Identity);
        }
        if self.issuer_term == 0 || self.issuer_token == 0 || self.certificate_generation == 0 {
            return Err(CleanRestartError::Invalid);
        }
        Ok(())
    }

    fn identity_bytes(self) -> [u8; CERTIFICATE_IDENTITY_BYTES] {
        let mut bytes = [0u8; CERTIFICATE_IDENTITY_BYTES];
        bytes[0..8].copy_from_slice(&CERTIFICATE_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&CLEAN_RESTART_VERSION.to_le_bytes());
        bytes[16..112].copy_from_slice(&self.closed_gate.encode_le());
        bytes[112..116].copy_from_slice(&self.checkpoint.identity.authority.to_le_bytes());
        let data_domain = match self.checkpoint.data_domain {
            RecoveryDataDomain::Legacy => 1u32,
            RecoveryDataDomain::Lifecycle => 2u32,
        };
        bytes[116..120].copy_from_slice(&data_domain.to_le_bytes());
        bytes[120..128]
            .copy_from_slice(&self.checkpoint.identity.serving_incarnation.to_le_bytes());
        bytes[128..136].copy_from_slice(&self.checkpoint.metadata_lsn.to_le_bytes());
        bytes[136..144].copy_from_slice(&self.checkpoint.data_lsn.to_le_bytes());
        bytes[144..152].copy_from_slice(&self.checkpoint.lifecycle_lsn.to_le_bytes());
        bytes[152..160]
            .copy_from_slice(&self.transaction_prefix.log_stream_generation.to_le_bytes());
        bytes[160..168].copy_from_slice(&self.transaction_prefix.durable_seq.to_le_bytes());
        bytes[168..176].copy_from_slice(&self.transaction_prefix.anchor_generation.to_le_bytes());
        bytes[176..208].copy_from_slice(&self.transaction_prefix.digest);
        bytes[208..212].copy_from_slice(&self.retired_client_lanes.to_le_bytes());
        bytes[212..216].copy_from_slice(&self.active_client_lanes.to_le_bytes());
        bytes[216..224].copy_from_slice(&self.issuer_term.to_le_bytes());
        bytes[224..232].copy_from_slice(&self.issuer_token.to_le_bytes());
        bytes[232..240].copy_from_slice(&self.certificate_generation.to_le_bytes());
        bytes
    }

    fn expected_digest(self) -> [u8; 32] {
        Sha256::digest(self.identity_bytes()).into()
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CleanRestartAuthorization {
    pub authority_id: u32,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub certificate_digest: [u8; 32],
    pub certificate_generation: u64,
    pub old_serving_incarnation: u64,
    pub target_serving_incarnation: u64,
    pub target_recovering_gate_generation: u64,
    pub controller_term: u64,
    pub controller_token: u64,
    pub authorization_generation: u64,
    pub one_use_nonce: u64,
    pub digest: [u8; 32],
}

impl CleanRestartAuthorization {
    #[allow(clippy::too_many_arguments)]
    pub fn seal(
        certificate: &CleanStopCertificate,
        target_serving_incarnation: u64,
        target_recovering_gate_generation: u64,
        controller_term: u64,
        controller_token: u64,
        authorization_generation: u64,
        one_use_nonce: u64,
    ) -> Result<Self, CleanRestartError> {
        certificate.validate()?;
        let mut result = Self {
            authority_id: certificate.closed_gate.authority_id,
            format_generation: certificate.closed_gate.format_generation,
            layout_digest: certificate.closed_gate.layout_digest,
            certificate_digest: certificate.digest,
            certificate_generation: certificate.certificate_generation,
            old_serving_incarnation: certificate.closed_gate.serving_incarnation,
            target_serving_incarnation,
            target_recovering_gate_generation,
            controller_term,
            controller_token,
            authorization_generation,
            one_use_nonce,
            digest: [0; 32],
        };
        result.validate_fields(certificate)?;
        result.digest = result.expected_digest();
        Ok(result)
    }

    pub fn validate_for(
        self,
        certificate: &CleanStopCertificate,
        current_gate: ServingGateSnapshot,
    ) -> Result<(), CleanRestartError> {
        certificate.validate()?;
        current_gate
            .validate()
            .map_err(|_| CleanRestartError::Corrupt)?;
        self.validate_fields(certificate)?;
        if self.digest != self.expected_digest() {
            return Err(CleanRestartError::Corrupt);
        }
        if current_gate != certificate.closed_gate {
            return Err(CleanRestartError::Identity);
        }
        Ok(())
    }

    pub fn encode_le(self) -> [u8; CLEAN_RESTART_AUTHORIZATION_BYTES] {
        let mut bytes = [0u8; CLEAN_RESTART_AUTHORIZATION_BYTES];
        bytes[..AUTHORIZATION_IDENTITY_BYTES].copy_from_slice(&self.identity_bytes());
        bytes[AUTHORIZATION_IDENTITY_BYTES..].copy_from_slice(&self.digest);
        bytes
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, CleanRestartError> {
        if bytes.len() != CLEAN_RESTART_AUTHORIZATION_BYTES {
            return Err(CleanRestartError::Corrupt);
        }
        let read_u32 =
            |start: usize| u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap());
        let read_u64 =
            |start: usize| u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
        if read_u64(0) != AUTHORIZATION_MAGIC
            || read_u32(8) != CLEAN_RESTART_VERSION
            || bytes[12..16].iter().any(|byte| *byte != 0)
            || bytes[128..160].iter().any(|byte| *byte != 0)
        {
            return Err(CleanRestartError::Corrupt);
        }
        let result = Self {
            authority_id: read_u32(16),
            format_generation: read_u32(20),
            layout_digest: read_u64(24),
            certificate_digest: bytes[32..64].try_into().unwrap(),
            certificate_generation: read_u64(64),
            old_serving_incarnation: read_u64(72),
            target_serving_incarnation: read_u64(80),
            target_recovering_gate_generation: read_u64(88),
            controller_term: read_u64(96),
            controller_token: read_u64(104),
            authorization_generation: read_u64(112),
            one_use_nonce: read_u64(120),
            digest: bytes[160..192].try_into().unwrap(),
        };
        if result.digest != result.expected_digest()
            || result.format_generation == 0
            || result.layout_digest == 0
            || result.certificate_digest == [0; 32]
            || result.certificate_generation == 0
            || result.old_serving_incarnation == 0
            || result.target_serving_incarnation <= result.old_serving_incarnation
            || result.target_recovering_gate_generation == 0
            || result.controller_term == 0
            || result.controller_token == 0
            || result.authorization_generation == 0
            || result.one_use_nonce == 0
        {
            return Err(CleanRestartError::Corrupt);
        }
        Ok(result)
    }

    fn validate_fields(self, certificate: &CleanStopCertificate) -> Result<(), CleanRestartError> {
        if self.authority_id != certificate.closed_gate.authority_id
            || self.format_generation != certificate.closed_gate.format_generation
            || self.layout_digest != certificate.closed_gate.layout_digest
            || self.certificate_digest != certificate.digest
            || self.certificate_generation != certificate.certificate_generation
            || self.old_serving_incarnation != certificate.closed_gate.serving_incarnation
        {
            return Err(CleanRestartError::Identity);
        }
        if self.target_serving_incarnation <= self.old_serving_incarnation
            || Some(self.target_recovering_gate_generation)
                != certificate
                    .closed_gate
                    .publication_generation
                    .checked_add(2)
            || self.controller_term <= certificate.issuer_term
            || self.controller_token == 0
            || self.authorization_generation == 0
            || self.one_use_nonce == 0
        {
            return Err(CleanRestartError::Generation);
        }
        Ok(())
    }

    fn identity_bytes(self) -> [u8; AUTHORIZATION_IDENTITY_BYTES] {
        let mut bytes = [0u8; AUTHORIZATION_IDENTITY_BYTES];
        bytes[0..8].copy_from_slice(&AUTHORIZATION_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&CLEAN_RESTART_VERSION.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.authority_id.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_digest.to_le_bytes());
        bytes[32..64].copy_from_slice(&self.certificate_digest);
        bytes[64..72].copy_from_slice(&self.certificate_generation.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.old_serving_incarnation.to_le_bytes());
        bytes[80..88].copy_from_slice(&self.target_serving_incarnation.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.target_recovering_gate_generation.to_le_bytes());
        bytes[96..104].copy_from_slice(&self.controller_term.to_le_bytes());
        bytes[104..112].copy_from_slice(&self.controller_token.to_le_bytes());
        bytes[112..120].copy_from_slice(&self.authorization_generation.to_le_bytes());
        bytes[120..128].copy_from_slice(&self.one_use_nonce.to_le_bytes());
        bytes
    }

    fn expected_digest(self) -> [u8; 32] {
        Sha256::digest(self.identity_bytes()).into()
    }
}

/// Durable clean-restart records in four protection-granularity slots:
/// certificate A/B followed by authorization A/B. A new generation never
/// overwrites the last accepted generation's slot.
pub struct CxlCleanRestartStore {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    authority_id: u32,
    format_generation: u32,
    writer: Mutex<()>,
}

impl CxlCleanRestartStore {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
    ) -> Result<Self, CleanRestartError> {
        let required = layout
            .protection_granularity
            .checked_mul(4)
            .ok_or(CleanRestartError::Invalid)?;
        if format_generation == 0
            || layout.clean_restart_length < required
            || layout.clean_restart_offset
                != layout
                    .gate_offset
                    .checked_add(layout.gate_length)
                    .ok_or(CleanRestartError::Invalid)?
            || !layout
                .clean_restart_offset
                .is_multiple_of(layout.protection_granularity)
        {
            return Err(CleanRestartError::Invalid);
        }
        mapping
            .read(layout.clean_restart_offset, 1)
            .and_then(|_| {
                mapping.read(
                    layout.clean_restart_offset + layout.clean_restart_length - 1,
                    1,
                )
            })
            .map_err(|_| CleanRestartError::Invalid)?;
        Ok(Self {
            mapping,
            layout,
            authority_id,
            format_generation,
            writer: Mutex::new(()),
        })
    }

    pub fn read_certificate(&self) -> Result<Option<CleanStopCertificate>, CleanRestartError> {
        self.read_latest(
            0,
            CLEAN_STOP_CERTIFICATE_BYTES,
            CleanStopCertificate::decode_le,
            |certificate| certificate.certificate_generation,
            |certificate| {
                certificate.closed_gate.authority_id == self.authority_id
                    && certificate.closed_gate.format_generation == self.format_generation
                    && certificate.closed_gate.layout_digest == self.layout.layout_digest()
            },
        )
    }

    pub fn persist_certificate(
        &self,
        certificate: CleanStopCertificate,
    ) -> Result<(), CleanRestartError> {
        certificate.validate()?;
        self.validate_certificate_identity(certificate)?;
        let _writer = self.writer.lock().map_err(|_| CleanRestartError::Io)?;
        if let Some(current) = self.read_certificate()? {
            if current == certificate {
                return Ok(());
            }
            if certificate.certificate_generation <= current.certificate_generation {
                return Err(CleanRestartError::Generation);
            }
        }
        self.persist_slot(
            certificate.certificate_generation & 1,
            &certificate.encode_le(),
        )
    }

    pub fn read_authorization(
        &self,
        certificate: &CleanStopCertificate,
    ) -> Result<Option<CleanRestartAuthorization>, CleanRestartError> {
        certificate.validate()?;
        self.validate_certificate_identity(*certificate)?;
        self.read_latest(
            2,
            CLEAN_RESTART_AUTHORIZATION_BYTES,
            CleanRestartAuthorization::decode_le,
            |authorization| authorization.authorization_generation,
            |authorization| {
                authorization
                    .validate_for(certificate, certificate.closed_gate)
                    .is_ok()
            },
        )
    }

    pub fn persist_authorization(
        &self,
        authorization: CleanRestartAuthorization,
    ) -> Result<(), CleanRestartError> {
        let certificate = self.read_certificate()?.ok_or(CleanRestartError::Invalid)?;
        authorization.validate_for(&certificate, certificate.closed_gate)?;
        let _writer = self.writer.lock().map_err(|_| CleanRestartError::Io)?;
        if let Some(current) = self.read_authorization(&certificate)? {
            if current == authorization {
                return Ok(());
            }
            // One clean-stop certificate authorizes exactly one successor.
            // A later generation cannot rewrite the chosen target or nonce.
            return Err(CleanRestartError::Generation);
        }
        self.persist_slot(
            2 + (authorization.authorization_generation & 1),
            &authorization.encode_le(),
        )
    }

    fn validate_certificate_identity(
        &self,
        certificate: CleanStopCertificate,
    ) -> Result<(), CleanRestartError> {
        if certificate.closed_gate.authority_id != self.authority_id
            || certificate.closed_gate.format_generation != self.format_generation
            || certificate.closed_gate.layout_digest != self.layout.layout_digest()
        {
            return Err(CleanRestartError::Identity);
        }
        Ok(())
    }

    fn read_latest<T: Copy>(
        &self,
        first_slot: u64,
        record_bytes: usize,
        decode: impl Fn(&[u8]) -> Result<T, CleanRestartError>,
        generation: impl Fn(T) -> u64,
        identity: impl Fn(T) -> bool,
    ) -> Result<Option<T>, CleanRestartError> {
        let mut latest = None;
        let mut saw_nonzero = false;
        for relative_slot in 0..2u64 {
            let offset = self.slot_offset(first_slot + relative_slot)?;
            let bytes = self
                .mapping
                .read(offset, record_bytes)
                .map_err(|_| CleanRestartError::Io)?;
            if bytes.iter().all(|byte| *byte == 0) {
                continue;
            }
            saw_nonzero = true;
            let Ok(record) = decode(&bytes) else {
                continue;
            };
            if !identity(record) {
                return Err(CleanRestartError::Identity);
            }
            if latest
                .as_ref()
                .map_or(true, |current| generation(record) > generation(*current))
            {
                latest = Some(record);
            }
        }
        if latest.is_none() && saw_nonzero {
            return Err(CleanRestartError::Corrupt);
        }
        Ok(latest)
    }

    fn persist_slot(&self, slot: u64, bytes: &[u8]) -> Result<(), CleanRestartError> {
        if bytes.len() as u64 > self.layout.protection_granularity {
            return Err(CleanRestartError::Invalid);
        }
        let offset = self.slot_offset(slot)?;
        self.mapping
            .write(offset, bytes)
            .and_then(|_| {
                self.mapping
                    .persist_absolute_ranges(&[(offset, self.layout.protection_granularity)])
            })
            .map_err(|_| CleanRestartError::Io)
    }

    fn slot_offset(&self, slot: u64) -> Result<u64, CleanRestartError> {
        if slot >= 4 {
            return Err(CleanRestartError::Invalid);
        }
        self.layout
            .clean_restart_offset
            .checked_add(
                slot.checked_mul(self.layout.protection_granularity)
                    .ok_or(CleanRestartError::Invalid)?,
            )
            .ok_or(CleanRestartError::Invalid)
    }
}
