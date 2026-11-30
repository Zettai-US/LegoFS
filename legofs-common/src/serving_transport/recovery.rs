//! Fixed CXL ABI for authority recovery/control operations.
//!
//! This transport carries already-authorized software control. It never turns
//! timeout, mapping loss, or process disappearance into takeover authority.

use bincode::Options;
use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::serving_transport::layout::{REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES};

pub const RECOVERY_CONTROL_CODEC_VERSION: u16 = 2;

pub mod opcode {
    pub const CHECKPOINT: u16 = 1;
    pub const RETIRE_CLEAN_CLIENT_LANES: u16 = 2;
    pub const PREPARE_CLEAN_STOP: u16 = 3;
    pub const AUTHORIZE_CLEAN_RESTART: u16 = 4;
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryControlIdentity {
    pub authority: u32,
    pub serving_incarnation: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryDataDomain {
    Legacy,
    Lifecycle,
}

impl RecoveryControlIdentity {
    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        if self.serving_incarnation == 0 {
            return Err(RecoveryControlCodecError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum RecoveryControlOp {
    Checkpoint {
        identity: RecoveryControlIdentity,
    },
    RetireCleanClientLanes {
        identity: RecoveryControlIdentity,
    },
    PrepareCleanStop {
        identity: RecoveryControlIdentity,
    },
    AuthorizeCleanRestart {
        identity: RecoveryControlIdentity,
        target_serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
        authorization_generation: u64,
        one_use_nonce: u64,
    },
}

impl RecoveryControlOp {
    pub const fn opcode(self) -> u16 {
        match self {
            Self::Checkpoint { .. } => opcode::CHECKPOINT,
            Self::RetireCleanClientLanes { .. } => opcode::RETIRE_CLEAN_CLIENT_LANES,
            Self::PrepareCleanStop { .. } => opcode::PREPARE_CLEAN_STOP,
            Self::AuthorizeCleanRestart { .. } => opcode::AUTHORIZE_CLEAN_RESTART,
        }
    }

    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        match self {
            Self::Checkpoint { identity }
            | Self::RetireCleanClientLanes { identity }
            | Self::PrepareCleanStop { identity } => identity.validate(),
            Self::AuthorizeCleanRestart {
                identity,
                target_serving_incarnation,
                controller_term,
                controller_token,
                authorization_generation,
                one_use_nonce,
            } => {
                identity.validate()?;
                if target_serving_incarnation <= identity.serving_incarnation
                    || controller_term == 0
                    || controller_token == 0
                    || authorization_generation == 0
                    || one_use_nonce == 0
                {
                    return Err(RecoveryControlCodecError::Invalid);
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryCheckpoint {
    pub identity: RecoveryControlIdentity,
    pub data_domain: RecoveryDataDomain,
    pub metadata_lsn: u64,
    pub data_lsn: u64,
    pub lifecycle_lsn: u64,
}

impl RecoveryCheckpoint {
    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        self.identity.validate()?;
        let valid = match self.data_domain {
            RecoveryDataDomain::Legacy => {
                self.data_lsn >= self.metadata_lsn && self.lifecycle_lsn == 0
            }
            RecoveryDataDomain::Lifecycle => {
                self.lifecycle_lsn >= self.metadata_lsn && self.data_lsn == 0
            }
        };
        if !valid {
            return Err(RecoveryControlCodecError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryLaneRetirement {
    pub identity: RecoveryControlIdentity,
    pub retired_lanes: u32,
    pub active_client_lanes: u32,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryCleanStop {
    pub identity: RecoveryControlIdentity,
    pub closed_gate_generation: u64,
    pub certificate_generation: u64,
    pub transaction_durable_seq: u64,
    pub certificate_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryCleanAuthorization {
    pub identity: RecoveryControlIdentity,
    pub clean_stopped_gate_generation: u64,
    pub authorization_generation: u64,
    pub target_serving_incarnation: u64,
    pub authorization_digest: [u8; 32],
}

impl RecoveryCleanAuthorization {
    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        self.identity.validate()?;
        if self.clean_stopped_gate_generation == 0
            || self.authorization_generation == 0
            || self.target_serving_incarnation <= self.identity.serving_incarnation
            || self.authorization_digest == [0; 32]
        {
            return Err(RecoveryControlCodecError::Invalid);
        }
        Ok(())
    }
}

impl RecoveryCleanStop {
    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        self.identity.validate()?;
        if self.closed_gate_generation == 0
            || self.certificate_generation == 0
            || self.certificate_digest == [0; 32]
        {
            return Err(RecoveryControlCodecError::Invalid);
        }
        Ok(())
    }
}

impl RecoveryLaneRetirement {
    pub fn validate(self) -> Result<(), RecoveryControlCodecError> {
        self.identity.validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RecoveryControlResponse {
    Checkpoint(Result<RecoveryCheckpoint, Error>),
    RetiredClientLanes(Result<RecoveryLaneRetirement, Error>),
    CleanStopPrepared(Result<RecoveryCleanStop, Error>),
    CleanRestartAuthorized(Result<RecoveryCleanAuthorization, Error>),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RecoveryControlCodecError {
    Invalid,
    TooLarge,
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .reject_trailing_bytes()
}

pub fn encode_recovery_control(
    operation: &RecoveryControlOp,
) -> Result<Vec<u8>, RecoveryControlCodecError> {
    operation.validate()?;
    encode(operation, REQUEST_CELL_BYTES)
}

pub fn decode_recovery_control(
    input: &[u8],
) -> Result<RecoveryControlOp, RecoveryControlCodecError> {
    let operation: RecoveryControlOp = decode(input, REQUEST_CELL_BYTES)?;
    operation.validate()?;
    Ok(operation)
}

pub fn encode_recovery_response(
    response: &RecoveryControlResponse,
) -> Result<Vec<u8>, RecoveryControlCodecError> {
    match response {
        RecoveryControlResponse::Checkpoint(Ok(checkpoint)) => checkpoint.validate()?,
        RecoveryControlResponse::RetiredClientLanes(Ok(retirement)) => retirement.validate()?,
        RecoveryControlResponse::CleanStopPrepared(Ok(prepared)) => prepared.validate()?,
        RecoveryControlResponse::CleanRestartAuthorized(Ok(authorization)) => {
            authorization.validate()?
        }
        RecoveryControlResponse::Checkpoint(Err(_))
        | RecoveryControlResponse::RetiredClientLanes(Err(_))
        | RecoveryControlResponse::CleanStopPrepared(Err(_))
        | RecoveryControlResponse::CleanRestartAuthorized(Err(_)) => {}
    }
    encode(response, RESPONSE_CELL_BYTES)
}

pub fn decode_recovery_response(
    input: &[u8],
) -> Result<RecoveryControlResponse, RecoveryControlCodecError> {
    let response: RecoveryControlResponse = decode(input, RESPONSE_CELL_BYTES)?;
    match &response {
        RecoveryControlResponse::Checkpoint(Ok(checkpoint)) => checkpoint.validate()?,
        RecoveryControlResponse::RetiredClientLanes(Ok(retirement)) => retirement.validate()?,
        RecoveryControlResponse::CleanStopPrepared(Ok(prepared)) => prepared.validate()?,
        RecoveryControlResponse::CleanRestartAuthorized(Ok(authorization)) => {
            authorization.validate()?
        }
        RecoveryControlResponse::Checkpoint(Err(_))
        | RecoveryControlResponse::RetiredClientLanes(Err(_))
        | RecoveryControlResponse::CleanStopPrepared(Err(_))
        | RecoveryControlResponse::CleanRestartAuthorized(Err(_)) => {}
    }
    Ok(response)
}

fn encode<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>, RecoveryControlCodecError> {
    let encoded = codec()
        .serialize(value)
        .map_err(|_| RecoveryControlCodecError::Invalid)?;
    if encoded.len() > limit {
        return Err(RecoveryControlCodecError::TooLarge);
    }
    Ok(encoded)
}

fn decode<T: for<'de> Deserialize<'de>>(
    input: &[u8],
    limit: usize,
) -> Result<T, RecoveryControlCodecError> {
    if input.len() > limit {
        return Err(RecoveryControlCodecError::TooLarge);
    }
    codec()
        .deserialize(input)
        .map_err(|_| RecoveryControlCodecError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_codec_is_bounded_little_endian_and_rejects_trailing_data() {
        let operation = RecoveryControlOp::Checkpoint {
            identity: RecoveryControlIdentity {
                authority: 3,
                serving_incarnation: 7,
            },
        };
        let encoded = encode_recovery_control(&operation).unwrap();
        assert!(encoded.len() <= REQUEST_CELL_BYTES);
        assert_eq!(&encoded[8..16], &7u64.to_le_bytes());
        assert_eq!(decode_recovery_control(&encoded).unwrap(), operation);
        let mut trailing = encoded;
        trailing.push(0);
        assert_eq!(
            decode_recovery_control(&trailing),
            Err(RecoveryControlCodecError::Invalid)
        );

        let checkpoint = RecoveryCheckpoint {
            identity: RecoveryControlIdentity {
                authority: 3,
                serving_incarnation: 7,
            },
            data_domain: RecoveryDataDomain::Lifecycle,
            metadata_lsn: 11,
            data_lsn: 0,
            lifecycle_lsn: 13,
        };
        let response = RecoveryControlResponse::Checkpoint(Ok(checkpoint));
        match decode_recovery_response(&encode_recovery_response(&response).unwrap()).unwrap() {
            RecoveryControlResponse::Checkpoint(Ok(actual)) => assert_eq!(actual, checkpoint),
            other => panic!("unexpected response: {:?}", other),
        }
    }

    #[test]
    fn checkpoint_requires_only_the_selected_durable_data_domain() {
        let lifecycle = RecoveryCheckpoint {
            identity: RecoveryControlIdentity {
                authority: 1,
                serving_incarnation: 9,
            },
            data_domain: RecoveryDataDomain::Lifecycle,
            metadata_lsn: 8,
            data_lsn: 0,
            lifecycle_lsn: 8,
        };
        assert_eq!(lifecycle.validate(), Ok(()));
        assert_eq!(
            RecoveryCheckpoint {
                data_lsn: 8,
                ..lifecycle
            }
            .validate(),
            Err(RecoveryControlCodecError::Invalid)
        );

        let legacy = RecoveryCheckpoint {
            data_domain: RecoveryDataDomain::Legacy,
            data_lsn: 8,
            lifecycle_lsn: 0,
            ..lifecycle
        };
        assert_eq!(legacy.validate(), Ok(()));
    }

    #[test]
    fn clean_lane_retirement_has_a_distinct_opcode_and_response() {
        let identity = RecoveryControlIdentity {
            authority: 2,
            serving_incarnation: 11,
        };
        let operation = RecoveryControlOp::RetireCleanClientLanes { identity };
        assert_eq!(operation.opcode(), opcode::RETIRE_CLEAN_CLIENT_LANES);
        assert_eq!(
            decode_recovery_control(&encode_recovery_control(&operation).unwrap()).unwrap(),
            operation
        );
        let retirement = RecoveryLaneRetirement {
            identity,
            retired_lanes: 4,
            active_client_lanes: 0,
        };
        let response = RecoveryControlResponse::RetiredClientLanes(Ok(retirement));
        match decode_recovery_response(&encode_recovery_response(&response).unwrap()).unwrap() {
            RecoveryControlResponse::RetiredClientLanes(Ok(actual)) => {
                assert_eq!(actual, retirement)
            }
            other => panic!("unexpected response: {:?}", other),
        }
    }

    #[test]
    fn clean_stop_preparation_has_a_distinct_typed_response() {
        let identity = RecoveryControlIdentity {
            authority: 2,
            serving_incarnation: 11,
        };
        let operation = RecoveryControlOp::PrepareCleanStop { identity };
        assert_eq!(operation.opcode(), opcode::PREPARE_CLEAN_STOP);
        assert_eq!(
            decode_recovery_control(&encode_recovery_control(&operation).unwrap()).unwrap(),
            operation
        );
        let prepared = RecoveryCleanStop {
            identity,
            closed_gate_generation: 3,
            certificate_generation: 1,
            transaction_durable_seq: 0,
            certificate_digest: [0x5a; 32],
        };
        let response = RecoveryControlResponse::CleanStopPrepared(Ok(prepared));
        match decode_recovery_response(&encode_recovery_response(&response).unwrap()).unwrap() {
            RecoveryControlResponse::CleanStopPrepared(Ok(actual)) => {
                assert_eq!(actual, prepared)
            }
            other => panic!("unexpected response: {:?}", other),
        }
    }

    #[test]
    fn clean_restart_authorization_binds_one_higher_incarnation() {
        let identity = RecoveryControlIdentity {
            authority: 2,
            serving_incarnation: 11,
        };
        let operation = RecoveryControlOp::AuthorizeCleanRestart {
            identity,
            target_serving_incarnation: 12,
            controller_term: 4,
            controller_token: 7,
            authorization_generation: 1,
            one_use_nonce: 0x1234,
        };
        assert_eq!(operation.opcode(), opcode::AUTHORIZE_CLEAN_RESTART);
        assert_eq!(
            decode_recovery_control(&encode_recovery_control(&operation).unwrap()).unwrap(),
            operation
        );
        let authorized = RecoveryCleanAuthorization {
            identity,
            clean_stopped_gate_generation: 4,
            authorization_generation: 1,
            target_serving_incarnation: 12,
            authorization_digest: [0x5a; 32],
        };
        let response = RecoveryControlResponse::CleanRestartAuthorized(Ok(authorized));
        match decode_recovery_response(&encode_recovery_response(&response).unwrap()).unwrap() {
            RecoveryControlResponse::CleanRestartAuthorized(Ok(actual)) => {
                assert_eq!(actual, authorized)
            }
            other => panic!("unexpected response: {:?}", other),
        }

        assert_eq!(
            RecoveryControlOp::AuthorizeCleanRestart {
                identity,
                target_serving_incarnation: 11,
                controller_term: 4,
                controller_token: 7,
                authorization_generation: 1,
                one_use_nonce: 0x1234,
            }
            .validate(),
            Err(RecoveryControlCodecError::Invalid)
        );
    }
}
