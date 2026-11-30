use bincode::Options;
use serde::{Deserialize, Serialize};

use crate::fabric::{FabricEndpoint, FabricRegionId, FabricSession};
use crate::serving_transport::layout::ServingRegionLayout;

pub const SERVING_BOOTSTRAP_VERSION: u16 = 3;
pub const SERVING_FORMAT_GENERATION: u32 = 13;
pub const MAX_BOOTSTRAP_BYTES: usize = 64 * 1024;

/// Authorization class for one SPSC serving lane.  This is a fixed-width ABI
/// value rather than a Rust enum so unknown future roles fail closed.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[repr(transparent)]
pub struct ServingLaneRole(u8);

impl ServingLaneRole {
    pub const CLIENT_FS: Self = Self(1);
    pub const AUTHORITY_INTERNAL: Self = Self(2);
    pub const RECOVERY_CONTROL: Self = Self(3);

    pub const fn is_valid(self) -> bool {
        matches!(self.0, 1..=3)
    }

    pub const fn as_str(self) -> &'static str {
        match self.0 {
            1 => "client_fs",
            2 => "authority_internal",
            3 => "recovery_control",
            _ => "invalid",
        }
    }

    pub const fn abi_value(self) -> u8 {
        self.0
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ServingBootstrapRequest {
    pub requested_authority: u32,
    pub lane_role: ServingLaneRole,
    pub endpoint_id: u32,
    pub process_id: u32,
    pub exec_incarnation: u64,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub region_id: FabricRegionId,
    pub endpoint: FabricEndpoint,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct ServingBootstrapResponse {
    pub bootstrap_version: u16,
    pub accepted: bool,
    pub errno: i32,
    pub session: Option<FabricSession>,
    pub layout: Option<ServingRegionLayout>,
    pub lane_id: u32,
    pub lane_role: ServingLaneRole,
    pub format_generation: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
}

impl ServingBootstrapResponse {
    pub fn accepted(
        session: FabricSession,
        layout: ServingRegionLayout,
        lane_id: u32,
        lane_role: ServingLaneRole,
        format_generation: u32,
        session_generation: u64,
        lane_generation: u64,
    ) -> Self {
        Self {
            bootstrap_version: SERVING_BOOTSTRAP_VERSION,
            accepted: true,
            errno: 0,
            session: Some(session),
            layout: Some(layout),
            lane_id,
            lane_role,
            format_generation,
            session_generation,
            lane_generation,
        }
    }

    pub fn rejected(errno: i32) -> Self {
        Self {
            bootstrap_version: SERVING_BOOTSTRAP_VERSION,
            accepted: false,
            errno,
            session: None,
            layout: None,
            lane_id: 0,
            lane_role: ServingLaneRole(0),
            format_generation: 0,
            session_generation: 0,
            lane_generation: 0,
        }
    }

    pub fn validate(&self) -> Result<(), BootstrapCodecError> {
        if self.bootstrap_version != SERVING_BOOTSTRAP_VERSION {
            return Err(BootstrapCodecError::Invalid);
        }
        if self.accepted {
            let session = self.session.as_ref().ok_or(BootstrapCodecError::Invalid)?;
            let layout = self.layout.ok_or(BootstrapCodecError::Invalid)?;
            if self.errno != 0
                || !layout.lane_accepts_role(self.lane_id, self.lane_role)
                || !self.lane_role.is_valid()
                || self.format_generation == 0
                || self.session_generation == 0
                || self.lane_generation == 0
                || session.session_id == 0
            {
                return Err(BootstrapCodecError::Invalid);
            }
        } else if self.errno <= 0
            || self.session.is_some()
            || self.layout.is_some()
            || self.lane_role.is_valid()
            || self.format_generation != 0
            || self.session_generation != 0
            || self.lane_generation != 0
        {
            return Err(BootstrapCodecError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum BootstrapCodecError {
    Invalid,
    TooLarge,
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .reject_trailing_bytes()
}

pub fn encode_bootstrap_request(
    request: &ServingBootstrapRequest,
) -> Result<Vec<u8>, BootstrapCodecError> {
    if request.format_generation == 0
        || !request.lane_role.is_valid()
        || request.layout_digest == 0
        || request.exec_incarnation == 0
        || request.endpoint.owner == 0
    {
        return Err(BootstrapCodecError::Invalid);
    }
    encode(request)
}

pub fn decode_bootstrap_request(
    input: &[u8],
) -> Result<ServingBootstrapRequest, BootstrapCodecError> {
    let request: ServingBootstrapRequest = decode(input)?;
    if request.format_generation == 0
        || !request.lane_role.is_valid()
        || request.layout_digest == 0
        || request.exec_incarnation == 0
        || request.endpoint.owner == 0
    {
        return Err(BootstrapCodecError::Invalid);
    }
    Ok(request)
}

pub fn encode_bootstrap_response(
    response: &ServingBootstrapResponse,
) -> Result<Vec<u8>, BootstrapCodecError> {
    response.validate()?;
    encode(response)
}

pub fn decode_bootstrap_response(
    input: &[u8],
) -> Result<ServingBootstrapResponse, BootstrapCodecError> {
    let response: ServingBootstrapResponse = decode(input)?;
    response.validate()?;
    Ok(response)
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, BootstrapCodecError> {
    let encoded = codec()
        .serialize(value)
        .map_err(|_| BootstrapCodecError::Invalid)?;
    if encoded.len() > MAX_BOOTSTRAP_BYTES {
        return Err(BootstrapCodecError::TooLarge);
    }
    Ok(encoded)
}

fn decode<T: for<'de> Deserialize<'de>>(input: &[u8]) -> Result<T, BootstrapCodecError> {
    if input.len() > MAX_BOOTSTRAP_BYTES {
        return Err(BootstrapCodecError::TooLarge);
    }
    codec()
        .deserialize(input)
        .map_err(|_| BootstrapCodecError::Invalid)
}
