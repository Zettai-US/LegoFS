use std::convert::{TryFrom, TryInto};
use std::fmt;

use crate::fabric::fabric_checksum;
use crate::serving_transport::layout::{REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES};

pub const SERVING_ABI_MAGIC: u32 = 0x3153_464c; // "LFS1" in little endian.
pub const SERVING_ABI_VERSION: u16 = 1;
pub const SERVING_SQE_BYTES: usize = 64;
pub const SERVING_CQE_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ServingSqe {
    pub opcode: u16,
    pub flags: u32,
    pub format_generation: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub request_id: u64,
    pub op_id: u64,
    pub body_len: u32,
    pub response_capacity: u32,
}

impl ServingSqe {
    pub fn validate(&self) -> Result<(), AbiError> {
        if self.opcode == 0 {
            return Err(AbiError::UnknownOpcode);
        }
        if self.flags != 0 {
            return Err(AbiError::UnknownFlags);
        }
        if self.format_generation == 0 || self.session_generation == 0 || self.lane_generation == 0
        {
            return Err(AbiError::ZeroGeneration);
        }
        if self.request_id == 0 || self.op_id == 0 || self.request_id == self.op_id {
            return Err(AbiError::RequestAndOperationIdentity);
        }
        if self.body_len as usize > REQUEST_CELL_BYTES
            || self.response_capacity == 0
            || self.response_capacity as usize > RESPONSE_CELL_BYTES
        {
            return Err(AbiError::CellBounds);
        }
        Ok(())
    }

    pub fn encode_le(&self) -> Result<[u8; SERVING_SQE_BYTES], AbiError> {
        self.validate()?;
        let mut output = [0u8; SERVING_SQE_BYTES];
        put_u32(&mut output, 0, SERVING_ABI_MAGIC);
        put_u16(&mut output, 4, SERVING_ABI_VERSION);
        put_u16(&mut output, 6, self.opcode);
        put_u32(&mut output, 8, self.flags);
        put_u32(&mut output, 12, self.format_generation);
        put_u64(&mut output, 16, self.session_generation);
        put_u64(&mut output, 24, self.lane_generation);
        put_u64(&mut output, 32, self.request_id);
        put_u64(&mut output, 40, self.op_id);
        put_u32(&mut output, 48, self.body_len);
        put_u32(&mut output, 52, self.response_capacity);
        put_u32(&mut output, 56, 0);
        let checksum = checksum32(&output[..60]);
        put_u32(&mut output, 60, checksum);
        Ok(output)
    }

    pub fn decode_le(input: &[u8; SERVING_SQE_BYTES]) -> Result<Self, AbiError> {
        if get_u32(input, 0) != SERVING_ABI_MAGIC
            || get_u16(input, 4) != SERVING_ABI_VERSION
            || get_u32(input, 56) != 0
        {
            return Err(AbiError::Header);
        }
        if get_u32(input, 60) != checksum32(&input[..60]) {
            return Err(AbiError::Checksum);
        }
        let result = Self {
            opcode: get_u16(input, 6),
            flags: get_u32(input, 8),
            format_generation: get_u32(input, 12),
            session_generation: get_u64(input, 16),
            lane_generation: get_u64(input, 24),
            request_id: get_u64(input, 32),
            op_id: get_u64(input, 40),
            body_len: get_u32(input, 48),
            response_capacity: get_u32(input, 52),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u16)]
pub enum CompletionDisposition {
    Completed = 1,
    NotDurableUnknown = 2,
    Rejected = 3,
    LaneRetired = 4,
}

impl TryFrom<u16> for CompletionDisposition {
    type Error = AbiError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Completed),
            2 => Ok(Self::NotDurableUnknown),
            3 => Ok(Self::Rejected),
            4 => Ok(Self::LaneRetired),
            _ => Err(AbiError::UnknownCompletion),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ServingCqe {
    pub disposition: CompletionDisposition,
    pub flags: u32,
    pub errno: i32,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub request_id: u64,
    pub op_id: u64,
    pub result: i64,
    pub response_len: u32,
}

impl ServingCqe {
    pub fn validate(&self) -> Result<(), AbiError> {
        if self.flags != 0 {
            return Err(AbiError::UnknownFlags);
        }
        if self.session_generation == 0 || self.lane_generation == 0 {
            return Err(AbiError::ZeroGeneration);
        }
        if self.request_id == 0 || self.op_id == 0 || self.request_id == self.op_id {
            return Err(AbiError::RequestAndOperationIdentity);
        }
        if self.response_len as usize > RESPONSE_CELL_BYTES {
            return Err(AbiError::CellBounds);
        }
        Ok(())
    }

    pub fn encode_le(&self) -> Result<[u8; SERVING_CQE_BYTES], AbiError> {
        self.validate()?;
        let mut output = [0u8; SERVING_CQE_BYTES];
        put_u32(&mut output, 0, SERVING_ABI_MAGIC);
        put_u16(&mut output, 4, SERVING_ABI_VERSION);
        put_u16(&mut output, 6, self.disposition as u16);
        put_u32(&mut output, 8, self.flags);
        put_i32(&mut output, 12, self.errno);
        put_u64(&mut output, 16, self.session_generation);
        put_u64(&mut output, 24, self.lane_generation);
        put_u64(&mut output, 32, self.request_id);
        put_u64(&mut output, 40, self.op_id);
        put_i64(&mut output, 48, self.result);
        put_u32(&mut output, 56, self.response_len);
        let checksum = checksum32(&output[..60]);
        put_u32(&mut output, 60, checksum);
        Ok(output)
    }

    pub fn decode_le(input: &[u8; SERVING_CQE_BYTES]) -> Result<Self, AbiError> {
        if get_u32(input, 0) != SERVING_ABI_MAGIC || get_u16(input, 4) != SERVING_ABI_VERSION {
            return Err(AbiError::Header);
        }
        if get_u32(input, 60) != checksum32(&input[..60]) {
            return Err(AbiError::Checksum);
        }
        let result = Self {
            disposition: CompletionDisposition::try_from(get_u16(input, 6))?,
            flags: get_u32(input, 8),
            errno: get_i32(input, 12),
            session_generation: get_u64(input, 16),
            lane_generation: get_u64(input, 24),
            request_id: get_u64(input, 32),
            op_id: get_u64(input, 40),
            result: get_i64(input, 48),
            response_len: get_u32(input, 56),
        };
        result.validate()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AbiError {
    Header,
    Checksum,
    UnknownOpcode,
    UnknownCompletion,
    UnknownFlags,
    ZeroGeneration,
    RequestAndOperationIdentity,
    CellBounds,
}

impl fmt::Display for AbiError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "invalid serving ABI: {:?}", self)
    }
}

impl std::error::Error for AbiError {}

fn checksum32(input: &[u8]) -> u32 {
    let checksum = fabric_checksum(input);
    (checksum as u32) ^ ((checksum >> 32) as u32)
}

fn put_u16(output: &mut [u8], offset: usize, value: u16) {
    output[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut [u8], offset: usize, value: u32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_i32(output: &mut [u8], offset: usize, value: i32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut [u8], offset: usize, value: u64) {
    output[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn put_i64(output: &mut [u8], offset: usize, value: i64) {
    output[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn get_u16(input: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(input[offset..offset + 2].try_into().unwrap())
}

fn get_u32(input: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(input[offset..offset + 4].try_into().unwrap())
}

fn get_i32(input: &[u8], offset: usize) -> i32 {
    i32::from_le_bytes(input[offset..offset + 4].try_into().unwrap())
}

fn get_u64(input: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(input[offset..offset + 8].try_into().unwrap())
}

fn get_i64(input: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(input[offset..offset + 8].try_into().unwrap())
}
