//! Client-owned runtime OFD pins for command-free CXL open/close.
//!
//! Pins are software ABI records in the already mapped client-writer page.
//! They require coherent shared-memory load/store ordering only: no private
//! hardware opcode, cross-initiator CAS, or persistence claim is implied.

use std::convert::{TryFrom, TryInto};
use std::io;
use std::sync::atomic::Ordering;

use crate::fabric::fabric_checksum;
use crate::fabric_mapping::FabricRegionMapping;
use crate::serving_transport::internal::FileId;
use crate::serving_transport::layout::LaneLayout;

pub const DIRECT_OFD_PIN_HEADER_BYTES: usize = 64;
pub const DIRECT_OFD_PIN_RECORD_BYTES: usize = 128;
pub const DIRECT_OFD_PIN_SLOTS: u32 = 28;

const DIRECT_OFD_PIN_MAGIC: u32 = 0x314e_4950; // "PIN1"
const DIRECT_OFD_PIN_VERSION: u16 = 2;
const TABLE_SEQUENCE_OFFSET: u64 = 48;
const RECORD_SEQUENCE_OFFSET: u64 = 0;
const RECORD_STATE_OFFSET: u64 = 16;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u64)]
pub enum DirectOfdPinState {
    Provisional = 1,
    Live = 2,
    Released = 3,
}

impl TryFrom<u64> for DirectOfdPinState {
    type Error = io::Error;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Provisional),
            2 => Ok(Self::Live),
            3 => Ok(Self::Released),
            _ => Err(invalid("unknown direct OFD pin state")),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectOfdPinTableHeader {
    pub format_generation: u32,
    pub lane_id: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub layout_digest: u64,
    pub table_sequence: u64,
}

impl DirectOfdPinTableHeader {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_OFD_PIN_HEADER_BYTES]> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_OFD_PIN_HEADER_BYTES];
        bytes[0..4].copy_from_slice(&DIRECT_OFD_PIN_MAGIC.to_le_bytes());
        bytes[4..6].copy_from_slice(&DIRECT_OFD_PIN_VERSION.to_le_bytes());
        bytes[6..8].copy_from_slice(&(DIRECT_OFD_PIN_HEADER_BYTES as u16).to_le_bytes());
        bytes[8..10].copy_from_slice(&(DIRECT_OFD_PIN_RECORD_BYTES as u16).to_le_bytes());
        bytes[10..12].copy_from_slice(&(DIRECT_OFD_PIN_SLOTS as u16).to_le_bytes());
        bytes[12..16].copy_from_slice(&0u32.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.lane_id.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.session_generation.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.lane_generation.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.layout_digest.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.table_sequence.to_le_bytes());
        let checksum = fabric_checksum(&bytes[..48]);
        bytes[56..64].copy_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_OFD_PIN_HEADER_BYTES
            || u32::from_le_bytes(bytes[0..4].try_into().unwrap()) != DIRECT_OFD_PIN_MAGIC
            || u16::from_le_bytes(bytes[4..6].try_into().unwrap()) != DIRECT_OFD_PIN_VERSION
            || usize::from(u16::from_le_bytes(bytes[6..8].try_into().unwrap()))
                != DIRECT_OFD_PIN_HEADER_BYTES
            || usize::from(u16::from_le_bytes(bytes[8..10].try_into().unwrap()))
                != DIRECT_OFD_PIN_RECORD_BYTES
            || u32::from(u16::from_le_bytes(bytes[10..12].try_into().unwrap()))
                != DIRECT_OFD_PIN_SLOTS
            || u32::from_le_bytes(bytes[12..16].try_into().unwrap()) != 0
            || u64::from_le_bytes(bytes[56..64].try_into().unwrap())
                != fabric_checksum(&bytes[..48])
        {
            return Err(invalid("corrupt direct OFD pin table header"));
        }
        let result = Self {
            format_generation: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
            lane_id: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
            session_generation: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            lane_generation: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            layout_digest: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            table_sequence: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> io::Result<()> {
        if self.format_generation == 0
            || self.session_generation == 0
            || self.lane_generation == 0
            || self.layout_digest == 0
            || self.table_sequence == 0
            || self.table_sequence & 1 != 0
        {
            return Err(invalid("invalid direct OFD pin table header"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectOfdPinRecord {
    pub record_sequence: u64,
    pub slot_generation: u64,
    pub state: DirectOfdPinState,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub owner: u64,
    pub ofd_id: u64,
    pub file: FileId,
    pub metadata_segment_generation: u64,
    pub layout_generation: u64,
    pub server_epoch: u64,
    pub layout_epoch: u64,
    pub captured_grace_sequence: u64,
    /// Zero for an inode already present in authoritative metadata.  A
    /// direct-created inode stores its physical mutation lane plus one here;
    /// `metadata_segment_generation` then identifies the exact lease and
    /// `layout_generation - 1` identifies the create record.  These three
    /// values form the dependency that authority must advance before it can
    /// materialize the OFD used by an independent write ring.
    pub direct_create_lane_id_plus_one: u64,
}

impl DirectOfdPinRecord {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_OFD_PIN_RECORD_BYTES]> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_OFD_PIN_RECORD_BYTES];
        bytes[0..8].copy_from_slice(&self.record_sequence.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.slot_generation.to_le_bytes());
        bytes[16..24].copy_from_slice(&(self.state as u64).to_le_bytes());
        bytes[24..32].copy_from_slice(&self.session_generation.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.lane_generation.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.owner.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.ofd_id.to_le_bytes());
        bytes[56..60].copy_from_slice(&self.file.home_authority.to_le_bytes());
        bytes[60..64].copy_from_slice(&self.file.home_generation.to_le_bytes());
        bytes[64..72].copy_from_slice(&self.file.local_ino.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.metadata_segment_generation.to_le_bytes());
        bytes[80..88].copy_from_slice(&self.layout_generation.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.server_epoch.to_le_bytes());
        bytes[96..104].copy_from_slice(&self.layout_epoch.to_le_bytes());
        bytes[104..112].copy_from_slice(&self.captured_grace_sequence.to_le_bytes());
        bytes[120..128].copy_from_slice(&self.direct_create_lane_id_plus_one.to_le_bytes());
        let checksum = record_checksum(&bytes);
        bytes[112..120].copy_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_OFD_PIN_RECORD_BYTES
            || u64::from_le_bytes(bytes[112..120].try_into().unwrap()) != record_checksum(bytes)
        {
            return Err(invalid("corrupt direct OFD pin record"));
        }
        let result = Self {
            record_sequence: u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            slot_generation: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            state: DirectOfdPinState::try_from(u64::from_le_bytes(
                bytes[16..24].try_into().unwrap(),
            ))?,
            session_generation: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            lane_generation: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            owner: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            ofd_id: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
            file: FileId {
                home_authority: u32::from_le_bytes(bytes[56..60].try_into().unwrap()),
                home_generation: u32::from_le_bytes(bytes[60..64].try_into().unwrap()),
                local_ino: u64::from_le_bytes(bytes[64..72].try_into().unwrap()),
            },
            metadata_segment_generation: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
            layout_generation: u64::from_le_bytes(bytes[80..88].try_into().unwrap()),
            server_epoch: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
            layout_epoch: u64::from_le_bytes(bytes[96..104].try_into().unwrap()),
            captured_grace_sequence: u64::from_le_bytes(bytes[104..112].try_into().unwrap()),
            direct_create_lane_id_plus_one: u64::from_le_bytes(bytes[120..128].try_into().unwrap()),
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> io::Result<()> {
        self.file
            .validate()
            .map_err(|_| invalid("invalid direct OFD pin FileId"))?;
        if self.record_sequence == 0
            || self.record_sequence & 1 != 0
            || self.slot_generation == 0
            || self.session_generation == 0
            || self.lane_generation == 0
            || self.owner == 0
            || self.ofd_id == 0
            || self.metadata_segment_generation == 0
            || self.layout_generation == 0
            || self.server_epoch == 0
            || self.layout_epoch == 0
            || self.captured_grace_sequence == 0
        {
            return Err(invalid("invalid direct OFD pin record"));
        }
        Ok(())
    }

    pub fn direct_create_dependency(self) -> io::Result<Option<DirectOfdCreateDependency>> {
        if self.direct_create_lane_id_plus_one == 0 {
            return Ok(None);
        }
        let lane_id = u32::try_from(self.direct_create_lane_id_plus_one - 1)
            .map_err(|_| invalid("invalid direct-create mutation lane"))?;
        let record_sequence = self
            .layout_generation
            .checked_sub(1)
            .ok_or_else(|| invalid("invalid direct-create record sequence"))?;
        Ok(Some(DirectOfdCreateDependency {
            lane_id,
            lease_generation: self.metadata_segment_generation,
            record_sequence,
        }))
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub struct DirectOfdCreateDependency {
    pub lane_id: u32,
    pub lease_generation: u64,
    pub record_sequence: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectOfdPinToken {
    pub lane_id: u32,
    pub slot_index: u32,
    pub record: DirectOfdPinRecord,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectOfdPinSnapshot {
    pub table_sequence: u64,
    pub active: Vec<DirectOfdPinToken>,
}

pub fn initialize_table(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    format_generation: u32,
    layout_digest: u64,
    session_generation: u64,
    lane_generation: u64,
) -> io::Result<()> {
    validate_geometry(lane)?;
    mapping.zero(
        lane.direct_ofd_pin_records_offset,
        DIRECT_OFD_PIN_RECORD_BYTES * DIRECT_OFD_PIN_SLOTS as usize,
    )?;
    mapping.write(
        lane.direct_ofd_pin_header_offset,
        &DirectOfdPinTableHeader {
            format_generation,
            lane_id: lane.lane_id,
            session_generation,
            lane_generation,
            layout_digest,
            table_sequence: 2,
        }
        .encode_le()?,
    )
}

pub fn table_pristine(mapping: &FabricRegionMapping, lane: LaneLayout) -> io::Result<bool> {
    validate_geometry(lane)?;
    let bytes = mapping.read(
        lane.direct_ofd_pin_header_offset,
        DIRECT_OFD_PIN_HEADER_BYTES + DIRECT_OFD_PIN_RECORD_BYTES * DIRECT_OFD_PIN_SLOTS as usize,
    )?;
    Ok(bytes.iter().all(|byte| *byte == 0))
}

pub fn publish_provisional(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    expected_format_generation: u32,
    expected_layout_digest: u64,
    owner: u64,
    ofd_id: u64,
    file: FileId,
    metadata_segment_generation: u64,
    layout_generation: u64,
    server_epoch: u64,
    layout_epoch: u64,
    captured_grace_sequence: u64,
    direct_create_lane_id_plus_one: u64,
) -> io::Result<Option<DirectOfdPinToken>> {
    file.validate()
        .map_err(|_| invalid("invalid direct OFD pin FileId"))?;
    if owner == 0
        || ofd_id == 0
        || metadata_segment_generation == 0
        || layout_generation == 0
        || server_epoch == 0
        || layout_epoch == 0
        || captured_grace_sequence == 0
    {
        return Err(invalid("invalid provisional direct OFD pin"));
    }
    let header = load_header(
        mapping,
        lane,
        expected_format_generation,
        expected_layout_digest,
    )?;
    let closed = begin_table_write(mapping, lane, header.table_sequence)?;
    for slot_index in 0..DIRECT_OFD_PIN_SLOTS {
        let offset = record_offset(lane, slot_index)?;
        let bytes = mapping.read(offset, DIRECT_OFD_PIN_RECORD_BYTES)?;
        let previous = if bytes.iter().all(|byte| *byte == 0) {
            None
        } else {
            let record = load_record(mapping, offset)?;
            if record.state != DirectOfdPinState::Released {
                continue;
            }
            Some(record)
        };
        let record_sequence = previous
            .map(|record| record.record_sequence)
            .unwrap_or(0)
            .checked_add(2)
            .filter(|sequence| *sequence & 1 == 0)
            .ok_or_else(|| invalid("direct OFD pin record sequence overflow"))?;
        let slot_generation = previous
            .map(|record| record.slot_generation)
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| invalid("direct OFD pin slot generation overflow"))?;
        let record = DirectOfdPinRecord {
            record_sequence,
            slot_generation,
            state: DirectOfdPinState::Provisional,
            session_generation: header.session_generation,
            lane_generation: header.lane_generation,
            owner,
            ofd_id,
            file,
            metadata_segment_generation,
            layout_generation,
            server_epoch,
            layout_epoch,
            captured_grace_sequence,
            direct_create_lane_id_plus_one,
        };
        let encoded = record.encode_le()?;
        mapping.store_u64(
            offset + RECORD_SEQUENCE_OFFSET,
            record_sequence - 1,
            Ordering::Release,
        )?;
        mapping.write(offset + 8, &encoded[8..])?;
        mapping.store_u64(
            offset + RECORD_SEQUENCE_OFFSET,
            record_sequence,
            Ordering::Release,
        )?;
        finish_table_write(mapping, lane, closed)?;
        return Ok(Some(DirectOfdPinToken {
            lane_id: lane.lane_id,
            slot_index,
            record,
        }));
    }
    finish_table_write(mapping, lane, closed)?;
    Ok(None)
}

pub fn transition(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    expected_format_generation: u32,
    expected_layout_digest: u64,
    token: DirectOfdPinToken,
    expected: DirectOfdPinState,
    target: DirectOfdPinState,
) -> io::Result<DirectOfdPinToken> {
    if token.lane_id != lane.lane_id
        || !matches!(
            (expected, target),
            (DirectOfdPinState::Provisional, DirectOfdPinState::Live)
                | (DirectOfdPinState::Provisional, DirectOfdPinState::Released)
                | (DirectOfdPinState::Live, DirectOfdPinState::Released)
        )
    {
        return Err(invalid("invalid direct OFD pin transition"));
    }
    let header = load_header(
        mapping,
        lane,
        expected_format_generation,
        expected_layout_digest,
    )?;
    if token.record.session_generation != header.session_generation
        || token.record.lane_generation != header.lane_generation
    {
        return Err(invalid("stale direct OFD pin token"));
    }
    let offset = record_offset(lane, token.slot_index)?;
    let current = load_record(mapping, offset)?;
    if current != token.record || current.state != expected {
        return Err(invalid("direct OFD pin token no longer owns slot"));
    }
    let closed = begin_table_write(mapping, lane, header.table_sequence)?;
    let current = load_record(mapping, offset)?;
    if current != token.record || current.state != expected {
        finish_table_write(mapping, lane, closed)?;
        return Err(invalid("direct OFD pin token changed before transition"));
    }
    let transitioned = mapping.compare_exchange_u64(
        offset + RECORD_STATE_OFFSET,
        expected as u64,
        target as u64,
        Ordering::AcqRel,
        Ordering::Acquire,
    )?;
    if transitioned.is_err() {
        finish_table_write(mapping, lane, closed)?;
        return Err(invalid("direct OFD pin state changed"));
    }
    finish_table_write(mapping, lane, closed)?;
    let mut next = token;
    next.record.state = target;
    Ok(next)
}

pub fn scan_active(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    expected_format_generation: u32,
    expected_layout_digest: u64,
) -> io::Result<DirectOfdPinSnapshot> {
    let header = load_header(
        mapping,
        lane,
        expected_format_generation,
        expected_layout_digest,
    )?;
    let before = mapping.load_u64(
        lane.direct_ofd_pin_header_offset + TABLE_SEQUENCE_OFFSET,
        Ordering::Acquire,
    )?;
    if before != header.table_sequence || before & 1 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "direct OFD pin table is changing",
        ));
    }
    let mut active = Vec::new();
    for slot_index in 0..DIRECT_OFD_PIN_SLOTS {
        let offset = record_offset(lane, slot_index)?;
        let sequence = mapping.load_u64(offset, Ordering::Acquire)?;
        if sequence == 0 {
            continue;
        }
        let record = load_record(mapping, offset)?;
        if record.session_generation != header.session_generation
            || record.lane_generation != header.lane_generation
        {
            return Err(invalid("direct OFD pin record has stale lane identity"));
        }
        if matches!(
            record.state,
            DirectOfdPinState::Provisional | DirectOfdPinState::Live
        ) {
            active.push(DirectOfdPinToken {
                lane_id: lane.lane_id,
                slot_index,
                record,
            });
        }
    }
    let after = mapping.load_u64(
        lane.direct_ofd_pin_header_offset + TABLE_SEQUENCE_OFFSET,
        Ordering::Acquire,
    )?;
    if after != before || after & 1 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "direct OFD pin table changed during scan",
        ));
    }
    Ok(DirectOfdPinSnapshot {
        table_sequence: after,
        active,
    })
}

pub fn table_idle(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    expected_format_generation: u32,
    expected_layout_digest: u64,
) -> io::Result<bool> {
    Ok(scan_active(
        mapping,
        lane,
        expected_format_generation,
        expected_layout_digest,
    )?
    .active
    .is_empty())
}

pub fn table_sequence(mapping: &FabricRegionMapping, lane: LaneLayout) -> io::Result<u64> {
    validate_geometry(lane)?;
    mapping.load_u64(
        lane.direct_ofd_pin_header_offset + TABLE_SEQUENCE_OFFSET,
        Ordering::Acquire,
    )
}

fn load_header(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    expected_format_generation: u32,
    expected_layout_digest: u64,
) -> io::Result<DirectOfdPinTableHeader> {
    let header = load_header_unchecked(mapping, lane)?;
    if header.format_generation != expected_format_generation
        || header.layout_digest != expected_layout_digest
        || header.lane_id != lane.lane_id
    {
        return Err(invalid("direct OFD pin table identity mismatch"));
    }
    Ok(header)
}

fn load_header_unchecked(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
) -> io::Result<DirectOfdPinTableHeader> {
    validate_geometry(lane)?;
    DirectOfdPinTableHeader::decode_le(&mapping.read(
        lane.direct_ofd_pin_header_offset,
        DIRECT_OFD_PIN_HEADER_BYTES,
    )?)
}

fn begin_table_write(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    sequence: u64,
) -> io::Result<u64> {
    let odd = sequence
        .checked_add(1)
        .ok_or_else(|| invalid("direct OFD pin table sequence overflow"))?;
    let closed = odd
        .checked_add(1)
        .ok_or_else(|| invalid("direct OFD pin table sequence overflow"))?;
    mapping
        .compare_exchange_u64(
            lane.direct_ofd_pin_header_offset + TABLE_SEQUENCE_OFFSET,
            sequence,
            odd,
            Ordering::AcqRel,
            Ordering::Acquire,
        )?
        .map_err(|_| invalid("direct OFD pin table has another writer"))?;
    Ok(closed)
}

fn finish_table_write(
    mapping: &FabricRegionMapping,
    lane: LaneLayout,
    closed: u64,
) -> io::Result<()> {
    mapping.store_u64(
        lane.direct_ofd_pin_header_offset + TABLE_SEQUENCE_OFFSET,
        closed,
        Ordering::Release,
    )
}

fn load_record(mapping: &FabricRegionMapping, offset: u64) -> io::Result<DirectOfdPinRecord> {
    let before = mapping.load_u64(offset + RECORD_SEQUENCE_OFFSET, Ordering::Acquire)?;
    if before == 0 || before & 1 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "direct OFD pin record is not stable",
        ));
    }
    let bytes = mapping.read(offset, DIRECT_OFD_PIN_RECORD_BYTES)?;
    let after = mapping.load_u64(offset + RECORD_SEQUENCE_OFFSET, Ordering::Acquire)?;
    if before != after || after & 1 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "direct OFD pin record changed during read",
        ));
    }
    let record = DirectOfdPinRecord::decode_le(&bytes)?;
    if record.record_sequence != after {
        return Err(invalid("direct OFD pin sequence mismatch"));
    }
    Ok(record)
}

fn record_offset(lane: LaneLayout, slot_index: u32) -> io::Result<u64> {
    if slot_index >= DIRECT_OFD_PIN_SLOTS {
        return Err(invalid("direct OFD pin slot is out of range"));
    }
    lane.direct_ofd_pin_records_offset
        .checked_add(u64::from(slot_index) * DIRECT_OFD_PIN_RECORD_BYTES as u64)
        .ok_or_else(|| invalid("direct OFD pin record offset overflow"))
}

fn validate_geometry(lane: LaneLayout) -> io::Result<()> {
    let end = lane
        .direct_ofd_pin_records_offset
        .checked_add(u64::from(DIRECT_OFD_PIN_SLOTS) * DIRECT_OFD_PIN_RECORD_BYTES as u64)
        .ok_or_else(|| invalid("direct OFD pin table overflows"))?;
    if lane.direct_ofd_pin_header_offset + DIRECT_OFD_PIN_HEADER_BYTES as u64
        != lane.direct_ofd_pin_records_offset
        || end != lane.sq_entries_offset
    {
        return Err(invalid("direct OFD pin table geometry mismatch"));
    }
    Ok(())
}

fn record_checksum(bytes: &[u8]) -> u64 {
    let mut checked = [0u8; 104];
    checked[0..8].copy_from_slice(&bytes[8..16]);
    checked[8..96].copy_from_slice(&bytes[24..112]);
    checked[96..104].copy_from_slice(&bytes[120..128]);
    fabric_checksum(&checked)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
