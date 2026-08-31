//! Runtime metadata publication for command-free CXL reads.
//!
//! These records are visibility state, never recovery authority.  Durable
//! metadata is recovered first and republished before the ServingGate opens.

use std::collections::{HashMap, HashSet};
use std::convert::{TryFrom, TryInto};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::fabric_mapping::FabricRegionMapping;
use crate::metadata::metadata::Metadata;
use crate::metadata::metadata_storage::{MetadataPublicationBatch, MetadataPublicationSink};
use crate::serving_transport::gate::{CxlServingGate, ServingGateState};
use crate::serving_transport::internal::{DentryKey, FileId};
use crate::serving_transport::lane::ClientLane;
use crate::serving_transport::layout::ServingRegionLayout;

pub const DIRECT_METADATA_ROOT_BYTES: usize = 128;
pub const DIRECT_METADATA_DENTRY_BYTES: u64 = 128;
pub const DIRECT_METADATA_INODE_BYTES: u64 = 128;
pub const DIRECT_METADATA_MAX_COMPONENTS: usize = 64;
pub const DIRECT_METADATA_MAX_PROBES: usize = 64;

const ROOT_MAGIC: u64 = 0x3154_4f4f_524d_444c; // "LDMROOT1"
const ROOT_VERSION: u32 = 1;
const DENTRY_MAGIC: u64 = 0x3159_5254_4e45_444c; // "LDENTRY1"
const DENTRY_VERSION: u32 = 1;
const DENTRY_PRESENT: u32 = 1;
const DENTRY_FALLBACK: u32 = 2;
const INODE_VALID: u64 = 1;
const ROOT_SEQUENCE_RELATIVE: u64 = 0;
const ROOT_PAYLOAD_RELATIVE: u64 = 64;
const MAX_ROOT_READ_ATTEMPTS: usize = 128;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub enum DirectMetadataRootState {
    Building = 1,
    Ready = 2,
    Disabled = 3,
}

impl DirectMetadataRootState {
    fn decode(value: u32) -> io::Result<Self> {
        match value {
            1 => Ok(Self::Building),
            2 => Ok(Self::Ready),
            3 => Ok(Self::Disabled),
            _ => Err(invalid("invalid direct metadata root state")),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectMetadataRootSnapshot {
    pub authority_id: u32,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub segment_generation: u64,
    pub publication_sequence: u64,
    pub grace_sequence: u64,
    pub root_file_id: FileId,
    pub dentry_high_water: u64,
    pub dentry_capacity: u64,
    pub inode_capacity: u64,
    pub state: DirectMetadataRootState,
}

impl DirectMetadataRootSnapshot {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_METADATA_ROOT_BYTES]> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_METADATA_ROOT_BYTES];
        bytes[0..8].copy_from_slice(&ROOT_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&ROOT_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&(self.state as u32).to_le_bytes());
        bytes[16..20].copy_from_slice(&self.authority_id.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_digest.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.segment_generation.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.publication_sequence.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.grace_sequence.to_le_bytes());
        encode_file_id(self.root_file_id, &mut bytes[56..72]);
        bytes[72..80].copy_from_slice(&self.dentry_high_water.to_le_bytes());
        bytes[80..88].copy_from_slice(&self.dentry_capacity.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.inode_capacity.to_le_bytes());
        let digest: [u8; 32] = Sha256::digest(&bytes[..96]).into();
        bytes[96..128].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_METADATA_ROOT_BYTES
            || u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != ROOT_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) != ROOT_VERSION
            || Sha256::digest(&bytes[..96]).as_slice() != &bytes[96..128]
        {
            return Err(invalid("corrupt direct metadata root"));
        }
        let result = Self {
            state: DirectMetadataRootState::decode(u32::from_le_bytes(
                bytes[12..16].try_into().unwrap(),
            ))?,
            authority_id: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
            format_generation: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
            layout_digest: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            segment_generation: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            publication_sequence: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            grace_sequence: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
            root_file_id: decode_file_id(&bytes[56..72]),
            dentry_high_water: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
            dentry_capacity: u64::from_le_bytes(bytes[80..88].try_into().unwrap()),
            inode_capacity: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
        };
        result.validate()?;
        Ok(result)
    }

    pub fn validate(self) -> io::Result<()> {
        self.root_file_id
            .validate()
            .map_err(|_| invalid("invalid direct metadata root FileId"))?;
        if self.format_generation == 0
            || self.layout_digest == 0
            || self.segment_generation == 0
            || self.publication_sequence == 0
            || self.publication_sequence & 1 != 0
            || self.grace_sequence == 0
            || self.dentry_high_water > self.dentry_capacity
            || self.dentry_capacity == 0
            || self.inode_capacity == 0
        {
            return Err(invalid("invalid direct metadata root"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectDentryState {
    Tombstone,
    Present,
    Fallback,
}

impl DirectDentryState {
    fn encode(self) -> u32 {
        match self {
            Self::Tombstone => 0,
            Self::Present => DENTRY_PRESENT,
            Self::Fallback => DENTRY_FALLBACK,
        }
    }

    fn decode(flags: u32) -> io::Result<Self> {
        match flags {
            0 => Ok(Self::Tombstone),
            DENTRY_PRESENT => Ok(Self::Present),
            DENTRY_FALLBACK => Ok(Self::Fallback),
            _ => Err(invalid("unknown direct dentry state")),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectDentryCell {
    pub segment_generation: u64,
    pub cell_generation: u64,
    pub parent: FileId,
    pub child: FileId,
    pub key_digest: [u8; 32],
    pub state: DirectDentryState,
}

impl DirectDentryCell {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_METADATA_DENTRY_BYTES as usize]> {
        self.parent
            .validate()
            .map_err(|_| invalid("invalid dentry parent"))?;
        if self.state == DirectDentryState::Present {
            self.child
                .validate()
                .map_err(|_| invalid("invalid dentry child"))?;
        }
        if self.segment_generation == 0 || self.cell_generation == 0 || self.key_digest == [0; 32] {
            return Err(invalid("invalid direct dentry cell"));
        }
        let mut bytes = [0u8; DIRECT_METADATA_DENTRY_BYTES as usize];
        bytes[0..8].copy_from_slice(&DENTRY_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&DENTRY_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.state.encode().to_le_bytes());
        bytes[16..24].copy_from_slice(&self.segment_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.cell_generation.to_le_bytes());
        encode_file_id(self.parent, &mut bytes[32..48]);
        encode_file_id(self.child, &mut bytes[48..64]);
        bytes[64..96].copy_from_slice(&self.key_digest);
        let digest: [u8; 32] = Sha256::digest(&bytes[..96]).into();
        bytes[96..128].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_METADATA_DENTRY_BYTES as usize
            || u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != DENTRY_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) != DENTRY_VERSION
            || Sha256::digest(&bytes[..96]).as_slice() != &bytes[96..128]
        {
            return Err(invalid("corrupt direct dentry cell"));
        }
        let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        let result = Self {
            segment_generation: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            cell_generation: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            parent: decode_file_id(&bytes[32..48]),
            child: decode_file_id(&bytes[48..64]),
            key_digest: bytes[64..96].try_into().unwrap(),
            state: DirectDentryState::decode(flags)?,
        };
        result.encode_le()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectInodeRecord {
    pub file_id: FileId,
    pub version: u64,
    pub metadata: DirectStatMetadata,
    pub file_version_ref: u64,
    pub layout_root: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectStatMetadata {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub blocks: u64,
    pub atime: i64,
    pub mtime: i64,
    pub ctime: i64,
}

impl DirectStatMetadata {
    pub fn from_metadata(metadata: &Metadata) -> io::Result<Self> {
        Ok(Self {
            mode: metadata.mode,
            uid: metadata.uid,
            gid: metadata.gid,
            nlink: metadata.nlink,
            size: metadata
                .size
                .try_into()
                .map_err(|_| invalid("metadata size exceeds u64"))?,
            blocks: metadata.size.saturating_add(511).saturating_div(512) as u64,
            atime: metadata.atime,
            mtime: metadata.mtime,
            ctime: metadata.ctime,
        })
    }

    pub fn to_metadata(self, file_id: FileId, local_authority: u32) -> io::Result<Metadata> {
        let size =
            usize::try_from(self.size).map_err(|_| invalid("metadata size exceeds usize"))?;
        Ok(Metadata {
            ino: file_id.local_ino,
            home_authority: (file_id.home_authority != local_authority)
                .then_some(file_id.home_authority),
            home_generation: if file_id.home_authority == local_authority {
                0
            } else {
                file_id.home_generation
            },
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            nlink: self.nlink,
            size,
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            symlink_target: None,
        })
    }
}

impl DirectInodeRecord {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_METADATA_INODE_BYTES as usize]> {
        self.file_id
            .validate()
            .map_err(|_| invalid("invalid direct inode FileId"))?;
        if self.version == 0 || self.file_version_ref == 0 {
            return Err(invalid("invalid direct inode record"));
        }
        let mut bytes = [0u8; DIRECT_METADATA_INODE_BYTES as usize];
        encode_file_id(self.file_id, &mut bytes[0..16]);
        bytes[16..24].copy_from_slice(&self.version.to_le_bytes());
        bytes[24..28].copy_from_slice(&self.metadata.mode.to_le_bytes());
        bytes[28..32].copy_from_slice(&self.metadata.uid.to_le_bytes());
        bytes[32..36].copy_from_slice(&self.metadata.gid.to_le_bytes());
        bytes[36..40].copy_from_slice(&self.metadata.nlink.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.metadata.atime.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.file_version_ref.to_le_bytes());
        bytes[56..64].copy_from_slice(&INODE_VALID.to_le_bytes());
        encode_file_id(self.file_id, &mut bytes[64..80]);
        bytes[80..88].copy_from_slice(&self.version.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.metadata.size.to_le_bytes());
        bytes[96..104].copy_from_slice(&self.metadata.blocks.to_le_bytes());
        bytes[104..112].copy_from_slice(&self.metadata.mtime.to_le_bytes());
        bytes[112..120].copy_from_slice(&self.metadata.ctime.to_le_bytes());
        bytes[120..128].copy_from_slice(&self.layout_root.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8], expected_offset: u64) -> io::Result<Self> {
        if bytes.len() != DIRECT_METADATA_INODE_BYTES as usize
            || u64::from_le_bytes(bytes[56..64].try_into().unwrap()) != INODE_VALID
        {
            return Err(invalid("corrupt direct inode record"));
        }
        let file_id = decode_file_id(&bytes[0..16]);
        let version = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let result = Self {
            file_id,
            version,
            metadata: DirectStatMetadata {
                mode: u32::from_le_bytes(bytes[24..28].try_into().unwrap()),
                uid: u32::from_le_bytes(bytes[28..32].try_into().unwrap()),
                gid: u32::from_le_bytes(bytes[32..36].try_into().unwrap()),
                nlink: u32::from_le_bytes(bytes[36..40].try_into().unwrap()),
                atime: i64::from_le_bytes(bytes[40..48].try_into().unwrap()),
                size: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
                blocks: u64::from_le_bytes(bytes[96..104].try_into().unwrap()),
                mtime: i64::from_le_bytes(bytes[104..112].try_into().unwrap()),
                ctime: i64::from_le_bytes(bytes[112..120].try_into().unwrap()),
            },
            file_version_ref: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
            layout_root: u64::from_le_bytes(bytes[120..128].try_into().unwrap()),
        };
        if decode_file_id(&bytes[64..80]) != file_id
            || u64::from_le_bytes(bytes[80..88].try_into().unwrap()) != version
            || result.file_version_ref != expected_offset + 64
        {
            return Err(invalid("mismatched direct file version"));
        }
        result.encode_le()?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectDentryRef {
    pub offset: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMetadataHint {
    pub authority_id: u32,
    pub format_generation: u32,
    pub segment_generation: u64,
    pub components: Vec<DirectDentryRef>,
}

impl DirectMetadataHint {
    pub fn validate(&self, layout: ServingRegionLayout) -> io::Result<()> {
        if self.format_generation == 0
            || self.segment_generation == 0
            || self.components.len() > DIRECT_METADATA_MAX_COMPONENTS
        {
            return Err(invalid("invalid direct metadata hint"));
        }
        let end = layout
            .metadata_dentry_offset
            .checked_add(layout.metadata_dentry_length)
            .ok_or_else(|| invalid("direct metadata dentry range overflows"))?;
        for component in &self.components {
            if component.offset < layout.metadata_dentry_offset
                || component.offset >= end
                || !(component.offset - layout.metadata_dentry_offset)
                    .is_multiple_of(DIRECT_METADATA_DENTRY_BYTES)
                || component
                    .offset
                    .checked_add(DIRECT_METADATA_DENTRY_BYTES)
                    .filter(|cell_end| *cell_end <= end)
                    .is_none()
            {
                return Err(invalid("direct metadata hint is out of range"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectMetadataReadOutcome {
    Hit(Metadata),
    NotFound,
    Fallback,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMetadataAudit {
    pub publication_batches: u64,
    pub dentry_writes: u64,
    pub inode_writes: u64,
    pub registered_hints: u64,
    pub capacity_failures: u64,
    pub publication_failures: u64,
    pub dentry_high_water: u64,
    pub dentry_capacity: u64,
    pub inode_capacity: u64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMetadataReadAudit {
    pub gate_loads: u64,
    pub root_loads: u64,
    pub dentry_cell_loads: u64,
    pub inode_record_loads: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectMetadataMutation {
    Dentry {
        key: DentryKey,
        target: DirectDentryTarget,
    },
    Inode {
        file: FileId,
        metadata: Metadata,
        layout_root: u64,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectDentryTarget {
    Tombstone,
    Present(FileId),
    Fallback,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectPathComponent {
    pub parent: FileId,
    pub name: Vec<u8>,
    pub child: FileId,
    /// Only the final component is required to carry metadata.  Intermediate
    /// directory metadata may be supplied when already available, but the
    /// direct stat reader does not chase it.
    pub child_metadata: Option<Metadata>,
    pub layout_root: u64,
}

#[derive(Debug, Clone, Copy)]
struct DentryAllocation {
    offset: u64,
    generation: u64,
    target: DirectDentryTarget,
}

#[derive(Debug)]
struct DirectMetadataStoreState {
    root: DirectMetadataRootSnapshot,
    dentries: HashMap<DentryKey, DentryAllocation>,
    dentry_slots: HashMap<u64, DentryKey>,
    inodes: HashSet<FileId>,
    audit: DirectMetadataAudit,
}

/// Single-writer runtime publisher.  Its RootAnchor is a visibility seqlock,
/// not a durable log or recovery authority.
#[derive(Debug)]
pub struct CxlDirectMetadataStore {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    authority_id: u32,
    format_generation: u32,
    writer: Mutex<DirectMetadataStoreState>,
}

impl CxlDirectMetadataStore {
    pub fn initialize(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
        segment_generation: u64,
        root_file_id: FileId,
    ) -> io::Result<Self> {
        validate_direct_metadata_geometry(layout)?;
        root_file_id
            .validate()
            .map_err(|_| invalid("invalid direct metadata root FileId"))?;
        if root_file_id.home_authority != authority_id
            || format_generation == 0
            || segment_generation == 0
        {
            return Err(invalid("invalid direct metadata publisher identity"));
        }

        let dentry_capacity = layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES;
        let inode_capacity = layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES;
        let root = DirectMetadataRootSnapshot {
            authority_id,
            format_generation,
            layout_digest: layout.layout_digest(),
            segment_generation,
            publication_sequence: 2,
            grace_sequence: 1,
            root_file_id,
            dentry_high_water: 0,
            dentry_capacity,
            inode_capacity,
            state: DirectMetadataRootState::Ready,
        };
        mapping
            .compare_exchange_u64(
                layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                0,
                1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .map_err(|_| invalid("direct metadata RootAnchor is not pristine"))?;
        if let Err(error) = mapping.write(
            layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            &root.encode_le()?,
        ) {
            return Err(error);
        }
        mapping.store_u64(
            layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            root.publication_sequence,
            Ordering::Release,
        )?;
        Ok(Self {
            mapping,
            layout,
            authority_id,
            format_generation,
            writer: Mutex::new(DirectMetadataStoreState {
                root,
                dentries: HashMap::new(),
                dentry_slots: HashMap::new(),
                inodes: HashSet::new(),
                audit: DirectMetadataAudit {
                    dentry_capacity,
                    inode_capacity,
                    ..DirectMetadataAudit::default()
                },
            }),
        })
    }

    pub fn root_snapshot(&self) -> io::Result<DirectMetadataRootSnapshot> {
        self.writer
            .lock()
            .map(|state| state.root)
            .map_err(|_| invalid("direct metadata publisher state poisoned"))
    }

    pub fn audit(&self) -> io::Result<DirectMetadataAudit> {
        self.writer
            .lock()
            .map(|state| state.audit)
            .map_err(|_| invalid("direct metadata publisher state poisoned"))
    }

    pub fn disable(&self) -> io::Result<()> {
        let mut state = self
            .writer
            .lock()
            .map_err(|_| invalid("direct metadata publisher state poisoned"))?;
        if state.root.state == DirectMetadataRootState::Disabled {
            return Ok(());
        }
        let odd = state
            .root
            .publication_sequence
            .checked_add(1)
            .filter(|sequence| sequence & 1 == 1)
            .ok_or_else(|| invalid("direct metadata sequence exhausted"))?;
        let even = state
            .root
            .publication_sequence
            .checked_add(2)
            .filter(|sequence| sequence & 1 == 0)
            .ok_or_else(|| invalid("direct metadata sequence exhausted"))?;
        if self
            .mapping
            .compare_exchange_u64(
                self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                state.root.publication_sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .is_err()
        {
            // An odd or otherwise unexpected sequence already makes every
            // reader fail closed. Never guess that it is safe to repair here.
            return Ok(());
        }
        let mut disabled = state.root;
        disabled.publication_sequence = even;
        disabled.state = DirectMetadataRootState::Disabled;
        self.mapping.write(
            self.layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            &disabled.encode_le()?,
        )?;
        self.mapping.store_u64(
            self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            even,
            Ordering::Release,
        )?;
        state.root = disabled;
        state.audit.publication_failures = state.audit.publication_failures.saturating_add(1);
        Ok(())
    }

    /// Publish one complete metadata after-image group beneath one odd/even
    /// RootAnchor window.  All validation and allocation happens before the
    /// root is made odd; an I/O failure after that point deliberately leaves
    /// the direct path fail-closed.
    pub fn publish_batch(&self, mutations: &[DirectMetadataMutation]) -> io::Result<()> {
        if mutations.is_empty() {
            return Ok(());
        }
        let mut state = self
            .writer
            .lock()
            .map_err(|_| invalid("direct metadata publisher state poisoned"))?;
        let odd = state
            .root
            .publication_sequence
            .checked_add(1)
            .filter(|sequence| sequence & 1 == 1)
            .ok_or_else(|| invalid("direct metadata sequence exhausted"))?;
        let even = state
            .root
            .publication_sequence
            .checked_add(2)
            .filter(|sequence| sequence & 1 == 0)
            .ok_or_else(|| invalid("direct metadata sequence exhausted"))?;

        let mut planned_dentries = HashMap::<DentryKey, DentryAllocation>::new();
        let mut reserved_slots = HashMap::<u64, DentryKey>::new();
        let mut published_inodes = HashSet::<FileId>::new();
        let mut dentry_writes = Vec::new();
        let mut inode_writes = Vec::new();
        for mutation in mutations {
            match mutation {
                DirectMetadataMutation::Dentry { key, target } => {
                    key.validate()
                        .map_err(|_| invalid("invalid direct dentry mutation"))?;
                    if key.parent.home_authority != self.authority_id {
                        return Err(invalid("remote parent is not direct-readable"));
                    }
                    if let DirectDentryTarget::Present(child) = target {
                        child
                            .validate()
                            .map_err(|_| invalid("invalid direct dentry child"))?;
                        if child.home_authority != self.authority_id {
                            return Err(invalid("remote child is not direct-readable"));
                        }
                    }
                    let allocation = match planned_dentries
                        .get(key)
                        .copied()
                        .or_else(|| state.dentries.get(key).copied())
                    {
                        Some(current) => DentryAllocation {
                            generation: current
                                .generation
                                .checked_add(1)
                                .ok_or_else(|| invalid("direct dentry generation exhausted"))?,
                            target: *target,
                            ..current
                        },
                        None => {
                            let digest = dentry_key_digest(key.parent, &key.name)?;
                            let offset = (0..DIRECT_METADATA_MAX_PROBES)
                                .find_map(|probe| {
                                    let offset = dentry_probe_offset(
                                        self.layout,
                                        state.root.dentry_capacity,
                                        digest,
                                        probe,
                                    )
                                    .ok()?;
                                    (!state.dentry_slots.contains_key(&offset)
                                        && !reserved_slots.contains_key(&offset))
                                    .then_some(offset)
                                })
                                .ok_or_else(|| {
                                    state.audit.capacity_failures =
                                        state.audit.capacity_failures.saturating_add(1);
                                    invalid("direct dentry probe budget exhausted")
                                })?;
                            reserved_slots.insert(offset, key.clone());
                            DentryAllocation {
                                offset,
                                generation: 1,
                                target: *target,
                            }
                        }
                    };
                    let cell = DirectDentryCell {
                        segment_generation: state.root.segment_generation,
                        cell_generation: allocation.generation,
                        parent: key.parent,
                        child: match target {
                            DirectDentryTarget::Present(child) => *child,
                            DirectDentryTarget::Tombstone | DirectDentryTarget::Fallback => {
                                FileId {
                                    home_authority: 0,
                                    home_generation: 0,
                                    local_ino: 0,
                                }
                            }
                        },
                        key_digest: dentry_key_digest(key.parent, &key.name)?,
                        state: match target {
                            DirectDentryTarget::Tombstone => DirectDentryState::Tombstone,
                            DirectDentryTarget::Present(_) => DirectDentryState::Present,
                            DirectDentryTarget::Fallback => DirectDentryState::Fallback,
                        },
                    };
                    dentry_writes.push((allocation.offset, cell.encode_le()?));
                    planned_dentries.insert(key.clone(), allocation);
                }
                DirectMetadataMutation::Inode {
                    file,
                    metadata,
                    layout_root,
                } => {
                    file.validate()
                        .map_err(|_| invalid("invalid direct inode mutation"))?;
                    if file.home_authority != self.authority_id
                        || metadata.ino != file.local_ino
                        || matches!(
                            metadata.home_authority,
                            Some(authority) if authority != self.authority_id
                        )
                    {
                        return Err(invalid("remote or mismatched inode is not direct-readable"));
                    }
                    let offset =
                        inode_record_offset(self.layout, file.local_ino).map_err(|error| {
                            state.audit.capacity_failures =
                                state.audit.capacity_failures.saturating_add(1);
                            error
                        })?;
                    let record = DirectInodeRecord {
                        file_id: *file,
                        version: even,
                        metadata: DirectStatMetadata::from_metadata(metadata)?,
                        file_version_ref: offset + 64,
                        layout_root: *layout_root,
                    };
                    inode_writes.push((offset, record.encode_le()?));
                    published_inodes.insert(*file);
                }
            }
        }

        if self
            .mapping
            .compare_exchange_u64(
                self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                state.root.publication_sequence,
                odd,
                Ordering::AcqRel,
                Ordering::Acquire,
            )?
            .is_err()
        {
            state.audit.publication_failures = state.audit.publication_failures.saturating_add(1);
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "direct metadata RootAnchor changed",
            ));
        }

        for (offset, bytes) in &inode_writes {
            if let Err(error) = self.mapping.write(*offset, bytes) {
                state.audit.publication_failures =
                    state.audit.publication_failures.saturating_add(1);
                return Err(error);
            }
        }
        for (offset, bytes) in &dentry_writes {
            if let Err(error) = self.mapping.write(*offset, bytes) {
                state.audit.publication_failures =
                    state.audit.publication_failures.saturating_add(1);
                return Err(error);
            }
        }

        let mut next_root = state.root;
        next_root.publication_sequence = even;
        next_root.dentry_high_water = state
            .dentries
            .len()
            .checked_add(reserved_slots.len())
            .and_then(|count| u64::try_from(count).ok())
            .ok_or_else(|| invalid("direct dentry count overflow"))?;
        if let Err(error) = self.mapping.write(
            self.layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            &next_root.encode_le()?,
        ) {
            state.audit.publication_failures = state.audit.publication_failures.saturating_add(1);
            return Err(error);
        }
        if let Err(error) = self.mapping.store_u64(
            self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            even,
            Ordering::Release,
        ) {
            state.audit.publication_failures = state.audit.publication_failures.saturating_add(1);
            return Err(error);
        }

        state.root = next_root;
        state.dentries.extend(planned_dentries);
        state.dentry_slots.extend(reserved_slots);
        state.inodes.extend(published_inodes);
        state.audit.publication_batches = state.audit.publication_batches.saturating_add(1);
        state.audit.dentry_writes = state
            .audit
            .dentry_writes
            .saturating_add(dentry_writes.len() as u64);
        state.audit.inode_writes = state
            .audit
            .inode_writes
            .saturating_add(inode_writes.len() as u64);
        state.audit.dentry_high_water = state.root.dentry_high_water;
        Ok(())
    }

    /// Register one already-resolved local path and return permanent offsets
    /// for this segment generation.  The final component must carry the inode
    /// after-image used by direct stat.
    pub fn register_path(
        &self,
        components: &[DirectPathComponent],
    ) -> io::Result<Option<DirectMetadataHint>> {
        if components.is_empty() || components.len() > DIRECT_METADATA_MAX_COMPONENTS {
            return Ok(None);
        }
        let root = self.root_snapshot()?;
        let mut expected_parent = root.root_file_id;
        let mut keys = Vec::with_capacity(components.len());
        let mut mutations = Vec::with_capacity(components.len() * 2);
        for (index, component) in components.iter().enumerate() {
            if component.parent != expected_parent
                || component.parent.home_authority != self.authority_id
                || component.child.home_authority != self.authority_id
            {
                return Ok(None);
            }
            let key = DentryKey::new(component.parent, &component.name)
                .map_err(|_| invalid("invalid direct path component"))?;
            if let Some(metadata) = &component.child_metadata {
                mutations.push(DirectMetadataMutation::Inode {
                    file: component.child,
                    metadata: metadata.clone(),
                    layout_root: component.layout_root,
                });
            } else if index + 1 == components.len() {
                return Ok(None);
            }
            mutations.push(DirectMetadataMutation::Dentry {
                key: key.clone(),
                target: DirectDentryTarget::Present(component.child),
            });
            keys.push(key);
            expected_parent = component.child;
        }
        let mut state = self
            .writer
            .lock()
            .map_err(|_| invalid("direct metadata publisher state poisoned"))?;
        let already_published = keys.iter().zip(components).all(|(key, component)| {
            state.dentries.get(key).is_some_and(|allocation| {
                allocation.target == DirectDentryTarget::Present(component.child)
            })
        }) && components
            .last()
            .is_some_and(|component| state.inodes.contains(&component.child));
        if !already_published {
            drop(state);
            self.publish_batch(&mutations)?;
            state = self
                .writer
                .lock()
                .map_err(|_| invalid("direct metadata publisher state poisoned"))?;
        }
        let mut refs = Vec::with_capacity(keys.len());
        for (key, component) in keys.iter().zip(components) {
            let allocation = match state.dentries.get(key) {
                Some(allocation)
                    if allocation.target == DirectDentryTarget::Present(component.child) =>
                {
                    allocation
                }
                _ => return Ok(None),
            };
            refs.push(DirectDentryRef {
                offset: allocation.offset,
            });
        }
        state.audit.registered_hints = state.audit.registered_hints.saturating_add(1);
        Ok(Some(DirectMetadataHint {
            authority_id: self.authority_id,
            format_generation: self.format_generation,
            segment_generation: state.root.segment_generation,
            components: refs,
        }))
    }

    pub fn register_metadata_path(
        &self,
        path: &[crate::metadata::metadata_storage::MetadataDentryAfterImage],
    ) -> io::Result<Option<DirectMetadataHint>> {
        if path.is_empty() || path.len() > DIRECT_METADATA_MAX_COMPONENTS {
            return Ok(None);
        }
        let mut components = Vec::with_capacity(path.len());
        for (index, dentry) in path.iter().enumerate() {
            let parent = self.complete_file_id(&dentry.parent)?;
            let child_metadata = match &dentry.child {
                Some(child) => child,
                None => return Ok(None),
            };
            let child = self.complete_file_id(child_metadata)?;
            if parent.home_authority != self.authority_id
                || child.home_authority != self.authority_id
            {
                return Ok(None);
            }
            components.push(DirectPathComponent {
                parent,
                name: dentry.name.clone(),
                child,
                child_metadata: (index + 1 == path.len()).then(|| child_metadata.clone()),
                layout_root: 0,
            });
        }
        self.register_path(&components)
    }
}

impl MetadataPublicationSink for CxlDirectMetadataStore {
    fn publish_after_images(&self, batch: &MetadataPublicationBatch) -> io::Result<()> {
        let mut mutations = Vec::with_capacity(batch.dentries.len() + batch.inodes.len());
        for dentry in &batch.dentries {
            let parent = self.complete_file_id(&dentry.parent)?;
            if parent.home_authority != self.authority_id {
                return Err(invalid("remote dentry parent is not direct-readable"));
            }
            let target = match &dentry.child {
                None => DirectDentryTarget::Tombstone,
                Some(child) => {
                    let child = self.complete_file_id(child)?;
                    if child.home_authority == self.authority_id {
                        DirectDentryTarget::Present(child)
                    } else {
                        DirectDentryTarget::Fallback
                    }
                }
            };
            let key = DentryKey::new(parent, &dentry.name)
                .map_err(|_| invalid("invalid published dentry after-image"))?;
            mutations.push(DirectMetadataMutation::Dentry { key, target });
        }
        for metadata in &batch.inodes {
            let file = self.complete_file_id(metadata)?;
            if file.home_authority != self.authority_id {
                continue;
            }
            mutations.push(DirectMetadataMutation::Inode {
                file,
                metadata: metadata.clone(),
                layout_root: 0,
            });
        }
        self.publish_batch(&mutations)
    }

    fn fail_closed(&self) {
        let _ = self.disable();
    }
}

impl CxlDirectMetadataStore {
    fn complete_file_id(&self, metadata: &Metadata) -> io::Result<FileId> {
        let file = FileId {
            home_authority: metadata.home_authority.unwrap_or(self.authority_id),
            home_generation: metadata
                .home_authority
                .map(|_| metadata.home_generation)
                .unwrap_or(self.format_generation),
            local_ino: metadata.ino,
        };
        file.validate()
            .map_err(|_| invalid("incomplete metadata FileId"))?;
        Ok(file)
    }
}

/// Command-free reader over the same CXL region mapping used by the SPSC lane.
pub struct CxlDirectMetadataReader {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    authority_id: u32,
    format_generation: u32,
    gate: CxlServingGate,
    gate_loads: AtomicU64,
    root_loads: AtomicU64,
    dentry_cell_loads: AtomicU64,
    inode_record_loads: AtomicU64,
}

impl fmt::Debug for CxlDirectMetadataReader {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("CxlDirectMetadataReader")
            .field("layout", &self.layout)
            .field("authority_id", &self.authority_id)
            .field("format_generation", &self.format_generation)
            .field("audit", &self.audit())
            .finish_non_exhaustive()
    }
}

impl CxlDirectMetadataReader {
    pub fn open(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
    ) -> io::Result<Self> {
        validate_direct_metadata_geometry(layout)?;
        let gate = CxlServingGate::open(
            Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
        )
        .map_err(|_| invalid("cannot open direct metadata ServingGate"))?;
        Ok(Self {
            mapping,
            layout,
            authority_id,
            format_generation,
            gate,
            gate_loads: AtomicU64::new(0),
            root_loads: AtomicU64::new(0),
            dentry_cell_loads: AtomicU64::new(0),
            inode_record_loads: AtomicU64::new(0),
        })
    }

    pub fn audit(&self) -> DirectMetadataReadAudit {
        DirectMetadataReadAudit {
            gate_loads: self.gate_loads.load(Ordering::Relaxed),
            root_loads: self.root_loads.load(Ordering::Relaxed),
            dentry_cell_loads: self.dentry_cell_loads.load(Ordering::Relaxed),
            inode_record_loads: self.inode_record_loads.load(Ordering::Relaxed),
        }
    }

    pub fn read(
        &self,
        lane: &ClientLane,
        path: &str,
        hint: &DirectMetadataHint,
    ) -> io::Result<DirectMetadataReadOutcome> {
        if hint.authority_id != self.authority_id
            || hint.format_generation != self.format_generation
            || hint.validate(self.layout).is_err()
        {
            return Ok(DirectMetadataReadOutcome::Fallback);
        }
        let names = match direct_path_names(path) {
            Some(names) if names.len() == hint.components.len() => names,
            _ => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        self.read_names(lane, &names, Some(hint))
    }

    /// Resolve a path without an RPC-provided location hint. Dentries occupy
    /// deterministic, bounded open-addressing slots, so an empty slot under
    /// an unchanged RootAnchor is an authoritative negative result.
    pub fn read_cold(
        &self,
        lane: &ClientLane,
        path: &str,
    ) -> io::Result<DirectMetadataReadOutcome> {
        let names = match direct_path_names(path) {
            Some(names) => names,
            None => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        self.read_names(lane, &names, None)
    }

    fn read_names(
        &self,
        lane: &ClientLane,
        names: &[&[u8]],
        hint: Option<&DirectMetadataHint>,
    ) -> io::Result<DirectMetadataReadOutcome> {
        let admission = lane
            .enter_direct_metadata_read()
            .map_err(|_| invalid("cannot enter direct metadata read admission"))?;
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_before = match self.gate.current() {
            Ok(gate) if gate.state == ServingGateState::Serving => gate,
            _ => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_before = match load_root(&self.mapping, self.layout)? {
            Some(root)
                if root.state == DirectMetadataRootState::Ready
                    && root.authority_id == self.authority_id
                    && root.format_generation == self.format_generation
                    && root.layout_digest == self.layout.layout_digest()
                    && hint.map_or(true, |hint| {
                        root.segment_generation == hint.segment_generation
                    }) =>
            {
                root
            }
            _ => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        admission
            .capture(root_before.grace_sequence)
            .map_err(|_| invalid("cannot capture direct metadata grace"))?;

        let mut current = root_before.root_file_id;
        let mut preliminary = None;
        for (component_index, name) in names.iter().enumerate() {
            let expected_digest = dentry_key_digest(current, name)?;
            let cell = match hint {
                Some(hint) => {
                    let reference = &hint.components[component_index];
                    let index = (reference.offset - self.layout.metadata_dentry_offset)
                        / DIRECT_METADATA_DENTRY_BYTES;
                    if index >= root_before.dentry_capacity {
                        return Ok(DirectMetadataReadOutcome::Fallback);
                    }
                    self.dentry_cell_loads.fetch_add(1, Ordering::Relaxed);
                    let bytes = self
                        .mapping
                        .read(reference.offset, DIRECT_METADATA_DENTRY_BYTES as usize)?;
                    match DirectDentryCell::decode_le(&bytes) {
                        Ok(cell)
                            if cell.segment_generation == root_before.segment_generation
                                && cell.parent == current
                                && cell.key_digest == expected_digest =>
                        {
                            cell
                        }
                        _ => return Ok(DirectMetadataReadOutcome::Fallback),
                    }
                }
                None => {
                    let mut found = None;
                    let mut empty = false;
                    for probe in 0..DIRECT_METADATA_MAX_PROBES {
                        let offset = dentry_probe_offset(
                            self.layout,
                            root_before.dentry_capacity,
                            expected_digest,
                            probe,
                        )?;
                        self.dentry_cell_loads.fetch_add(1, Ordering::Relaxed);
                        let bytes = self
                            .mapping
                            .read(offset, DIRECT_METADATA_DENTRY_BYTES as usize)?;
                        if bytes.iter().all(|byte| *byte == 0) {
                            empty = true;
                            break;
                        }
                        let cell = match DirectDentryCell::decode_le(&bytes) {
                            Ok(cell) => cell,
                            Err(_) => return Ok(DirectMetadataReadOutcome::Fallback),
                        };
                        if cell.segment_generation != root_before.segment_generation {
                            // The current segment's writer also treats this
                            // slot as free. A complete pre-SERVING rebuild
                            // therefore cannot have placed a live key later
                            // in this probe chain.
                            empty = true;
                            break;
                        }
                        if cell.parent == current && cell.key_digest == expected_digest {
                            found = Some(cell);
                            break;
                        }
                    }
                    if empty {
                        preliminary = Some(DirectMetadataReadOutcome::NotFound);
                        break;
                    }
                    match found {
                        Some(cell) => cell,
                        None => return Ok(DirectMetadataReadOutcome::Fallback),
                    }
                }
            };
            match cell.state {
                DirectDentryState::Tombstone => {
                    preliminary = Some(DirectMetadataReadOutcome::NotFound);
                    break;
                }
                DirectDentryState::Fallback => return Ok(DirectMetadataReadOutcome::Fallback),
                DirectDentryState::Present => {}
            }
            if cell.child.home_authority != self.authority_id || cell.child.validate().is_err() {
                return Ok(DirectMetadataReadOutcome::Fallback);
            }
            current = cell.child;
        }

        if preliminary.is_none() {
            self.inode_record_loads.fetch_add(1, Ordering::Relaxed);
            let inode_offset = match inode_record_offset(self.layout, current.local_ino) {
                Ok(offset) => offset,
                Err(_) => return Ok(DirectMetadataReadOutcome::Fallback),
            };
            let bytes = self
                .mapping
                .read(inode_offset, DIRECT_METADATA_INODE_BYTES as usize)?;
            let record = match DirectInodeRecord::decode_le(&bytes, inode_offset) {
                Ok(record) if record.file_id == current => record,
                _ => return Ok(DirectMetadataReadOutcome::Fallback),
            };
            preliminary = Some(DirectMetadataReadOutcome::Hit(
                record.metadata.to_metadata(current, self.authority_id)?,
            ));
        }

        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_after = match load_root(&self.mapping, self.layout)? {
            Some(root) => root,
            None => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_after = match self.gate.current() {
            Ok(gate) => gate,
            Err(_) => return Ok(DirectMetadataReadOutcome::Fallback),
        };
        if root_before != root_after
            || gate_before != gate_after
            || gate_after.state != ServingGateState::Serving
        {
            return Ok(DirectMetadataReadOutcome::Fallback);
        }
        Ok(preliminary.unwrap_or(DirectMetadataReadOutcome::Fallback))
    }
}

fn load_root(
    mapping: &FabricRegionMapping,
    layout: ServingRegionLayout,
) -> io::Result<Option<DirectMetadataRootSnapshot>> {
    let sequence_offset = layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE;
    for _ in 0..MAX_ROOT_READ_ATTEMPTS {
        let before = mapping.load_u64(sequence_offset, Ordering::Acquire)?;
        if before == 0 || before & 1 != 0 {
            std::hint::spin_loop();
            continue;
        }
        let bytes = mapping.read(
            layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            DIRECT_METADATA_ROOT_BYTES,
        )?;
        let after = mapping.load_u64(sequence_offset, Ordering::Acquire)?;
        if before == after && after & 1 == 0 {
            return Ok(DirectMetadataRootSnapshot::decode_le(&bytes)
                .ok()
                .filter(|root| root.publication_sequence == after));
        }
    }
    Ok(None)
}

fn direct_path_names(path: &str) -> Option<Vec<&[u8]>> {
    if !path.starts_with('/') {
        return None;
    }
    let mut result = Vec::new();
    for component in path.split('/').filter(|component| !component.is_empty()) {
        if component == "."
            || component == ".."
            || component.as_bytes().contains(&0)
            || component.len() > 255
            || result.len() == DIRECT_METADATA_MAX_COMPONENTS
        {
            return None;
        }
        result.push(component.as_bytes());
    }
    Some(result)
}

fn validate_direct_metadata_geometry(layout: ServingRegionLayout) -> io::Result<()> {
    let segment_end = layout
        .metadata_segment_offset
        .checked_add(layout.metadata_segment_length)
        .ok_or_else(|| invalid("direct metadata segment overflows"))?;
    if layout.metadata_anchor_offset != layout.metadata_segment_offset
        || layout.metadata_anchor_length < ROOT_PAYLOAD_RELATIVE + DIRECT_METADATA_ROOT_BYTES as u64
        || layout.metadata_dentry_offset
            != layout.metadata_anchor_offset + layout.metadata_anchor_length
        || layout.metadata_dentry_length == 0
        || !layout
            .metadata_dentry_length
            .is_multiple_of(DIRECT_METADATA_DENTRY_BYTES)
        || layout.metadata_inode_offset
            != layout.metadata_dentry_offset + layout.metadata_dentry_length
        || layout.metadata_inode_length == 0
        || !layout
            .metadata_inode_length
            .is_multiple_of(DIRECT_METADATA_INODE_BYTES)
        || layout.metadata_inode_offset + layout.metadata_inode_length != segment_end
        || segment_end != layout.data_pool_offset
    {
        return Err(invalid("invalid direct metadata geometry"));
    }
    Ok(())
}

pub fn dentry_key_digest(parent: FileId, name: &[u8]) -> io::Result<[u8; 32]> {
    parent
        .validate()
        .map_err(|_| invalid("invalid dentry digest parent"))?;
    if name.is_empty() || name.len() > 255 {
        return Err(invalid("invalid dentry name length"));
    }
    let mut digest = Sha256::new();
    digest.update(b"legofs-direct-dentry-v1");
    digest.update(parent.home_authority.to_le_bytes());
    digest.update(parent.home_generation.to_le_bytes());
    digest.update(parent.local_ino.to_le_bytes());
    digest.update((name.len() as u16).to_le_bytes());
    digest.update(name);
    Ok(digest.finalize().into())
}

fn dentry_probe_offset(
    layout: ServingRegionLayout,
    capacity: u64,
    digest: [u8; 32],
    probe: usize,
) -> io::Result<u64> {
    if capacity == 0 || probe >= DIRECT_METADATA_MAX_PROBES {
        return Err(invalid("invalid direct dentry probe"));
    }
    let start = u64::from_le_bytes(digest[..8].try_into().unwrap()) % capacity;
    let slot = start
        .checked_add(u64::try_from(probe).map_err(|_| invalid("dentry probe overflow"))?)
        .ok_or_else(|| invalid("dentry probe overflow"))?
        % capacity;
    layout
        .metadata_dentry_offset
        .checked_add(
            slot.checked_mul(DIRECT_METADATA_DENTRY_BYTES)
                .ok_or_else(|| invalid("direct dentry offset overflow"))?,
        )
        .ok_or_else(|| invalid("direct dentry offset overflow"))
}

pub fn inode_record_offset(layout: ServingRegionLayout, local_ino: u64) -> io::Result<u64> {
    let index = local_ino
        .checked_sub(1)
        .ok_or_else(|| invalid("inode zero has no direct record"))?;
    let offset = layout
        .metadata_inode_offset
        .checked_add(
            index
                .checked_mul(DIRECT_METADATA_INODE_BYTES)
                .ok_or_else(|| invalid("direct inode offset overflows"))?,
        )
        .ok_or_else(|| invalid("direct inode offset overflows"))?;
    let end = offset
        .checked_add(DIRECT_METADATA_INODE_BYTES)
        .ok_or_else(|| invalid("direct inode end overflows"))?;
    if end
        > layout
            .metadata_inode_offset
            .checked_add(layout.metadata_inode_length)
            .ok_or_else(|| invalid("direct inode range overflows"))?
    {
        return Err(invalid("direct inode capacity exceeded"));
    }
    Ok(offset)
}

fn encode_file_id(file_id: FileId, output: &mut [u8]) {
    debug_assert_eq!(output.len(), 16);
    output[0..4].copy_from_slice(&file_id.home_authority.to_le_bytes());
    output[4..8].copy_from_slice(&file_id.home_generation.to_le_bytes());
    output[8..16].copy_from_slice(&file_id.local_ino.to_le_bytes());
}

fn decode_file_id(input: &[u8]) -> FileId {
    debug_assert_eq!(input.len(), 16);
    FileId {
        home_authority: u32::from_le_bytes(input[0..4].try_into().unwrap()),
        home_generation: u32::from_le_bytes(input[4..8].try_into().unwrap()),
        local_ino: u64::from_le_bytes(input[8..16].try_into().unwrap()),
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
