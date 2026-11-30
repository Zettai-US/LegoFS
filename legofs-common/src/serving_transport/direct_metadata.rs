//! Runtime metadata publication for command-free CXL reads.
//!
//! These records are visibility state, never recovery authority.  Durable
//! metadata is recovered first and republished before the ServingGate opens.

use std::collections::{HashMap, HashSet};
use std::convert::{TryFrom, TryInto};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::fabric_mapping::FabricRegionMapping;
use crate::lifecycle::{
    LifecyclePhysicalRef, LifecyclePublicationGrant, LifecycleReadSnapshotEntry, LogicalRange,
};
use crate::metadata::metadata::Metadata;
use crate::metadata::metadata_storage::{MetadataPublicationBatch, MetadataPublicationSink};
use crate::serving_transport::direct_ofd::DirectOfdPinToken;
use crate::serving_transport::gate::{CxlServingGate, ServingGateState};
use crate::serving_transport::internal::{DentryKey, FileId};
use crate::serving_transport::lane::ClientLane;
use crate::serving_transport::lane::DirectReadEpochToken;
use crate::serving_transport::layout::ServingRegionLayout;

mod namespace;
mod namespace_recovery;
pub use namespace::DirectNamespaceRead;

pub const DIRECT_METADATA_ROOT_BYTES: usize = 128;
const DIRECT_NAMESPACE_ROOT_BYTES: usize = 192;
pub const DIRECT_METADATA_DENTRY_BYTES: u64 = 128;
pub const DIRECT_METADATA_INODE_BYTES: u64 = 128;
// The immutable root uses bytes 0..120, including its digest. Keep it in one
// 128-byte metadata cell instead of consuming a full entry-sized 256-byte
// record for every file. Layout entries remain 256 bytes because their encoded
// payload and digest extend through byte 216.
pub const DIRECT_FILE_LAYOUT_ROOT_BYTES: u64 = 128;
pub const DIRECT_FILE_LAYOUT_ENTRY_BYTES: u64 = 256;
pub const DIRECT_FILE_LAYOUT_MAX_RANGES: usize = 64;
pub const DIRECT_METADATA_MAX_COMPONENTS: usize = 64;
pub const DIRECT_METADATA_MAX_PROBES: usize = 64;
const DIRECT_FILE_LAYOUT_QUEUE_DEPTH: usize = 4096;

const ROOT_MAGIC: u64 = 0x3154_4f4f_524d_444c; // "LDMROOT1"
const ROOT_VERSION: u32 = 2;
const NAMESPACE_ROOT_VERSION: u32 = 3;
const DENTRY_MAGIC: u64 = 0x3159_5254_4e45_444c; // "LDENTRY1"
const DENTRY_VERSION: u32 = 1;
const DENTRY_PRESENT: u32 = 1;
const DENTRY_FALLBACK: u32 = 2;
const INODE_VALID: u64 = 1;
const FILE_LAYOUT_ROOT_MAGIC: u64 = 0x3154_4f4f_5246_444c; // "LDFROOT1"
const FILE_LAYOUT_ENTRY_MAGIC: u64 = 0x3159_5254_4e45_464c; // "LFENTRY1"
const FILE_LAYOUT_VERSION: u32 = 2;
const FILE_LAYOUT_READY: u32 = 1;
const FILE_LAYOUT_LEGACY_WINDOW: u32 = 1;
const FILE_LAYOUT_SMALL_CELL: u32 = 2;
const ROOT_SEQUENCE_RELATIVE: u64 = 0;
const ROOT_PAYLOAD_RELATIVE: u64 = 64;
const MAX_STABLE_READ_ATTEMPTS: usize = 16;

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
    pub namespace_fingerprint: Option<[u8; 32]>,
    pub authority_id: u32,
    pub format_generation: u32,
    pub layout_digest: u64,
    pub segment_generation: u64,
    pub publication_sequence: u64,
    pub grace_sequence: u64,
    pub root_file_id: FileId,
    pub dentry_capacity: u64,
    pub inode_capacity: u64,
    pub state: DirectMetadataRootState,
}

impl DirectMetadataRootSnapshot {
    pub fn encode_le(self) -> io::Result<Vec<u8>> {
        self.validate()?;
        let mut bytes = vec![
            0u8;
            if self.namespace_fingerprint.is_some() {
                DIRECT_NAMESPACE_ROOT_BYTES
            } else {
                DIRECT_METADATA_ROOT_BYTES
            }
        ];
        bytes[0..8].copy_from_slice(&ROOT_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(
            &if self.namespace_fingerprint.is_some() {
                NAMESPACE_ROOT_VERSION
            } else {
                ROOT_VERSION
            }
            .to_le_bytes(),
        );
        bytes[12..16].copy_from_slice(&(self.state as u32).to_le_bytes());
        bytes[16..20].copy_from_slice(&self.authority_id.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.format_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_digest.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.segment_generation.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.publication_sequence.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.grace_sequence.to_le_bytes());
        encode_file_id(self.root_file_id, &mut bytes[56..72]);
        bytes[80..88].copy_from_slice(&self.dentry_capacity.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.inode_capacity.to_le_bytes());
        let digest: [u8; 32] = Sha256::digest(&bytes[..96]).into();
        bytes[96..128].copy_from_slice(&digest);
        if let Some(fingerprint) = self.namespace_fingerprint {
            bytes[128..160].copy_from_slice(&fingerprint);
            let digest = Sha256::digest(&bytes[..160]);
            bytes[160..192].copy_from_slice(&digest);
        }
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if !matches!(
            bytes.len(),
            DIRECT_METADATA_ROOT_BYTES | DIRECT_NAMESPACE_ROOT_BYTES
        ) || u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != ROOT_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap())
                != if bytes.len() == DIRECT_METADATA_ROOT_BYTES {
                    ROOT_VERSION
                } else {
                    NAMESPACE_ROOT_VERSION
                }
            || (bytes.len() == DIRECT_NAMESPACE_ROOT_BYTES
                && Sha256::digest(&bytes[..160]).as_slice() != &bytes[160..192])
            || bytes[72..80].iter().any(|byte| *byte != 0)
            || Sha256::digest(&bytes[..96]).as_slice() != &bytes[96..128]
        {
            return Err(invalid("corrupt direct metadata root"));
        }
        let result = Self {
            namespace_fingerprint: if bytes.len() == DIRECT_NAMESPACE_ROOT_BYTES {
                Some(bytes[128..160].try_into().unwrap())
            } else {
                None
            },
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

/// Immutable runtime root for one bounded lifecycle file layout. The root and
/// its entries are visibility acceleration only; durable lifecycle state is
/// recovered first and republishes them before ServingGate opens.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectFileLayoutRoot {
    pub segment_generation: u64,
    pub layout_generation: u64,
    pub file_id: FileId,
    pub server_epoch: u64,
    pub layout_epoch: u64,
    pub range_length: u32,
    pub entry_count: u32,
    pub entries_offset: u64,
}

impl DirectFileLayoutRoot {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_FILE_LAYOUT_ROOT_BYTES as usize]> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_FILE_LAYOUT_ROOT_BYTES as usize];
        bytes[0..8].copy_from_slice(&FILE_LAYOUT_ROOT_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&FILE_LAYOUT_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&FILE_LAYOUT_READY.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.segment_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_generation.to_le_bytes());
        encode_file_id(self.file_id, &mut bytes[32..48]);
        bytes[48..56].copy_from_slice(&self.server_epoch.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.layout_epoch.to_le_bytes());
        bytes[64..68].copy_from_slice(&self.range_length.to_le_bytes());
        bytes[68..72].copy_from_slice(&self.entry_count.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.entries_offset.to_le_bytes());
        let entry_bytes = u64::from(self.entry_count)
            .checked_mul(DIRECT_FILE_LAYOUT_ENTRY_BYTES)
            .ok_or_else(|| invalid("direct file layout byte count overflows"))?;
        bytes[80..88].copy_from_slice(&entry_bytes.to_le_bytes());
        let digest: [u8; 32] = Sha256::digest(&bytes[..88]).into();
        bytes[88..120].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_FILE_LAYOUT_ROOT_BYTES as usize
            || u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != FILE_LAYOUT_ROOT_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) != FILE_LAYOUT_VERSION
            || u32::from_le_bytes(bytes[12..16].try_into().unwrap()) != FILE_LAYOUT_READY
            || Sha256::digest(&bytes[..88]).as_slice() != &bytes[88..120]
            || bytes[120..].iter().any(|byte| *byte != 0)
        {
            return Err(invalid("corrupt direct file layout root"));
        }
        let result = Self {
            segment_generation: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            layout_generation: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            file_id: decode_file_id(&bytes[32..48]),
            server_epoch: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
            layout_epoch: u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
            range_length: u32::from_le_bytes(bytes[64..68].try_into().unwrap()),
            entry_count: u32::from_le_bytes(bytes[68..72].try_into().unwrap()),
            entries_offset: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
        };
        let entry_bytes = u64::from_le_bytes(bytes[80..88].try_into().unwrap());
        if entry_bytes
            != u64::from(result.entry_count)
                .checked_mul(DIRECT_FILE_LAYOUT_ENTRY_BYTES)
                .ok_or_else(|| invalid("direct file layout byte count overflows"))?
        {
            return Err(invalid("mismatched direct file layout byte count"));
        }
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> io::Result<()> {
        self.file_id
            .validate()
            .map_err(|_| invalid("invalid direct file layout FileId"))?;
        if self.segment_generation == 0
            || self.layout_generation == 0
            || self.server_epoch == 0
            || self.layout_epoch == 0
            || self.entry_count as usize > DIRECT_FILE_LAYOUT_MAX_RANGES
            || ((self.entry_count == 0) != (self.entries_offset == 0 && self.range_length == 0))
            || (self.entry_count != 0 && self.range_length == 0)
        {
            return Err(invalid("invalid direct file layout root"));
        }
        Ok(())
    }
}

/// One immutable range record referenced by `DirectFileLayoutRoot`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectFileLayoutEntry {
    pub segment_generation: u64,
    pub layout_generation: u64,
    pub file_id: FileId,
    pub entry_index: u32,
    pub entry_count: u32,
    pub entry: LifecycleReadSnapshotEntry,
}

impl DirectFileLayoutEntry {
    pub fn encode_le(self) -> io::Result<[u8; DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize]> {
        self.validate()?;
        let mut bytes = [0u8; DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize];
        let physical_kind = match self.entry.physical {
            LifecyclePhysicalRef::LegacyWindow { .. } => FILE_LAYOUT_LEGACY_WINDOW,
            LifecyclePhysicalRef::SmallCell(_) => FILE_LAYOUT_SMALL_CELL,
        };
        bytes[0..8].copy_from_slice(&FILE_LAYOUT_ENTRY_MAGIC.to_le_bytes());
        bytes[8..12].copy_from_slice(&FILE_LAYOUT_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&physical_kind.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.segment_generation.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.layout_generation.to_le_bytes());
        encode_file_id(self.file_id, &mut bytes[32..48]);
        bytes[48..52].copy_from_slice(&self.entry_index.to_le_bytes());
        bytes[52..56].copy_from_slice(&self.entry_count.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.entry.range.start.to_le_bytes());
        bytes[64..68].copy_from_slice(&self.entry.range.length.to_le_bytes());
        bytes[68..72].copy_from_slice(&self.entry.data_offset.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.entry.extent_id.to_le_bytes());
        bytes[80..88].copy_from_slice(&self.entry.extent_generation.to_le_bytes());
        bytes[88..96].copy_from_slice(&self.entry.layout_epoch.to_le_bytes());
        bytes[96..104].copy_from_slice(&self.entry.mapping_offset.to_le_bytes());
        bytes[104..112].copy_from_slice(&self.entry.mapping_length.to_le_bytes());
        bytes[112..116].copy_from_slice(&self.entry.data_length.to_le_bytes());
        bytes[120..128].copy_from_slice(&self.entry.checksum.to_le_bytes());
        if let Some(publication) = self.entry.publication {
            bytes[128..136].copy_from_slice(&publication.mapping_offset.to_le_bytes());
            bytes[136..144].copy_from_slice(&publication.mapping_length.to_le_bytes());
            bytes[144..152].copy_from_slice(&publication.descriptor_offset.to_le_bytes());
        }
        match self.entry.physical {
            LifecyclePhysicalRef::LegacyWindow {
                window_id,
                block_index,
            } => {
                bytes[152..160].copy_from_slice(&window_id.to_le_bytes());
                bytes[168..172].copy_from_slice(&block_index.to_le_bytes());
            }
            LifecyclePhysicalRef::SmallCell(reference) => {
                bytes[152..160].copy_from_slice(&reference.segment_id.to_le_bytes());
                bytes[160..168].copy_from_slice(&reference.segment_generation.to_le_bytes());
                bytes[168..172].copy_from_slice(&reference.cell_index.to_le_bytes());
                bytes[176..184].copy_from_slice(&reference.cell_generation.to_le_bytes());
            }
        }
        let digest: [u8; 32] = Sha256::digest(&bytes[..184]).into();
        bytes[184..216].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode_le(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize
            || u64::from_le_bytes(bytes[0..8].try_into().unwrap()) != FILE_LAYOUT_ENTRY_MAGIC
            || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) != FILE_LAYOUT_VERSION
            || bytes[116..120].iter().any(|byte| *byte != 0)
            || bytes[172..176].iter().any(|byte| *byte != 0)
            || Sha256::digest(&bytes[..184]).as_slice() != &bytes[184..216]
            || bytes[216..].iter().any(|byte| *byte != 0)
        {
            return Err(invalid("corrupt direct file layout entry"));
        }
        let physical = match u32::from_le_bytes(bytes[12..16].try_into().unwrap()) {
            FILE_LAYOUT_LEGACY_WINDOW => {
                if bytes[160..168].iter().any(|byte| *byte != 0)
                    || bytes[176..184].iter().any(|byte| *byte != 0)
                {
                    return Err(invalid("corrupt legacy direct layout physical ref"));
                }
                LifecyclePhysicalRef::LegacyWindow {
                    window_id: u64::from_le_bytes(bytes[152..160].try_into().unwrap()),
                    block_index: u32::from_le_bytes(bytes[168..172].try_into().unwrap()),
                }
            }
            FILE_LAYOUT_SMALL_CELL => {
                LifecyclePhysicalRef::SmallCell(crate::small_segment::SmallCellRef {
                    segment_id: u64::from_le_bytes(bytes[152..160].try_into().unwrap()),
                    segment_generation: u64::from_le_bytes(bytes[160..168].try_into().unwrap()),
                    cell_index: u32::from_le_bytes(bytes[168..172].try_into().unwrap()),
                    cell_generation: u64::from_le_bytes(bytes[176..184].try_into().unwrap()),
                })
            }
            _ => return Err(invalid("unknown direct layout physical ref")),
        };
        let range = LogicalRange::new(
            u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
            u32::from_le_bytes(bytes[64..68].try_into().unwrap()),
        )
        .map_err(|_| invalid("invalid direct layout logical range"))?;
        let publication_words = (
            u64::from_le_bytes(bytes[128..136].try_into().unwrap()),
            u64::from_le_bytes(bytes[136..144].try_into().unwrap()),
            u64::from_le_bytes(bytes[144..152].try_into().unwrap()),
        );
        let publication = match publication_words {
            (0, 0, 0) => None,
            (mapping_offset, mapping_length, descriptor_offset) => {
                Some(LifecyclePublicationGrant {
                    mapping_offset,
                    mapping_length,
                    descriptor_offset,
                })
            }
        };
        let result = Self {
            segment_generation: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            layout_generation: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            file_id: decode_file_id(&bytes[32..48]),
            entry_index: u32::from_le_bytes(bytes[48..52].try_into().unwrap()),
            entry_count: u32::from_le_bytes(bytes[52..56].try_into().unwrap()),
            entry: LifecycleReadSnapshotEntry {
                range,
                extent_id: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
                extent_generation: u64::from_le_bytes(bytes[80..88].try_into().unwrap()),
                layout_epoch: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
                mapping_offset: u64::from_le_bytes(bytes[96..104].try_into().unwrap()),
                mapping_length: u64::from_le_bytes(bytes[104..112].try_into().unwrap()),
                data_length: u32::from_le_bytes(bytes[112..116].try_into().unwrap()),
                data_offset: u32::from_le_bytes(bytes[68..72].try_into().unwrap()),
                physical,
                checksum: u64::from_le_bytes(bytes[120..128].try_into().unwrap()),
                publication,
            },
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(self) -> io::Result<()> {
        self.file_id
            .validate()
            .map_err(|_| invalid("invalid direct layout entry FileId"))?;
        if self.segment_generation == 0
            || self.layout_generation == 0
            || self.entry_count == 0
            || self.entry_count as usize > DIRECT_FILE_LAYOUT_MAX_RANGES
            || self.entry_index >= self.entry_count
            || self.entry.extent_id == 0
            || self.entry.extent_generation == 0
            || self.entry.layout_epoch == 0
            || self.entry.mapping_length == 0
            || self.entry.data_length != self.entry.range.length
        {
            return Err(invalid("invalid direct file layout entry"));
        }
        let mapping_end = self
            .entry
            .mapping_offset
            .checked_add(self.entry.mapping_length)
            .ok_or_else(|| invalid("direct file layout mapping overflows"))?;
        let data_end = u64::from(self.entry.data_offset)
            .checked_add(u64::from(self.entry.data_length))
            .ok_or_else(|| invalid("direct file layout data range overflows"))?;
        if mapping_end <= self.entry.mapping_offset || data_end > self.entry.mapping_length {
            return Err(invalid("invalid direct file layout bounds"));
        }
        if let Some(publication) = self.entry.publication {
            let publication_end = publication
                .mapping_offset
                .checked_add(publication.mapping_length)
                .ok_or_else(|| invalid("direct file layout publication mapping overflows"))?;
            if publication.mapping_length == 0
                || publication.descriptor_offset < publication.mapping_offset
                || publication
                    .descriptor_offset
                    .checked_add(crate::backend::CXL_PUBLICATION_DESCRIPTOR_BYTES as u64)
                    .filter(|end| *end <= publication_end)
                    .is_none()
            {
                return Err(invalid("invalid direct file layout publication bounds"));
            }
        }
        match self.entry.physical {
            LifecyclePhysicalRef::LegacyWindow { window_id, .. } if window_id != 0 => {}
            LifecyclePhysicalRef::SmallCell(reference)
                if reference.segment_generation != 0 && reference.cell_generation != 0 => {}
            _ => return Err(invalid("invalid direct file layout physical ref")),
        }
        Ok(())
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

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DirectMetadataFallbackReason {
    HintInvalid,
    PathUnsupported,
    AdmissionRejected,
    GateUnavailable,
    RootUnavailableOrIncompatible,
    HintDentryOutOfRange,
    DentryInvalid,
    ProbeExhausted,
    DentryMarkedFallback,
    ChildInvalid,
    InodeInvalid,
    SnapshotChanged,
    ReaderIo,
}

impl DirectMetadataFallbackReason {
    pub const COUNT: usize = 13;
    pub const ALL: [Self; Self::COUNT] = [
        Self::HintInvalid,
        Self::PathUnsupported,
        Self::AdmissionRejected,
        Self::GateUnavailable,
        Self::RootUnavailableOrIncompatible,
        Self::HintDentryOutOfRange,
        Self::DentryInvalid,
        Self::ProbeExhausted,
        Self::DentryMarkedFallback,
        Self::ChildInvalid,
        Self::InodeInvalid,
        Self::SnapshotChanged,
        Self::ReaderIo,
    ];

    pub const fn index(self) -> usize {
        self as usize
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HintInvalid => "hint_invalid",
            Self::PathUnsupported => "path_unsupported",
            Self::AdmissionRejected => "admission_rejected",
            Self::GateUnavailable => "gate_unavailable",
            Self::RootUnavailableOrIncompatible => "root_unavailable_or_incompatible",
            Self::HintDentryOutOfRange => "hint_dentry_out_of_range",
            Self::DentryInvalid => "dentry_invalid",
            Self::ProbeExhausted => "probe_exhausted",
            Self::DentryMarkedFallback => "dentry_marked_fallback",
            Self::ChildInvalid => "child_invalid",
            Self::InodeInvalid => "inode_invalid",
            Self::SnapshotChanged => "snapshot_changed",
            Self::ReaderIo => "reader_io",
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectMetadataReadOutcome {
    Hit(Metadata),
    NotFound,
    Fallback(DirectMetadataFallbackReason),
}

#[derive(Debug, Eq, PartialEq)]
pub struct DirectFileOpenView {
    pub metadata: Metadata,
    pub file_id: FileId,
    pub server_epoch: u64,
    pub range_length: u32,
    pub layout_epoch: u64,
    pub entries: Vec<LifecycleReadSnapshotEntry>,
    pub epoch: DirectReadEpochToken,
}

/// A complete direct-open proof held beneath a caller-owned short QSBR
/// admission.  It contains runtime identity needed to publish a per-OFD pin,
/// but owns no long-lived reader reference itself.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectFileOpenProof {
    pub metadata: Metadata,
    pub file_id: FileId,
    pub metadata_segment_generation: u64,
    pub layout_generation: u64,
    pub server_epoch: u64,
    pub range_length: u32,
    pub layout_epoch: u64,
    pub entries: Vec<LifecycleReadSnapshotEntry>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectFileOpenProofOutcome {
    Hit(DirectFileOpenProof),
    NotFound,
    Fallback,
}

#[derive(Debug, Eq, PartialEq)]
pub struct DirectPinnedFileOpenView {
    pub proof: DirectFileOpenProof,
    pub pin: DirectOfdPinToken,
}

#[derive(Debug, Eq, PartialEq)]
pub enum DirectPinnedFileOpenOutcome {
    Hit(DirectPinnedFileOpenView),
    NotFound,
    Fallback,
}

#[derive(Debug, Eq, PartialEq)]
pub enum DirectFileOpenOutcome {
    Hit(DirectFileOpenView),
    NotFound,
    Fallback,
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum DirectMetadataRecordOutcome {
    Hit {
        record: DirectInodeRecord,
        root: DirectMetadataRootSnapshot,
    },
    NotFound,
    Retry(DirectMetadataRetryReason),
    Fallback(DirectMetadataFallbackReason),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum DirectMetadataRetryReason {
    RootUnavailable,
    DentryDecode,
    InodeDecode,
    SnapshotChanged,
}

impl DirectMetadataRetryReason {
    fn fallback_reason(self) -> DirectMetadataFallbackReason {
        match self {
            Self::RootUnavailable => DirectMetadataFallbackReason::RootUnavailableOrIncompatible,
            Self::DentryDecode => DirectMetadataFallbackReason::DentryInvalid,
            Self::InodeDecode => DirectMetadataFallbackReason::InodeInvalid,
            Self::SnapshotChanged => DirectMetadataFallbackReason::SnapshotChanged,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMetadataAudit {
    pub publication_batches: u64,
    pub dentry_writes: u64,
    pub inode_writes: u64,
    /// Time spent preparing future-version records while the currently
    /// published RootAnchor remains readable.
    pub record_prepare_ns: u64,
    /// Legacy fields: v2 publication never exposes an odd commit window.
    pub root_odd_ns: u64,
    pub root_odd_max_ns: u64,
    pub root_commit_ns: u64,
    pub root_commit_max_ns: u64,
    pub registered_hints: u64,
    pub capacity_failures: u64,
    pub publication_failures: u64,
    pub dentry_high_water: u64,
    pub dentry_capacity: u64,
    pub inode_capacity: u64,
    pub layout_roots: u64,
    pub layout_entries: u64,
    pub layout_bytes_used: u64,
    pub layout_capacity_bytes: u64,
    /// Layout enrichment is deliberately outside the foreground metadata
    /// publication cut. The synchronous inode record carries layout_root=0,
    /// so any dropped, stale, or unfinished job remains a correct fallback.
    pub layout_jobs_enqueued: u64,
    pub layout_jobs_dropped: u64,
    pub layout_jobs_coalesced: u64,
    pub layout_job_batches: u64,
    pub layout_jobs_resolved: u64,
    pub layout_jobs_without_layout: u64,
    pub layout_jobs_stale: u64,
    pub layout_resolve_failures: u64,
    pub layout_resolve_ns: u64,
    pub layout_publish_completions: u64,
    pub layout_publish_failures: u64,
    pub layout_publish_ns: u64,
    pub layout_worker_wakes: u64,
    pub layout_worker_runs: u64,
    pub layout_worker_failures: u64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectMetadataReadAudit {
    pub gate_loads: u64,
    pub root_loads: u64,
    pub dentry_cell_loads: u64,
    pub inode_record_loads: u64,
    pub unstable_read_retries: u64,
    pub unstable_read_recoveries: u64,
    pub unstable_read_exhaustions: u64,
    pub unstable_root_unavailable: u64,
    pub unstable_dentry_decode: u64,
    pub unstable_inode_decode: u64,
    pub unstable_snapshot_changed: u64,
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
    InodeWithLayout {
        file: FileId,
        metadata: Metadata,
        layout: Option<DirectFileLayoutSnapshot>,
    },
    /// Background layout enrichment may update only the exact inode
    /// after-image that scheduled it. A later chmod/write/unlink makes this
    /// mutation a no-op, preventing an old layout from reviving stale inode
    /// metadata.
    InodeLayoutIfCurrent {
        file: FileId,
        metadata: Metadata,
        layout: DirectFileLayoutSnapshot,
    },
}

/// Complete current layout reconstructed from the durable lifecycle store.
/// It is passed in process memory to the runtime publisher and never encoded
/// as recovery authority.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectFileLayoutSnapshot {
    pub file_id: FileId,
    pub server_epoch: u64,
    pub layout_epoch: u64,
    pub range_length: u32,
    pub entries: Vec<LifecycleReadSnapshotEntry>,
}

pub trait DirectFileLayoutResolver: Send + Sync {
    /// Highest metadata WAL prefix represented by durable lifecycle state.
    fn durable_metadata_lsn(&self) -> u64;

    fn resolve_layout(
        &self,
        file: FileId,
        metadata: &Metadata,
    ) -> io::Result<Option<DirectFileLayoutSnapshot>>;
}

#[derive(Debug, Clone)]
struct DirectFileLayoutJob {
    file: FileId,
    metadata: Metadata,
    metadata_lsn: u64,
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
    inode_metadata: HashMap<FileId, Metadata>,
    layout_roots: HashMap<FileId, u64>,
    // An empty layout has no file-specific entry. One immutable root can
    // therefore represent every empty file at the same lifecycle epoch.
    empty_layout_roots: HashMap<(u64, u64), u64>,
    next_layout_offset: u64,
    audit: DirectMetadataAudit,
}

/// Single-writer runtime publisher.  Its RootAnchor is a visibility seqlock,
/// not a durable log or recovery authority.
pub struct CxlDirectMetadataStore {
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    authority_id: u32,
    format_generation: u32,
    namespace_manifest: Option<crate::namespace::NamespaceManifest>,
    namespace_initial_sequence: u64,
    writer: Mutex<DirectMetadataStoreState>,
    layout_resolver: RwLock<Option<Arc<dyn DirectFileLayoutResolver>>>,
    pending_layout_jobs: Mutex<HashMap<FileId, DirectFileLayoutJob>>,
    layout_worker_wake: SyncSender<()>,
    layout_worker_receiver: Mutex<Option<Receiver<()>>>,
}

impl fmt::Debug for CxlDirectMetadataStore {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("CxlDirectMetadataStore")
            .field("authority_id", &self.authority_id)
            .field("format_generation", &self.format_generation)
            .field("layout", &self.layout)
            .finish_non_exhaustive()
    }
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
        Self::initialize_impl(
            mapping,
            layout,
            authority_id,
            format_generation,
            segment_generation,
            root_file_id,
            None,
        )
    }

    fn initialize_impl(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        format_generation: u32,
        segment_generation: u64,
        root_file_id: FileId,
        namespace_manifest: Option<crate::namespace::NamespaceManifest>,
    ) -> io::Result<Self> {
        validate_direct_metadata_geometry(layout)?;
        root_file_id
            .validate()
            .map_err(|_| invalid("invalid direct metadata root FileId"))?;
        if (namespace_manifest.is_none() && root_file_id.home_authority != authority_id)
            || format_generation == 0
            || segment_generation == 0
        {
            return Err(invalid("invalid direct metadata publisher identity"));
        }

        let dentry_capacity = layout.metadata_dentry_length / DIRECT_METADATA_DENTRY_BYTES;
        let inode_capacity = layout.metadata_inode_length / DIRECT_METADATA_INODE_BYTES;
        let root = DirectMetadataRootSnapshot {
            namespace_fingerprint: namespace_manifest.as_ref().map(|m| m.fingerprint()),
            authority_id,
            format_generation,
            layout_digest: layout.layout_digest(),
            segment_generation,
            publication_sequence: 2,
            grace_sequence: 1,
            root_file_id,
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
        Self::from_root(mapping, layout, root, namespace_manifest)
    }

    fn from_root(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        root: DirectMetadataRootSnapshot,
        namespace_manifest: Option<crate::namespace::NamespaceManifest>,
    ) -> io::Result<Self> {
        let authority_id = root.authority_id;
        let format_generation = root.format_generation;
        let dentry_capacity = root.dentry_capacity;
        let inode_capacity = root.inode_capacity;
        let (layout_worker_wake, layout_worker_receiver) = mpsc::sync_channel(1);
        Ok(Self {
            mapping,
            layout,
            authority_id,
            format_generation,
            namespace_manifest,
            namespace_initial_sequence: root.publication_sequence,
            writer: Mutex::new(DirectMetadataStoreState {
                root,
                dentries: HashMap::new(),
                dentry_slots: HashMap::new(),
                inodes: HashSet::new(),
                inode_metadata: HashMap::new(),
                layout_roots: HashMap::new(),
                empty_layout_roots: HashMap::new(),
                next_layout_offset: layout.metadata_layout_offset,
                audit: DirectMetadataAudit {
                    dentry_capacity,
                    inode_capacity,
                    layout_capacity_bytes: layout.metadata_layout_length,
                    ..DirectMetadataAudit::default()
                },
            }),
            layout_resolver: RwLock::new(None),
            pending_layout_jobs: Mutex::new(HashMap::new()),
            layout_worker_wake,
            layout_worker_receiver: Mutex::new(Some(layout_worker_receiver)),
        })
    }

    pub fn install_layout_resolver(
        &self,
        resolver: Arc<dyn DirectFileLayoutResolver>,
    ) -> io::Result<()> {
        let mut current = self
            .layout_resolver
            .write()
            .map_err(|_| invalid("direct layout resolver poisoned"))?;
        if current.is_some() {
            return Err(invalid("direct layout resolver already installed"));
        }
        *current = Some(resolver);
        Ok(())
    }

    /// Start the single authority-local runtime-layout publisher. The worker
    /// blocks on semantic V/D events; it never polls CXL cachelines or uses a
    /// timeout as evidence. Holding only a Weak reference lets dropping the
    /// store disconnect the channel and terminate the detached worker.
    pub fn spawn_layout_publisher(self: &Arc<Self>) -> io::Result<std::thread::JoinHandle<()>> {
        let receiver = self
            .layout_worker_receiver
            .lock()
            .map_err(|_| invalid("direct layout worker receiver poisoned"))?
            .take()
            .ok_or_else(|| invalid("direct layout publisher already started"))?;
        let store: Weak<Self> = Arc::downgrade(self);
        std::thread::Builder::new()
            .name(format!("legofs-layout-a{}", self.authority_id))
            .spawn(move || {
                while receiver.recv().is_ok() {
                    let Some(store) = store.upgrade() else {
                        break;
                    };
                    if let Ok(mut state) = store.writer.lock() {
                        state.audit.layout_worker_runs =
                            state.audit.layout_worker_runs.saturating_add(1);
                    }
                    if store.publish_pending_layouts().is_err() {
                        if let Ok(mut state) = store.writer.lock() {
                            state.audit.layout_worker_failures =
                                state.audit.layout_worker_failures.saturating_add(1);
                        }
                    }
                }
            })
    }

    /// Notify the runtime publisher that a semantic event may have made
    /// queued layouts resolvable. A depth-one permit coalesces bursts without
    /// losing the fact that progress is pending.
    pub fn notify_layout_progress(&self) -> io::Result<()> {
        if let Ok(mut state) = self.writer.lock() {
            state.audit.layout_worker_wakes = state.audit.layout_worker_wakes.saturating_add(1);
        }
        match self.layout_worker_wake.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) => Ok(()),
            Err(TrySendError::Disconnected(())) => Err(invalid("direct layout publisher stopped")),
        }
    }

    fn enqueue_layout_job(&self, job: DirectFileLayoutJob) {
        let job_metadata_lsn = job.metadata_lsn;
        let outcome = self
            .pending_layout_jobs
            .lock()
            .ok()
            .and_then(|mut pending| {
                if pending.len() >= DIRECT_FILE_LAYOUT_QUEUE_DEPTH
                    && !pending.contains_key(&job.file)
                {
                    return None;
                }
                Some(pending.insert(job.file, job).is_some())
            });
        if let Ok(mut state) = self.writer.lock() {
            match outcome {
                Some(replaced) => {
                    state.audit.layout_jobs_enqueued =
                        state.audit.layout_jobs_enqueued.saturating_add(1);
                    if replaced {
                        state.audit.layout_jobs_coalesced =
                            state.audit.layout_jobs_coalesced.saturating_add(1);
                    }
                }
                None => {
                    state.audit.layout_jobs_dropped =
                        state.audit.layout_jobs_dropped.saturating_add(1);
                }
            }
        }
        // Insert before observing D. If D advanced just before insertion, the
        // acquire load below observes it and supplies the wake. If it advances
        // afterwards, the lifecycle worker supplies the wake. This ordering
        // closes the event-vs-enqueue race without polling or a timeout.
        let now_durable = outcome.is_some()
            && self
                .layout_resolver
                .read()
                .ok()
                .and_then(|resolver| {
                    resolver
                        .as_ref()
                        .map(|resolver| resolver.durable_metadata_lsn())
                })
                .is_some_and(|durable_lsn| {
                    job_metadata_lsn == 0 || job_metadata_lsn <= durable_lsn
                });
        if now_durable {
            let _ = self.notify_layout_progress();
        }
    }

    /// Resolve the latest pending layout for each FileId and publish every
    /// still-current result beneath one RootAnchor transition. This is an
    /// explicit demand boundary, not a wall-clock guess: ordinary mutation
    /// bursts never compete with a timer-fired layout worker.
    pub fn publish_pending_layouts(&self) -> io::Result<()> {
        let resolver = self
            .layout_resolver
            .read()
            .map_err(|_| invalid("direct layout resolver poisoned"))?
            .clone();
        let Some(resolver) = resolver else {
            return Ok(());
        };
        let durable_metadata_lsn = resolver.durable_metadata_lsn();
        let mut jobs = {
            let mut pending = self
                .pending_layout_jobs
                .lock()
                .map_err(|_| invalid("direct layout jobs poisoned"))?;
            let (ready, blocked): (HashMap<_, _>, HashMap<_, _>) = std::mem::take(&mut *pending)
                .into_iter()
                .partition(|(_, job)| {
                    job.metadata_lsn == 0 || job.metadata_lsn <= durable_metadata_lsn
                });
            *pending = blocked;
            ready.into_values().collect::<Vec<_>>()
        };
        if jobs.is_empty() {
            return Ok(());
        }
        jobs.sort_by_key(|job| {
            (
                job.file.home_authority,
                job.file.home_generation,
                job.file.local_ino,
            )
        });
        if let Ok(mut state) = self.writer.lock() {
            state.audit.layout_job_batches = state.audit.layout_job_batches.saturating_add(1);
        }

        let mut mutations = Vec::with_capacity(jobs.len());
        for job in jobs {
            let resolve_started = Instant::now();
            let resolved = resolver.resolve_layout(job.file, &job.metadata);
            let resolve_ns = elapsed_ns(resolve_started);
            if let Ok(mut state) = self.writer.lock() {
                state.audit.layout_jobs_resolved =
                    state.audit.layout_jobs_resolved.saturating_add(1);
                state.audit.layout_resolve_ns =
                    state.audit.layout_resolve_ns.saturating_add(resolve_ns);
            }
            match resolved {
                Ok(Some(layout)) => {
                    mutations.push(DirectMetadataMutation::InodeLayoutIfCurrent {
                        file: job.file,
                        metadata: job.metadata,
                        layout,
                    });
                }
                Ok(None) => {
                    if let Ok(mut state) = self.writer.lock() {
                        state.audit.layout_jobs_without_layout =
                            state.audit.layout_jobs_without_layout.saturating_add(1);
                    }
                }
                Err(_) => {
                    if let Ok(mut state) = self.writer.lock() {
                        state.audit.layout_resolve_failures =
                            state.audit.layout_resolve_failures.saturating_add(1);
                    }
                }
            }
        }
        if mutations.is_empty() {
            return Ok(());
        }
        let publish_started = Instant::now();
        let outcome = self.publish_batch(&mutations);
        let publish_ns = elapsed_ns(publish_started);
        if let Ok(mut state) = self.writer.lock() {
            state.audit.layout_publish_ns =
                state.audit.layout_publish_ns.saturating_add(publish_ns);
            if outcome.is_err() {
                state.audit.layout_publish_failures =
                    state.audit.layout_publish_failures.saturating_add(1);
            }
        }
        outcome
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
        state.root.state = DirectMetadataRootState::Disabled;
        state.audit.publication_failures = state.audit.publication_failures.saturating_add(1);
        Ok(())
    }

    /// Prepare versioned records, then publish their visibility cut with one
    /// atomic even-to-even word. The root descriptor is immutable for the
    /// serving incarnation, so a preempted publisher cannot hide it from
    /// unrelated readers. Odd words are reserved for initialization/disable.
    pub fn publish_batch(&self, mutations: &[DirectMetadataMutation]) -> io::Result<()> {
        self.publish_batch_inner(mutations, &[], &mut |_| Ok(None))
    }

    /// Read data-owned attributes while holding the existing publication lock.
    /// Refreshes use current namespace fields, never a caller's stale inode.
    /// The callback must not acquire namespace/OFD/publication locks; lifecycle
    /// writers must release their state lock before entering this method.
    pub fn publish_namespace_batch_with_data(
        &self,
        mutations: &[DirectMetadataMutation],
        refresh: &[FileId],
        mut attributes: impl FnMut(
            FileId,
        )
            -> io::Result<Option<crate::lifecycle::LifecycleFileAttributes>>,
    ) -> io::Result<()> {
        if self.namespace_manifest.is_none() {
            return Err(invalid("namespace data publication requires identity mode"));
        }
        self.publish_batch_inner(mutations, refresh, &mut attributes)
    }

    fn publish_batch_inner(
        &self,
        mutations: &[DirectMetadataMutation],
        refresh: &[FileId],
        attributes: &mut dyn FnMut(
            FileId,
        )
            -> io::Result<Option<crate::lifecycle::LifecycleFileAttributes>>,
    ) -> io::Result<()> {
        if mutations.is_empty() && refresh.is_empty() {
            return Ok(());
        }
        let mut state = self
            .writer
            .lock()
            .map_err(|_| invalid("direct metadata publisher state poisoned"))?;
        if state.root.state != DirectMetadataRootState::Ready {
            return Err(invalid("direct metadata publisher is disabled"));
        }
        let even = state
            .root
            .publication_sequence
            .checked_add(2)
            .filter(|sequence| sequence & 1 == 0)
            .ok_or_else(|| invalid("direct metadata sequence exhausted"))?;

        let refreshed = refresh
            .iter()
            .map(|file| {
                let metadata = state
                    .inode_metadata
                    .get(file)
                    .ok_or_else(|| invalid("namespace data refresh requires a published inode"))?;
                Ok(DirectMetadataMutation::Inode {
                    file: *file,
                    metadata: metadata.clone(),
                    layout_root: state.layout_roots.get(file).copied().unwrap_or(0),
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut planned_dentries = HashMap::<DentryKey, DentryAllocation>::new();
        let mut reserved_slots = HashMap::<u64, DentryKey>::new();
        let mut published_inodes = HashSet::<FileId>::new();
        let mut planned_inode_metadata = HashMap::<FileId, Metadata>::new();
        let mut dentry_writes = Vec::new();
        let mut inode_writes = Vec::new();
        let mut layout_writes = Vec::<(u64, Vec<u8>)>::new();
        let mut planned_layout_roots = HashMap::<FileId, u64>::new();
        let mut planned_empty_layout_roots = HashMap::<(u64, u64), u64>::new();
        let mut next_layout_offset = state.next_layout_offset;
        let mut conditional_layout_writes = 0u64;
        for mutation in refreshed.iter().chain(mutations) {
            match mutation {
                DirectMetadataMutation::Dentry { key, target } => {
                    key.validate()
                        .map_err(|_| invalid("invalid direct dentry mutation"))?;
                    if let Some(manifest) = &self.namespace_manifest {
                        if manifest.route(key.parent, &key.name)?.authority != self.authority_id {
                            return Err(invalid("namespace dentry belongs to another publisher"));
                        }
                    } else if key.parent.home_authority != self.authority_id {
                        return Err(invalid("remote parent is not direct-readable"));
                    }
                    if let DirectDentryTarget::Present(child) = target {
                        child
                            .validate()
                            .map_err(|_| invalid("invalid direct dentry child"))?;
                        if let Some(manifest) = &self.namespace_manifest {
                            manifest.validate_file_id(*child)?;
                        } else if child.home_authority != self.authority_id {
                            return Err(invalid("remote child is not direct-readable"));
                        }
                    }
                    let allocation = match planned_dentries
                        .get(key)
                        .copied()
                        .or_else(|| state.dentries.get(key).copied())
                    {
                        Some(current) => DentryAllocation {
                            // A dentry version is not visible until the root
                            // publishes the same or a later sequence. This
                            // lets unrelated readers retain the old complete
                            // root while the writer prepares the next batch.
                            generation: even,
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
                                generation: even,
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
                    let mut metadata = metadata.clone();
                    if metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32 {
                        if let Some(data) = attributes(*file)? {
                            if data.size > i64::MAX as u64 {
                                return Err(invalid("namespace data size exceeds off_t"));
                            }
                            metadata.size = usize::try_from(data.size)
                                .map_err(|_| invalid("namespace data size exceeds usize"))?;
                            metadata.mtime = data.mtime;
                            metadata.ctime = metadata.ctime.max(data.ctime);
                        }
                    }
                    if let Some(manifest) = &self.namespace_manifest {
                        manifest.validate_file_id(*file)?;
                        if metadata.home_generation != manifest.format_generation() {
                            return Err(invalid("namespace inode metadata generation mismatch"));
                        }
                    }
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
                        metadata: DirectStatMetadata::from_metadata(&metadata)?,
                        file_version_ref: offset + 64,
                        layout_root: *layout_root,
                    };
                    inode_writes.push((offset, record.encode_le()?));
                    published_inodes.insert(*file);
                    planned_inode_metadata.insert(*file, metadata);
                    planned_layout_roots.insert(*file, *layout_root);
                }
                DirectMetadataMutation::InodeWithLayout {
                    file,
                    metadata,
                    layout,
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
                    let layout_root = match layout {
                        Some(layout) => plan_direct_file_layout_publication(
                            self.layout,
                            state.root.segment_generation,
                            even,
                            &mut next_layout_offset,
                            layout,
                            &state.empty_layout_roots,
                            &mut planned_empty_layout_roots,
                            &mut layout_writes,
                        )
                        .map_err(|error| {
                            state.audit.capacity_failures =
                                state.audit.capacity_failures.saturating_add(1);
                            error
                        })?,
                        None => 0,
                    };
                    planned_layout_roots.insert(*file, layout_root);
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
                        layout_root,
                    };
                    inode_writes.push((offset, record.encode_le()?));
                    published_inodes.insert(*file);
                    planned_inode_metadata.insert(*file, metadata.clone());
                }
                DirectMetadataMutation::InodeLayoutIfCurrent {
                    file,
                    metadata,
                    layout,
                } => {
                    if state.inode_metadata.get(file) != Some(metadata) {
                        state.audit.layout_jobs_stale =
                            state.audit.layout_jobs_stale.saturating_add(1);
                        continue;
                    }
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
                    let layout_root = plan_direct_file_layout_publication(
                        self.layout,
                        state.root.segment_generation,
                        even,
                        &mut next_layout_offset,
                        layout,
                        &state.empty_layout_roots,
                        &mut planned_empty_layout_roots,
                        &mut layout_writes,
                    )
                    .map_err(|error| {
                        state.audit.capacity_failures =
                            state.audit.capacity_failures.saturating_add(1);
                        error
                    })?;
                    planned_layout_roots.insert(*file, layout_root);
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
                        layout_root,
                    };
                    inode_writes.push((offset, record.encode_le()?));
                    published_inodes.insert(*file);
                    planned_inode_metadata.insert(*file, metadata.clone());
                    conditional_layout_writes = conditional_layout_writes.saturating_add(1);
                }
            }
        }

        if dentry_writes.is_empty() && inode_writes.is_empty() && layout_writes.is_empty() {
            return Ok(());
        }

        // Prepare records with the future even publication sequence while
        // the old RootAnchor remains readable. Readers reject a dentry or
        // inode whose version is newer than their captured root. Therefore a
        // torn/prepared after-image cannot leak into the old snapshot, and
        // unrelated readers no longer fail globally for the duration of all
        // record writes.
        let record_prepare_started = Instant::now();
        for (offset, bytes) in &layout_writes {
            if let Err(error) = self.mapping.write(*offset, bytes) {
                state.audit.publication_failures =
                    state.audit.publication_failures.saturating_add(1);
                return Err(error);
            }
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
        let record_prepare_ns = elapsed_ns(record_prepare_started);

        // A single release publication changes the cut. No checksum, copy,
        // allocation or scheduler preemption can leave an odd root behind.
        let mut next_root = state.root;
        next_root.publication_sequence = even;
        let commit_started = Instant::now();
        if self
            .mapping
            .compare_exchange_u64(
                self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
                state.root.publication_sequence,
                even,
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
        let commit_ns = elapsed_ns(commit_started);

        state.root = next_root;
        state.dentries.extend(planned_dentries);
        state.dentry_slots.extend(reserved_slots);
        state.inodes.extend(published_inodes);
        state.inode_metadata.extend(planned_inode_metadata);
        state.layout_roots.extend(planned_layout_roots);
        state.empty_layout_roots.extend(planned_empty_layout_roots);
        state.next_layout_offset = next_layout_offset;
        state.audit.publication_batches = state.audit.publication_batches.saturating_add(1);
        state.audit.record_prepare_ns = state
            .audit
            .record_prepare_ns
            .saturating_add(record_prepare_ns);
        state.audit.root_commit_ns = state.audit.root_commit_ns.saturating_add(commit_ns);
        state.audit.root_commit_max_ns = state.audit.root_commit_max_ns.max(commit_ns);
        state.audit.dentry_writes = state
            .audit
            .dentry_writes
            .saturating_add(dentry_writes.len() as u64);
        state.audit.inode_writes = state
            .audit
            .inode_writes
            .saturating_add(inode_writes.len() as u64);
        state.audit.layout_roots = state.audit.layout_roots.saturating_add(
            layout_writes
                .iter()
                .filter(|(_, bytes)| {
                    u64::from_le_bytes(bytes[0..8].try_into().unwrap()) == FILE_LAYOUT_ROOT_MAGIC
                })
                .count() as u64,
        );
        state.audit.layout_entries = state.audit.layout_entries.saturating_add(
            layout_writes
                .iter()
                .filter(|(_, bytes)| {
                    u64::from_le_bytes(bytes[0..8].try_into().unwrap()) == FILE_LAYOUT_ENTRY_MAGIC
                })
                .count() as u64,
        );
        state.audit.layout_bytes_used = state
            .next_layout_offset
            .saturating_sub(self.layout.metadata_layout_offset);
        state.audit.layout_publish_completions = state
            .audit
            .layout_publish_completions
            .saturating_add(conditional_layout_writes);
        state.audit.dentry_high_water = state.dentries.len() as u64;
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
            let layout_root = self
                .writer
                .lock()
                .map_err(|_| invalid("direct metadata publisher state poisoned"))?
                .layout_roots
                .get(&child)
                .copied()
                .unwrap_or(0);
            components.push(DirectPathComponent {
                parent,
                name: dentry.name.clone(),
                child,
                child_metadata: (index + 1 == path.len()).then(|| child_metadata.clone()),
                layout_root,
            });
        }
        self.register_path(&components)
    }
}

impl MetadataPublicationSink for CxlDirectMetadataStore {
    fn publish_after_images(&self, batch: &MetadataPublicationBatch) -> io::Result<()> {
        let mut mutations = Vec::with_capacity(batch.dentries.len() + batch.inodes.len());
        let mut layout_jobs = Vec::with_capacity(batch.inodes.len());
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
            // Publish the current stat identity synchronously, but invalidate
            // its layout pointer until background enrichment completes. This
            // keeps create/write latency independent of descriptor arming;
            // an immediate open observes a correct command fallback rather
            // than a mixed metadata/layout generation.
            mutations.push(DirectMetadataMutation::Inode {
                file,
                metadata: metadata.clone(),
                layout_root: 0,
            });
            layout_jobs.push(DirectFileLayoutJob {
                file,
                metadata: metadata.clone(),
                metadata_lsn: batch.metadata_lsn,
            });
        }
        self.publish_batch(&mutations)?;
        for job in layout_jobs {
            self.enqueue_layout_job(job);
        }
        Ok(())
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
    unstable_read_retries: AtomicU64,
    unstable_read_recoveries: AtomicU64,
    unstable_read_exhaustions: AtomicU64,
    unstable_root_unavailable: AtomicU64,
    unstable_dentry_decode: AtomicU64,
    unstable_inode_decode: AtomicU64,
    unstable_snapshot_changed: AtomicU64,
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
            unstable_read_retries: AtomicU64::new(0),
            unstable_read_recoveries: AtomicU64::new(0),
            unstable_read_exhaustions: AtomicU64::new(0),
            unstable_root_unavailable: AtomicU64::new(0),
            unstable_dentry_decode: AtomicU64::new(0),
            unstable_inode_decode: AtomicU64::new(0),
            unstable_snapshot_changed: AtomicU64::new(0),
        })
    }

    pub fn audit(&self) -> DirectMetadataReadAudit {
        DirectMetadataReadAudit {
            gate_loads: self.gate_loads.load(Ordering::Relaxed),
            root_loads: self.root_loads.load(Ordering::Relaxed),
            dentry_cell_loads: self.dentry_cell_loads.load(Ordering::Relaxed),
            inode_record_loads: self.inode_record_loads.load(Ordering::Relaxed),
            unstable_read_retries: self.unstable_read_retries.load(Ordering::Relaxed),
            unstable_read_recoveries: self.unstable_read_recoveries.load(Ordering::Relaxed),
            unstable_read_exhaustions: self.unstable_read_exhaustions.load(Ordering::Relaxed),
            unstable_root_unavailable: self.unstable_root_unavailable.load(Ordering::Relaxed),
            unstable_dentry_decode: self.unstable_dentry_decode.load(Ordering::Relaxed),
            unstable_inode_decode: self.unstable_inode_decode.load(Ordering::Relaxed),
            unstable_snapshot_changed: self.unstable_snapshot_changed.load(Ordering::Relaxed),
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
            return Ok(DirectMetadataReadOutcome::Fallback(
                DirectMetadataFallbackReason::HintInvalid,
            ));
        }
        let names = match direct_path_names(path) {
            Some(names) if names.len() == hint.components.len() => names,
            _ => {
                return Ok(DirectMetadataReadOutcome::Fallback(
                    DirectMetadataFallbackReason::PathUnsupported,
                ))
            }
        };
        self.read_names_record(lane, &names, Some(hint))
            .and_then(|outcome| self.metadata_outcome(outcome))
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
            None => {
                return Ok(DirectMetadataReadOutcome::Fallback(
                    DirectMetadataFallbackReason::PathUnsupported,
                ))
            }
        };
        self.read_names_record(lane, &names, None)
            .and_then(|outcome| self.metadata_outcome(outcome))
    }

    pub fn read_cold_admitted(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        path: &str,
    ) -> io::Result<DirectMetadataReadOutcome> {
        let names = match direct_path_names(path) {
            Some(names) => names,
            None => {
                return Ok(DirectMetadataReadOutcome::Fallback(
                    DirectMetadataFallbackReason::PathUnsupported,
                ))
            }
        };
        self.read_names_record_retrying(admission, &names, None)
            .and_then(|outcome| self.metadata_outcome(outcome))
    }

    fn metadata_outcome(
        &self,
        outcome: DirectMetadataRecordOutcome,
    ) -> io::Result<DirectMetadataReadOutcome> {
        match outcome {
            DirectMetadataRecordOutcome::Hit { record, .. } => Ok(DirectMetadataReadOutcome::Hit(
                record
                    .metadata
                    .to_metadata(record.file_id, self.authority_id)?,
            )),
            DirectMetadataRecordOutcome::NotFound => Ok(DirectMetadataReadOutcome::NotFound),
            DirectMetadataRecordOutcome::Retry(reason) => Ok(DirectMetadataReadOutcome::Fallback(
                reason.fallback_reason(),
            )),
            DirectMetadataRecordOutcome::Fallback(reason) => {
                Ok(DirectMetadataReadOutcome::Fallback(reason))
            }
        }
    }

    /// Resolve an existing file and retain the lane admission as an OFD-wide
    /// read epoch. No request identity, SQE, or CQE is allocated on success.
    pub fn read_open_cold(
        &self,
        lane: &ClientLane,
        path: &str,
    ) -> io::Result<DirectFileOpenOutcome> {
        let admission = lane
            .enter_direct_metadata_read()
            .map_err(|_| invalid("cannot enter direct open read epoch"))?;
        let proof = match self.read_open_cold_admitted(&admission, path)? {
            DirectFileOpenProofOutcome::Hit(proof) => proof,
            DirectFileOpenProofOutcome::NotFound => {
                return Ok(DirectFileOpenOutcome::NotFound);
            }
            DirectFileOpenProofOutcome::Fallback => {
                return Ok(DirectFileOpenOutcome::Fallback);
            }
        };
        let epoch = admission
            .persist()
            .map_err(|_| invalid("cannot retain direct open epoch"))?;
        Ok(DirectFileOpenOutcome::Hit(DirectFileOpenView {
            metadata: proof.metadata,
            file_id: proof.file_id,
            server_epoch: proof.server_epoch,
            range_length: proof.range_length,
            layout_epoch: proof.layout_epoch,
            entries: proof.entries,
            epoch,
        }))
    }

    /// Resolve a complete file layout while the caller retains one short
    /// admission.  The final RootAnchor + ServingGate validation includes the
    /// layout loads, so a caller may publish a PROVISIONAL OFD pin and repeat
    /// this proof before dropping the admission.
    pub fn read_open_cold_admitted(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        path: &str,
    ) -> io::Result<DirectFileOpenProofOutcome> {
        let names = match direct_path_names(path) {
            Some(names) => names,
            None => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        let (record, proven_root) = match self
            .read_names_record_retrying(admission, &names, None)?
        {
            DirectMetadataRecordOutcome::Hit { record, root } => (record, root),
            DirectMetadataRecordOutcome::NotFound => {
                return Ok(DirectFileOpenProofOutcome::NotFound);
            }
            DirectMetadataRecordOutcome::Retry(_) | DirectMetadataRecordOutcome::Fallback(_) => {
                return Ok(DirectFileOpenProofOutcome::Fallback);
            }
        };

        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_before = match self.gate.current() {
            Ok(gate) if gate.state == ServingGateState::Serving => gate,
            _ => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_before = match load_root(&self.mapping, self.layout)? {
            Some(root) if root == proven_root => root,
            _ => return Ok(DirectFileOpenProofOutcome::Fallback),
        };

        let inode_offset = match inode_record_offset(self.layout, record.file_id.local_ino) {
            Ok(offset) => offset,
            Err(_) => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        self.inode_record_loads.fetch_add(1, Ordering::Relaxed);
        let current_record = match self
            .mapping
            .read(inode_offset, DIRECT_METADATA_INODE_BYTES as usize)
            .and_then(|bytes| DirectInodeRecord::decode_le(&bytes, inode_offset))
        {
            Ok(current) if current == record => current,
            _ => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        let (layout, layout_generation) =
            match self.load_file_layout(root_before, current_record)? {
                Some(layout) => layout,
                None => return Ok(DirectFileOpenProofOutcome::Fallback),
            };

        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_after = match load_root(&self.mapping, self.layout)? {
            Some(root) => root,
            None => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_after = match self.gate.current() {
            Ok(gate) => gate,
            Err(_) => return Ok(DirectFileOpenProofOutcome::Fallback),
        };
        if root_after != root_before
            || gate_after != gate_before
            || gate_after.state != ServingGateState::Serving
        {
            return Ok(DirectFileOpenProofOutcome::Fallback);
        }
        let metadata = current_record
            .metadata
            .to_metadata(current_record.file_id, self.authority_id)?;
        Ok(DirectFileOpenProofOutcome::Hit(DirectFileOpenProof {
            metadata,
            file_id: current_record.file_id,
            metadata_segment_generation: root_before.segment_generation,
            layout_generation,
            server_epoch: layout.server_epoch,
            range_length: layout.range_length,
            layout_epoch: layout.layout_epoch,
            entries: layout.entries,
        }))
    }

    fn load_file_layout(
        &self,
        metadata_root: DirectMetadataRootSnapshot,
        inode: DirectInodeRecord,
    ) -> io::Result<Option<(DirectFileLayoutSnapshot, u64)>> {
        let layout_offset = inode.layout_root;
        let layout_end = self
            .layout
            .metadata_layout_offset
            .checked_add(self.layout.metadata_layout_length)
            .ok_or_else(|| invalid("direct layout range overflows"))?;
        if layout_offset < self.layout.metadata_layout_offset
            || !layout_offset.is_multiple_of(DIRECT_FILE_LAYOUT_ROOT_BYTES)
            || layout_offset
                .checked_add(DIRECT_FILE_LAYOUT_ROOT_BYTES)
                .filter(|end| *end <= layout_end)
                .is_none()
        {
            return Ok(None);
        }
        let root = match self
            .mapping
            .read(layout_offset, DIRECT_FILE_LAYOUT_ROOT_BYTES as usize)
            .and_then(|bytes| DirectFileLayoutRoot::decode_le(&bytes))
        {
            Ok(root)
                if (root.file_id == inode.file_id
                    || (root.entry_count == 0
                        && root.range_length == 0
                        && inode.metadata.size == 0))
                    && root.segment_generation == metadata_root.segment_generation
                    && root.layout_generation <= metadata_root.publication_sequence =>
            {
                root
            }
            _ => return Ok(None),
        };
        let entry_bytes = u64::from(root.entry_count)
            .checked_mul(DIRECT_FILE_LAYOUT_ENTRY_BYTES)
            .ok_or_else(|| invalid("direct layout entries overflow"))?;
        if root.entry_count != 0
            && (root.entries_offset != layout_offset + DIRECT_FILE_LAYOUT_ROOT_BYTES
                || root
                    .entries_offset
                    .checked_add(entry_bytes)
                    .filter(|end| *end <= layout_end)
                    .is_none())
        {
            return Ok(None);
        }
        let mut entries = Vec::with_capacity(root.entry_count as usize);
        for index in 0..root.entry_count {
            let offset = root
                .entries_offset
                .checked_add(u64::from(index) * DIRECT_FILE_LAYOUT_ENTRY_BYTES)
                .ok_or_else(|| invalid("direct layout entry offset overflows"))?;
            let entry = match self
                .mapping
                .read(offset, DIRECT_FILE_LAYOUT_ENTRY_BYTES as usize)
                .and_then(|bytes| DirectFileLayoutEntry::decode_le(&bytes))
            {
                Ok(entry)
                    if entry.segment_generation == root.segment_generation
                        && entry.layout_generation == root.layout_generation
                        && entry.file_id == root.file_id
                        && entry.entry_index == index
                        && entry.entry_count == root.entry_count
                        && entry.entry.range.length == root.range_length =>
                {
                    entry
                }
                _ => return Ok(None),
            };
            entries.push(entry.entry);
        }
        Ok(Some((
            DirectFileLayoutSnapshot {
                file_id: root.file_id,
                server_epoch: root.server_epoch,
                layout_epoch: root.layout_epoch,
                range_length: root.range_length,
                entries,
            },
            root.layout_generation,
        )))
    }

    fn read_names_record(
        &self,
        lane: &ClientLane,
        names: &[&[u8]],
        hint: Option<&DirectMetadataHint>,
    ) -> io::Result<DirectMetadataRecordOutcome> {
        let admission = match lane.enter_direct_metadata_read() {
            Ok(admission) => admission,
            Err(_) => {
                return Ok(DirectMetadataRecordOutcome::Fallback(
                    DirectMetadataFallbackReason::AdmissionRejected,
                ))
            }
        };
        self.read_names_record_retrying(&admission, names, hint)
    }

    fn read_names_record_retrying(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        names: &[&[u8]],
        hint: Option<&DirectMetadataHint>,
    ) -> io::Result<DirectMetadataRecordOutcome> {
        let result = retry_metadata_read(
            || self.read_names_record_once(admission, names, hint),
            |reason| {
                self.unstable_read_retries.fetch_add(1, Ordering::Relaxed);
                let counter = match reason {
                    DirectMetadataRetryReason::RootUnavailable => &self.unstable_root_unavailable,
                    DirectMetadataRetryReason::DentryDecode => &self.unstable_dentry_decode,
                    DirectMetadataRetryReason::InodeDecode => &self.unstable_inode_decode,
                    DirectMetadataRetryReason::SnapshotChanged => &self.unstable_snapshot_changed,
                };
                counter.fetch_add(1, Ordering::Relaxed);
            },
        )?;
        if result.exhausted {
            self.unstable_read_exhaustions
                .fetch_add(1, Ordering::Relaxed);
        } else if result.retried {
            self.unstable_read_recoveries
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(result.outcome)
    }

    fn read_names_record_once(
        &self,
        admission: &crate::serving_transport::lane::DirectMetadataReadAdmission<'_>,
        names: &[&[u8]],
        hint: Option<&DirectMetadataHint>,
    ) -> io::Result<DirectMetadataRecordOutcome> {
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_before = match self.gate.current() {
            Ok(gate) if gate.state == ServingGateState::Serving => gate,
            _ => {
                return Ok(DirectMetadataRecordOutcome::Fallback(
                    DirectMetadataFallbackReason::GateUnavailable,
                ))
            }
        };
        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_before = match load_root(&self.mapping, self.layout)? {
            Some(root)
                if root.state == DirectMetadataRootState::Ready
                    && root.namespace_fingerprint.is_none()
                    && root.authority_id == self.authority_id
                    && root.format_generation == self.format_generation
                    && root.layout_digest == self.layout.layout_digest()
                    && hint.map_or(true, |hint| {
                        root.segment_generation == hint.segment_generation
                    }) =>
            {
                root
            }
            None => {
                return Ok(DirectMetadataRecordOutcome::Retry(
                    DirectMetadataRetryReason::RootUnavailable,
                ));
            }
            Some(_) => {
                return Ok(DirectMetadataRecordOutcome::Fallback(
                    DirectMetadataFallbackReason::RootUnavailableOrIncompatible,
                ))
            }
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
                        return Ok(DirectMetadataRecordOutcome::Fallback(
                            DirectMetadataFallbackReason::HintDentryOutOfRange,
                        ));
                    }
                    self.dentry_cell_loads.fetch_add(1, Ordering::Relaxed);
                    let bytes = self
                        .mapping
                        .read(reference.offset, DIRECT_METADATA_DENTRY_BYTES as usize)?;
                    match DirectDentryCell::decode_le(&bytes) {
                        Ok(cell)
                            if cell.segment_generation == root_before.segment_generation
                                && cell.cell_generation > root_before.publication_sequence =>
                        {
                            return Ok(DirectMetadataRecordOutcome::Retry(
                                DirectMetadataRetryReason::SnapshotChanged,
                            ));
                        }
                        Ok(cell)
                            if cell.segment_generation == root_before.segment_generation
                                && cell.parent == current
                                && cell.key_digest == expected_digest =>
                        {
                            cell
                        }
                        _ => {
                            return Ok(DirectMetadataRecordOutcome::Fallback(
                                DirectMetadataFallbackReason::DentryInvalid,
                            ))
                        }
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
                            Err(_) => {
                                return Ok(DirectMetadataRecordOutcome::Retry(
                                    DirectMetadataRetryReason::DentryDecode,
                                ));
                            }
                        };
                        if cell.segment_generation != root_before.segment_generation {
                            // The current segment's writer also treats this
                            // slot as free. A complete pre-SERVING rebuild
                            // therefore cannot have placed a live key later
                            // in this probe chain.
                            empty = true;
                            break;
                        }
                        if cell.cell_generation > root_before.publication_sequence {
                            return Ok(DirectMetadataRecordOutcome::Retry(
                                DirectMetadataRetryReason::SnapshotChanged,
                            ));
                        }
                        if cell.parent == current && cell.key_digest == expected_digest {
                            found = Some(cell);
                            break;
                        }
                    }
                    if empty {
                        preliminary = Some(DirectMetadataRecordOutcome::NotFound);
                        break;
                    }
                    match found {
                        Some(cell) => cell,
                        None => {
                            return Ok(DirectMetadataRecordOutcome::Fallback(
                                DirectMetadataFallbackReason::ProbeExhausted,
                            ))
                        }
                    }
                }
            };
            match cell.state {
                DirectDentryState::Tombstone => {
                    preliminary = Some(DirectMetadataRecordOutcome::NotFound);
                    break;
                }
                DirectDentryState::Fallback => {
                    return Ok(DirectMetadataRecordOutcome::Fallback(
                        DirectMetadataFallbackReason::DentryMarkedFallback,
                    ))
                }
                DirectDentryState::Present => {}
            }
            if cell.child.home_authority != self.authority_id || cell.child.validate().is_err() {
                return Ok(DirectMetadataRecordOutcome::Fallback(
                    DirectMetadataFallbackReason::ChildInvalid,
                ));
            }
            current = cell.child;
        }

        if preliminary.is_none() {
            self.inode_record_loads.fetch_add(1, Ordering::Relaxed);
            let inode_offset = match inode_record_offset(self.layout, current.local_ino) {
                Ok(offset) => offset,
                Err(_) => {
                    return Ok(DirectMetadataRecordOutcome::Fallback(
                        DirectMetadataFallbackReason::InodeInvalid,
                    ))
                }
            };
            let bytes = self
                .mapping
                .read(inode_offset, DIRECT_METADATA_INODE_BYTES as usize)?;
            let record = match DirectInodeRecord::decode_le(&bytes, inode_offset) {
                Ok(record)
                    if record.file_id == current
                        && record.version <= root_before.publication_sequence =>
                {
                    record
                }
                _ => {
                    return Ok(DirectMetadataRecordOutcome::Retry(
                        DirectMetadataRetryReason::InodeDecode,
                    ));
                }
            };
            preliminary = Some(DirectMetadataRecordOutcome::Hit {
                record,
                root: root_before,
            });
        }

        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root_after = match load_root(&self.mapping, self.layout)? {
            Some(root) => root,
            None => {
                return Ok(DirectMetadataRecordOutcome::Retry(
                    DirectMetadataRetryReason::RootUnavailable,
                ));
            }
        };
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate_after = match self.gate.current() {
            Ok(gate) => gate,
            Err(_) => {
                return Ok(DirectMetadataRecordOutcome::Retry(
                    DirectMetadataRetryReason::SnapshotChanged,
                ));
            }
        };
        if root_before != root_after
            || gate_before != gate_after
            || gate_after.state != ServingGateState::Serving
        {
            return Ok(DirectMetadataRecordOutcome::Retry(
                DirectMetadataRetryReason::SnapshotChanged,
            ));
        }
        Ok(preliminary.unwrap_or(DirectMetadataRecordOutcome::Fallback(
            DirectMetadataFallbackReason::PathUnsupported,
        )))
    }
}

fn load_root(
    mapping: &FabricRegionMapping,
    layout: ServingRegionLayout,
) -> io::Result<Option<DirectMetadataRootSnapshot>> {
    let sequence = mapping.load_u64(
        layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
        Ordering::Acquire,
    )?;
    if sequence < 2 {
        return Ok(None);
    }
    let bytes = mapping.read(
        layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
        DIRECT_METADATA_ROOT_BYTES,
    )?;
    let bytes = if u32::from_le_bytes(bytes[8..12].try_into().unwrap()) == NAMESPACE_ROOT_VERSION {
        mapping.read(
            layout.metadata_anchor_offset + ROOT_PAYLOAD_RELATIVE,
            DIRECT_NAMESPACE_ROOT_BYTES,
        )?
    } else {
        bytes
    };
    let Some(mut root) = DirectMetadataRootSnapshot::decode_le(&bytes)
        .ok()
        .filter(|root| {
            root.publication_sequence <= (sequence & !1)
                && root.state == DirectMetadataRootState::Ready
        })
    else {
        return Ok(None);
    };
    // The descriptor was release-published once at initialization and is never
    // overwritten in this serving incarnation. Reader admission protects that
    // incarnation. The caller still validates record versions and its final
    // publication cut/gate; removing the odd window does not admit future data.
    root.publication_sequence = sequence & !1;
    if sequence & 1 != 0 {
        root.state = DirectMetadataRootState::Disabled;
    }
    Ok(Some(root))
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

struct PlannedDirectFileLayout {
    root_offset: u64,
    next_offset: u64,
    writes: Vec<(u64, Vec<u8>)>,
}

#[allow(clippy::too_many_arguments)]
fn plan_direct_file_layout_publication(
    geometry: ServingRegionLayout,
    segment_generation: u64,
    layout_generation: u64,
    next_layout_offset: &mut u64,
    snapshot: &DirectFileLayoutSnapshot,
    existing_empty_roots: &HashMap<(u64, u64), u64>,
    planned_empty_roots: &mut HashMap<(u64, u64), u64>,
    writes: &mut Vec<(u64, Vec<u8>)>,
) -> io::Result<u64> {
    let empty_key = snapshot
        .entries
        .is_empty()
        .then_some((snapshot.server_epoch, snapshot.layout_epoch));
    if let Some(key) = empty_key {
        if let Some(offset) = planned_empty_roots
            .get(&key)
            .or_else(|| existing_empty_roots.get(&key))
        {
            return Ok(*offset);
        }
    }
    let planned = plan_direct_file_layout(
        geometry,
        segment_generation,
        layout_generation,
        *next_layout_offset,
        snapshot,
    )?;
    *next_layout_offset = planned.next_offset;
    writes.extend(planned.writes);
    if let Some(key) = empty_key {
        planned_empty_roots.insert(key, planned.root_offset);
    }
    Ok(planned.root_offset)
}

fn plan_direct_file_layout(
    geometry: ServingRegionLayout,
    segment_generation: u64,
    layout_generation: u64,
    root_offset: u64,
    snapshot: &DirectFileLayoutSnapshot,
) -> io::Result<PlannedDirectFileLayout> {
    snapshot
        .file_id
        .validate()
        .map_err(|_| invalid("invalid direct layout snapshot FileId"))?;
    if snapshot.server_epoch == 0
        || snapshot.layout_epoch == 0
        || snapshot.entries.len() > DIRECT_FILE_LAYOUT_MAX_RANGES
        || ((snapshot.entries.is_empty()) != (snapshot.range_length == 0))
        || !root_offset.is_multiple_of(DIRECT_FILE_LAYOUT_ROOT_BYTES)
    {
        return Err(invalid("invalid direct layout snapshot"));
    }
    let entry_count = u32::try_from(snapshot.entries.len())
        .map_err(|_| invalid("direct layout entry count overflows"))?;
    let entries_offset = if entry_count == 0 {
        0
    } else {
        root_offset
            .checked_add(DIRECT_FILE_LAYOUT_ROOT_BYTES)
            .ok_or_else(|| invalid("direct layout entries offset overflows"))?
    };
    let next_offset = root_offset
        .checked_add(DIRECT_FILE_LAYOUT_ROOT_BYTES)
        .and_then(|offset| {
            offset.checked_add(u64::from(entry_count) * DIRECT_FILE_LAYOUT_ENTRY_BYTES)
        })
        .ok_or_else(|| invalid("direct layout allocation overflows"))?;
    let layout_end = geometry
        .metadata_layout_offset
        .checked_add(geometry.metadata_layout_length)
        .ok_or_else(|| invalid("direct layout range overflows"))?;
    if root_offset < geometry.metadata_layout_offset || next_offset > layout_end {
        return Err(invalid("direct layout segment capacity exhausted"));
    }

    let root = DirectFileLayoutRoot {
        segment_generation,
        layout_generation,
        file_id: snapshot.file_id,
        server_epoch: snapshot.server_epoch,
        layout_epoch: snapshot.layout_epoch,
        range_length: snapshot.range_length,
        entry_count,
        entries_offset,
    };
    let mut writes = Vec::with_capacity(snapshot.entries.len() + 1);
    for (index, entry) in snapshot.entries.iter().copied().enumerate() {
        if entry.range.length != snapshot.range_length
            || index != 0 && snapshot.entries[index - 1].range.start >= entry.range.start
        {
            return Err(invalid("direct layout entries are not canonical"));
        }
        let offset = entries_offset
            .checked_add(index as u64 * DIRECT_FILE_LAYOUT_ENTRY_BYTES)
            .ok_or_else(|| invalid("direct layout entry offset overflows"))?;
        let record = DirectFileLayoutEntry {
            segment_generation,
            layout_generation,
            file_id: snapshot.file_id,
            entry_index: index as u32,
            entry_count,
            entry,
        };
        writes.push((offset, record.encode_le()?.to_vec()));
    }
    // The root is written after every entry but before the inode pointer that
    // makes it reachable under the final RootAnchor publication.
    writes.push((root_offset, root.encode_le()?.to_vec()));
    Ok(PlannedDirectFileLayout {
        root_offset,
        next_offset,
        writes,
    })
}

fn validate_direct_metadata_geometry(layout: ServingRegionLayout) -> io::Result<()> {
    let segment_end = layout
        .metadata_segment_offset
        .checked_add(layout.metadata_segment_length)
        .ok_or_else(|| invalid("direct metadata segment overflows"))?;
    if layout.metadata_anchor_offset != layout.metadata_segment_offset
        || layout.metadata_anchor_length
            < ROOT_PAYLOAD_RELATIVE + DIRECT_NAMESPACE_ROOT_BYTES as u64
        || layout.direct_directory_catalog_offset
            != layout.metadata_anchor_offset + layout.metadata_anchor_length
        || layout.direct_directory_catalog_length == 0
        || layout.direct_mutation_arena_offset
            != layout.direct_directory_catalog_offset + layout.direct_directory_catalog_length
        || layout.direct_mutation_arena_length == 0
        || layout.direct_durable_cursor_offset
            != layout.direct_mutation_arena_offset + layout.direct_mutation_arena_length
        || layout.direct_durable_cursor_length == 0
        || layout.direct_write_ring_offset
            != layout.direct_durable_cursor_offset + layout.direct_durable_cursor_length
        || layout.direct_write_ring_length == 0
        || layout.metadata_dentry_offset
            != layout.direct_write_ring_offset + layout.direct_write_ring_length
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
        || layout.metadata_layout_offset
            != layout.metadata_inode_offset + layout.metadata_inode_length
        || layout.metadata_layout_length == 0
        || !layout
            .metadata_layout_length
            .is_multiple_of(DIRECT_FILE_LAYOUT_ENTRY_BYTES)
        || layout.metadata_layout_offset + layout.metadata_layout_length != segment_end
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

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

struct StableMetadataRead {
    outcome: DirectMetadataRecordOutcome,
    retried: bool,
    exhausted: bool,
}

// Keep the production retry bound independent of scheduler timing. Separating
// the attempt makes recovery and exhaustion testable without racing a thread.
fn retry_metadata_read(
    mut read_once: impl FnMut() -> io::Result<DirectMetadataRecordOutcome>,
    mut on_retry: impl FnMut(DirectMetadataRetryReason),
) -> io::Result<StableMetadataRead> {
    let mut retried = false;
    let mut last_reason = DirectMetadataRetryReason::SnapshotChanged;
    for attempt in 0..MAX_STABLE_READ_ATTEMPTS {
        match read_once()? {
            DirectMetadataRecordOutcome::Retry(reason) => {
                retried = true;
                last_reason = reason;
                on_retry(reason);
                if attempt + 1 != MAX_STABLE_READ_ATTEMPTS {
                    std::thread::yield_now();
                }
            }
            outcome => {
                return Ok(StableMetadataRead {
                    outcome,
                    retried,
                    exhausted: false,
                })
            }
        }
    }
    Ok(StableMetadataRead {
        outcome: DirectMetadataRecordOutcome::Fallback(last_reason.fallback_reason()),
        retried,
        exhausted: true,
    })
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn stable_metadata_retry_recovers_within_the_same_call() {
        let mut attempts = 0;
        let mut retries = 0;
        let result = retry_metadata_read(
            || {
                attempts += 1;
                Ok(if attempts == 1 {
                    DirectMetadataRecordOutcome::Retry(DirectMetadataRetryReason::RootUnavailable)
                } else {
                    DirectMetadataRecordOutcome::NotFound
                })
            },
            |_| retries += 1,
        )
        .unwrap();
        assert!(matches!(
            result.outcome,
            DirectMetadataRecordOutcome::NotFound
        ));
        assert!(result.retried);
        assert!(!result.exhausted);
        assert_eq!((attempts, retries), (2, 1));
    }

    #[test]
    fn stable_metadata_retry_stops_at_the_bound_and_keeps_the_last_reason() {
        let mut attempts = 0;
        let result = retry_metadata_read(
            || {
                attempts += 1;
                Ok(DirectMetadataRecordOutcome::Retry(
                    DirectMetadataRetryReason::InodeDecode,
                ))
            },
            |_| {},
        )
        .unwrap();
        assert_eq!(attempts, MAX_STABLE_READ_ATTEMPTS);
        assert!(result.exhausted && result.retried);
        assert!(matches!(
            result.outcome,
            DirectMetadataRecordOutcome::Fallback(DirectMetadataFallbackReason::InodeInvalid)
        ));
    }
}
