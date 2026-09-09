//! Fixed ABI for authority-to-authority serving control.
//!
//! These values describe durable identities and CXL-resident runtime markers;
//! they do not grant takeover authority.  In particular, a serving incarnation
//! records the producer of a durable receipt but is not part of the durable log
//! stream or marker-reference identity.

use std::convert::TryInto;

use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::cred::Cred;
use crate::fabric::fabric_checksum;
use crate::metadata::metadata::Metadata;
use crate::serving_transport::layout::{REQUEST_CELL_BYTES, RESPONSE_CELL_BYTES};

pub const INTERNAL_CODEC_VERSION: u16 = 12;
pub const MAX_DENTRY_NAME_BYTES: usize = 255;
pub const TXN_MARKER_BYTES: u64 = 128;

pub mod opcode {
    pub const PREPARE: u16 = 1;
    pub const COMMIT: u16 = 2;
    pub const ABORT: u16 = 3;
    // 4, 6 and 7 are retired post-COMMIT RPC publication opcodes. Never
    // reuse them: markers are direct CXL references and namespace visibility
    // is conditional publication.
    pub const READ_NAMESPACE: u16 = 5;
    pub const READ_INODE: u16 = 8;
    pub const DIRECTORY_INSTALL: u16 = 9;
    pub const DIRECTORY_PREPARE: u16 = 10;
    pub const DIRECTORY_APPLY: u16 = 11;
    pub const DIRECTORY_ABORT: u16 = 12;
    pub const DIRECTORY_RESOLVE: u16 = 13;
    pub const DIRECTORY_REMOVE: u16 = 14;
    pub const FILE_PREPARE: u16 = 15;
    pub const FILE_APPLY: u16 = 16;
    pub const FILE_ABORT: u16 = 17;
    pub const FILE_MUTATE: u16 = 18;
    pub const RENAME_PREPARE: u16 = 19;
    pub const RENAME_APPLY: u16 = 20;
    pub const RENAME_ABORT: u16 = 21;
    pub const RENAME_TARGET: u16 = 22;
    pub const RENAME_INODE: u16 = 23;
    pub const RENAME_MUTATE: u16 = 24;
    pub const MOVE_PREPARE: u16 = 25;
    pub const MOVE_APPLY: u16 = 26;
    pub const MOVE_ABORT: u16 = 27;
    pub const MOVE_DRAFT_ABORT: u16 = 28;
    pub const MOVE_SETTLE: u16 = 29;
    pub const MOVE_RELEASE: u16 = 30;
    pub const MOVE_WARM: u16 = 31;
    pub const MOVE_INODE: u16 = 32;
    pub const MOVE_TARGET: u16 = 33;
    pub const MOVE_MUTATE: u16 = 34;
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct FileId {
    pub home_authority: u32,
    pub home_generation: u32,
    pub local_ino: u64,
}

impl FileId {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        if self.home_generation == 0 || self.local_ino == 0 {
            return Err(InternalCodecError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct DentryKey {
    pub parent: FileId,
    pub name_digest: u64,
    #[serde(with = "serde_bytes")]
    pub name: Vec<u8>,
}

impl DentryKey {
    pub fn new(parent: FileId, name: &[u8]) -> Result<Self, InternalCodecError> {
        let result = Self {
            parent,
            name_digest: dentry_name_digest(parent, name),
            name: name.to_vec(),
        };
        result.validate()?;
        Ok(result)
    }

    pub fn validate(&self) -> Result<(), InternalCodecError> {
        self.parent.validate()?;
        if self.name.is_empty()
            || self.name.len() > MAX_DENTRY_NAME_BYTES
            || self.name.contains(&b'/')
            || self.name.contains(&0)
        {
            return Err(InternalCodecError::InvalidDentry);
        }
        if self.name_digest != dentry_name_digest(self.parent, &self.name) {
            return Err(InternalCodecError::InvalidDentry);
        }
        Ok(())
    }
}

fn dentry_name_digest(parent: FileId, name: &[u8]) -> u64 {
    let mut digest = Sha256::new();
    digest.update(b"LegoFS DentryKey v1\0");
    digest.update(parent.home_authority.to_le_bytes());
    digest.update(parent.home_generation.to_le_bytes());
    digest.update(parent.local_ino.to_le_bytes());
    digest.update((name.len() as u64).to_le_bytes());
    digest.update(name);
    u64::from_le_bytes(digest.finalize()[..8].try_into().unwrap())
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum NamespaceMutationKind {
    Rename,
    Hardlink,
    Unlink,
}

/// Durable, path-independent identity of a namespace transaction.
///
/// Full paths are routing input only.  Recovery binds the basename to the
/// complete parent `FileId`, so moving a parent or compacting metadata does not
/// invalidate the intent.  Inode state is referenced by `FileId` rather than
/// copied into every participant journal.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceMutationIntent {
    pub kind: NamespaceMutationKind,
    pub source: DentryKey,
    pub destination: Option<DentryKey>,
    pub source_file: FileId,
    pub destination_file: Option<FileId>,
    pub rename_flags: u32,
}

/// One dentry after-image prepared by exactly one namespace authority.
///
/// The complete parent `FileId` plus basename is both the durable semantic
/// identity and the recovery locator.  A participant resolves its current
/// local path from that identity, so parent rename and path length do not bloat
/// or invalidate the transaction journal.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DentryPublication {
    pub dentry: DentryKey,
    pub before_file: Option<FileId>,
    pub after_file: Option<FileId>,
    pub after_metadata: Option<Metadata>,
}

/// An inode-home after-image.  It is separate from dentry publication because
/// rename/hardlink may place the name and inode on different authorities.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct InodePublication {
    pub file: FileId,
    pub before_nlink: u32,
    pub after_nlink: u32,
}

/// Participant-local namespace state made durable before the coordinator may
/// publish COMMIT.  Every participant keeps the same path-independent intent,
/// while this record contains only the local materialization after-images.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceParticipantPublication {
    pub participant_authority: u32,
    pub dentries: Vec<DentryPublication>,
    pub inodes: Vec<InodePublication>,
}

impl NamespaceParticipantPublication {
    pub fn validate(&self, intent: &NamespaceMutationIntent) -> Result<(), InternalCodecError> {
        intent.validate()?;
        if self.dentries.len() > 2 || self.inodes.len() > 1 {
            return Err(InternalCodecError::InvalidIntent);
        }
        for publication in &self.dentries {
            publication.dentry.validate()?;
            if publication.before_file.is_none() && publication.after_file.is_none() {
                return Err(InternalCodecError::InvalidIntent);
            }
            if let Some(file) = publication.before_file {
                file.validate()?;
            }
            if let Some(file) = publication.after_file {
                file.validate()?;
                let metadata = publication
                    .after_metadata
                    .as_ref()
                    .ok_or(InternalCodecError::InvalidIntent)?;
                if metadata.ino != file.local_ino
                    || !metadata.has_complete_remote_home()
                    || match metadata.home_authority {
                        Some(authority) => {
                            authority != file.home_authority
                                || metadata.home_generation != file.home_generation
                        }
                        None => {
                            self.participant_authority != file.home_authority
                                || metadata.home_generation != 0
                        }
                    }
                {
                    return Err(InternalCodecError::InvalidIntent);
                }
            } else if publication.after_metadata.is_some() {
                return Err(InternalCodecError::InvalidIntent);
            }

            let is_source = publication.dentry == intent.source;
            let is_destination = intent.destination.as_ref() == Some(&publication.dentry);
            if !is_source && !is_destination {
                return Err(InternalCodecError::InvalidIntent);
            }
            match intent.kind {
                NamespaceMutationKind::Hardlink => {
                    let valid_source = is_source
                        && publication.before_file == Some(intent.source_file)
                        && publication.after_file == Some(intent.source_file);
                    let valid_destination = is_destination
                        && publication.before_file.is_none()
                        && publication.after_file == Some(intent.source_file);
                    if !valid_source && !valid_destination {
                        return Err(InternalCodecError::InvalidIntent);
                    }
                }
                NamespaceMutationKind::Rename => {
                    let expected_before = if is_source {
                        Some(intent.source_file)
                    } else {
                        intent.destination_file
                    };
                    let expected_after = if intent.rename_flags & 2 != 0 && is_source {
                        intent.destination_file
                    } else if is_source {
                        None
                    } else {
                        Some(intent.source_file)
                    };
                    if publication.before_file != expected_before
                        || publication.after_file != expected_after
                    {
                        return Err(InternalCodecError::InvalidIntent);
                    }
                }
                NamespaceMutationKind::Unlink => {
                    if !is_source
                        || publication.before_file != Some(intent.source_file)
                        || publication.after_file.is_some()
                    {
                        return Err(InternalCodecError::InvalidIntent);
                    }
                }
            }
        }
        for publication in &self.inodes {
            publication.file.validate()?;
            let valid_delta = match intent.kind {
                NamespaceMutationKind::Hardlink => {
                    publication.before_nlink != u32::MAX
                        && publication.after_nlink == publication.before_nlink + 1
                }
                NamespaceMutationKind::Unlink => {
                    publication.before_nlink != 0
                        && publication.after_nlink + 1 == publication.before_nlink
                }
                NamespaceMutationKind::Rename => false,
            };
            if publication.file != intent.source_file
                || self.participant_authority != publication.file.home_authority
                || !valid_delta
            {
                return Err(InternalCodecError::InvalidIntent);
            }
        }
        Ok(())
    }

    pub fn digest(&self, intent: &NamespaceMutationIntent) -> Result<[u8; 32], InternalCodecError> {
        self.validate(intent)?;
        let encoded = codec()
            .serialize(self)
            .map_err(|_| InternalCodecError::Malformed)?;
        let mut digest = Sha256::new();
        digest.update(b"LegoFS NamespaceParticipantPublication v1\0");
        digest.update(intent.digest()?);
        digest.update((encoded.len() as u64).to_le_bytes());
        digest.update(encoded);
        Ok(digest.finalize().into())
    }
}

impl NamespaceMutationIntent {
    pub fn validate(&self) -> Result<(), InternalCodecError> {
        const RENAME_NOREPLACE: u32 = 1;
        const RENAME_EXCHANGE: u32 = 2;

        self.source.validate()?;
        if let Some(destination) = &self.destination {
            destination.validate()?;
        }
        self.source_file.validate()?;
        if let Some(destination) = self.destination_file {
            destination.validate()?;
        }
        if self.destination.as_ref() == Some(&self.source) {
            return Err(InternalCodecError::InvalidIntent);
        }
        match self.kind {
            NamespaceMutationKind::Hardlink => {
                if self.rename_flags != 0
                    || self.destination.is_none()
                    || self.destination_file.is_some()
                {
                    return Err(InternalCodecError::InvalidIntent);
                }
            }
            NamespaceMutationKind::Rename => {
                if self.destination.is_none()
                    || self.rename_flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0
                    || self.rename_flags == (RENAME_NOREPLACE | RENAME_EXCHANGE)
                    || self.rename_flags & RENAME_NOREPLACE != 0 && self.destination_file.is_some()
                    || self.rename_flags & RENAME_EXCHANGE != 0 && self.destination_file.is_none()
                {
                    return Err(InternalCodecError::InvalidIntent);
                }
            }
            NamespaceMutationKind::Unlink => {
                if self.destination.is_some()
                    || self.destination_file.is_some()
                    || self.rename_flags != 0
                {
                    return Err(InternalCodecError::InvalidIntent);
                }
            }
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<[u8; 32], InternalCodecError> {
        self.validate()?;
        let mut digest = Sha256::new();
        digest.update(b"LegoFS NamespaceMutationIntent v1\0");
        digest.update([match self.kind {
            NamespaceMutationKind::Rename => 1,
            NamespaceMutationKind::Hardlink => 2,
            NamespaceMutationKind::Unlink => 3,
        }]);
        digest.update(self.rename_flags.to_le_bytes());
        update_dentry_digest(&mut digest, &self.source);
        match &self.destination {
            Some(destination) => {
                digest.update([1]);
                update_dentry_digest(&mut digest, destination);
            }
            None => digest.update([0]),
        }
        update_file_id_digest(&mut digest, self.source_file);
        match self.destination_file {
            Some(file) => {
                digest.update([1]);
                update_file_id_digest(&mut digest, file);
            }
            None => digest.update([0]),
        }
        Ok(digest.finalize().into())
    }
}

fn update_file_id_digest(digest: &mut Sha256, file: FileId) {
    digest.update(file.home_authority.to_le_bytes());
    digest.update(file.home_generation.to_le_bytes());
    digest.update(file.local_ino.to_le_bytes());
}

fn update_dentry_digest(digest: &mut Sha256, dentry: &DentryKey) {
    update_file_id_digest(digest, dentry.parent);
    digest.update(dentry.name_digest.to_le_bytes());
    digest.update((dentry.name.len() as u64).to_le_bytes());
    digest.update(&dentry.name);
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct TxId {
    pub coordinator_authority: u32,
    pub coordinator_generation: u32,
    pub sequence: u64,
}

impl TxId {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        if self.coordinator_generation == 0 || self.sequence == 0 {
            return Err(InternalCodecError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct DurableStreamRef {
    pub authority: u32,
    pub format_generation: u32,
    pub log_stream_generation: u64,
    pub durable_seq: u64,
}

impl DurableStreamRef {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        if self.format_generation == 0 || self.log_stream_generation == 0 || self.durable_seq == 0 {
            return Err(InternalCodecError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct ParticipantPrepareReceipt {
    pub authority: u32,
    pub durable: DurableStreamRef,
    pub origin_serving_incarnation: u64,
    pub txid: TxId,
    pub digest: [u8; 32],
    /// Zero for a non-namespace transaction; otherwise binds the exact
    /// participant-local after-images that were durable at PREPARE.
    pub publication_digest: [u8; 32],
}

impl ParticipantPrepareReceipt {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        self.durable.validate()?;
        self.txid.validate()?;
        if self.authority != self.durable.authority
            || self.origin_serving_incarnation == 0
            || self.digest == [0; 32]
        {
            return Err(InternalCodecError::InvalidReceipt);
        }
        Ok(())
    }
}

/// Persistent reference to a runtime transaction marker.
///
/// `serving_incarnation` is deliberately absent.  A reader validates the
/// current ServingGate before and after loading the marker.  The reference is
/// resolved against a pre-published segment descriptor, so lookup never needs
/// an authority RPC.
#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct TxnRef {
    pub authority: u32,
    pub format_generation: u32,
    pub segment_generation: u64,
    pub marker_offset: u64,
    pub txid: TxId,
    pub digest: [u8; 32],
}

impl TxnRef {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        self.txid.validate()?;
        if self.format_generation == 0
            || self.segment_generation == 0
            || self.marker_offset % TXN_MARKER_BYTES != 0
            || self.digest == [0; 32]
        {
            return Err(InternalCodecError::InvalidMarkerRef);
        }
        Ok(())
    }

    pub fn resolve(self, segment: MarkerSegmentDescriptor) -> Result<u64, InternalCodecError> {
        self.validate()?;
        segment.validate()?;
        if self.authority != segment.authority
            || self.format_generation != segment.format_generation
            || self.segment_generation != segment.segment_generation
        {
            return Err(InternalCodecError::SegmentMismatch);
        }
        let end = self
            .marker_offset
            .checked_add(TXN_MARKER_BYTES)
            .ok_or(InternalCodecError::MarkerBounds)?;
        if end > segment.length {
            return Err(InternalCodecError::MarkerBounds);
        }
        segment
            .region_offset
            .checked_add(self.marker_offset)
            .ok_or(InternalCodecError::MarkerBounds)
    }
}

/// Immutable catalog entry used to resolve every `TxnRef` with arithmetic.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct MarkerSegmentDescriptor {
    pub authority: u32,
    pub format_generation: u32,
    pub segment_generation: u64,
    pub region_offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[repr(transparent)]
pub struct TxnMarkerState(u8);

impl TxnMarkerState {
    pub const PREPARED: Self = Self(1);
    pub const COMMITTED: Self = Self(2);
    pub const ABORTED: Self = Self(3);

    pub const fn is_valid(self) -> bool {
        matches!(self.0, 1..=3)
    }

    pub const fn abi_value(self) -> u8 {
        self.0
    }
}

/// Exactly one CXL cache-line pair. It is runtime visibility state; recovery
/// reconstructs it from durable transaction records.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct TxnMarker {
    pub state: TxnMarkerState,
    pub authority: u32,
    pub format_generation: u32,
    pub segment_generation: u64,
    pub txid: TxId,
    pub log_stream_generation: u64,
    pub durable_seq: u64,
    pub digest: [u8; 32],
    pub dependency_digest: [u8; 32],
}

impl TxnMarker {
    const MAGIC: u32 = 0x314d_5854; // "TXM1" in little endian.

    pub fn validate(self) -> Result<(), InternalCodecError> {
        self.txid.validate()?;
        if !self.state.is_valid()
            || self.format_generation == 0
            || self.segment_generation == 0
            || self.log_stream_generation == 0
            || self.durable_seq == 0
            || self.digest == [0; 32]
        {
            return Err(InternalCodecError::InvalidMarker);
        }
        Ok(())
    }

    pub fn encode_le(self) -> Result<[u8; TXN_MARKER_BYTES as usize], InternalCodecError> {
        self.validate()?;
        let mut output = [0u8; TXN_MARKER_BYTES as usize];
        output[0..4].copy_from_slice(&Self::MAGIC.to_le_bytes());
        output[4..6].copy_from_slice(&INTERNAL_CODEC_VERSION.to_le_bytes());
        output[6] = self.state.abi_value();
        output[8..12].copy_from_slice(&self.authority.to_le_bytes());
        output[12..16].copy_from_slice(&self.format_generation.to_le_bytes());
        output[16..24].copy_from_slice(&self.segment_generation.to_le_bytes());
        output[24..28].copy_from_slice(&self.txid.coordinator_authority.to_le_bytes());
        output[28..32].copy_from_slice(&self.txid.coordinator_generation.to_le_bytes());
        output[32..40].copy_from_slice(&self.txid.sequence.to_le_bytes());
        output[40..48].copy_from_slice(&self.log_stream_generation.to_le_bytes());
        output[48..56].copy_from_slice(&self.durable_seq.to_le_bytes());
        output[56..88].copy_from_slice(&self.digest);
        output[88..120].copy_from_slice(&self.dependency_digest);
        let checksum = fabric_checksum(&output[..120]);
        output[120..128].copy_from_slice(&checksum.to_le_bytes());
        Ok(output)
    }

    pub fn decode_le(input: &[u8; TXN_MARKER_BYTES as usize]) -> Result<Self, InternalCodecError> {
        if u32::from_le_bytes(input[0..4].try_into().unwrap()) != Self::MAGIC
            || u16::from_le_bytes(input[4..6].try_into().unwrap()) != INTERNAL_CODEC_VERSION
            || input[7] != 0
            || u64::from_le_bytes(input[120..128].try_into().unwrap())
                != fabric_checksum(&input[..120])
        {
            return Err(InternalCodecError::Malformed);
        }
        let marker = Self {
            state: TxnMarkerState(input[6]),
            authority: u32::from_le_bytes(input[8..12].try_into().unwrap()),
            format_generation: u32::from_le_bytes(input[12..16].try_into().unwrap()),
            segment_generation: u64::from_le_bytes(input[16..24].try_into().unwrap()),
            txid: TxId {
                coordinator_authority: u32::from_le_bytes(input[24..28].try_into().unwrap()),
                coordinator_generation: u32::from_le_bytes(input[28..32].try_into().unwrap()),
                sequence: u64::from_le_bytes(input[32..40].try_into().unwrap()),
            },
            log_stream_generation: u64::from_le_bytes(input[40..48].try_into().unwrap()),
            durable_seq: u64::from_le_bytes(input[48..56].try_into().unwrap()),
            digest: input[56..88].try_into().unwrap(),
            dependency_digest: input[88..120].try_into().unwrap(),
        };
        marker.validate()?;
        Ok(marker)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum AuthorityInternalOp {
    Prepare {
        txid: TxId,
        participant_authority: u32,
        participants: Vec<u32>,
        origin_serving_incarnation: u64,
        mutation_digest: [u8; 32],
        namespace_intent: Option<NamespaceMutationIntent>,
        coordinator_marker: Option<TxnRef>,
        namespace_publication: Option<NamespaceParticipantPublication>,
        cred: Option<Cred>,
    },
    Commit {
        txid: TxId,
        mutation_digest: [u8; 32],
        dependencies: Vec<ParticipantPrepareReceipt>,
    },
    Abort {
        txid: TxId,
        mutation_digest: [u8; 32],
    },
    ReadNamespace {
        path: String,
    },
    ReadInode {
        file: FileId,
    },
    DirectoryInstall {
        view: crate::namespace::DirectoryView,
    },
    DirectoryPrepare {
        intent: crate::namespace::DirectoryBarrierIntent,
    },
    DirectoryApply {
        transaction: TxId,
        decision: DurableStreamRef,
    },
    DirectoryAbort {
        intent: crate::namespace::DirectoryBarrierIntent,
        decision: DurableStreamRef,
    },
    DirectoryResolve {
        file: FileId,
    },
    DirectoryRemove {
        file: FileId,
        removal: crate::namespace::DirectoryRemoval,
    },
    FilePrepare {
        intent: crate::namespace::FileLinkIntent,
    },
    FileApply {
        transaction: TxId,
        decision: DurableStreamRef,
    },
    FileAbort {
        intent: crate::namespace::FileLinkIntent,
        decision: DurableStreamRef,
    },
    FileMutate {
        file: FileId,
        source: crate::namespace::FileLinkName,
        source_version: u64,
        kind: crate::namespace::FileLinkKind,
        cred: Cred,
    },
    RenamePrepare {
        intent: crate::namespace::FileRenameIntent,
    },
    RenameApply {
        transaction: TxId,
        decision: DurableStreamRef,
    },
    RenameAbort {
        intent: crate::namespace::FileRenameIntent,
        decision: DurableStreamRef,
    },
    RenameTarget {
        source_file: FileId,
        destination: crate::namespace::FileLinkName,
        cred: Cred,
    },
    RenameInode {
        file: FileId,
    },
    RenameMutate {
        file: FileId,
        source: crate::namespace::FileLinkName,
        source_version: u64,
        destination: crate::namespace::FileLinkName,
        cred: Cred,
    },
    MovePrepare {
        transaction: TxId,
        digest: [u8; 32],
        prepared: DurableStreamRef,
    },
    MoveApply {
        transaction: TxId,
        decision: DurableStreamRef,
    },
    MoveAbort {
        transaction: TxId,
        digest: [u8; 32],
        decision: DurableStreamRef,
    },
    MoveDraftAbort {
        transaction: TxId,
        digest: [u8; 32],
        decision: DurableStreamRef,
    },
    MoveSettle {
        transaction: TxId,
    },
    MoveRelease {
        transaction: TxId,
        release: DurableStreamRef,
    },
    MoveWarm {
        directories: Vec<crate::namespace::DirectoryHandle>,
        cache_only: bool,
    },
    MoveInode {
        file: FileId,
    },
    MoveTarget {
        source: crate::namespace::FileLinkName,
        destination: crate::namespace::FileLinkName,
        cred: Cred,
    },
    MoveMutate {
        request: crate::namespace::DirectoryMoveRequest,
    },
}

impl AuthorityInternalOp {
    pub const fn opcode(&self) -> u16 {
        match self {
            Self::Prepare { .. } => opcode::PREPARE,
            Self::Commit { .. } => opcode::COMMIT,
            Self::Abort { .. } => opcode::ABORT,
            Self::ReadNamespace { .. } => opcode::READ_NAMESPACE,
            Self::ReadInode { .. } => opcode::READ_INODE,
            Self::DirectoryInstall { .. } => opcode::DIRECTORY_INSTALL,
            Self::DirectoryPrepare { .. } => opcode::DIRECTORY_PREPARE,
            Self::DirectoryApply { .. } => opcode::DIRECTORY_APPLY,
            Self::DirectoryAbort { .. } => opcode::DIRECTORY_ABORT,
            Self::DirectoryResolve { .. } => opcode::DIRECTORY_RESOLVE,
            Self::DirectoryRemove { .. } => opcode::DIRECTORY_REMOVE,
            Self::FilePrepare { .. } => opcode::FILE_PREPARE,
            Self::FileApply { .. } => opcode::FILE_APPLY,
            Self::FileAbort { .. } => opcode::FILE_ABORT,
            Self::FileMutate { .. } => opcode::FILE_MUTATE,
            Self::RenamePrepare { .. } => opcode::RENAME_PREPARE,
            Self::RenameApply { .. } => opcode::RENAME_APPLY,
            Self::RenameAbort { .. } => opcode::RENAME_ABORT,
            Self::RenameTarget { .. } => opcode::RENAME_TARGET,
            Self::RenameInode { .. } => opcode::RENAME_INODE,
            Self::RenameMutate { .. } => opcode::RENAME_MUTATE,
            Self::MovePrepare { .. } => opcode::MOVE_PREPARE,
            Self::MoveApply { .. } => opcode::MOVE_APPLY,
            Self::MoveAbort { .. } => opcode::MOVE_ABORT,
            Self::MoveDraftAbort { .. } => opcode::MOVE_DRAFT_ABORT,
            Self::MoveSettle { .. } => opcode::MOVE_SETTLE,
            Self::MoveRelease { .. } => opcode::MOVE_RELEASE,
            Self::MoveWarm { .. } => opcode::MOVE_WARM,
            Self::MoveInode { .. } => opcode::MOVE_INODE,
            Self::MoveTarget { .. } => opcode::MOVE_TARGET,
            Self::MoveMutate { .. } => opcode::MOVE_MUTATE,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct PreparedParticipant {
    pub receipt: ParticipantPrepareReceipt,
    pub marker: TxnRef,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum InternalOperationError {
    Invalid,
    Conflict,
    NotFound,
    NotDurable,
    DependencyOpen,
    Io,
    NotEmpty,
    Rejected(crate::error::Error),
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum AuthorityInternalResponse {
    Prepared(Result<PreparedParticipant, InternalOperationError>),
    Unit(Result<(), InternalOperationError>),
    Metadata(Result<Option<Metadata>, InternalOperationError>),
    DirectoryView(Result<crate::namespace::DirectoryView, crate::error::Error>),
    Removed(Result<FileId, crate::error::Error>),
    FileMutated(Result<FileId, crate::error::Error>),
    RenameTarget(Result<Option<(FileId, u64)>, crate::error::Error>),
    RenameInode(Result<crate::namespace::RenameInode, crate::error::Error>),
    Renamed(Result<FileId, crate::error::Error>),
    MoveSettled(Result<DurableStreamRef, InternalOperationError>),
    MoveInode(Result<crate::namespace::DirectoryMoveInode, crate::error::Error>),
    MoveTarget(Result<Option<(FileId, u64)>, crate::error::Error>),
    DirectoryMoved(Result<FileId, crate::error::Error>),
}

impl MarkerSegmentDescriptor {
    pub fn validate(self) -> Result<(), InternalCodecError> {
        if self.format_generation == 0
            || self.segment_generation == 0
            || self.length < TXN_MARKER_BYTES
            || self.length % TXN_MARKER_BYTES != 0
        {
            return Err(InternalCodecError::InvalidMarkerRef);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum InternalCodecError {
    Malformed,
    TooLarge,
    InvalidIdentity,
    InvalidDentry,
    InvalidIntent,
    InvalidReceipt,
    InvalidMarkerRef,
    InvalidMarker,
    SegmentMismatch,
    MarkerBounds,
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .reject_trailing_bytes()
}

pub fn encode_internal<T: Serialize>(value: &T) -> Result<Vec<u8>, InternalCodecError> {
    let encoded = codec()
        .serialize(value)
        .map_err(|_| InternalCodecError::Malformed)?;
    if encoded.len() > REQUEST_CELL_BYTES.max(RESPONSE_CELL_BYTES) {
        return Err(InternalCodecError::TooLarge);
    }
    Ok(encoded)
}

pub fn decode_internal<T: for<'de> Deserialize<'de>>(
    input: &[u8],
) -> Result<T, InternalCodecError> {
    if input.len() > REQUEST_CELL_BYTES.max(RESPONSE_CELL_BYTES) {
        return Err(InternalCodecError::TooLarge);
    }
    codec()
        .deserialize(input)
        .map_err(|_| InternalCodecError::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn txid() -> TxId {
        TxId {
            coordinator_authority: 1,
            coordinator_generation: 7,
            sequence: 9,
        }
    }

    #[test]
    fn authority_scoped_file_ids_do_not_alias() {
        let left = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 42,
        };
        let right = FileId {
            home_authority: 2,
            ..left
        };
        left.validate().unwrap();
        right.validate().unwrap();
        assert_ne!(left, right);
        let renamed = left;
        assert_eq!(renamed.home_authority, left.home_authority);
    }

    #[test]
    fn fixed_identity_and_receipt_codecs_reject_trailing_bytes() {
        let receipt = ParticipantPrepareReceipt {
            authority: 2,
            durable: DurableStreamRef {
                authority: 2,
                format_generation: 4,
                log_stream_generation: 5,
                durable_seq: 6,
            },
            origin_serving_incarnation: 8,
            txid: txid(),
            digest: [0xa5; 32],
            publication_digest: [0; 32],
        };
        receipt.validate().unwrap();
        let encoded = encode_internal(&receipt).unwrap();
        assert_eq!(
            decode_internal::<ParticipantPrepareReceipt>(&encoded).unwrap(),
            receipt
        );
        let mut trailing = encoded;
        trailing.push(0);
        assert_eq!(
            decode_internal::<ParticipantPrepareReceipt>(&trailing),
            Err(InternalCodecError::Malformed)
        );
    }

    #[test]
    fn dentry_uses_full_parent_identity_and_bounded_component() {
        let parent = FileId {
            home_authority: 2,
            home_generation: 3,
            local_ino: 4,
        };
        let key = DentryKey::new(parent, b"entry").unwrap();
        key.validate().unwrap();
        let encoded = encode_internal(&key).unwrap();
        assert_eq!(decode_internal::<DentryKey>(&encoded).unwrap(), key);

        let mut invalid = key;
        invalid.name = vec![b'x'; MAX_DENTRY_NAME_BYTES + 1];
        assert_eq!(invalid.validate(), Err(InternalCodecError::InvalidDentry));
    }

    #[test]
    fn namespace_intent_digest_binds_full_file_and_dentry_identities() {
        let source_parent = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 10,
        };
        let destination_parent = FileId {
            home_authority: 2,
            home_generation: 3,
            local_ino: 20,
        };
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Rename,
            source: DentryKey::new(source_parent, b"old").unwrap(),
            destination: Some(DentryKey::new(destination_parent, b"new").unwrap()),
            source_file: FileId {
                home_authority: 1,
                home_generation: 3,
                local_ino: 42,
            },
            destination_file: None,
            rename_flags: 1,
        };
        let digest = intent.digest().unwrap();
        assert_ne!(digest, [0; 32]);
        let encoded = encode_internal(&intent).unwrap();
        let decoded = decode_internal::<NamespaceMutationIntent>(&encoded).unwrap();
        assert_eq!(decoded, intent);
        assert_eq!(decoded.digest().unwrap(), digest);

        let mut changed = intent.clone();
        changed.destination = Some(DentryKey::new(destination_parent, b"other").unwrap());
        assert_ne!(changed.digest().unwrap(), digest);

        let mut forged = intent;
        forged.destination.as_mut().unwrap().name_digest ^= 1;
        assert_eq!(forged.validate(), Err(InternalCodecError::InvalidDentry));
    }

    #[test]
    fn participant_publication_is_path_independent_and_digest_bound() {
        let source_parent = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 10,
        };
        let destination_parent = FileId {
            home_authority: 2,
            home_generation: 3,
            local_ino: 20,
        };
        let file = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 42,
        };
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Rename,
            source: DentryKey::new(source_parent, b"old").unwrap(),
            destination: Some(DentryKey::new(destination_parent, b"new").unwrap()),
            source_file: file,
            destination_file: None,
            rename_flags: 1,
        };
        let publication = NamespaceParticipantPublication {
            participant_authority: 1,
            dentries: vec![DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(file),
                after_file: None,
                after_metadata: None,
            }],
            inodes: vec![],
        };
        publication.validate(&intent).unwrap();
        assert_ne!(publication.digest(&intent).unwrap(), [0; 32]);
        let encoded = encode_internal(&publication).unwrap();
        assert_eq!(
            decode_internal::<NamespaceParticipantPublication>(&encoded).unwrap(),
            publication
        );
    }

    #[test]
    fn unlink_publication_binds_name_removal_and_home_nlink_after_image() {
        let parent = FileId {
            home_authority: 2,
            home_generation: 3,
            local_ino: 20,
        };
        let file = FileId {
            home_authority: 1,
            home_generation: 3,
            local_ino: 42,
        };
        let intent = NamespaceMutationIntent {
            kind: NamespaceMutationKind::Unlink,
            source: DentryKey::new(parent, b"alias").unwrap(),
            destination: None,
            source_file: file,
            destination_file: None,
            rename_flags: 0,
        };
        NamespaceParticipantPublication {
            participant_authority: 2,
            dentries: vec![DentryPublication {
                dentry: intent.source.clone(),
                before_file: Some(file),
                after_file: None,
                after_metadata: None,
            }],
            inodes: vec![],
        }
        .validate(&intent)
        .unwrap();
        NamespaceParticipantPublication {
            participant_authority: 1,
            dentries: vec![],
            inodes: vec![InodePublication {
                file,
                before_nlink: 1,
                after_nlink: 0,
            }],
        }
        .validate(&intent)
        .unwrap();
    }

    #[test]
    fn txn_ref_resolves_directly_from_catalog_segment() {
        let reference = TxnRef {
            authority: 2,
            format_generation: 4,
            segment_generation: 6,
            marker_offset: TXN_MARKER_BYTES * 3,
            txid: txid(),
            digest: [0x5a; 32],
        };
        let segment = MarkerSegmentDescriptor {
            authority: 2,
            format_generation: 4,
            segment_generation: 6,
            region_offset: 0x20_0000,
            length: TXN_MARKER_BYTES * 8,
        };
        assert_eq!(
            reference.resolve(segment).unwrap(),
            segment.region_offset + TXN_MARKER_BYTES * 3
        );

        let stale = MarkerSegmentDescriptor {
            segment_generation: 7,
            ..segment
        };
        assert_eq!(
            reference.resolve(stale),
            Err(InternalCodecError::SegmentMismatch)
        );
    }

    #[test]
    fn txn_ref_rejects_out_of_bounds_marker() {
        let reference = TxnRef {
            authority: 1,
            format_generation: 2,
            segment_generation: 3,
            marker_offset: TXN_MARKER_BYTES * 4,
            txid: txid(),
            digest: [1; 32],
        };
        let segment = MarkerSegmentDescriptor {
            authority: 1,
            format_generation: 2,
            segment_generation: 3,
            region_offset: 4096,
            length: TXN_MARKER_BYTES * 4,
        };
        assert_eq!(
            reference.resolve(segment),
            Err(InternalCodecError::MarkerBounds)
        );
    }

    #[test]
    fn marker_is_exact_fixed_width_little_endian_and_checksummed() {
        let marker = TxnMarker {
            state: TxnMarkerState::COMMITTED,
            authority: 2,
            format_generation: 3,
            segment_generation: 4,
            txid: txid(),
            log_stream_generation: 5,
            durable_seq: 6,
            digest: [7; 32],
            dependency_digest: [8; 32],
        };
        let encoded = marker.encode_le().unwrap();
        assert_eq!(encoded.len(), TXN_MARKER_BYTES as usize);
        assert_eq!(&encoded[32..40], &9u64.to_le_bytes());
        assert_eq!(TxnMarker::decode_le(&encoded).unwrap(), marker);
        let mut damaged = encoded;
        damaged[88] ^= 1;
        assert_eq!(
            TxnMarker::decode_le(&damaged),
            Err(InternalCodecError::Malformed)
        );
    }

    #[test]
    fn internal_operation_codec_is_exhaustive_and_rejects_trailing_bytes() {
        let receipt = ParticipantPrepareReceipt {
            authority: 2,
            durable: DurableStreamRef {
                authority: 2,
                format_generation: 3,
                log_stream_generation: 4,
                durable_seq: 5,
            },
            origin_serving_incarnation: 6,
            txid: txid(),
            digest: [7; 32],
            publication_digest: [0; 32],
        };
        let operations = [
            AuthorityInternalOp::Prepare {
                txid: txid(),
                participant_authority: 2,
                participants: vec![1, 2],
                origin_serving_incarnation: 6,
                mutation_digest: [7; 32],
                namespace_intent: None,
                coordinator_marker: None,
                namespace_publication: None,
                cred: None,
            },
            AuthorityInternalOp::Commit {
                txid: txid(),
                mutation_digest: [7; 32],
                dependencies: vec![receipt],
            },
            AuthorityInternalOp::Abort {
                txid: txid(),
                mutation_digest: [7; 32],
            },
            AuthorityInternalOp::ReadNamespace {
                path: "/parent/name".to_owned(),
            },
            AuthorityInternalOp::ReadInode {
                file: FileId {
                    home_authority: 2,
                    home_generation: 3,
                    local_ino: 4,
                },
            },
        ];
        for operation in operations {
            let mut encoded = encode_internal(&operation).unwrap();
            assert_eq!(
                decode_internal::<AuthorityInternalOp>(&encoded).unwrap(),
                operation
            );
            encoded.push(0);
            assert_eq!(
                decode_internal::<AuthorityInternalOp>(&encoded),
                Err(InternalCodecError::Malformed)
            );
        }
    }

    #[test]
    fn directory_move_control_codec_is_bounded_and_typed() {
        let reference = DurableStreamRef {
            authority: 1,
            format_generation: 3,
            log_stream_generation: 4,
            durable_seq: 5,
        };
        let operations = [
            AuthorityInternalOp::MovePrepare {
                transaction: txid(),
                digest: [7; 32],
                prepared: reference,
            },
            AuthorityInternalOp::MoveApply {
                transaction: txid(),
                decision: reference,
            },
            AuthorityInternalOp::MoveAbort {
                transaction: txid(),
                digest: [7; 32],
                decision: reference,
            },
            AuthorityInternalOp::MoveDraftAbort {
                transaction: txid(),
                digest: [7; 32],
                decision: reference,
            },
            AuthorityInternalOp::MoveSettle {
                transaction: txid(),
            },
            AuthorityInternalOp::MoveRelease {
                transaction: txid(),
                release: reference,
            },
        ];
        for (index, operation) in operations.iter().enumerate() {
            assert_eq!(operation.opcode(), 25 + index as u16);
            let mut bytes = encode_internal(&operation).unwrap();
            assert!(bytes.len() <= 128);
            assert_eq!(
                decode_internal::<AuthorityInternalOp>(&bytes).unwrap(),
                *operation
            );
            bytes.push(0);
            assert!(decode_internal::<AuthorityInternalOp>(&bytes).is_err());
        }
        let reply = AuthorityInternalResponse::MoveSettled(Ok(reference));
        let bytes = encode_internal(&reply).unwrap();
        assert!(bytes.len() <= 128);
        assert_eq!(
            decode_internal::<AuthorityInternalResponse>(&bytes).unwrap(),
            reply
        );
        let manifest = crate::namespace::NamespaceManifest::new([3; 16], 3, &[0, 1]).unwrap();
        let handle = crate::namespace::DirectoryHandle::new(&manifest, manifest.root(), 1).unwrap();
        let warm = AuthorityInternalOp::MoveWarm {
            directories: vec![handle; 4],
            cache_only: true,
        };
        assert_eq!(warm.opcode(), 31);
        let bytes = encode_internal(&warm).unwrap();
        assert!(bytes.len() <= 512);
        assert_eq!(
            decode_internal::<AuthorityInternalOp>(&bytes).unwrap(),
            warm
        );
        let file = FileId {
            local_ino: 10,
            ..manifest.root()
        };
        let inode = crate::namespace::DirectoryMoveInode {
            version: 2,
            parent: manifest.root(),
            view: crate::namespace::DirectoryView {
                removed: false,
                handle: crate::namespace::DirectoryHandle::new(&manifest, file, 1).unwrap(),
                mode: libc::S_IFDIR | 0o755,
                uid: 0,
                gid: 0,
            },
        };
        let source = crate::namespace::FileLinkName {
            directory: crate::namespace::DirectoryHandle::new(&manifest, manifest.root(), 1)
                .unwrap(),
            name: vec![b's'; 255],
        };
        let destination = crate::namespace::FileLinkName {
            name: vec![b't'; 255],
            ..source.clone()
        };
        let request = crate::namespace::DirectoryMoveRequest {
            source: source.clone(),
            source_version: 2,
            directory: inode.clone(),
            destination: destination.clone(),
            replacement: None,
            cred: Cred::root(),
        };
        let operations = [
            AuthorityInternalOp::MoveInode { file },
            AuthorityInternalOp::MoveTarget {
                source,
                destination,
                cred: Cred::root(),
            },
            AuthorityInternalOp::MoveMutate { request },
        ];
        for (index, op) in operations.iter().enumerate() {
            assert_eq!(op.opcode(), 32 + index as u16);
            let mut bytes = encode_internal(op).unwrap();
            assert!(bytes.len() <= 2048);
            assert_eq!(decode_internal::<AuthorityInternalOp>(&bytes).unwrap(), *op);
            bytes.push(0);
            assert!(decode_internal::<AuthorityInternalOp>(&bytes).is_err());
        }
        for reply in [
            AuthorityInternalResponse::MoveInode(Ok(inode)),
            AuthorityInternalResponse::MoveTarget(Ok(Some((file, 2)))),
            AuthorityInternalResponse::DirectoryMoved(Ok(file)),
        ] {
            assert_eq!(
                decode_internal::<AuthorityInternalResponse>(&encode_internal(&reply).unwrap())
                    .unwrap(),
                reply
            );
        }
    }
}
