//! Durable permission-barrier intent. It carries the immutable map, not a
//! caller-selected subset of participants. Ordinary child operations do not
//! construct this object or broadcast directory updates.
use std::io;

use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{DirectoryHandle, NamespaceManifest};
use crate::serving_transport::internal::TxId;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryView {
    pub removed: bool,
    pub handle: DirectoryHandle,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryBarrierIntent {
    /// Explicit intent encoding. Old permission-only logs must not be reinterpreted.
    #[serde(deserialize_with = "deserialize_intent_version")]
    pub format_version: u32,
    pub removal: Option<DirectoryRemoval>,
    /// Every participant must observe zero children under drained admission.
    pub require_empty: bool,
    /// Exact persisted manifest encoding, including checksum and owner table.
    pub manifest: Vec<u8>,
    pub transaction: TxId,
    pub before: DirectoryView,
    pub after: DirectoryView,
    pub changed_at: i64,
}

impl DirectoryBarrierIntent {
    pub fn validate(&self) -> io::Result<NamespaceManifest> {
        let manifest = NamespaceManifest::decode(&self.manifest)?;
        self.before
            .handle
            .validate(&manifest, self.before.handle.control_epoch())?;
        self.after
            .handle
            .validate(&manifest, self.after.handle.control_epoch())?;
        let file = self.before.handle.file();
        if self.format_version != 3
            || self.after.handle.file() != file
            || self.before.handle.control_epoch().checked_add(1)
                != Some(self.after.handle.control_epoch())
            || self.transaction.coordinator_authority != file.home_authority
            || self.transaction.coordinator_generation != manifest.format_generation()
            || self.transaction.sequence == 0
            || [&self.before, &self.after].iter().any(|view| {
                view.mode & libc::S_IFMT != libc::S_IFDIR
                    || view.mode & !(libc::S_IFMT | 0o7777) != 0
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid directory barrier identity or transition",
            ));
        }
        if self.before.removed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "removed directory is terminal",
            ));
        }
        if let Some(removal) = &self.removal {
            removal
                .parent
                .validate(&manifest, removal.parent.control_epoch())?;
            removal.parent.route(&manifest, &removal.name)?;
            if !self.require_empty
                || !self.after.removed
                || file == manifest.root()
                || removal.parent.file() == file
                || removal.expected_version == 0
                || (self.before.mode, self.before.uid, self.before.gid)
                    != (self.after.mode, self.after.uid, self.after.gid)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid directory removal",
                ));
            }
        } else if self.after.removed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing directory removal intent",
            ));
        }
        Ok(manifest)
    }

    pub fn digest(&self) -> io::Result<[u8; 32]> {
        self.validate()?;
        let bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_little_endian()
            .serialize(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut hash = Sha256::new();
        hash.update(b"LegoFS directory barrier v3\0");
        hash.update(bytes);
        Ok(hash.finalize().into())
    }
}

fn deserialize_intent_version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let version = u32::deserialize(d)?;
    if version != 3 {
        return Err(serde::de::Error::custom(
            "unsupported directory barrier intent version",
        ));
    }
    Ok(version)
}

/// The parent name is reserved only by its owner; the target freezes everywhere.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryRemoval {
    pub parent: DirectoryHandle,
    pub name: Vec<u8>,
    pub expected_version: u64,
    pub cred: crate::cred::Cred,
}
