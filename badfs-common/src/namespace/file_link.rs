//! Versioned identity-namespace link/unlink preconditions. This is not a commit
//! authority: the server must authorize each local role, reserve it and verify
//! the durable coordinator decision before appending the resulting batch.
use std::{collections::BTreeMap, io};

use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    DentryUpdate, DirectoryHandle, InodeUpdate, NamespaceBatch, NamespaceControlPublication,
    NamespaceManifest, NamespaceShard,
};
use crate::{
    cred::Cred,
    serving_transport::internal::{FileId, TxId},
};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileLinkName {
    pub directory: DirectoryHandle,
    pub name: Vec<u8>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileLinkKind {
    Link { destination: FileLinkName },
    Unlink,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileLinkIntent {
    #[serde(deserialize_with = "version")]
    pub format_version: u32,
    pub manifest: Vec<u8>,
    pub transaction: TxId,
    pub source: FileLinkName,
    pub source_version: u64,
    pub file: FileId,
    pub inode_version: u64,
    pub before_nlink: u32,
    pub inode_mode: u32,
    pub inode_uid: u32,
    pub inode_gid: u32,
    pub cred: Cred,
    pub changed_at: i64,
    pub kind: FileLinkKind,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct FileLinkRoles {
    pub source: bool,
    pub destination: bool,
    pub inode: bool,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let version = u32::deserialize(d)?;
    if version != 1 {
        return Err(serde::de::Error::custom(
            "unsupported file-link intent version",
        ));
    }
    Ok(version)
}

impl FileLinkIntent {
    pub fn validate(&self) -> io::Result<NamespaceManifest> {
        let manifest = NamespaceManifest::decode(&self.manifest)?;
        manifest.validate_file_id(self.file)?;
        self.transaction
            .validate()
            .map_err(|_| invalid("invalid file-link transaction"))?;
        if self.format_version != 1
            || self.transaction.coordinator_authority != self.file.home_authority
            || self.transaction.coordinator_generation != manifest.format_generation()
            || self.source_version == 0
            || self.inode_version == 0
            || self.before_nlink == 0
            || !matches!(
                self.inode_mode & libc::S_IFMT,
                libc::S_IFREG | libc::S_IFLNK
            )
            || self.inode_mode & !(libc::S_IFMT | 0o7777) != 0
        {
            return Err(invalid("invalid file-link identity or inode precondition"));
        }
        let mut names = vec![&self.source];
        if let FileLinkKind::Link { destination } = &self.kind {
            if destination.directory.file() == self.source.directory.file()
                && destination.name == self.source.name
            {
                return Err(invalid("identical link names"));
            }
            names.push(destination);
        }
        for name in names {
            name.directory
                .validate(&manifest, name.directory.control_epoch())?;
            name.directory.route(&manifest, &name.name)?;
            if name.directory.file() == self.file {
                return Err(invalid("file cannot be its name parent"));
            }
        }
        self.after_nlink()?;
        Ok(manifest)
    }

    pub fn after_nlink(&self) -> io::Result<u32> {
        if self.before_nlink == 0 {
            return Err(invalid("cannot relink an unlinked inode"));
        }
        match self.kind {
            FileLinkKind::Link { .. } => self
                .before_nlink
                .checked_add(1)
                .ok_or_else(|| invalid("link count overflow")),
            FileLinkKind::Unlink => Ok(self.before_nlink - 1),
        }
    }

    fn roles(&self, manifest: &NamespaceManifest) -> io::Result<BTreeMap<u32, FileLinkRoles>> {
        let mut roles = BTreeMap::<u32, FileLinkRoles>::new();
        roles.entry(self.file.home_authority).or_default().inode = true;
        roles
            .entry(
                self.source
                    .directory
                    .route(manifest, &self.source.name)?
                    .authority,
            )
            .or_default()
            .source = true;
        if let FileLinkKind::Link { destination } = &self.kind {
            roles
                .entry(
                    destination
                        .directory
                        .route(manifest, &destination.name)?
                        .authority,
                )
                .or_default()
                .destination = true;
        }
        Ok(roles)
    }

    pub fn participants(&self) -> io::Result<BTreeMap<u32, FileLinkRoles>> {
        self.roles(&self.validate()?)
    }

    fn digest_validated(&self) -> io::Result<[u8; 32]> {
        let bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_little_endian()
            .serialize(self)
            .map_err(|error| invalid(&error.to_string()))?;
        let mut digest = Sha256::new();
        digest.update(b"LegoFS identity file link v1\0");
        digest.update(bytes);
        Ok(digest.finalize().into())
    }

    pub fn digest(&self) -> io::Result<[u8; 32]> {
        self.validate()?;
        self.digest_validated()
    }

    /// Check local versions and derive only this authority's after-images.
    /// Permission/epoch admission and durable reservation belong to the server;
    /// a successful result never substitutes for a participant prepare receipt.
    pub fn publication(&self, shard: &NamespaceShard) -> io::Result<NamespaceBatch> {
        let manifest = self.validate()?;
        if shard.manifest() != &manifest {
            return Err(invalid("file-link manifest mismatch"));
        }
        let roles = self
            .roles(&manifest)?
            .get(&shard.authority())
            .copied()
            .ok_or_else(|| invalid("unrelated file-link participant"))?;
        let mut batch = NamespaceBatch {
            control: Some(NamespaceControlPublication {
                transaction: self.transaction,
                mutation_digest: self.digest_validated()?,
            }),
            ..Default::default()
        };
        if roles.source {
            let source = shard
                .lookup(self.source.directory.file(), &self.source.name)?
                .ok_or_else(|| invalid("missing file-link source"))?;
            if source.value != self.file || source.version != self.source_version {
                return Err(invalid("stale file-link source"));
            }
            if matches!(self.kind, FileLinkKind::Unlink) {
                batch.dentries.push(DentryUpdate {
                    parent: self.source.directory.file(),
                    name: self.source.name.clone(),
                    expected_version: Some(self.source_version),
                    after: None,
                    after_is_directory: false,
                    modified_at: self.changed_at,
                });
            }
        }
        if roles.destination {
            let FileLinkKind::Link { destination } = &self.kind else {
                unreachable!()
            };
            if shard
                .lookup(destination.directory.file(), &destination.name)?
                .is_some()
            {
                return Err(invalid("occupied file-link destination"));
            }
            batch.dentries.push(DentryUpdate {
                parent: destination.directory.file(),
                name: destination.name.clone(),
                expected_version: None,
                after: Some(self.file),
                after_is_directory: false,
                modified_at: self.changed_at,
            });
        }
        if roles.inode {
            let inode = shard
                .inode(self.file)?
                .ok_or_else(|| invalid("missing file-link inode"))?;
            let metadata = &inode.value.metadata;
            if inode.version != self.inode_version
                || metadata.nlink != self.before_nlink
                || (metadata.mode, metadata.uid, metadata.gid)
                    != (self.inode_mode, self.inode_uid, self.inode_gid)
            {
                return Err(invalid("stale file-link inode"));
            }
            let mut after = inode.value.clone();
            after.metadata.nlink = self.after_nlink()?;
            after.metadata.ctime = self.changed_at;
            batch.inodes.push(InodeUpdate {
                file: self.file,
                expected_version: Some(self.inode_version),
                after: Some(after),
            });
        }
        shard.check(&batch)?;
        Ok(batch)
    }
}
