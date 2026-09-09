//! Exact file rename/replacement preconditions, independent of decision storage.
//! Directory moves need their separate topology/emptiness protocol.
use super::{
    DentryUpdate, FileLinkName, InodeUpdate, NamespaceBatch, NamespaceControlPublication,
    NamespaceManifest, NamespaceShard,
};
use crate::{
    cred::Cred,
    serving_transport::internal::{FileId, TxId},
};
use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct RenameInode {
    pub file: FileId,
    pub version: u64,
    pub nlink: u32,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct RenameReplacement {
    pub name_version: u64,
    pub inode: RenameInode,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileRenameIntent {
    #[serde(deserialize_with = "version")]
    pub format_version: u32,
    pub manifest: Vec<u8>,
    pub transaction: TxId,
    pub source: FileLinkName,
    pub source_version: u64,
    pub inode: RenameInode,
    pub destination: FileLinkName,
    pub replacement: Option<RenameReplacement>,
    pub cred: Cred,
    pub changed_at: i64,
}
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct FileRenameRoles {
    pub source: bool,
    pub destination: bool,
    pub inode: bool,
    pub replacement_inode: bool,
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    match u32::deserialize(d)? {
        1 => Ok(1),
        _ => Err(serde::de::Error::custom(
            "unsupported file-rename intent version",
        )),
    }
}
impl RenameInode {
    fn validate(&self, manifest: &NamespaceManifest) -> io::Result<()> {
        manifest.validate_file_id(self.file)?;
        if self.version == 0
            || self.nlink == 0
            || !matches!(self.mode & libc::S_IFMT, libc::S_IFREG | libc::S_IFLNK)
            || self.mode & !(libc::S_IFMT | 0o7777) != 0
        {
            return Err(invalid("invalid rename inode precondition"));
        }
        Ok(())
    }
    fn check(&self, shard: &NamespaceShard) -> io::Result<()> {
        let inode = shard
            .inode(self.file)?
            .ok_or_else(|| invalid("missing rename inode"))?;
        let md = &inode.value.metadata;
        if (inode.version, md.nlink, md.mode, md.uid, md.gid)
            != (self.version, self.nlink, self.mode, self.uid, self.gid)
        {
            return Err(invalid("stale rename inode"));
        }
        Ok(())
    }
}
impl FileRenameIntent {
    pub fn validate(&self) -> io::Result<NamespaceManifest> {
        let manifest = NamespaceManifest::decode(&self.manifest)?;
        self.inode.validate(&manifest)?;
        self.transaction
            .validate()
            .map_err(|_| invalid("invalid rename transaction"))?;
        if self.format_version != 1
            || self.source_version == 0
            || self.transaction.coordinator_authority != self.inode.file.home_authority
            || self.transaction.coordinator_generation != manifest.format_generation()
        {
            return Err(invalid("invalid rename coordinator or version"));
        }
        for name in [&self.source, &self.destination] {
            name.directory
                .validate(&manifest, name.directory.control_epoch())?;
            name.directory.route(&manifest, &name.name)?;
            if name.directory.file() == self.inode.file {
                return Err(invalid("file is its own rename parent"));
            }
        }
        if let Some(replacement) = &self.replacement {
            replacement.inode.validate(&manifest)?;
            if replacement.name_version == 0
                || [&self.source, &self.destination]
                    .iter()
                    .any(|name| name.directory.file() == replacement.inode.file)
                || (replacement.inode.file == self.inode.file && replacement.inode != self.inode)
            {
                return Err(invalid("invalid rename replacement"));
            }
        }
        if self.source.directory.file() == self.destination.directory.file()
            && self.source.name == self.destination.name
        {
            if self.source.directory != self.destination.directory
                || self
                    .replacement
                    .as_ref()
                    .is_none_or(|r| r.inode != self.inode || r.name_version != self.source_version)
            {
                return Err(invalid("inconsistent same-name rename"));
            }
        }
        if self.is_noop()
            && (self.source.directory.file() != self.destination.directory.file()
                || self.source.name != self.destination.name)
            && self.inode.nlink < 2
        {
            return Err(invalid("distinct rename aliases require two links"));
        }
        Ok(manifest)
    }
    pub fn is_noop(&self) -> bool {
        self.replacement
            .as_ref()
            .is_some_and(|r| r.inode.file == self.inode.file)
    }
    pub fn participants(&self) -> io::Result<BTreeMap<u32, FileRenameRoles>> {
        let manifest = self.validate()?;
        let mut roles = BTreeMap::<u32, FileRenameRoles>::new();
        roles
            .entry(
                self.source
                    .directory
                    .route(&manifest, &self.source.name)?
                    .authority,
            )
            .or_default()
            .source = true;
        roles
            .entry(
                self.destination
                    .directory
                    .route(&manifest, &self.destination.name)?
                    .authority,
            )
            .or_default()
            .destination = true;
        roles
            .entry(self.inode.file.home_authority)
            .or_default()
            .inode = true;
        if let Some(replacement) = &self.replacement {
            roles
                .entry(replacement.inode.file.home_authority)
                .or_default()
                .replacement_inode = true;
        }
        Ok(roles)
    }
    pub fn digest(&self) -> io::Result<[u8; 32]> {
        self.validate()?;
        let bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_little_endian()
            .serialize(self)
            .map_err(|e| invalid(&e.to_string()))?;
        let mut hash = Sha256::new();
        hash.update(b"LegoFS identity file rename v1\0");
        hash.update(bytes);
        Ok(hash.finalize().into())
    }
    /// Produce one role's atomic after-images only after exact local checks.
    /// The caller must authorize, reserve, and validate a durable decision.
    pub fn publication(&self, shard: &NamespaceShard) -> io::Result<NamespaceBatch> {
        if shard.manifest() != &self.validate()? {
            return Err(invalid("rename manifest mismatch"));
        }
        let role = self
            .participants()?
            .get(&shard.authority())
            .copied()
            .ok_or_else(|| invalid("unrelated rename participant"))?;
        if role.source {
            let entry = shard
                .lookup(self.source.directory.file(), &self.source.name)?
                .ok_or_else(|| invalid("missing rename source"))?;
            if entry.value != self.inode.file || entry.version != self.source_version {
                return Err(invalid("stale rename source"));
            }
        }
        if role.destination {
            let actual = shard.lookup(self.destination.directory.file(), &self.destination.name)?;
            match (actual, &self.replacement) {
                (None, None) => (),
                (Some(entry), Some(expected))
                    if entry.value == expected.inode.file
                        && entry.version == expected.name_version =>
                {
                    ()
                }
                _ => return Err(invalid("stale rename destination")),
            }
        }
        if role.inode {
            self.inode.check(shard)?;
        }
        if role.replacement_inode {
            self.replacement
                .as_ref()
                .ok_or_else(|| invalid("missing replacement role"))?
                .inode
                .check(shard)?;
        }
        let mut batch = NamespaceBatch {
            control: Some(NamespaceControlPublication {
                transaction: self.transaction,
                mutation_digest: self.digest()?,
            }),
            ..Default::default()
        };
        if !self.is_noop() {
            if role.source {
                batch.dentries.push(DentryUpdate {
                    parent: self.source.directory.file(),
                    name: self.source.name.clone(),
                    expected_version: Some(self.source_version),
                    after: None,
                    after_is_directory: false,
                    modified_at: self.changed_at,
                });
            }
            if role.destination {
                batch.dentries.push(DentryUpdate {
                    parent: self.destination.directory.file(),
                    name: self.destination.name.clone(),
                    expected_version: self.replacement.as_ref().map(|r| r.name_version),
                    after: Some(self.inode.file),
                    after_is_directory: false,
                    modified_at: self.changed_at,
                });
            }
            for (owned, expected, nlink) in [
                (role.inode, Some(&self.inode), self.inode.nlink),
                (
                    role.replacement_inode,
                    self.replacement.as_ref().map(|r| &r.inode),
                    self.replacement.as_ref().map_or(0, |r| r.inode.nlink - 1),
                ),
            ] {
                if owned {
                    let expected = expected.ok_or_else(|| invalid("missing rename role"))?;
                    let mut after = shard
                        .inode(expected.file)?
                        .ok_or_else(|| invalid("missing rename inode"))?
                        .value
                        .clone();
                    after.metadata.nlink = nlink;
                    after.metadata.ctime = self.changed_at;
                    batch.inodes.push(InodeUpdate {
                        file: expected.file,
                        expected_version: Some(expected.version),
                        after: Some(after),
                    });
                }
            }
        }
        shard.check(&batch)?;
        Ok(batch)
    }
}
