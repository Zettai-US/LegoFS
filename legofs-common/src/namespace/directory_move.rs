//! Directory move before-images and local publication. A validated ancestry
//! snapshot is not a lock: the server must serialize topology decisions and
//! freeze moved/replaced directory admission before acknowledging PREPARE.
use super::{
    DentryUpdate, DirectoryView, FileLinkName, InodeUpdate, NamespaceBatch,
    NamespaceControlPublication, NamespaceManifest, NamespaceShard,
};
use crate::{
    cred::Cred,
    serving_transport::internal::{FileId, TxId},
};
use bincode::Options;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, io};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryMoveInode {
    pub version: u64,
    pub view: DirectoryView,
    pub parent: FileId,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryMoveReplacement {
    pub name_version: u64,
    pub inode: DirectoryMoveInode,
}

/// Source-owner observations, never a decision or client-chosen transaction ID.
/// Root constructs the complete ancestry and participants recheck before-images.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryMoveRequest {
    pub source: FileLinkName,
    pub source_version: u64,
    pub directory: DirectoryMoveInode,
    pub destination: FileLinkName,
    pub replacement: Option<DirectoryMoveReplacement>,
    pub cred: Cred,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryTopologyEdge {
    pub file: FileId,
    pub parent: FileId,
    pub version: u64,
    pub control_epoch: u64,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryMoveIntent {
    #[serde(deserialize_with = "version")]
    pub format_version: u32,
    pub manifest: Vec<u8>,
    pub transaction: TxId,
    pub source: FileLinkName,
    pub source_version: u64,
    pub directory: DirectoryMoveInode,
    pub destination: FileLinkName,
    pub replacement: Option<DirectoryMoveReplacement>,
    /// Ordered destination-parent -> root chain, including root's self-edge.
    pub ancestry: Vec<DirectoryTopologyEdge>,
    pub cred: Cred,
    pub changed_at: i64,
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    match u32::deserialize(d)? {
        1 => Ok(1),
        _ => Err(serde::de::Error::custom(
            "unsupported directory move version",
        )),
    }
}
impl DirectoryMoveInode {
    fn validate(&self, manifest: &NamespaceManifest) -> io::Result<()> {
        self.view
            .handle
            .validate(manifest, self.view.handle.control_epoch())?;
        manifest.validate_file_id(self.parent)?;
        if self.version == 0
            || self.view.removed
            || self.view.mode & libc::S_IFMT != libc::S_IFDIR
            || self.view.mode & !(libc::S_IFMT | 0o7777) != 0
        {
            return Err(invalid("invalid directory move inode"));
        }
        Ok(())
    }
    fn check(&self, shard: &NamespaceShard) -> io::Result<()> {
        let file = self.view.handle.file();
        if file.home_authority != shard.authority() {
            return Ok(());
        }
        let actual = shard
            .inode(file)?
            .ok_or_else(|| invalid("missing move inode"))?;
        let inode = &actual.value;
        if actual.version != self.version
            || inode.parent != Some(self.parent)
            || inode.control_epoch != self.view.handle.control_epoch()
            || inode.metadata.nlink == 0
            || (inode.metadata.mode, inode.metadata.uid, inode.metadata.gid)
                != (self.view.mode, self.view.uid, self.view.gid)
        {
            return Err(invalid("stale directory move inode"));
        }
        Ok(())
    }
}
impl DirectoryMoveIntent {
    pub fn is_noop(&self) -> bool {
        self.source.directory.file() == self.destination.directory.file()
            && self.source.name == self.destination.name
    }
    pub fn validate(&self) -> io::Result<NamespaceManifest> {
        let manifest = NamespaceManifest::decode(&self.manifest)?;
        self.transaction
            .validate()
            .map_err(|_| invalid("invalid move transaction"))?;
        self.directory.validate(&manifest)?;
        for name in [&self.source, &self.destination] {
            name.directory
                .validate(&manifest, name.directory.control_epoch())?;
            name.directory.route(&manifest, &name.name)?;
        }
        let file = self.directory.view.handle.file();
        if self.format_version != 1
            || self.source_version == 0
            || file == manifest.root()
            || self.transaction.coordinator_authority != manifest.root().home_authority
            || self.transaction.coordinator_generation != manifest.format_generation()
            || self.directory.parent != self.source.directory.file()
            || self.directory.parent == file
        {
            return Err(invalid("invalid directory move identity"));
        }
        if let Some(replacement) = &self.replacement {
            replacement.inode.validate(&manifest)?;
            let victim = replacement.inode.view.handle.file();
            if replacement.name_version == 0
                || victim == manifest.root()
                || replacement.inode.parent != self.destination.directory.file()
                || victim == self.destination.directory.file()
                || (victim == file && !self.is_noop())
                || (!self.is_noop()
                    && replacement
                        .inode
                        .view
                        .handle
                        .control_epoch()
                        .checked_add(1)
                        .is_none())
            {
                return Err(invalid("invalid directory move replacement"));
            }
        }
        if self.is_noop()
            && (self.source != self.destination
                || !self.replacement.as_ref().is_some_and(|r| {
                    r.name_version == self.source_version && r.inode == self.directory
                }))
        {
            return Err(invalid("inconsistent same-name directory move"));
        }
        let mut expected = self.destination.directory.file();
        let mut visited = HashSet::new();
        for (index, edge) in self.ancestry.iter().enumerate() {
            manifest.validate_file_id(edge.file)?;
            manifest.validate_file_id(edge.parent)?;
            if edge.file != expected
                || edge.file == file
                || !visited.insert(edge.file)
                || edge.version == 0
                || edge.control_epoch == 0
            {
                return Err(invalid("cyclic or incomplete destination ancestry"));
            }
            if edge.file == manifest.root() {
                if edge.parent != edge.file || index + 1 != self.ancestry.len() {
                    return Err(invalid("invalid root ancestry edge"));
                }
            } else if edge.parent == edge.file {
                return Err(invalid("non-root self edge"));
            }
            expected = edge.parent;
        }
        if self.ancestry.last().map(|e| e.file) != Some(manifest.root())
            || self.ancestry.first().map(|e| e.control_epoch)
                != Some(self.destination.directory.control_epoch())
        {
            return Err(invalid("missing ancestry root or target epoch"));
        }
        Ok(manifest)
    }
    pub fn digest(&self) -> io::Result<[u8; 32]> {
        self.validate()?;
        let bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_little_endian()
            .serialize(self)
            .map_err(|e| invalid(&e.to_string()))?;
        let mut hash = Sha256::new();
        hash.update(b"LegoFS directory move v1\0");
        hash.update(bytes);
        Ok(hash.finalize().into())
    }
    /// Every manifest member is a participant: source freeze and victim
    /// emptiness apply to all virtual name buckets, including empty shards.
    pub fn publication(&self, shard: &NamespaceShard) -> io::Result<NamespaceBatch> {
        let manifest = self.validate()?;
        if shard.manifest() != &manifest {
            return Err(invalid("wrong directory move manifest"));
        }
        self.directory.check(shard)?;
        for edge in &self.ancestry {
            if edge.file.home_authority != shard.authority() {
                continue;
            }
            let actual = shard
                .inode(edge.file)?
                .ok_or_else(|| invalid("missing ancestry inode"))?;
            if actual.version != edge.version
                || actual.value.parent != Some(edge.parent)
                || actual.value.control_epoch != edge.control_epoch
                || !actual.value.metadata.is_dir()
                || actual.value.metadata.nlink == 0
            {
                return Err(invalid("stale ancestry edge"));
            }
        }
        if let Some(replacement) = &self.replacement {
            replacement.inode.check(shard)?;
            if !self.is_noop()
                && shard
                    .directory_attributes(replacement.inode.view.handle.file())?
                    .entries
                    != 0
            {
                return Err(invalid("replacement directory is not empty"));
            }
        }
        let file = self.directory.view.handle.file();
        let mut batch = NamespaceBatch {
            control: Some(NamespaceControlPublication {
                transaction: self.transaction,
                mutation_digest: self.digest()?,
            }),
            ..NamespaceBatch::default()
        };
        for (name, before, version, after) in [
            (&self.source, Some(file), Some(self.source_version), None),
            (
                &self.destination,
                self.replacement
                    .as_ref()
                    .map(|r| r.inode.view.handle.file()),
                self.replacement.as_ref().map(|r| r.name_version),
                Some(file),
            ),
        ] {
            if name.directory.route(&manifest, &name.name)?.authority != shard.authority() {
                continue;
            }
            let actual = shard.lookup(name.directory.file(), &name.name)?;
            if actual.map(|e| e.value) != before || actual.map(|e| e.version) != version {
                return Err(invalid("stale move name"));
            }
            if !self.is_noop() {
                batch.dentries.push(DentryUpdate {
                    parent: name.directory.file(),
                    name: name.name.clone(),
                    expected_version: version,
                    after,
                    after_is_directory: after.is_some(),
                    modified_at: self.changed_at,
                });
            }
        }
        if !self.is_noop() {
            for (before, removed) in std::iter::once((&self.directory, false))
                .chain(self.replacement.as_ref().map(|r| (&r.inode, true)))
            {
                let file = before.view.handle.file();
                if file.home_authority != shard.authority() {
                    continue;
                }
                let mut after = shard
                    .inode(file)?
                    .ok_or_else(|| invalid("missing directory"))?
                    .value
                    .clone();
                after.metadata.ctime = self.changed_at;
                if removed {
                    after.metadata.nlink = 0;
                    after.control_epoch += 1;
                } else {
                    after.parent = Some(self.destination.directory.file());
                }
                batch.inodes.push(InodeUpdate {
                    file,
                    expected_version: Some(before.version),
                    after: Some(after),
                });
            }
        }
        shard.check(&batch)?;
        Ok(batch)
    }
}
