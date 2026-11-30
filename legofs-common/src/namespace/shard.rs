//! Identity-indexed authority state. This is the local application layer, not a
//! distributed transaction coordinator. The caller must fence actors, authorize
//! directory mutations and durably decide cross-authority operations before
//! publishing their local batch. No path alias or subtree rewrite lives here.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;

use serde::{Deserialize, Serialize};

use super::NamespaceManifest;
use crate::metadata::metadata::Metadata;
use crate::serving_transport::internal::{FileId, TxId};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Versioned<T> {
    pub version: u64,
    pub value: T,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceInode {
    /// Identity namespace link text is raw bytes; the legacy metadata string
    /// field remains absent. Link contents never change for a live FileId.
    pub symlink_target: Option<Vec<u8>>,
    pub metadata: Metadata,
    /// Only directories have a topology parent. Root points to itself. Moving
    /// a directory changes this one record; its descendants retain their keys.
    pub parent: Option<FileId>,
    /// Permission/topology barriers use an explicit epoch, never elapsed time.
    pub control_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DentryUpdate {
    pub parent: FileId,
    #[serde(with = "serde_bytes")]
    pub name: Vec<u8>,
    pub expected_version: Option<u64>,
    pub after: Option<FileId>,
    /// Immutable target kind, supplied by the decided operation. Remote inode
    /// homes must attest it in cross-authority transactions; clients cannot set it.
    pub after_is_directory: bool,
    /// Mutation time is part of the accepted WAL, including final deletion.
    pub modified_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InodeUpdate {
    pub file: FileId,
    pub expected_version: Option<u64>,
    pub after: Option<NamespaceInode>,
}

/// Durable authority-local truncate decision. This records intent only:
/// lifecycle replay must finish its payload/layout/EOF tail before admission.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceTruncate {
    pub file: FileId,
    pub expected_inode_version: u64,
    pub previous: Option<u64>,
    pub attributes: crate::lifecycle::LifecycleFileAttributes,
}

/// Exact decided transaction whose local after-images share this WAL frame.
/// The authority must validate durable decision evidence before constructing it.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceControlPublication {
    pub transaction: TxId,
    pub mutation_digest: [u8; 32],
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NamespaceBatch {
    pub control: Option<NamespaceControlPublication>,
    pub truncate: Option<NamespaceTruncate>,
    pub dentries: Vec<DentryUpdate>,
    pub inodes: Vec<InodeUpdate>,
}

/// Authority-local contribution, retained even after its last child disappears.
/// Version zero denotes an untouched shard. Times aggregate by max; explicit
/// timestamp assignment will require a separately versioned directory barrier.
#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryAttributes {
    pub version: u64,
    pub entries: u64,
    pub subdirectories: u64,
    pub modified_at: Option<i64>,
}

// Ordering includes the whole parent identity and raw name, not its digest.
// Digest collisions affect placement only, never equality or enumeration.
type ParentKey = (u32, u32, u64);
type NameKey = (ParentKey, Vec<u8>);

fn parent_key(file: FileId) -> ParentKey {
    (file.home_authority, file.home_generation, file.local_ino)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// One authority's state. Independent authorities own independent instances;
/// there is no shared mutation lock or directory-home update on this path.
/// A journal owner serializes check -> durable append -> apply with exclusive
/// access. Lookup is logarithmic; mutation visits only the batch's entries.
pub struct NamespaceShard {
    manifest: NamespaceManifest,
    authority: u32,
    sequence: u64,
    next_inode: u64,
    dentries: BTreeMap<NameKey, Versioned<FileId>>,
    inodes: HashMap<FileId, Versioned<NamespaceInode>>,
    truncates: BTreeMap<u64, NamespaceTruncate>,
    last_truncate: HashMap<FileId, u64>,
    applied_controls: HashMap<TxId, [u8; 32]>,
    directory_children: HashSet<NameKey>,
    directory_attributes: HashMap<FileId, DirectoryAttributes>,
}

impl NamespaceShard {
    pub fn new(manifest: NamespaceManifest, authority: u32) -> io::Result<Self> {
        if !manifest.authorities().contains(&authority) {
            return Err(invalid("unknown namespace shard authority"));
        }
        Ok(Self {
            manifest,
            authority,
            sequence: 0,
            next_inode: 1,
            dentries: BTreeMap::new(),
            inodes: HashMap::new(),
            truncates: BTreeMap::new(),
            last_truncate: HashMap::new(),
            applied_controls: HashMap::new(),
            directory_children: HashSet::new(),
            directory_attributes: HashMap::new(),
        })
    }

    pub fn manifest(&self) -> &NamespaceManifest {
        &self.manifest
    }
    pub fn authority(&self) -> u32 {
        self.authority
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn next_inode(&self) -> u64 {
        self.next_inode
    }
    pub fn previous_truncate(&self, file: FileId) -> Option<u64> {
        self.last_truncate.get(&file).copied()
    }

    pub fn has_truncate_intents(&self) -> bool {
        !self.truncates.is_empty()
    }

    /// Preserve every decision in WAL order, including shrink-then-extend.
    /// Replaying just the latest EOF could resurrect bytes removed by a shrink.
    /// The caller supplies a lifecycle-durable cursor, never an observed EOF.
    pub fn truncate_intents_after(&self, durable_cursor: u64) -> Vec<Versioned<NamespaceTruncate>> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.truncates
            .range((Excluded(durable_cursor), Unbounded))
            .map(|(version, value)| Versioned {
                version: *version,
                value: value.clone(),
            })
            .collect()
    }

    /// The next decision globally, not merely the next decision for one file:
    /// a single lifecycle replay cursor must never skip another file's truncate.
    pub fn next_truncate_after(&self, cursor: u64) -> Option<Versioned<NamespaceTruncate>> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.truncates
            .range((Excluded(cursor), Unbounded))
            .next()
            .map(|(version, value)| Versioned {
                version: *version,
                value: value.clone(),
            })
    }

    pub fn inode_count(&self) -> usize {
        self.inodes.len()
    }
    pub fn dentry_count(&self) -> usize {
        self.dentries.len()
    }

    /// Startup publication walks the accepted state without constructing a
    /// second full-namespace snapshot. The immutable borrow excludes mutation.
    pub fn dentries(&self) -> impl Iterator<Item = (FileId, &[u8], &Versioned<FileId>)> {
        self.dentries.iter().map(|((parent, name), entry)| {
            (
                FileId {
                    home_authority: parent.0,
                    home_generation: parent.1,
                    local_ino: parent.2,
                },
                name.as_slice(),
                entry,
            )
        })
    }

    pub fn inodes(&self) -> impl Iterator<Item = (FileId, &Versioned<NamespaceInode>)> {
        self.inodes.iter().map(|(file, inode)| (*file, inode))
    }

    fn check_owner(&self, parent: FileId, name: &[u8]) -> io::Result<()> {
        if self.manifest.route(parent, name)?.authority != self.authority {
            return Err(invalid("dentry belongs to another authority"));
        }
        Ok(())
    }

    pub fn lookup(&self, parent: FileId, name: &[u8]) -> io::Result<Option<&Versioned<FileId>>> {
        self.check_owner(parent, name)?;
        Ok(self.dentries.get(&(parent_key(parent), name.to_vec())))
    }

    /// Name identity and its immutable target kind from one accepted shard cut.
    /// Ordinary lookup does not pay for the extra kind-index read.
    pub fn lookup_with_kind(
        &self,
        parent: FileId,
        name: &[u8],
    ) -> io::Result<Option<(&Versioned<FileId>, bool)>> {
        self.check_owner(parent, name)?;
        let key = (parent_key(parent), name.to_vec());
        Ok(self
            .dentries
            .get(&key)
            .map(|entry| (entry, self.directory_children.contains(&key))))
    }

    pub fn inode(&self, file: FileId) -> io::Result<Option<&Versioned<NamespaceInode>>> {
        self.manifest.validate_file_id(file)?;
        if file.home_authority != self.authority {
            return Err(invalid("inode belongs to another authority"));
        }
        Ok(self.inodes.get(&file))
    }

    pub fn directory_attributes(&self, directory: FileId) -> io::Result<DirectoryAttributes> {
        self.manifest.validate_file_id(directory)?;
        Ok(self
            .directory_attributes
            .get(&directory)
            .cloned()
            .unwrap_or_default())
    }

    /// Visits only touched names and parents, never scans a directory. Called
    /// before append so overflow, malformed kinds and conflicts cannot partially
    /// update either the names or the contribution.
    fn attribute_updates(
        &self,
        batch: &NamespaceBatch,
    ) -> io::Result<HashMap<FileId, DirectoryAttributes>> {
        let mut updates = HashMap::new();
        for update in &batch.dentries {
            let key = (parent_key(update.parent), update.name.clone());
            let attrs = updates.entry(update.parent).or_insert_with(|| {
                self.directory_attributes
                    .get(&update.parent)
                    .cloned()
                    .unwrap_or_default()
            });
            let previous = self.dentries.contains_key(&key) as u64;
            let next = update.after.is_some() as u64;
            attrs.entries = attrs
                .entries
                .checked_sub(previous)
                .and_then(|n| n.checked_add(next))
                .ok_or_else(|| invalid("directory entry count overflow"))?;
            let previous_dir = self.directory_children.contains(&key) as u64;
            attrs.subdirectories = attrs
                .subdirectories
                .checked_sub(previous_dir)
                .and_then(|n| n.checked_add(update.after_is_directory as u64))
                .ok_or_else(|| invalid("directory link count overflow"))?;
            if attrs.subdirectories > attrs.entries {
                return Err(invalid("directory kind count exceeds entry count"));
            }
            attrs.modified_at = Some(
                attrs
                    .modified_at
                    .map_or(update.modified_at, |t| t.max(update.modified_at)),
            );
            attrs.version = self.sequence + 1;
        }
        Ok(updates)
    }

    /// Authority-local page, ordered by raw name. Caller fans out enumeration
    /// only (not ordinary lookup/mutation). A stable directory has no omissions
    /// or duplicates. Concurrent namespace changes do not imply snapshot reads.
    pub fn entries(
        &self,
        parent: FileId,
        after: Option<&[u8]>,
        limit: usize,
    ) -> io::Result<Vec<(Vec<u8>, Versioned<FileId>)>> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        self.manifest.validate_file_id(parent)?;
        if limit == 0 || limit > 4096 {
            return Err(invalid("invalid namespace enumeration page size"));
        }
        let key = parent_key(parent);
        let start = match after {
            Some(name) => Excluded((key, name.to_vec())),
            None => Included((key, Vec::new())),
        };
        Ok(self
            .dentries
            .range((start, Unbounded))
            .take_while(|((p, _), _)| *p == key)
            .take(limit)
            .map(|((_, name), entry)| (name.clone(), entry.clone()))
            .collect())
    }

    /// Exact locally applied decision, rebuilt with its after-images on replay.
    pub fn applied_control(&self, transaction: TxId) -> Option<[u8; 32]> {
        self.applied_controls.get(&transaction).copied()
    }

    /// Recovery cross-checks these against the retained durable decision stream.
    pub fn applied_controls(&self) -> impl Iterator<Item = (TxId, [u8; 32])> + '_ {
        self.applied_controls
            .iter()
            .map(|(tx, digest)| (*tx, *digest))
    }

    /// Validate all preconditions before appending or changing anything. Entry
    /// versions prevent an old operation from overwriting a newer publication.
    /// An absent dentry never implicitly authorizes deletion of its inode.
    pub fn check(&self, batch: &NamespaceBatch) -> io::Result<()> {
        if let Some(control) = &batch.control {
            let tx = control.transaction;
            tx.validate()
                .map_err(|_| invalid("invalid control transaction"))?;
            if tx.coordinator_generation != self.manifest.format_generation()
                || !self
                    .manifest
                    .authorities()
                    .contains(&tx.coordinator_authority)
                || control.mutation_digest == [0; 32]
                || self.applied_controls.contains_key(&tx)
                || batch.truncate.is_some()
            {
                return Err(invalid("invalid or repeated control publication"));
            }
        }
        if batch.control.is_none()
            && batch.truncate.is_none()
            && batch.dentries.is_empty()
            && batch.inodes.is_empty()
        {
            return Err(invalid("empty namespace publication"));
        }
        self.sequence
            .checked_add(1)
            .ok_or_else(|| invalid("namespace sequence exhausted"))?;
        if let Some(intent) = &batch.truncate {
            // One decision per frame gives the lifecycle replay cursor an
            // unambiguous boundary; no namespace after-image implies completion.
            if !batch.dentries.is_empty() || !batch.inodes.is_empty() {
                return Err(invalid("truncate decision must have its own frame"));
            }
            self.manifest.validate_file_id(intent.file)?;
            if intent.file.home_authority != self.authority
                || intent.attributes.size > i64::MAX as u64
                || intent.previous != self.last_truncate.get(&intent.file).copied()
            {
                return Err(invalid("invalid truncate authority, size or predecessor"));
            }
            let inode = self
                .inodes
                .get(&intent.file)
                .ok_or_else(|| invalid("truncate inode missing"))?;
            if inode.version != intent.expected_inode_version
                || inode.value.metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32
                || inode.value.symlink_target.is_some()
            {
                return Err(invalid("truncate inode version or type mismatch"));
            }
        }
        // O(batch size) lookup for target after-images, avoiding a quadratic
        // scan of the inode list for every dentry in a grouped publication.
        let after_inodes: HashMap<_, _> = batch
            .inodes
            .iter()
            .map(|u| (u.file, u.after.as_ref()))
            .collect();
        let mut names = HashSet::new();
        for update in &batch.dentries {
            self.check_owner(update.parent, &update.name)?;
            let key = (parent_key(update.parent), update.name.clone());
            if !names.insert(key.clone()) {
                return Err(invalid("duplicate dentry in publication"));
            }
            if self.dentries.get(&key).map(|v| v.version) != update.expected_version {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "dentry version conflict",
                ));
            }
            if let Some(file) = update.after {
                self.manifest.validate_file_id(file)?;
                let inode = after_inodes
                    .get(&file)
                    .copied()
                    .flatten()
                    .or_else(|| self.inodes.get(&file).map(|v| &v.value));
                if inode.is_some_and(|i| i.metadata.is_dir() != update.after_is_directory) {
                    return Err(invalid("dentry kind disagrees with local inode"));
                }
            } else if update.after_is_directory {
                return Err(invalid("tombstone cannot be a directory"));
            } else if update.expected_version.is_none() {
                return Err(invalid("cannot remove an absent dentry"));
            }
        }
        let mut files = HashSet::new();
        for update in &batch.inodes {
            self.manifest.validate_file_id(update.file)?;
            if update.file.home_authority != self.authority || !files.insert(update.file) {
                return Err(invalid("duplicate or foreign inode publication"));
            }
            if self.inodes.get(&update.file).map(|v| v.version) != update.expected_version {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "inode version conflict",
                ));
            }
            match &update.after {
                Some(inode) => {
                    let metadata = &inode.metadata;
                    if metadata.ino != update.file.local_ino
                        || metadata.home_authority != Some(update.file.home_authority)
                        || metadata.home_generation != update.file.home_generation
                        || inode.control_epoch == 0
                        || metadata.symlink_target.is_some()
                        || metadata.is_symlink() != inode.symlink_target.is_some()
                        || inode.symlink_target.as_ref().is_some_and(|target| {
                            target.is_empty()
                                || target.len() > 4095
                                || target.contains(&0)
                                || metadata.size != target.len()
                        })
                        || metadata.is_dir() != inode.parent.is_some()
                        || (update.file == self.manifest.root() && !metadata.is_dir())
                    {
                        return Err(invalid("incomplete namespace inode identity or topology"));
                    }
                    if let Some(parent) = inode.parent {
                        self.manifest.validate_file_id(parent)?;
                        if (update.file == self.manifest.root()) != (parent == update.file) {
                            return Err(invalid("invalid root or self parent"));
                        }
                    }
                    if let Some(previous) = self.inodes.get(&update.file) {
                        if inode.symlink_target != previous.value.symlink_target {
                            return Err(invalid("namespace symlink target changed"));
                        }
                        if inode.control_epoch < previous.value.control_epoch {
                            return Err(invalid("namespace control epoch regressed"));
                        }
                        if metadata.get_file_type() != previous.value.metadata.get_file_type() {
                            return Err(invalid("namespace inode type changed"));
                        }
                        let permission_changed = metadata.mode != previous.value.metadata.mode
                            || metadata.uid != previous.value.metadata.uid
                            || metadata.gid != previous.value.metadata.gid;
                        if inode.control_epoch == previous.value.control_epoch
                            && (permission_changed
                                || (inode.parent != previous.value.parent
                                    && batch.control.is_none()))
                        {
                            return Err(invalid("permission change requires a new epoch; same-epoch topology requires a control decision"));
                        }
                        // A directory move changes parent identity, not permissions.
                        // The owning authority must verify the typed decision before
                        // appending its control-marked after-images to this journal.
                    } else {
                        if update.file.local_ino < self.next_inode {
                            return Err(invalid("namespace inode identity reuse"));
                        }
                        update
                            .file
                            .local_ino
                            .checked_add(1)
                            .ok_or_else(|| invalid("inode identity exhausted"))?;
                    }
                }
                None => {
                    if update.expected_version.is_none() || update.file == self.manifest.root() {
                        return Err(invalid("cannot remove absent or root inode"));
                    }
                }
            }
        }
        self.attribute_updates(batch)?;
        Ok(())
    }

    /// Replay exactly the next durably accepted batch. Recovery rejects holes
    /// and stale/repeated records rather than silently replaying a different
    /// history. No full-namespace clone, scan or path-prefix rewrite is needed.
    pub fn replay(&mut self, sequence: u64, batch: &NamespaceBatch) -> io::Result<()> {
        if self.sequence.checked_add(1) != Some(sequence) {
            return Err(invalid("namespace journal sequence discontinuity"));
        }
        self.check(batch)?;
        let attributes = self.attribute_updates(batch)?;
        for update in &batch.dentries {
            let key = (parent_key(update.parent), update.name.clone());
            if update.after_is_directory {
                self.directory_children.insert(key.clone());
            } else {
                self.directory_children.remove(&key);
            }
            match update.after {
                Some(file) => {
                    self.dentries.insert(
                        key,
                        Versioned {
                            version: sequence,
                            value: file,
                        },
                    );
                }
                None => {
                    self.dentries.remove(&key);
                }
            }
        }
        for update in &batch.inodes {
            match &update.after {
                Some(inode) => {
                    self.next_inode = self.next_inode.max(update.file.local_ino + 1);
                    self.inodes.insert(
                        update.file,
                        Versioned {
                            version: sequence,
                            value: inode.clone(),
                        },
                    );
                }
                None => {
                    self.inodes.remove(&update.file);
                }
            }
        }
        if let Some(intent) = &batch.truncate {
            self.truncates.insert(sequence, intent.clone());
            self.last_truncate.insert(intent.file, sequence);
        }
        if let Some(control) = &batch.control {
            self.applied_controls
                .insert(control.transaction, control.mutation_digest);
        }
        self.directory_attributes.extend(attributes);
        self.sequence = sequence;
        Ok(())
    }
}
