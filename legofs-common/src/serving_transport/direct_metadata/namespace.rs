//! Component operations for an identity namespace. These read published facts;
//! they do not authorize a path walk, establish directory permission barriers,
//! or retain an OFD. Those service-layer responsibilities cannot be inferred
//! from a successful metadata read.

use super::*;
use crate::namespace::NamespaceManifest;

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DirectNamespaceRead<T> {
    Hit(T),
    NotFound,
    /// The current cut cannot establish an answer. No timeout or bounded spin
    /// converts this into absence, permission, transaction abort or reclamation.
    Unavailable,
}

impl CxlDirectMetadataStore {
    pub fn namespace_mapping_matches(
        &self,
        mapping: &FabricRegionMapping,
        layout: ServingRegionLayout,
    ) -> bool {
        self.namespace_manifest.is_some()
            && self.layout == layout
            && std::ptr::eq(self.mapping.as_ref(), mapping)
    }

    pub fn namespace_identity(&self) -> Option<(&NamespaceManifest, u32)> {
        self.namespace_manifest
            .as_ref()
            .map(|manifest| (manifest, self.authority_id))
    }

    pub fn open_namespace_gate(&self) -> io::Result<CxlServingGate> {
        if self.namespace_manifest.is_none() {
            return Err(invalid("legacy publisher has no identity namespace gate"));
        }
        CxlServingGate::open(
            self.mapping.clone(),
            self.layout,
            self.authority_id,
            self.format_generation,
        )
        .map_err(|_| invalid("identity namespace gate unavailable"))
    }
    /// Rebuild only while this pristine publisher is exclusively owned and
    /// admission is closed. The durable shard is the source of truth; no legacy
    /// path aliases or remote-parent metadata copies are manufactured.
    pub fn rebuild_namespace(
        &mut self,
        shard: &crate::namespace::NamespaceShard,
    ) -> io::Result<()> {
        self.rebuild_namespace_with_data(shard, |_| Ok(None))
    }

    /// Overlay only data-owned regular-file attributes from recovered lifecycle
    /// state. Namespace ownership, permissions, links and identity stay in WAL.
    /// The caller excludes all data publication until this rebuild completes.
    pub fn rebuild_namespace_with_data(
        &mut self,
        shard: &crate::namespace::NamespaceShard,
        mut attributes: impl FnMut(
            FileId,
        )
            -> io::Result<Option<crate::lifecycle::LifecycleFileAttributes>>,
    ) -> io::Result<()> {
        let manifest = self
            .namespace_manifest
            .as_ref()
            .ok_or_else(|| invalid("legacy publisher cannot rebuild an identity namespace"))?;
        if manifest != shard.manifest() || self.authority_id != shard.authority() {
            return Err(invalid("namespace rebuild identity mismatch"));
        }
        let gate = CxlServingGate::open(
            self.mapping.clone(),
            self.layout,
            self.authority_id,
            self.format_generation,
        )
        .map_err(|_| invalid("namespace rebuild gate unavailable"))?;
        if !matches!(
            gate.current()
                .map_err(|_| invalid("namespace rebuild gate invalid"))?
                .state,
            ServingGateState::AdmissionClosed | ServingGateState::Recovering
        ) {
            return Err(invalid("namespace rebuild requires closed admission"));
        }
        if self
            .writer
            .get_mut()
            .map_err(|_| invalid("namespace publisher poisoned"))?
            .root
            .publication_sequence
            != self.namespace_initial_sequence
        {
            return Err(invalid("namespace rebuild requires a pristine publisher"));
        }
        if self.authority_id == manifest.root().home_authority
            && shard.inode(manifest.root())?.is_none()
        {
            return Err(invalid("namespace root inode missing from durable shard"));
        }
        let result = (|| {
            let mut batch = Vec::with_capacity(64);
            for (file, inode) in shard.inodes() {
                let mut metadata = inode.value.metadata.clone();
                if metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32 {
                    if let Some(data) = attributes(file)? {
                        if data.size > i64::MAX as u64 {
                            return Err(invalid("recovered namespace file size exceeds off_t"));
                        }
                        metadata.size = usize::try_from(data.size)
                            .map_err(|_| invalid("recovered namespace file size exceeds usize"))?;
                        metadata.mtime = data.mtime;
                        metadata.ctime = metadata.ctime.max(data.ctime);
                    }
                }
                batch.push(DirectMetadataMutation::Inode {
                    file,
                    metadata,
                    layout_root: 0,
                });
                if batch.len() == 64 {
                    self.publish_batch(&batch)?;
                    batch.clear();
                }
            }
            for (parent, name, entry) in shard.dentries() {
                batch.push(DirectMetadataMutation::Dentry {
                    key: DentryKey::new(parent, name)
                        .map_err(|_| invalid("invalid durable namespace dentry"))?,
                    target: DirectDentryTarget::Present(entry.value),
                });
                if batch.len() == 64 {
                    self.publish_batch(&batch)?;
                    batch.clear();
                }
            }
            self.publish_batch(&batch)
        })();
        if result.is_err() {
            // Never expose a partly rebuilt index by opening the serving gate.
            // A fresh runtime segment is required after a failed rebuild.
            self.disable()?;
        }
        result
    }

    pub fn initialize_namespace(
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority_id: u32,
        segment_generation: u64,
        manifest: NamespaceManifest,
    ) -> io::Result<Self> {
        if !manifest.authorities().contains(&authority_id) {
            return Err(invalid("namespace publisher is not a manifest member"));
        }
        Self::initialize_impl(
            mapping,
            layout,
            authority_id,
            manifest.format_generation(),
            segment_generation,
            manifest.root(),
            Some(manifest),
        )
    }
}

impl CxlDirectMetadataReader {
    /// A namespace payload capability owns its own immutable index lifetime.
    /// It need not enter the dentry grace domain on every read, but it must
    /// still reject a disabled publisher. Normal updates leave this anchor
    /// even; disable makes it odd permanently for this serving incarnation.
    pub fn namespace_payload_ready(&self, lane: &ClientLane) -> io::Result<bool> {
        if !std::ptr::eq(self.mapping.as_ref(), lane.mapping()) {
            return Err(invalid("namespace payload reader/lane mismatch"));
        }
        Ok(self.mapping.load_u64(
            self.layout.metadata_anchor_offset + ROOT_SEQUENCE_RELATIVE,
            Ordering::Acquire,
        )? & 1
            == 0)
    }

    fn namespace_read<T>(
        &self,
        lane: &ClientLane,
        manifest: &NamespaceManifest,
        read: impl FnOnce(DirectMetadataRootSnapshot) -> io::Result<DirectNamespaceRead<T>>,
    ) -> io::Result<DirectNamespaceRead<T>> {
        // The grace slot must protect the mapping actually being read. Require
        // the reader to use the lane's Arc, not a separately supplied mapping
        // with an indistinguishable numeric layout/generation.
        if !std::ptr::eq(self.mapping.as_ref(), lane.mapping())
            || self.format_generation != manifest.format_generation()
            || !manifest.authorities().contains(&self.authority_id)
        {
            return Err(invalid("namespace reader/lane/manifest identity mismatch"));
        }
        let admission = match lane.enter_direct_metadata_read() {
            Ok(admission) => admission,
            Err(_) => return Ok(DirectNamespaceRead::Unavailable),
        };
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        let gate = match self.gate.current() {
            Ok(gate) if gate.state == ServingGateState::Serving => gate,
            _ => return Ok(DirectNamespaceRead::Unavailable),
        };
        self.root_loads.fetch_add(1, Ordering::Relaxed);
        let root = match load_root(&self.mapping, self.layout)? {
            Some(root)
                if root.state == DirectMetadataRootState::Ready
                    && root.authority_id == self.authority_id
                    && root.format_generation == self.format_generation
                    && root.layout_digest == self.layout.layout_digest()
                    && root.namespace_fingerprint == Some(manifest.fingerprint())
                    && root.root_file_id == manifest.root() =>
            {
                root
            }
            _ => return Ok(DirectNamespaceRead::Unavailable),
        };
        admission
            .capture(root.grace_sequence)
            .map_err(|_| invalid("cannot capture namespace reader grace"))?;
        let result = read(root)?;
        self.root_loads.fetch_add(1, Ordering::Relaxed);
        self.gate_loads.fetch_add(1, Ordering::Relaxed);
        if load_root(&self.mapping, self.layout)? != Some(root)
            || self.gate.current().ok() != Some(gate)
        {
            return Ok(DirectNamespaceRead::Unavailable);
        }
        Ok(result)
    }

    /// Check the exact namespace root under the lane's reader admission and
    /// before/after gate validation. Bootstrap uses this before exposing a lane.
    pub fn validate_namespace_binding(
        &self,
        lane: &ClientLane,
        manifest: &NamespaceManifest,
    ) -> io::Result<bool> {
        Ok(matches!(
            self.namespace_read(lane, manifest, |_| Ok(DirectNamespaceRead::Hit(())))?,
            DirectNamespaceRead::Hit(())
        ))
    }

    pub fn lookup_component(
        &self,
        lane: &ClientLane,
        manifest: &NamespaceManifest,
        parent: FileId,
        name: &[u8],
    ) -> io::Result<DirectNamespaceRead<FileId>> {
        if manifest.route(parent, name)?.authority != self.authority_id {
            return Err(invalid("namespace component routed to wrong authority"));
        }
        let digest = dentry_key_digest(parent, name)?;
        self.namespace_read(lane, manifest, |root| {
            for probe in 0..DIRECT_METADATA_MAX_PROBES {
                let offset = dentry_probe_offset(self.layout, root.dentry_capacity, digest, probe)?;
                self.dentry_cell_loads.fetch_add(1, Ordering::Relaxed);
                let bytes = self
                    .mapping
                    .read(offset, DIRECT_METADATA_DENTRY_BYTES as usize)?;
                if bytes.iter().all(|byte| *byte == 0) {
                    return Ok(DirectNamespaceRead::NotFound);
                }
                let cell = match DirectDentryCell::decode_le(&bytes) {
                    Ok(cell) => cell,
                    Err(_) => return Ok(DirectNamespaceRead::Unavailable),
                };
                if cell.segment_generation != root.segment_generation {
                    return Ok(DirectNamespaceRead::NotFound);
                }
                if cell.cell_generation > root.publication_sequence {
                    return Ok(DirectNamespaceRead::Unavailable);
                }
                if cell.parent != parent || cell.key_digest != digest {
                    continue;
                }
                return Ok(match cell.state {
                    DirectDentryState::Tombstone => DirectNamespaceRead::NotFound,
                    DirectDentryState::Fallback => DirectNamespaceRead::Unavailable,
                    DirectDentryState::Present => {
                        if manifest.validate_file_id(cell.child).is_err() {
                            DirectNamespaceRead::Unavailable
                        } else {
                            DirectNamespaceRead::Hit(cell.child)
                        }
                    }
                });
            }
            Ok(DirectNamespaceRead::Unavailable)
        })
    }

    pub fn read_namespace_inode(
        &self,
        lane: &ClientLane,
        manifest: &NamespaceManifest,
        file: FileId,
    ) -> io::Result<DirectNamespaceRead<DirectInodeRecord>> {
        manifest.validate_file_id(file)?;
        if file.home_authority != self.authority_id {
            return Err(invalid("namespace inode routed to wrong home"));
        }
        self.namespace_read(lane, manifest, |root| {
            let offset = match inode_record_offset(self.layout, file.local_ino) {
                Ok(offset) => offset,
                Err(_) => return Ok(DirectNamespaceRead::Unavailable),
            };
            self.inode_record_loads.fetch_add(1, Ordering::Relaxed);
            let bytes = self
                .mapping
                .read(offset, DIRECT_METADATA_INODE_BYTES as usize)?;
            match DirectInodeRecord::decode_le(&bytes, offset) {
                Ok(record)
                    if record.file_id == file && record.version <= root.publication_sequence =>
                {
                    Ok(DirectNamespaceRead::Hit(record))
                }
                _ => Ok(DirectNamespaceRead::Unavailable),
            }
        })
    }
}
