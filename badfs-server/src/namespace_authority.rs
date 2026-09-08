//! Authority-local command application and directory admission. Peer control
//! must authenticate the source and durably decide barriers before installing a
//! committed view. These methods are deliberately absent from the client codec.
//! On restart all views start closed; they are reinstalled only after control
//! recovery. No timeout, client handle, or local restart grants permission.

mod coordinator;
mod create;
mod directory_barrier;
mod resolve;
use crate::authority_transaction::AuthorityTransactionStore;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use badfs_common::cred::Cred;
use badfs_common::error::Error;
use badfs_common::metadata::metadata::Metadata;
use badfs_common::namespace::{
    DentryUpdate, DirectoryHandle, InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal,
    NamespaceManifest, NamespaceOp, NamespaceReply,
};
use badfs_common::serving_transport::direct_metadata::{
    CxlDirectMetadataStore, DirectDentryTarget, DirectMetadataMutation,
};
use badfs_common::serving_transport::gate::{CxlServingGate, ServingGateState};
use badfs_common::serving_transport::internal::{DentryKey, FileId, TxId};

type Result<T> = std::result::Result<T, Error>;

pub use badfs_common::namespace::DirectoryView;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DirectoryFreezeAck {
    pub directory: FileId,
    pub epoch: u64,
    pub transaction: TxId,
    pub authority: u32,
    pub serving_incarnation: u64,
}

struct DirectoryAdmission {
    view: DirectoryView,
    frozen: Option<TxId>,
    last_install: Option<DirectoryFreezeAck>,
}

struct State {
    transactions: Option<Arc<AuthorityTransactionStore>>,
    journal: NamespaceJournal,
    data: Option<crate::namespace_data::NamespaceData>,
    directories: HashMap<FileId, DirectoryAdmission>,
    failed: bool,
}

pub struct NamespaceAuthority {
    manifest: NamespaceManifest,
    authority: u32,
    incarnation: u64,
    publisher: Arc<CxlDirectMetadataStore>,
    gate: CxlServingGate,
    state: Mutex<State>,
    directory_installed: tokio::sync::Notify,
    mesh: std::sync::OnceLock<Arc<crate::authority_mesh::AuthorityMesh>>,
    directory_resolution: [tokio::sync::Mutex<()>; 256],
}

impl NamespaceAuthority {
    /// Assemble the identity namespace from its exclusively opened WAL before
    /// any client lane is admitted. The serving gate selects fresh construction
    /// or the exact authorized clean recovery path.
    pub fn from_journal(
        mut journal: NamespaceJournal,
        mapping: Arc<badfs_common::fabric_mapping::FabricRegionMapping>,
        layout: badfs_common::serving_transport::layout::ServingRegionLayout,
        incarnation: u64,
    ) -> Result<Self> {
        let shard = journal.state().map_err(|_| Error::Io)?;
        let manifest = shard.manifest().clone();
        let authority = shard.authority();
        let gate = CxlServingGate::open(
            mapping.clone(),
            layout,
            authority,
            manifest.format_generation(),
        )
        .map_err(|_| Error::Invalid)?;
        let current = gate.current().map_err(|_| Error::Io)?;
        if incarnation == 0 || current.serving_incarnation != incarnation {
            return Err(Error::Invalid);
        }
        let publisher = match current.state {
            ServingGateState::AdmissionClosed => CxlDirectMetadataStore::initialize_namespace(
                mapping,
                layout,
                authority,
                incarnation,
                manifest,
            ),
            ServingGateState::Recovering => CxlDirectMetadataStore::open_namespace_successor(
                mapping,
                layout,
                authority,
                manifest,
                &mut journal,
            ),
            _ => return Err(Error::Invalid),
        }
        .map_err(|_| Error::Io)?;
        Self::new(journal, publisher, incarnation)
    }

    pub fn new(
        journal: NamespaceJournal,
        mut publisher: CxlDirectMetadataStore,
        incarnation: u64,
    ) -> Result<Self> {
        let shard = journal.state().map_err(|_| Error::Io)?;
        if incarnation == 0
            || publisher.namespace_identity() != Some((shard.manifest(), shard.authority()))
        {
            return Err(Error::Invalid);
        }
        let gate = publisher.open_namespace_gate().map_err(|_| Error::Io)?;
        let before = gate.current().map_err(|_| Error::Io)?;
        if before.serving_incarnation != incarnation
            || !matches!(
                before.state,
                ServingGateState::AdmissionClosed | ServingGateState::Recovering
            )
        {
            return Err(Error::Invalid);
        }
        publisher.rebuild_namespace(shard).map_err(|_| Error::Io)?;
        if gate.current().map_err(|_| Error::Io)? != before {
            publisher.disable().map_err(|_| Error::Io)?;
            return Err(Error::Invalid);
        }
        Ok(Self {
            manifest: shard.manifest().clone(),
            authority: shard.authority(),
            incarnation,
            publisher: Arc::new(publisher),
            gate,
            directory_installed: tokio::sync::Notify::new(),
            mesh: std::sync::OnceLock::new(),
            directory_resolution: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
            state: Mutex::new(State {
                transactions: None,
                journal,
                data: None,
                directories: HashMap::new(),
                failed: false,
            }),
        })
    }

    pub(crate) fn attach_data(&self, data: crate::namespace_data::NamespaceData) -> Result<()> {
        let mut state = self.state()?;
        if !data
            .storage
            .matches_namespace(&self.manifest, self.authority)
            || state.data.is_some()
            || self.gate.current().map_err(|_| Error::Io)?.state
                != ServingGateState::AdmissionClosed
        {
            return Err(Error::Invalid);
        }
        state.data = Some(data);
        Ok(())
    }

    /// Local data-state inspection. Filesystem access still requires OFD and
    /// credential admission; this is not a transport operation.
    pub fn data_file_info(
        &self,
        file: FileId,
    ) -> Result<badfs_common::lifecycle::LifecycleFileInfo> {
        let state = self.state()?;
        state
            .data
            .as_ref()
            .ok_or(Error::Invalid)?
            .storage
            .file_info(file)
    }

    pub(crate) fn accepts_transport(
        &self,
        mapping: &badfs_common::fabric_mapping::FabricRegionMapping,
        layout: badfs_common::serving_transport::layout::ServingRegionLayout,
        authority: u32,
        format: u32,
        require_serving: bool,
    ) -> bool {
        self.authority == authority
            && self.manifest.format_generation() == format
            && self.publisher.namespace_mapping_matches(mapping, layout)
            && self.gate.current().is_ok_and(|gate| {
                (!require_serving || gate.state == ServingGateState::Serving)
                    && gate.state != ServingGateState::CleanStopped
                    && gate.serving_incarnation == self.incarnation
            })
    }

    pub(crate) fn matches_bootstrap_manifest(
        &self,
        request: &badfs_common::serving_transport::namespace_bootstrap::NamespaceBootstrapRequest,
    ) -> bool {
        request.matches_manifest(&self.manifest)
    }

    pub fn authority(&self) -> u32 {
        self.authority
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        let state = self.state.lock().map_err(|_| Error::Io)?;
        if self
            .gate
            .current()
            .map_err(|_| Error::Io)?
            .serving_incarnation
            != self.incarnation
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        if state.failed {
            return Err(Error::Io);
        }
        state.journal.state().map_err(|_| Error::Io)?;
        Ok(state)
    }

    pub fn directory_view(&self, file: FileId) -> Result<DirectoryView> {
        let state = self.state()?;
        self.view_from_inode(&state, file)
    }

    pub(crate) async fn wait_directory_install(&self, file: FileId) -> Result<()> {
        loop {
            let notified = self.directory_installed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state()?;
                if let Some(view) = state.directories.get(&file) {
                    return if view.frozen.is_none() {
                        Ok(())
                    } else {
                        Err(Error::Errno(libc::ESTALE))
                    };
                }
            }
            notified.await;
        }
    }

    fn view_from_inode(&self, state: &State, file: FileId) -> Result<DirectoryView> {
        let inode = state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .inode(file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        if !inode.value.metadata.is_dir() {
            return Err(Error::NotDir);
        }
        Ok(DirectoryView {
            handle: DirectoryHandle::new(&self.manifest, file, inode.value.control_epoch)
                .map_err(|_| Error::Invalid)?,
            mode: inode.value.metadata.mode,
            uid: inode.value.metadata.uid,
            gid: inode.value.metadata.gid,
        })
    }

    fn check_home(&self, source: u32, view: &DirectoryView) -> Result<()> {
        view.handle
            .validate(&self.manifest, view.handle.control_epoch())
            .map_err(|_| Error::Invalid)?;
        if source != view.handle.file().home_authority || view.mode & libc::S_IFMT != libc::S_IFDIR
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Called only by recovered, authenticated directory-home control. A second
    /// initial install may acknowledge the identical active view, but cannot
    /// overwrite an epoch or reopen a frozen view.
    pub fn install_directory_from_home(&self, source: u32, view: DirectoryView) -> Result<()> {
        self.check_home(source, &view)?;
        let mut state = self.state()?;
        if source == self.authority && self.view_from_inode(&state, view.handle.file())? != view {
            return Err(Error::Invalid);
        }
        if let Some(current) = state.directories.get(&view.handle.file()) {
            return if current.frozen.is_none() && current.view == view {
                Ok(())
            } else {
                Err(Error::Errno(libc::ESTALE))
            };
        }
        state.directories.insert(
            view.handle.file(),
            DirectoryAdmission {
                view,
                frozen: None,
                last_install: None,
            },
        );
        self.directory_installed.notify_waiters();
        Ok(())
    }

    /// Taking the same authority application lock drains all earlier admitted
    /// commands before this acknowledgement. Unrelated authorities do not share
    /// that lock. The coordinator must retain the exact incarnation in its proof.
    pub fn freeze_directory(
        &self,
        source: u32,
        directory: FileId,
        epoch: u64,
        transaction: TxId,
    ) -> Result<DirectoryFreezeAck> {
        transaction.validate().map_err(|_| Error::Invalid)?;
        if source != directory.home_authority
            || transaction.coordinator_authority != source
            || transaction.coordinator_generation != self.manifest.format_generation()
        {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        if state.transactions.is_some() {
            return Err(Error::NotSupported);
        }
        let current = state
            .directories
            .get_mut(&directory)
            .ok_or(Error::Errno(libc::ESTALE))?;
        if current.view.handle.control_epoch() != epoch
            || current.frozen.is_some_and(|t| t != transaction)
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        current.frozen = Some(transaction);
        Ok(DirectoryFreezeAck {
            directory,
            epoch,
            transaction,
            authority: self.authority,
            serving_incarnation: self.incarnation,
        })
    }

    /// Local half of an already durably committed, all-participant barrier.
    /// It is not a coordinator decision or a way for clients to change modes.
    pub fn install_committed_directory(
        &self,
        source: u32,
        view: DirectoryView,
        frozen: DirectoryFreezeAck,
    ) -> Result<()> {
        self.check_home(source, &view)?;
        let mut state = self.state()?;
        if state.transactions.is_some() {
            return Err(Error::NotSupported);
        }
        let current = state
            .directories
            .get(&view.handle.file())
            .ok_or(Error::Errno(libc::ESTALE))?;
        if current.frozen.is_none() && current.view == view && current.last_install == Some(frozen)
        {
            return Ok(());
        }
        if frozen.authority != self.authority
            || frozen.serving_incarnation != self.incarnation
            || frozen.directory != view.handle.file()
            || current.frozen != Some(frozen.transaction)
            || current.view.handle.control_epoch() != frozen.epoch
            || frozen.epoch.checked_add(1) != Some(view.handle.control_epoch())
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        if source == self.authority {
            let inode = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .inode(view.handle.file())
                .map_err(|_| Error::Invalid)?
                .ok_or(Error::NotFound)?;
            if inode.value.control_epoch != frozen.epoch {
                return Err(Error::Errno(libc::ESTALE));
            }
            let mut after = inode.value.clone();
            after.control_epoch = view.handle.control_epoch();
            after.metadata.mode = view.mode;
            after.metadata.uid = view.uid;
            after.metadata.gid = view.gid;
            after.metadata.ctime = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Io)?
                .as_secs() as i64;
            let batch = NamespaceBatch {
                dentries: vec![],
                inodes: vec![InodeUpdate {
                    file: view.handle.file(),
                    expected_version: Some(inode.version),
                    after: Some(after),
                }],
            };
            self.commit(&mut state, &batch)?;
        }
        state.directories.insert(
            view.handle.file(),
            DirectoryAdmission {
                view,
                frozen: None,
                last_install: Some(frozen),
            },
        );
        Ok(())
    }

    fn admit(
        &self,
        state: &State,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
        mutation: bool,
    ) -> Result<DirectoryView> {
        if directory
            .route(&self.manifest, name)
            .map_err(|_| Error::Invalid)?
            .authority
            != self.authority
        {
            return Err(Error::Invalid);
        }
        self.admit_directory(state, directory, cred, mutation)
    }

    fn admit_directory(
        &self,
        state: &State,
        directory: &DirectoryHandle,
        cred: &Cred,
        mutation: bool,
    ) -> Result<DirectoryView> {
        self.admit_directory_access(
            state,
            directory,
            cred,
            libc::X_OK | if mutation { libc::W_OK } else { 0 },
        )
    }

    fn admit_directory_access(
        &self,
        state: &State,
        directory: &DirectoryHandle,
        cred: &Cred,
        want: i32,
    ) -> Result<DirectoryView> {
        let current = state
            .directories
            .get(&directory.file())
            .ok_or(Error::Errno(libc::ESTALE))?;
        directory
            .validate(&self.manifest, current.view.handle.control_epoch())
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        if current.frozen.is_some() {
            return Err(Error::Errno(libc::EBUSY));
        }
        if !cred.check_access(
            current.view.mode,
            current.view.uid,
            current.view.gid,
            want as u32,
        ) {
            return Err(Error::PermissionDenied);
        }
        Ok(current.view.clone())
    }

    fn commit(&self, state: &mut State, batch: &NamespaceBatch) -> Result<()> {
        // An uncertain WAL/publish result must not be reported as an abort or
        // followed by more requests. Recovery decides the accepted prefix.
        state.failed = true;
        state.journal.append(batch).map_err(|_| Error::Io)?;
        if let Some(data) = &state.data {
            for update in &batch.inodes {
                if update.expected_version.is_none()
                    && update.after.as_ref().is_some_and(|inode| {
                        inode.metadata.mode & libc::S_IFMT as u32 == libc::S_IFREG as u32
                    })
                {
                    if data
                        .storage
                        .materialize(&state.journal, update.file)
                        .is_err()
                    {
                        let _ = self.publisher.disable();
                        return Err(Error::Io);
                    }
                }
            }
        }
        let mut publications = Vec::with_capacity(batch.dentries.len() + batch.inodes.len());
        for update in &batch.inodes {
            let inode = update.after.as_ref().ok_or(Error::NotSupported)?;
            publications.push(DirectMetadataMutation::Inode {
                file: update.file,
                metadata: inode.metadata.clone(),
                layout_root: 0,
            });
        }
        for update in &batch.dentries {
            publications.push(DirectMetadataMutation::Dentry {
                key: DentryKey::new(update.parent, &update.name).map_err(|_| Error::Invalid)?,
                target: update
                    .after
                    .map_or(DirectDentryTarget::Tombstone, DirectDentryTarget::Present),
            });
        }
        if self.publisher.publish_batch(&publications).is_err() {
            let _ = self.publisher.disable();
            return Err(Error::Io);
        }
        state.failed = false;
        Ok(())
    }

    pub fn execute(&self, operation: NamespaceOp) -> Result<NamespaceReply> {
        self.execute_locked(self.state()?, operation)
    }

    fn execute_locked(
        &self,
        mut state: std::sync::MutexGuard<'_, State>,
        operation: NamespaceOp,
    ) -> Result<NamespaceReply> {
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Io)?
            .as_secs() as i64;
        match operation {
            NamespaceOp::ReadDirectoryPage {
                directory,
                cred,
                cursor,
                limit,
            } => {
                use badfs_common::namespace::{
                    NamespaceDirectoryCursor, NamespaceDirectoryEntry, NamespaceDirectoryPage,
                    NAMESPACE_DIRECTORY_PAGE_LIMIT,
                };
                self.admit_directory_access(&state, &directory, &cred, libc::R_OK)?;
                if limit == 0 || limit > NAMESPACE_DIRECTORY_PAGE_LIMIT {
                    return Err(Error::Invalid);
                }
                if let Some(cursor) = &cursor {
                    cursor
                        .validate(&self.manifest, &directory, self.authority)
                        .map_err(|_| Error::Invalid)?;
                }
                let shard = state.journal.state().map_err(|_| Error::Io)?;
                let mut entries = shard
                    .entries(
                        directory.file(),
                        cursor.as_ref().map(|c| c.after()),
                        limit as usize + 1,
                    )
                    .map_err(|_| Error::Io)?;
                let more = entries.len() > limit as usize;
                entries.truncate(limit as usize);
                let next = if more {
                    Some(
                        NamespaceDirectoryCursor::new(
                            &self.manifest,
                            directory.clone(),
                            self.authority,
                            entries.last().ok_or(Error::Io)?.0.clone(),
                        )
                        .map_err(|_| Error::Io)?,
                    )
                } else {
                    None
                };
                Ok(NamespaceReply::DirectoryPage(NamespaceDirectoryPage {
                    version: shard
                        .directory_attributes(directory.file())
                        .map_err(|_| Error::Io)?
                        .version,
                    directory,
                    authority: self.authority,
                    next,
                    entries: entries
                        .into_iter()
                        .map(|(name, entry)| NamespaceDirectoryEntry {
                            name,
                            file: entry.value,
                            version: entry.version,
                        })
                        .collect(),
                }))
            }
            NamespaceOp::ReadDirectoryAttributes { directory, cred } => {
                self.admit_directory(&state, &directory, &cred, false)?;
                let shard = state.journal.state().map_err(|_| Error::Io)?;
                let attributes = shard
                    .directory_attributes(directory.file())
                    .map_err(|_| Error::Io)?;
                let inode = if directory.file().home_authority == self.authority {
                    Some(
                        shard
                            .inode(directory.file())
                            .map_err(|_| Error::Io)?
                            .ok_or(Error::NotFound)?
                            .value
                            .clone(),
                    )
                } else {
                    None
                };
                Ok(NamespaceReply::DirectoryAttributes {
                    directory,
                    authority: self.authority,
                    attributes,
                    inode,
                })
            }
            NamespaceOp::ReadInode { file } => {
                let inode = state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .inode(file)
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?;
                Ok(NamespaceReply::Inode(inode.value.clone()))
            }
            NamespaceOp::Lookup {
                directory,
                name,
                cred,
            } => {
                self.admit(&state, &directory, &name, &cred, false)?;
                let shard = state.journal.state().map_err(|_| Error::Io)?;
                let file = shard
                    .lookup(directory.file(), &name)
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?
                    .value;
                let inode = if file.home_authority == self.authority {
                    shard
                        .inode(file)
                        .map_err(|_| Error::Io)?
                        .map(|i| i.value.clone())
                } else {
                    None
                };
                Ok(NamespaceReply::Entry { file, inode })
            }
            NamespaceOp::CreateFile {
                directory,
                name,
                cred,
                mode,
            } => self.create_entry(
                &mut state,
                directory,
                name,
                cred,
                create::CreateKind::File(mode),
                now,
            ),
            NamespaceOp::CreateDirectory {
                directory,
                name,
                cred,
                mode,
            } => self.create_entry(
                &mut state,
                directory,
                name,
                cred,
                create::CreateKind::Directory(mode),
                now,
            ),
            NamespaceOp::CreateSymlink {
                directory,
                name,
                cred,
                target,
            } => self.create_entry(
                &mut state,
                directory,
                name,
                cred,
                create::CreateKind::Symlink(target),
                now,
            ),
            NamespaceOp::TraverseDirectory {
                directory,
                cred,
                parent,
            } => {
                if directory.file().home_authority != self.authority {
                    return Err(Error::Invalid);
                }
                self.admit_directory(&state, &directory, &cred, false)?;
                let shard = state.journal.state().map_err(|_| Error::Io)?;
                let current = shard
                    .inode(directory.file())
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?;
                let file = if parent {
                    current.value.parent.ok_or(Error::NotDir)?
                } else {
                    directory.file()
                };
                let inode = if file.home_authority == self.authority {
                    shard
                        .inode(file)
                        .map_err(|_| Error::Io)?
                        .map(|i| i.value.clone())
                } else {
                    None
                };
                Ok(NamespaceReply::Entry { file, inode })
            }
            NamespaceOp::UnlinkFile {
                directory,
                name,
                cred,
            } => {
                let view = self.admit(&state, &directory, &name, &cred, true)?;
                let shard = state.journal.state().map_err(|_| Error::Io)?;
                let entry = shard
                    .lookup(directory.file(), &name)
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?;
                let file = entry.value;
                if file.home_authority != self.authority {
                    return Err(Error::NotSupported);
                }
                let existing = shard.inode(file).map_err(|_| Error::Io)?.ok_or(Error::Io)?;
                if existing.value.metadata.is_dir() {
                    return Err(Error::IsDir);
                }
                if view.mode & libc::S_ISVTX != 0
                    && !cred.is_root()
                    && cred.uid != view.uid
                    && cred.uid != existing.value.metadata.uid
                {
                    return Err(Error::Errno(libc::EPERM));
                }
                let mut inode = existing.value.clone();
                inode.metadata.nlink = inode.metadata.nlink.checked_sub(1).ok_or(Error::Io)?;
                inode.metadata.ctime = now;
                let batch = NamespaceBatch {
                    dentries: vec![DentryUpdate {
                        after_is_directory: false,
                        modified_at: now,
                        parent: directory.file(),
                        name,
                        expected_version: Some(entry.version),
                        after: None,
                    }],
                    inodes: vec![InodeUpdate {
                        file,
                        expected_version: Some(existing.version),
                        after: Some(inode),
                    }],
                };
                self.commit(&mut state, &batch)?;
                // Final unlink retains the inode. OFD/data reclamation requires
                // its own proof and is never inferred from nlink reaching zero.
                Ok(NamespaceReply::Removed { file })
            }
        }
    }
}
