use super::*;
use crate::authority_mesh::AuthorityMesh;
use legofs_common::serving_transport::internal::{AuthorityInternalOp, AuthorityInternalResponse};

impl NamespaceAuthority {
    /// A warm lookup does no WAL or retirement work. If either state lock is
    /// occupied, leave the operation intact for the existing blocking executor.
    /// Admission, permission epochs and transaction reservations are unchanged.
    pub(super) fn try_warm_lookup(
        &self,
        operation: &NamespaceOp,
    ) -> Result<Option<NamespaceReply>> {
        let NamespaceOp::Lookup {
            directory,
            name,
            cred,
        } = operation
        else {
            return Ok(None);
        };
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::Io),
        };
        self.validate_state(&state)?;
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        if !state.directories.contains_key(&directory.file()) {
            return Ok(None);
        }
        self.admit(&state, directory, name, cred, false)?;
        let shard = state.journal.state().map_err(|_| Error::Io)?;
        let file = shard
            .lookup(directory.file(), name)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?
            .value;
        let inode = if file.home_authority == self.authority {
            match shard.inode(file).map_err(|_| Error::Io)? {
                Some(inode) => {
                    let Some(inode) =
                        self.try_project_data_attributes(file, inode.value.clone())?
                    else {
                        return Ok(None);
                    };
                    Some(inode)
                }
                None => None,
            }
        } else {
            None
        };
        Ok(Some(NamespaceReply::Entry { file, inode }))
    }

    pub fn attach_mesh(&self, mesh: Arc<AuthorityMesh>) -> Result<()> {
        self.check_mesh(&mesh)?;
        self.mesh.set(mesh).map_err(|_| Error::Invalid)
    }

    /// Trusted peer lookup reads only the directory's authoritative inode/view.
    /// It neither installs a view supplied by a client nor grants an OFD.
    pub fn resolve_directory_view(&self, file: FileId) -> Result<DirectoryView> {
        let state = self.state()?;
        if file.home_authority != self.authority {
            return Err(Error::Invalid);
        }
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        if state
            .directories
            .get(&file)
            .is_some_and(|view| view.frozen.is_some())
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        self.view_from_inode(&state, file)
    }

    pub(super) async fn ensure_directory_view(&self, directory: &DirectoryHandle) -> Result<()> {
        directory
            .validate(&self.manifest, directory.control_epoch())
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        if self.state()?.directories.contains_key(&directory.file()) {
            return Ok(());
        }
        // A fixed-size table serializes cold misses only, without retaining an
        // unbounded lock object per guessed FileId. Warm operations skip it.
        let stripe = (directory.file().local_ino ^ u64::from(directory.file().home_authority))
            as usize
            % self.directory_resolution.len();
        let _resolution = self.directory_resolution[stripe].lock().await;
        if self.state()?.directories.contains_key(&directory.file()) {
            return Ok(());
        }
        let home = directory.file().home_authority;
        let view = if home == self.authority {
            self.resolve_directory_view(directory.file())?
        } else {
            let mesh = self.mesh.get().ok_or(Error::NotSupported)?;
            match mesh
                .call(
                    home,
                    &AuthorityInternalOp::DirectoryResolve {
                        file: directory.file(),
                    },
                )
                .await
                .map_err(|_| Error::Io)?
            {
                AuthorityInternalResponse::DirectoryView(Ok(view)) => view,
                AuthorityInternalResponse::DirectoryView(Err(error)) => return Err(error),
                _ => return Err(Error::Io),
            }
        };
        if view.handle.file() != directory.file() {
            return Err(Error::Invalid);
        }
        // Install rechecks the current local epoch/freeze under the same mutex
        // as PREPARE. A delayed pre-barrier reply cannot overwrite that state.
        self.install_directory_from_home(home, view)
    }

    pub async fn execute_serving(
        self: Arc<Self>,
        operation: NamespaceOp,
    ) -> Result<NamespaceReply> {
        if let Some(reply) = self.try_warm_lookup(&operation)? {
            return Ok(reply);
        }
        if let NamespaceOp::RenameFile {
            source,
            destination,
            cred,
        } = operation
        {
            let file = self.rename_file(source, destination, cred).await?;
            return Ok(NamespaceReply::Entry { file, inode: None });
        }
        if let NamespaceOp::LinkFile {
            source,
            destination,
            cred,
        } = operation
        {
            return self.link_file(source, destination, cred).await;
        }
        if let NamespaceOp::RemoveDirectory {
            directory,
            name,
            cred,
        } = operation
        {
            return self.remove_directory(directory, name, cred).await;
        }
        enum Step {
            Reply(Result<NamespaceReply>),
            Resolve(NamespaceOp, DirectoryHandle),
            ForeignUnlink(FileId, u64, legofs_common::namespace::FileLinkName, Cred),
        }
        let service = self.clone();
        let step = tokio::task::spawn_blocking(move || {
            let mut state = match service.state() {
                Ok(state) => state,
                Err(error) => return Step::Reply(Err(error)),
            };
            let directory = match &operation {
                NamespaceOp::Lookup { directory, .. }
                | NamespaceOp::CreateFile { directory, .. }
                | NamespaceOp::CreateOpenFile { directory, .. }
                | NamespaceOp::CreateDirectory { directory, .. }
                | NamespaceOp::CreateSymlink { directory, .. }
                | NamespaceOp::TraverseDirectory { directory, .. }
                | NamespaceOp::UnlinkFile { directory, .. }
                | NamespaceOp::RemoveDirectory { directory, .. }
                | NamespaceOp::ReadDirectoryAttributes { directory, .. }
                | NamespaceOp::ReadDirectoryPage { directory, .. } => Some(directory),
                NamespaceOp::SyncFilesystem
                | NamespaceOp::RenameFile { .. }
                | NamespaceOp::LinkFile { .. }
                | NamespaceOp::ReadInode { .. }
                | NamespaceOp::OpenFile { .. }
                | NamespaceOp::CloseFile { .. }
                | NamespaceOp::AcquireFileRead { .. }
                | NamespaceOp::ReleaseFileRead { .. }
                | NamespaceOp::AcquireByteRead { .. }
                | NamespaceOp::AcquireReads { .. }
                | NamespaceOp::ReleaseReads { .. }
                | NamespaceOp::AcquireWriteArena { .. }
                | NamespaceOp::CommitWrites { .. }
                | NamespaceOp::ReleaseWriteArena { .. }
                | NamespaceOp::SubmitWriteReceipts { .. }
                | NamespaceOp::TruncateFile { .. }
                | NamespaceOp::SyncFile { .. }
                | NamespaceOp::SelectWriteGeometry { .. }
                | NamespaceOp::ReadFileInfo { .. } => None,
            };
            if let Some(directory) = directory {
                if !state.directories.contains_key(&directory.file()) {
                    let directory = directory.clone();
                    return Step::Resolve(operation, directory);
                }
            }
            if let NamespaceOp::UnlinkFile {
                directory,
                name,
                cred,
            } = operation
            {
                let captured = match service.capture_unlink(&state, directory, name, cred) {
                    Ok(captured) => captured,
                    Err(error) => return Step::Reply(Err(error)),
                };
                if captured.file.home_authority != service.authority {
                    return Step::ForeignUnlink(
                        captured.file,
                        captured.version,
                        captured.source,
                        captured.cred,
                    );
                }
                return Step::Reply(service.unlink_local(&mut state, captured));
            }
            // Warm admission and application use the original single lock;
            // waiting for WAL/application state never blocks a runtime worker.
            Step::Reply(service.execute_locked(state, operation))
        })
        .await
        .map_err(|_| Error::Io)?;
        match step {
            Step::Reply(reply) => reply,
            Step::ForeignUnlink(file, version, source, cred) => {
                let result = self
                    .route_file_mutation(
                        file,
                        source,
                        version,
                        legofs_common::namespace::FileLinkKind::Unlink,
                        cred,
                    )
                    .await?;
                Ok(NamespaceReply::Removed { file: result })
            }
            Step::Resolve(operation, directory) => {
                self.ensure_directory_view(&directory).await?;
                Box::pin(self.execute_serving(operation)).await
            }
        }
    }
}
