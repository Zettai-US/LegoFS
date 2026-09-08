use super::*;
use crate::authority_mesh::AuthorityMesh;
use badfs_common::serving_transport::internal::{AuthorityInternalOp, AuthorityInternalResponse};

impl NamespaceAuthority {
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

    async fn ensure_directory_view(&self, directory: &DirectoryHandle) -> Result<()> {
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
        enum Step {
            Reply(Result<NamespaceReply>),
            Resolve(NamespaceOp, DirectoryHandle),
        }
        let service = self.clone();
        let step = tokio::task::spawn_blocking(move || {
            let state = match service.state() {
                Ok(state) => state,
                Err(error) => return Step::Reply(Err(error)),
            };
            let directory = match &operation {
                NamespaceOp::Lookup { directory, .. }
                | NamespaceOp::CreateFile { directory, .. }
                | NamespaceOp::CreateDirectory { directory, .. }
                | NamespaceOp::CreateSymlink { directory, .. }
                | NamespaceOp::TraverseDirectory { directory, .. }
                | NamespaceOp::UnlinkFile { directory, .. }
                | NamespaceOp::ReadDirectoryAttributes { directory, .. }
                | NamespaceOp::ReadDirectoryPage { directory, .. } => Some(directory),
                NamespaceOp::ReadInode { .. } => None,
            };
            if let Some(directory) = directory {
                if !state.directories.contains_key(&directory.file()) {
                    let directory = directory.clone();
                    return Step::Resolve(operation, directory);
                }
            }
            // Warm admission and application use the original single lock;
            // waiting for WAL/application state never blocks a runtime worker.
            Step::Reply(service.execute_locked(state, operation))
        })
        .await
        .map_err(|_| Error::Io)?;
        match step {
            Step::Reply(reply) => reply,
            Step::Resolve(operation, directory) => {
                self.ensure_directory_view(&directory).await?;
                tokio::task::spawn_blocking(move || self.execute(operation))
                    .await
                    .map_err(|_| Error::Io)?
            }
        }
    }
}
