//! Source-owner observations precede the occupied source->root request lane.
//! Root reads authoritative ancestry and allocates the durable transaction ID.
use super::*;
use legofs_common::namespace::{
    DirectoryMoveInode, DirectoryMoveIntent, DirectoryMoveReplacement, DirectoryMoveRequest,
    DirectoryTopologyEdge, FileLinkName,
};
use legofs_common::serving_transport::internal::{AuthorityInternalOp, AuthorityInternalResponse};

impl NamespaceAuthority {
    pub(crate) fn snapshot_move_inode(&self, file: FileId) -> Result<DirectoryMoveInode> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| Error::Invalid)?;
        if file.home_authority != self.authority {
            return Err(Error::Invalid);
        }
        let state = self.state()?;
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        Self::admit_inode(&state, file)?;
        if state
            .directories
            .get(&file)
            .is_some_and(|view| view.frozen.is_some())
        {
            return Err(Error::Errno(libc::EBUSY));
        }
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
        if inode.value.metadata.nlink == 0 {
            return Err(Error::NotFound);
        }
        Ok(DirectoryMoveInode {
            version: inode.version,
            view: self.view_from_inode(&state, file)?,
            parent: inode.value.parent.ok_or(Error::Io)?,
        })
    }

    async fn read_move_inode(self: &Arc<Self>, file: FileId) -> Result<DirectoryMoveInode> {
        let snapshot = if file.home_authority == self.authority {
            let home = self.clone();
            tokio::task::spawn_blocking(move || home.snapshot_move_inode(file))
                .await
                .map_err(|_| Error::Io)??
        } else {
            let mesh = self.mesh.get().ok_or(Error::NotSupported)?;
            match mesh
                .call(
                    file.home_authority,
                    &AuthorityInternalOp::MoveInode { file },
                )
                .await
            {
                Ok(AuthorityInternalResponse::MoveInode(result)) => result?,
                _ => return Err(Error::Io),
            }
        };
        if snapshot.view.handle.file() != file {
            return Err(Error::Io);
        }
        Ok(snapshot)
    }

    pub(crate) async fn snapshot_move_target(
        self: &Arc<Self>,
        peer: u32,
        source: FileLinkName,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<Option<(FileId, u64)>> {
        if source
            .directory
            .route(&self.manifest, &source.name)
            .map_err(|_| Error::Invalid)?
            .authority
            != peer
        {
            return Err(Error::Invalid);
        }
        self.snapshot_target_name(destination, cred).await
    }

    pub(super) async fn route_directory_move(
        self: &Arc<Self>,
        file: FileId,
        source: FileLinkName,
        source_version: u64,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<FileId> {
        let directory = self.read_move_inode(file).await?;
        let target_owner = destination
            .directory
            .route(&self.manifest, &destination.name)
            .map_err(|_| Error::Invalid)?
            .authority;
        let mesh = self.mesh.get().cloned().ok_or(Error::NotSupported)?;
        let target = if target_owner == self.authority {
            self.snapshot_move_target(
                self.authority,
                source.clone(),
                destination.clone(),
                cred.clone(),
            )
            .await?
        } else {
            match mesh
                .call(
                    target_owner,
                    &AuthorityInternalOp::MoveTarget {
                        source: source.clone(),
                        destination: destination.clone(),
                        cred: cred.clone(),
                    },
                )
                .await
            {
                Ok(AuthorityInternalResponse::MoveTarget(result)) => result?,
                _ => return Err(Error::Io),
            }
        };
        let replacement = if let Some((victim, name_version)) = target {
            Some(DirectoryMoveReplacement {
                name_version,
                inode: if victim == file {
                    directory.clone()
                } else {
                    self.read_move_inode(victim).await?
                },
            })
        } else {
            None
        };
        let mut handles = vec![source.directory.clone()];
        for handle in std::iter::once(&destination.directory)
            .chain(std::iter::once(&directory.view.handle))
            .chain(replacement.as_ref().map(|victim| &victim.inode.view.handle))
        {
            if !handles.contains(handle) {
                handles.push(handle.clone());
            }
        }
        let root = self.manifest.root().home_authority;
        // Resolve every handle while the source->root lane is still free. Root
        // later uses cache-only validation on this original request owner.
        self.warm_move_views(root, &handles, false).await?;
        let request = DirectoryMoveRequest {
            source,
            source_version,
            directory,
            destination,
            replacement,
            cred,
        };
        let moved = if root == self.authority {
            self.rename_directory_from_owner(self.authority, request)
                .await?
        } else {
            match mesh
                .call(root, &AuthorityInternalOp::MoveMutate { request })
                .await
            {
                Ok(AuthorityInternalResponse::DirectoryMoved(result)) => result?,
                _ => return Err(Error::Io),
            }
        };
        if moved != file {
            return Err(Error::Io);
        }
        Ok(moved)
    }

    pub async fn rename_directory_from_owner(
        self: &Arc<Self>,
        peer: u32,
        request: DirectoryMoveRequest,
    ) -> Result<FileId> {
        if self.authority != self.manifest.root().home_authority
            || request
                .source
                .directory
                .route(&self.manifest, &request.source.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != peer
            || request.source_version == 0
        {
            return Err(Error::Invalid);
        }
        for handle in [
            &request.source.directory,
            &request.destination.directory,
            &request.directory.view.handle,
        ] {
            handle
                .validate(&self.manifest, handle.control_epoch())
                .map_err(|_| Error::Invalid)?;
        }
        let root = self.clone();
        tokio::spawn(async move {
            let _order = root.topology_order.lock().await;
            let mesh = root.mesh.get().cloned().ok_or(Error::NotSupported)?;
            let store = root
                .state()?
                .transactions
                .clone()
                .ok_or(Error::NotSupported)?;
            if store.pending_topology().map_err(|_| Error::Io)?.is_some() {
                return Err(Error::Errno(libc::EBUSY));
            }
            let file = request.directory.view.handle.file();
            let mut visited = std::collections::HashSet::new();
            let mut ancestry = Vec::new();
            let mut current = request.destination.directory.file();
            loop {
                if current == file || !visited.insert(current) {
                    return Err(Error::Invalid);
                }
                let inode = root.read_move_inode(current).await?;
                ancestry.push(DirectoryTopologyEdge {
                    file: current,
                    parent: inode.parent,
                    version: inode.version,
                    control_epoch: inode.view.handle.control_epoch(),
                });
                if current == root.manifest.root() {
                    if inode.parent != current {
                        return Err(Error::Io);
                    }
                    break;
                }
                current = inode.parent;
            }
            let transaction = store
                .allocate_coordinator_transaction()
                .map_err(|_| Error::Io)?;
            let intent = DirectoryMoveIntent {
                format_version: 1,
                manifest: root.manifest.encode(),
                transaction,
                source: request.source,
                source_version: request.source_version,
                directory: request.directory,
                destination: request.destination,
                replacement: request.replacement,
                ancestry,
                cred: request.cred,
                changed_at: i64::try_from(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_err(|_| Error::Io)?
                        .as_secs(),
                )
                .map_err(|_| Error::Errno(libc::EOVERFLOW))?,
            };
            root.advance_move_steps(intent, &mesh).await?;
            Ok(file)
        })
        .await
        .map_err(|_| Error::Io)?
    }
}
