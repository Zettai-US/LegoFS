//! The source owner captures a name; the inode home constructs the transaction.
//! Target name and inode snapshots are observations, rechecked by PREPARE.
use super::*;
use legofs_common::namespace::{FileLinkName, FileRenameIntent, RenameInode, RenameReplacement};
use legofs_common::serving_transport::internal::{AuthorityInternalOp, AuthorityInternalResponse};

impl NamespaceAuthority {
    pub(crate) fn snapshot_rename_inode(&self, file: FileId) -> Result<RenameInode> {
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
        let inode = state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .inode(file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        let metadata = &inode.value.metadata;
        if metadata.nlink == 0 {
            return Err(Error::NotFound);
        }
        Ok(RenameInode {
            file,
            version: inode.version,
            nlink: metadata.nlink,
            mode: metadata.mode,
            uid: metadata.uid,
            gid: metadata.gid,
        })
    }

    /// Only the name is read here. Calling back to an inode home from this
    /// dispatcher could depend on the lane occupied by the original request.
    pub(crate) async fn snapshot_rename_target(
        self: &Arc<Self>,
        peer: u32,
        source_file: FileId,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<Option<(FileId, u64)>> {
        self.manifest
            .validate_file_id(source_file)
            .map_err(|_| Error::Invalid)?;
        if peer != source_file.home_authority
            || destination
                .directory
                .route(&self.manifest, &destination.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != self.authority
        {
            return Err(Error::Invalid);
        }
        self.snapshot_target_name(destination, cred).await
    }

    pub(super) async fn snapshot_target_name(
        self: &Arc<Self>,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<Option<(FileId, u64)>> {
        if destination
            .directory
            .route(&self.manifest, &destination.name)
            .map_err(|_| Error::Invalid)?
            .authority
            != self.authority
        {
            return Err(Error::Invalid);
        }
        self.ensure_directory_view(&destination.directory).await?;
        let service = self.clone();
        tokio::task::spawn_blocking(move || {
            let state = service.state()?;
            if service.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
                return Err(Error::Errno(libc::EHOSTDOWN));
            }
            service.admit(
                &state,
                &destination.directory,
                &destination.name,
                &cred,
                true,
            )?;
            Ok(state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .lookup(destination.directory.file(), &destination.name)
                .map_err(|_| Error::Invalid)?
                .map(|entry| (entry.value, entry.version)))
        })
        .await
        .map_err(|_| Error::Io)?
    }

    pub async fn rename_file_from_owner(
        self: &Arc<Self>,
        peer: u32,
        file: FileId,
        source: FileLinkName,
        source_version: u64,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<FileId> {
        // Authenticate before remote observations or starting owned mutation.
        if file.home_authority != self.authority
            || source
                .directory
                .route(&self.manifest, &source.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != peer
        {
            return Err(Error::Invalid);
        }
        let service = self.clone();
        tokio::spawn(async move {
            let mesh = service.mesh.get().cloned().ok_or(Error::NotSupported)?;
            let home = service.clone();
            let inode = tokio::task::spawn_blocking(move || home.snapshot_rename_inode(file))
                .await
                .map_err(|_| Error::Io)??;
            if inode.mode & libc::S_IFMT == libc::S_IFDIR {
                return Err(Error::NotSupported);
            }
            let target_owner = destination
                .directory
                .route(&service.manifest, &destination.name)
                .map_err(|_| Error::Invalid)?
                .authority;
            let target = if target_owner == service.authority {
                service
                    .snapshot_rename_target(
                        service.authority,
                        file,
                        destination.clone(),
                        cred.clone(),
                    )
                    .await?
            } else {
                match mesh
                    .call(
                        target_owner,
                        &AuthorityInternalOp::RenameTarget {
                            source_file: file,
                            destination: destination.clone(),
                            cred: cred.clone(),
                        },
                    )
                    .await
                {
                    Ok(AuthorityInternalResponse::RenameTarget(result)) => result?,
                    _ => return Err(Error::Io),
                }
            };
            let replacement = if let Some((victim, name_version)) = target {
                let actual = if victim == file {
                    inode.clone()
                } else if victim.home_authority == service.authority {
                    let home = service.clone();
                    tokio::task::spawn_blocking(move || home.snapshot_rename_inode(victim))
                        .await
                        .map_err(|_| Error::Io)??
                } else {
                    match mesh
                        .call(
                            victim.home_authority,
                            &AuthorityInternalOp::RenameInode { file: victim },
                        )
                        .await
                    {
                        Ok(AuthorityInternalResponse::RenameInode(result)) => result?,
                        _ => return Err(Error::Io),
                    }
                };
                if actual.file != victim {
                    return Err(Error::Io);
                }
                if actual.mode & libc::S_IFMT == libc::S_IFDIR {
                    return Err(Error::IsDir);
                }
                Some(RenameReplacement {
                    name_version,
                    inode: actual,
                })
            } else {
                None
            };
            // Local name roles need views before taking the application lock.
            for name in [&source, &destination] {
                if name
                    .directory
                    .route(&service.manifest, &name.name)
                    .map_err(|_| Error::Invalid)?
                    .authority
                    == service.authority
                {
                    service.ensure_directory_view(&name.directory).await?;
                }
            }
            let home = service.clone();
            let intent = tokio::task::spawn_blocking(move || {
                let transaction = home
                    .state()?
                    .transactions
                    .as_ref()
                    .ok_or(Error::NotSupported)?
                    .allocate_coordinator_transaction()
                    .map_err(|_| Error::Io)?;
                let intent = FileRenameIntent {
                    format_version: 1,
                    manifest: home.manifest.encode(),
                    transaction,
                    source,
                    source_version,
                    inode,
                    destination,
                    replacement,
                    cred,
                    changed_at: i64::try_from(
                        SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map_err(|_| Error::Io)?
                            .as_secs(),
                    )
                    .map_err(|_| Error::Errno(libc::EOVERFLOW))?,
                };
                home.prepare_file_rename(home.authority, intent.clone())?;
                Ok::<_, Error>(intent)
            })
            .await
            .map_err(|_| Error::Io)??;
            match service.advance_file_rename(intent.clone(), &mesh).await {
                Ok(()) => Ok(file),
                Err(error) if Self::definite_removal_rejection(error) => {
                    service
                        .cancel_file_rename(intent.transaction, &mesh)
                        .await?;
                    Err(error)
                }
                Err(error) => Err(error),
            }
        })
        .await
        .map_err(|_| Error::Io)?
    }

    /// Owning both source routing and home coordination prevents cancellation
    /// from abandoning prepared state merely because the caller stops waiting.
    pub async fn rename_file(
        self: Arc<Self>,
        source: FileLinkName,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<FileId> {
        tokio::spawn(async move {
            self.ensure_directory_view(&source.directory).await?;
            let owner = self.clone();
            let (file, source_version, source, cred, is_directory) =
                tokio::task::spawn_blocking(move || {
                    let state = owner.state()?;
                    if owner.gate.current().map_err(|_| Error::Io)?.state
                        != ServingGateState::Serving
                    {
                        return Err(Error::Errno(libc::EHOSTDOWN));
                    }
                    owner.admit(&state, &source.directory, &source.name, &cred, true)?;
                    let (entry, is_directory) = state
                        .journal
                        .state()
                        .map_err(|_| Error::Io)?
                        .lookup_with_kind(source.directory.file(), &source.name)
                        .map_err(|_| Error::Invalid)?
                        .ok_or(Error::NotFound)?;
                    Ok::<_, Error>((entry.value, entry.version, source, cred, is_directory))
                })
                .await
                .map_err(|_| Error::Io)??;
            if is_directory {
                return self
                    .route_directory_move(file, source, source_version, destination, cred)
                    .await;
            }
            let result = if file.home_authority == self.authority {
                self.rename_file_from_owner(
                    self.authority,
                    file,
                    source,
                    source_version,
                    destination,
                    cred,
                )
                .await?
            } else {
                let mesh = self.mesh.get().ok_or(Error::NotSupported)?;
                match mesh
                    .call(
                        file.home_authority,
                        &AuthorityInternalOp::RenameMutate {
                            file,
                            source: source,
                            source_version: source_version,
                            destination,
                            cred: cred,
                        },
                    )
                    .await
                {
                    Ok(AuthorityInternalResponse::Renamed(result)) => result?,
                    _ => return Err(Error::Io),
                }
            };
            if result != file {
                return Err(Error::Io);
            }
            Ok(file)
        })
        .await
        .map_err(|_| Error::Io)?
    }
}
