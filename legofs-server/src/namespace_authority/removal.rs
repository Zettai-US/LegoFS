//! Removal reservations are local to the parent-name owner. No ordinary child
//! operation visits the directory home or scans the authority transaction log.
use super::*;
use legofs_common::namespace::{DirectoryBarrierIntent, DirectoryRemoval};

type ReservedName = (FileId, Vec<u8>);

impl NamespaceAuthority {
    pub(super) async fn remove_directory(
        self: Arc<Self>,
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
    ) -> Result<NamespaceReply> {
        tokio::spawn(async move {
            self.ensure_directory_view(&directory).await?;
            let owner = self.clone();
            let (file, removal) = tokio::task::spawn_blocking(move || {
                let state = owner.state()?;
                if owner.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
                    return Err(Error::Errno(libc::EHOSTDOWN));
                }
                owner.admit(&state, &directory, &name, &cred, true)?;
                let entry = state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .lookup(directory.file(), &name)
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?;
                Ok((
                    entry.value,
                    DirectoryRemoval {
                        parent: directory,
                        name,
                        expected_version: entry.version,
                        cred,
                    },
                ))
            })
            .await
            .map_err(|_| Error::Io)??;
            let removed = if file.home_authority == self.authority {
                self.remove_directory_from_owner(self.authority, file, removal)
                    .await?
            } else {
                let mesh = self.mesh.get().ok_or(Error::NotSupported)?;
                use legofs_common::serving_transport::internal::{
                    AuthorityInternalOp, AuthorityInternalResponse,
                };
                match mesh
                    .call(
                        file.home_authority,
                        &AuthorityInternalOp::DirectoryRemove { file, removal },
                    )
                    .await
                {
                    Ok(AuthorityInternalResponse::Removed(result)) => result?,
                    _ => return Err(Error::Io),
                }
            };
            if removed != file {
                return Err(Error::Io);
            }
            Ok(NamespaceReply::Removed { file })
        })
        .await
        .map_err(|_| Error::Io)?
    }

    pub(crate) fn definite_removal_rejection(error: Error) -> bool {
        matches!(
            error,
            Error::NotFound
                | Error::NotDir
                | Error::NotEmpty
                | Error::PermissionDenied
                | Error::Invalid
                | Error::Exists
        ) || matches!(error, Error::Errno(code) if matches!(code, libc::ENOTEMPTY | libc::ESTALE | libc::EBUSY | libc::EPERM | libc::EOVERFLOW))
    }

    /// Once started, the authority owns progress through decision/application or
    /// durable rejection. Dropping the request waiter does not cancel this task.
    pub async fn remove_directory_from_owner(
        self: &Arc<Self>,
        source: u32,
        file: FileId,
        removal: DirectoryRemoval,
    ) -> Result<FileId> {
        let authority = self.clone();
        tokio::spawn(async move {
            let mesh = authority.mesh.get().cloned().ok_or(Error::NotSupported)?;
            let preparing = authority.clone();
            let intent = tokio::task::spawn_blocking(move || {
                preparing.prepare_directory_removal(source, file, removal)
            })
            .await
            .map_err(|_| Error::Io)??;
            match authority
                .advance_directory_barrier(intent.clone(), &mesh)
                .await
            {
                Ok(()) => Ok(file),
                Err(error) if Self::definite_removal_rejection(error) => {
                    // PREPARE was refused before this coordinator could commit.
                    // Only a durable ABORT, acknowledged by every peer, permits
                    // returning the business error with reservations released.
                    authority
                        .cancel_directory_barrier(intent.transaction, &mesh)
                        .await?;
                    Err(error)
                }
                Err(error) => Err(error),
            }
        })
        .await
        .map_err(|_| Error::Io)?
    }

    /// Start only at the inode home, on behalf of the authenticated name owner.
    /// The returned identity already has a durable local PREPARE; callers may
    /// now contact peers or explicitly abort, never infer rollback from timeout.
    pub fn prepare_directory_removal(
        &self,
        source: u32,
        file: FileId,
        removal: DirectoryRemoval,
    ) -> Result<DirectoryBarrierIntent> {
        if file.home_authority != self.authority
            || removal
                .parent
                .route(&self.manifest, &removal.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != source
        {
            return Err(Error::Invalid);
        }
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let (before, transaction) = {
            let state = self.state()?;
            let before = self.view_from_inode(&state, file)?;
            if before.removed {
                return Err(Error::NotFound);
            }
            let transaction = state
                .transactions
                .as_ref()
                .ok_or(Error::NotSupported)?
                .allocate_coordinator_transaction()
                .map_err(|_| Error::Io)?;
            (before, transaction)
        };
        let mut after = before.clone();
        after.handle = DirectoryHandle::new(
            &self.manifest,
            file,
            before
                .handle
                .control_epoch()
                .checked_add(1)
                .ok_or(Error::Errno(libc::EOVERFLOW))?,
        )
        .map_err(|_| Error::Invalid)?;
        after.removed = true;
        let changed_at = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Io)?
                .as_secs(),
        )
        .map_err(|_| Error::Errno(libc::EOVERFLOW))?;
        let intent = DirectoryBarrierIntent {
            format_version: 3,
            removal: Some(removal),
            require_empty: true,
            manifest: self.manifest.encode(),
            transaction,
            before,
            after,
            changed_at,
        };
        self.prepare_directory_barrier(self.authority, intent.clone())?;
        Ok(intent)
    }

    pub(super) fn validate_removal(
        &self,
        state: &State,
        intent: &DirectoryBarrierIntent,
        live: bool,
    ) -> Result<Option<ReservedName>> {
        let Some(removal) = &intent.removal else {
            return Ok(None);
        };
        let file = intent.before.handle.file();
        let shard = state.journal.state().map_err(|_| Error::Io)?;
        if file.home_authority == self.authority {
            let inode = shard
                .inode(file)
                .map_err(|_| Error::Io)?
                .ok_or(Error::NotFound)?;
            if inode.value.parent != Some(removal.parent.file()) || inode.value.metadata.nlink == 0
            {
                return Err(Error::Errno(libc::ESTALE));
            }
        }
        if removal
            .parent
            .route(&self.manifest, &removal.name)
            .map_err(|_| Error::Invalid)?
            .authority
            != self.authority
        {
            return Ok(None);
        }
        if live {
            let parent = self.admit_directory(state, &removal.parent, &removal.cred, true)?;
            if parent.mode & libc::S_ISVTX != 0
                && !removal.cred.is_root()
                && removal.cred.uid != parent.uid
                && removal.cred.uid != intent.before.uid
            {
                return Err(Error::Errno(libc::EPERM));
            }
        }
        let entry = shard
            .lookup(removal.parent.file(), &removal.name)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        if entry.value != file || entry.version != removal.expected_version {
            return Err(Error::Errno(libc::ESTALE));
        }
        if state
            .name_reservations
            .get(&removal.parent.file())
            .and_then(|names| names.get(removal.name.as_slice()))
            .is_some_and(|tx| *tx != intent.transaction)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        Ok(Some((removal.parent.file(), removal.name.clone())))
    }

    pub(super) fn reserve_removal(state: &mut State, key: Option<ReservedName>, tx: TxId) {
        if let Some((parent, name)) = key {
            state
                .name_reservations
                .entry(parent)
                .or_default()
                .insert(name, tx);
        }
    }

    pub(super) fn release_removal(state: &mut State, intent: &DirectoryBarrierIntent) {
        let Some(removal) = &intent.removal else {
            return;
        };
        let parent = removal.parent.file();
        if let Some(names) = state.name_reservations.get_mut(&parent) {
            if names.get(removal.name.as_slice()) == Some(&intent.transaction) {
                names.remove(removal.name.as_slice());
            }
            if names.is_empty() {
                state.name_reservations.remove(&parent);
            }
        }
    }

    pub(super) fn removal_dentries(
        &self,
        intent: &DirectoryBarrierIntent,
    ) -> Result<Vec<DentryUpdate>> {
        let Some(removal) = &intent.removal else {
            return Ok(vec![]);
        };
        if removal
            .parent
            .route(&self.manifest, &removal.name)
            .map_err(|_| Error::Invalid)?
            .authority
            != self.authority
        {
            return Ok(vec![]);
        }
        Ok(vec![DentryUpdate {
            parent: removal.parent.file(),
            name: removal.name.clone(),
            expected_version: Some(removal.expected_version),
            after: None,
            after_is_directory: false,
            modified_at: intent.changed_at,
        }])
    }
}
