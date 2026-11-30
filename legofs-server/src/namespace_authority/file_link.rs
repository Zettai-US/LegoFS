//! Role-local file transaction admission and application. No client opcode
//! activates this adapter; direct-reader visibility needs separate integration.
use super::*;
use legofs_common::namespace::{FileLinkIntent, FileLinkKind, FileLinkName};
use legofs_common::serving_transport::internal::{DurableStreamRef, PreparedParticipant};

impl NamespaceAuthority {
    fn validate_file_intent(&self, intent: &FileLinkIntent) -> Result<()> {
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest
            || !intent
                .participants()
                .map_err(|_| Error::Invalid)?
                .contains_key(&self.authority)
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn local_file_names<'a>(&self, intent: &'a FileLinkIntent) -> Result<Vec<&'a FileLinkName>> {
        let mut names = vec![&intent.source];
        if let FileLinkKind::Link { destination } = &intent.kind {
            names.push(destination);
        }
        names
            .into_iter()
            .filter_map(
                |name| match name.directory.route(&self.manifest, &name.name) {
                    Ok(route) if route.authority == self.authority => Some(Ok(name)),
                    Ok(_) => None,
                    Err(_) => Some(Err(Error::Invalid)),
                },
            )
            .collect()
    }

    fn check_file_reservations(&self, state: &State, intent: &FileLinkIntent) -> Result<()> {
        for name in self.local_file_names(intent)? {
            if state
                .name_reservations
                .get(&name.directory.file())
                .and_then(|names| names.get(&name.name))
                .is_some_and(|tx| *tx != intent.transaction)
            {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        if intent.file.home_authority == self.authority
            && state
                .inode_reservations
                .get(&intent.file)
                .is_some_and(|tx| *tx != intent.transaction)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        Ok(())
    }

    fn owns_file_reservations(&self, state: &State, intent: &FileLinkIntent) -> Result<bool> {
        Ok(self.local_file_names(intent)?.iter().all(|name| {
            state
                .name_reservations
                .get(&name.directory.file())
                .and_then(|names| names.get(&name.name))
                == Some(&intent.transaction)
        }) && (intent.file.home_authority != self.authority
            || state.inode_reservations.get(&intent.file) == Some(&intent.transaction)))
    }

    fn reserve_file(&self, state: &mut State, intent: &FileLinkIntent) -> Result<()> {
        self.check_file_reservations(state, intent)?;
        for name in self.local_file_names(intent)? {
            state
                .name_reservations
                .entry(name.directory.file())
                .or_default()
                .insert(name.name.clone(), intent.transaction);
        }
        if intent.file.home_authority == self.authority {
            state
                .inode_reservations
                .insert(intent.file, intent.transaction);
        }
        Ok(())
    }

    fn release_file(&self, state: &mut State, intent: &FileLinkIntent) -> Result<()> {
        for name in self.local_file_names(intent)? {
            if let Some(names) = state.name_reservations.get_mut(&name.directory.file()) {
                if names.get(&name.name) == Some(&intent.transaction) {
                    names.remove(&name.name);
                }
                if names.is_empty() {
                    state.name_reservations.remove(&name.directory.file());
                }
            }
        }
        if state.inode_reservations.get(&intent.file) == Some(&intent.transaction) {
            state.inode_reservations.remove(&intent.file);
        }
        Ok(())
    }

    pub(super) fn admit_inode(state: &State, file: FileId) -> Result<()> {
        if state.inode_reservations.contains_key(&file) {
            return Err(Error::Errno(libc::EBUSY));
        }
        Ok(())
    }

    pub(super) fn check_reserved_batch(state: &State, batch: &NamespaceBatch) -> Result<()> {
        let own = batch.control.as_ref().map(|control| control.transaction);
        for inode in &batch.inodes {
            if state
                .inode_reservations
                .get(&inode.file)
                .is_some_and(|tx| Some(*tx) != own)
            {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        for dentry in &batch.dentries {
            if state
                .name_reservations
                .get(&dentry.parent)
                .and_then(|names| names.get(&dentry.name))
                .is_some_and(|tx| Some(*tx) != own)
            {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        Ok(())
    }

    pub(super) fn restore_file_transactions(
        &self,
        state: &mut State,
        store: &AuthorityTransactionStore,
    ) -> Result<()> {
        for recovered in store.file_links().map_err(|_| Error::Io)? {
            state.failed = true;
            let intent = &recovered.intent;
            self.validate_file_intent(intent)?;
            if recovered.aborted {
                continue;
            }
            let applied = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(intent.transaction);
            if applied.is_some() {
                if !recovered.committed || applied != Some(intent.digest().map_err(|_| Error::Io)?)
                {
                    return Err(Error::Io);
                }
                continue;
            }
            intent
                .publication(state.journal.state().map_err(|_| Error::Io)?)
                .map_err(|_| Error::Errno(libc::ESTALE))?;
            self.reserve_file(state, intent)?;
            if recovered.committed {
                self.apply_file_locked(state, intent)?;
            }
        }
        state.failed = true;
        Ok(())
    }

    pub fn prepare_file_link(
        &self,
        source: u32,
        intent: FileLinkIntent,
    ) -> Result<PreparedParticipant> {
        self.validate_file_intent(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        // A repeated prepare for an applied decision must not reserve new names
        // or validate obsolete before-images after later namespace mutations.
        if let Ok(previous) = store.file_link(intent.transaction) {
            if previous.intent != intent || previous.aborted {
                return Err(Error::Errno(libc::ESTALE));
            }
            let applied = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(intent.transaction);
            if applied != Some(intent.digest().map_err(|_| Error::Invalid)?)
                && !self.owns_file_reservations(&state, &intent)?
            {
                return Err(Error::Io);
            }
            return Ok(previous.prepared);
        }
        self.check_file_reservations(&state, &intent)?;
        for name in self.local_file_names(&intent)? {
            let is_unlink = matches!(intent.kind, FileLinkKind::Unlink);
            let mutation = is_unlink || name != &intent.source;
            let view = self.admit_directory(&state, &name.directory, &intent.cred, mutation)?;
            if is_unlink
                && view.mode & libc::S_ISVTX != 0
                && !intent.cred.is_root()
                && intent.cred.uid != view.uid
                && intent.cred.uid != intent.inode_uid
            {
                return Err(Error::Errno(libc::EPERM));
            }
        }
        let shard = state.journal.state().map_err(|_| Error::Io)?;
        let roles = intent.participants().map_err(|_| Error::Invalid)?;
        let role = roles.get(&self.authority).ok_or(Error::Invalid)?;
        if role.source
            && shard
                .lookup(intent.source.directory.file(), &intent.source.name)
                .map_err(|_| Error::Io)?
                .is_none()
        {
            return Err(Error::NotFound);
        }
        if role.destination {
            if let FileLinkKind::Link { destination } = &intent.kind {
                if shard
                    .lookup(destination.directory.file(), &destination.name)
                    .map_err(|_| Error::Io)?
                    .is_some()
                {
                    return Err(Error::Exists);
                }
            }
        }
        intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        // Definitive store checks precede reservation. Any uncertain append
        // keeps these exact keys reserved until replay or a durable decision.
        let reserved = intent.clone();
        store
            .prepare_file_link_with_admission(intent, || {
                self.reserve_file(&mut state, &reserved)
                    .expect("validated file reservations");
            })
            .map_err(|_| Error::Io)
    }

    pub fn abort_file_with_decision(
        &self,
        source: u32,
        intent: FileLinkIntent,
        decision: Option<DurableStreamRef>,
    ) -> Result<()> {
        self.validate_file_intent(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .record_file_abort(intent.clone(), decision)
            .map_err(|_| Error::Io)?;
        self.release_file(&mut state, &intent)
    }

    pub fn import_file_link(&self, transaction: TxId, decision: DurableStreamRef) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .import_file_commit(transaction, decision)
            .map_err(|_| Error::Io)?;
        let recovered = store.file_link(transaction).map_err(|_| Error::Io)?;
        self.apply_file_locked(&mut state, &recovered.intent)
    }

    pub fn apply_file_link(&self, transaction: TxId) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        let recovered = store.file_link(transaction).map_err(|_| Error::Io)?;
        if !recovered.committed {
            return Err(Error::Errno(libc::EBUSY));
        }
        self.apply_file_locked(&mut state, &recovered.intent)
    }

    fn apply_file_locked(&self, state: &mut State, intent: &FileLinkIntent) -> Result<()> {
        self.validate_file_intent(intent)?;
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        match state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .applied_control(intent.transaction)
        {
            Some(prior) if prior == digest => return self.release_file(state, intent),
            Some(_) => return Err(Error::Io),
            None => (),
        }
        if !self.owns_file_reservations(state, intent)? {
            return Err(Error::Io);
        }
        let batch = intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        self.commit(state, &batch)?;
        self.release_file(state, intent)
    }
}

impl NamespaceAuthority {
    /// Construct the intent at the inode home; callers supply name identity,
    /// never the inode's link count, metadata version, or a coordinator TxId.
    pub fn prepare_file_from_owner(
        &self,
        source_authority: u32,
        file: FileId,
        source: FileLinkName,
        source_version: u64,
        kind: FileLinkKind,
        cred: Cred,
    ) -> Result<FileLinkIntent> {
        if file.home_authority != self.authority
            || source
                .directory
                .route(&self.manifest, &source.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != source_authority
        {
            return Err(Error::Invalid);
        }
        let intent = {
            let state = self.state()?;
            Self::admit_inode(&state, file)?;
            let inode = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .inode(file)
                .map_err(|_| Error::Invalid)?
                .ok_or(Error::NotFound)?;
            if inode.value.metadata.is_dir() {
                return Err(if matches!(kind, FileLinkKind::Link { .. }) {
                    Error::Errno(libc::EPERM)
                } else {
                    Error::IsDir
                });
            }
            if inode.value.metadata.nlink == 0 {
                return Err(Error::NotFound);
            }
            let transaction = state
                .transactions
                .as_ref()
                .ok_or(Error::NotSupported)?
                .allocate_coordinator_transaction()
                .map_err(|_| Error::Io)?;
            FileLinkIntent {
                format_version: 1,
                manifest: self.manifest.encode(),
                transaction,
                source,
                source_version,
                file,
                inode_version: inode.version,
                before_nlink: inode.value.metadata.nlink,
                inode_mode: inode.value.metadata.mode,
                inode_uid: inode.value.metadata.uid,
                inode_gid: inode.value.metadata.gid,
                cred,
                changed_at: i64::try_from(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_err(|_| Error::Io)?
                        .as_secs(),
                )
                .map_err(|_| Error::Errno(libc::EOVERFLOW))?,
                kind,
            }
        };
        // Recheck all before-images under admission; no retry invents a newer
        // source version if another operation changed the captured name.
        self.prepare_file_link(self.authority, intent.clone())?;
        Ok(intent)
    }

    pub(crate) async fn ensure_file_views(&self, intent: &FileLinkIntent) -> Result<()> {
        self.validate_file_intent(intent)?;
        for name in self.local_file_names(intent)? {
            self.ensure_directory_view(&name.directory).await?;
        }
        Ok(())
    }

    /// The owned task outlives the caller's waiter. Only a durable rejection
    /// acknowledged by all roles releases admission before returning an error.
    pub async fn mutate_file_from_owner(
        self: &Arc<Self>,
        source_authority: u32,
        file: FileId,
        source: FileLinkName,
        source_version: u64,
        kind: FileLinkKind,
        cred: Cred,
    ) -> Result<FileId> {
        let authority = self.clone();
        tokio::spawn(async move {
            let mesh = authority.mesh.get().cloned().ok_or(Error::NotSupported)?;
            // Resolve only name roles hosted here; remote roles resolve at their
            // own dispatcher. No warm ordinary operation broadcasts a view.
            for name in std::iter::once(&source).chain(match &kind {
                FileLinkKind::Link { destination } => Some(destination),
                FileLinkKind::Unlink => None,
            }) {
                if name
                    .directory
                    .route(&authority.manifest, &name.name)
                    .map_err(|_| Error::Invalid)?
                    .authority
                    == authority.authority
                {
                    authority.ensure_directory_view(&name.directory).await?;
                }
            }
            let preparing = authority.clone();
            let intent = tokio::task::spawn_blocking(move || {
                preparing.prepare_file_from_owner(
                    source_authority,
                    file,
                    source,
                    source_version,
                    kind,
                    cred,
                )
            })
            .await
            .map_err(|_| Error::Io)??;
            match authority.advance_file_link(intent.clone(), &mesh).await {
                Ok(()) => Ok(file),
                Err(error) if Self::definite_removal_rejection(error) => {
                    authority
                        .cancel_file_link(intent.transaction, &mesh)
                        .await?;
                    Err(error)
                }
                Err(error) => Err(error),
            }
        })
        .await
        .map_err(|_| Error::Io)?
    }
}

impl NamespaceAuthority {
    pub(super) async fn link_file(
        self: Arc<Self>,
        source: FileLinkName,
        destination: FileLinkName,
        cred: Cred,
    ) -> Result<NamespaceReply> {
        tokio::spawn(async move {
            self.ensure_directory_view(&source.directory).await?;
            let owner = self.clone();
            let capture = source.clone();
            let credentials = cred.clone();
            let (file, version) = tokio::task::spawn_blocking(move || {
                let state = owner.state()?;
                if owner.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
                    return Err(Error::Errno(libc::EHOSTDOWN));
                }
                owner.admit(
                    &state,
                    &capture.directory,
                    &capture.name,
                    &credentials,
                    false,
                )?;
                let entry = state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .lookup(capture.directory.file(), &capture.name)
                    .map_err(|_| Error::Invalid)?
                    .ok_or(Error::NotFound)?;
                Ok((entry.value, entry.version))
            })
            .await
            .map_err(|_| Error::Io)??;
            if source.directory.file() == destination.directory.file()
                && source.name == destination.name
            {
                let owner = self.clone();
                let target = destination.clone();
                let credentials = cred.clone();
                tokio::task::spawn_blocking(move || {
                    let state = owner.state()?;
                    owner.admit(&state, &target.directory, &target.name, &credentials, true)?;
                    Err::<(), _>(Error::Exists)
                })
                .await
                .map_err(|_| Error::Io)??;
            }
            let file = self
                .route_file_mutation(
                    file,
                    source,
                    version,
                    FileLinkKind::Link { destination },
                    cred,
                )
                .await?;
            Ok(NamespaceReply::Entry { file, inode: None })
        })
        .await
        .map_err(|_| Error::Io)?
    }

    pub(super) async fn route_file_mutation(
        self: Arc<Self>,
        file: FileId,
        source: FileLinkName,
        source_version: u64,
        kind: FileLinkKind,
        cred: Cred,
    ) -> Result<FileId> {
        tokio::spawn(async move {
            let result = if file.home_authority == self.authority {
                self.mutate_file_from_owner(
                    self.authority,
                    file,
                    source,
                    source_version,
                    kind,
                    cred,
                )
                .await?
            } else {
                use legofs_common::serving_transport::internal::{
                    AuthorityInternalOp, AuthorityInternalResponse,
                };
                let mesh = self.mesh.get().ok_or(Error::NotSupported)?;
                match mesh
                    .call(
                        file.home_authority,
                        &AuthorityInternalOp::FileMutate {
                            file,
                            source,
                            source_version,
                            kind,
                            cred,
                        },
                    )
                    .await
                {
                    Ok(AuthorityInternalResponse::FileMutated(result)) => result?,
                    _ => return Err(Error::Io),
                }
            };
            if result != file {
                return Err(Error::Io);
            }
            Ok(result)
        })
        .await
        .map_err(|_| Error::Io)?
    }
}
