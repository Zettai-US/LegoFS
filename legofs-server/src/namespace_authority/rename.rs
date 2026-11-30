//! Role-local rename reservations. Ordinary admission uses the same bounded
//! name/inode indexes as link/unlink; no authority history scan is added.
use super::reservations::ReservationKeys;
use super::*;
use legofs_common::namespace::FileRenameIntent;
use legofs_common::serving_transport::internal::{DurableStreamRef, PreparedParticipant};
impl NamespaceAuthority {
    fn rename_keys(&self, intent: &FileRenameIntent) -> Result<ReservationKeys> {
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest
            || !intent
                .participants()
                .map_err(|_| Error::Invalid)?
                .contains_key(&self.authority)
        {
            return Err(Error::Invalid);
        }
        let mut keys = ReservationKeys {
            names: Vec::new(),
            inodes: Vec::new(),
        };
        for name in [&intent.source, &intent.destination] {
            if name
                .directory
                .route(&self.manifest, &name.name)
                .map_err(|_| Error::Invalid)?
                .authority
                == self.authority
            {
                let key = (name.directory.file(), name.name.clone());
                if !keys.names.contains(&key) {
                    keys.names.push(key);
                }
            }
        }
        for file in std::iter::once(intent.inode.file)
            .chain(intent.replacement.as_ref().map(|r| r.inode.file))
        {
            if file.home_authority == self.authority && !keys.inodes.contains(&file) {
                keys.inodes.push(file);
            }
        }
        Ok(keys)
    }
    pub(crate) async fn ensure_rename_views(&self, intent: &FileRenameIntent) -> Result<()> {
        self.rename_keys(intent)?;
        for name in [&intent.source, &intent.destination] {
            if name
                .directory
                .route(&self.manifest, &name.name)
                .map_err(|_| Error::Invalid)?
                .authority
                == self.authority
            {
                self.ensure_directory_view(&name.directory).await?;
            }
        }
        Ok(())
    }
    pub fn prepare_file_rename(
        &self,
        source: u32,
        intent: FileRenameIntent,
    ) -> Result<PreparedParticipant> {
        let keys = self.rename_keys(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        if let Ok(previous) = store.file_rename(intent.transaction) {
            if previous.intent != intent || previous.aborted {
                return Err(Error::Errno(libc::ESTALE));
            }
            let applied = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(intent.transaction);
            if applied != Some(intent.digest().map_err(|_| Error::Invalid)?) {
                keys.check(&state, intent.transaction, true)?;
            }
            return Ok(previous.prepared);
        }
        keys.check(&state, intent.transaction, false)?;
        for (name, uid) in [
            (&intent.source, Some(intent.inode.uid)),
            (
                &intent.destination,
                intent.replacement.as_ref().map(|r| r.inode.uid),
            ),
        ] {
            if name
                .directory
                .route(&self.manifest, &name.name)
                .map_err(|_| Error::Invalid)?
                .authority
                != self.authority
            {
                continue;
            }
            let view = self.admit_directory(&state, &name.directory, &intent.cred, true)?;
            if view.mode & libc::S_ISVTX != 0
                && !intent.cred.is_root()
                && intent.cred.uid != view.uid
                && uid.is_some_and(|uid| intent.cred.uid != uid)
            {
                return Err(Error::Errno(libc::EPERM));
            }
        }
        intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        let tx = intent.transaction;
        store
            .prepare_file_rename_with_admission(intent, || keys.reserve(&mut state, tx))
            .map_err(|_| Error::Io)
    }
    pub fn abort_rename_with_decision(
        &self,
        source: u32,
        intent: FileRenameIntent,
        decision: Option<DurableStreamRef>,
    ) -> Result<()> {
        let keys = self.rename_keys(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .record_rename_abort(intent.clone(), decision)
            .map_err(|_| Error::Io)?;
        keys.release(&mut state, intent.transaction);
        Ok(())
    }
    pub fn apply_file_rename(&self, tx: TxId) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        let record = store.file_rename(tx).map_err(|_| Error::Io)?;
        if !record.committed {
            return Err(Error::Errno(libc::EBUSY));
        }
        self.apply_rename_locked(&mut state, &record.intent)
    }
    pub fn import_file_rename(&self, tx: TxId, decision: DurableStreamRef) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .import_rename_commit(tx, decision)
            .map_err(|_| Error::Io)?;
        let record = store.file_rename(tx).map_err(|_| Error::Io)?;
        self.apply_rename_locked(&mut state, &record.intent)
    }
    fn apply_rename_locked(&self, state: &mut State, intent: &FileRenameIntent) -> Result<()> {
        let keys = self.rename_keys(intent)?;
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        match state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .applied_control(intent.transaction)
        {
            Some(prior) if prior == digest => {
                keys.release(state, intent.transaction);
                return Ok(());
            }
            Some(_) => return Err(Error::Io),
            None => (),
        }
        keys.check(state, intent.transaction, true)?;
        let batch = intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        self.commit(state, &batch)?;
        keys.release(state, intent.transaction);
        Ok(())
    }
    pub(super) fn restore_rename_transactions(
        &self,
        state: &mut State,
        store: &AuthorityTransactionStore,
    ) -> Result<()> {
        for record in store.file_renames().map_err(|_| Error::Io)? {
            state.failed = true;
            let intent = &record.intent;
            let keys = self.rename_keys(intent)?;
            if record.aborted {
                continue;
            }
            if let Some(applied) = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(intent.transaction)
            {
                if !record.committed || applied != intent.digest().map_err(|_| Error::Io)? {
                    return Err(Error::Io);
                }
                continue;
            }
            intent
                .publication(state.journal.state().map_err(|_| Error::Io)?)
                .map_err(|_| Error::Errno(libc::ESTALE))?;
            keys.check(state, intent.transaction, false)?;
            keys.reserve(state, intent.transaction);
            if record.committed {
                self.apply_rename_locked(state, intent)?;
            }
        }
        state.failed = true;
        Ok(())
    }
}
