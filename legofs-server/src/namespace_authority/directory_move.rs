//! Directory topology admission and local application. The durable topology
//! slot remains occupied until a separate all-member settlement is proven.
use super::reservations::ReservationKeys;
use super::*;
use crate::authority_transaction::{AuthorityTransactionError, MoveDraftCancellation};
use legofs_common::namespace::DirectoryMoveIntent;
use legofs_common::serving_transport::internal::{DurableStreamRef, PreparedParticipant};

pub(super) struct MoveReservation {
    transaction: TxId,
    digest: [u8; 32],
    keys: ReservationKeys,
    views: Vec<DirectoryView>,
}

fn store_error(error: AuthorityTransactionError) -> Error {
    match error {
        AuthorityTransactionError::Conflict => Error::Errno(libc::EBUSY),
        AuthorityTransactionError::Invalid => Error::Invalid,
        AuthorityTransactionError::NotFound => Error::NotFound,
        _ => Error::Io,
    }
}

impl NamespaceAuthority {
    /// Persist local completion only after actual namespace application/abort
    /// has relinquished this transaction's keys. This does not release topology.
    pub fn settle_directory_move(&self, tx: TxId) -> Result<DurableStreamRef> {
        let state = self.state()?;
        if state
            .directory_move
            .as_ref()
            .is_some_and(|reserved| reserved.transaction == tx)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        let store = state.transactions.as_ref().ok_or(Error::NotSupported)?;
        store
            .record_move_settlement(tx, &state.journal)
            .map_err(store_error)
    }

    /// Closed-gate recovery trusts retained typed PREPARE for its earlier
    /// admission, while rechecking all still-unapplied namespace before-images.
    pub(super) fn restore_directory_moves(
        &self,
        state: &mut State,
        store: &AuthorityTransactionStore,
    ) -> Result<()> {
        for record in store.directory_moves().map_err(store_error)? {
            state.failed = true;
            let intent = &record.intent;
            let reserved = self.move_reservation(intent)?;
            let tx = intent.transaction;
            if let Some(applied) = state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(tx)
            {
                if !record.committed || applied != reserved.digest {
                    return Err(Error::Io);
                }
                // Never reinstall an old view or old parent name over later work.
                continue;
            }
            if record.aborted {
                continue;
            }
            if state.directory_move.is_some()
                || store.pending_topology().map_err(store_error)? != Some(tx)
            {
                return Err(Error::Io);
            }
            reserved.keys.check(state, tx, false)?;
            for file in &reserved.keys.inodes {
                if state
                    .directories
                    .get(file)
                    .is_some_and(|current| current.frozen.is_some_and(|holder| holder != tx))
                {
                    return Err(Error::Io);
                }
            }
            for view in &reserved.views {
                let file = view.handle.file();
                if state.directories.get(&file).is_some_and(|current| {
                    current.view != *view || current.frozen.is_some_and(|holder| holder != tx)
                }) || state
                    .name_reservations
                    .get(&file)
                    .is_some_and(|names| names.values().any(|holder| *holder != tx))
                {
                    return Err(Error::Io);
                }
            }
            intent
                .publication(state.journal.state().map_err(|_| Error::Io)?)
                .map_err(|_| Error::Io)?;
            reserved.keys.reserve(state, tx);
            for view in &reserved.views {
                state.directories.insert(
                    view.handle.file(),
                    DirectoryAdmission {
                        view: view.clone(),
                        frozen: Some(tx),
                        last_install: None,
                    },
                );
            }
            state.directory_move = Some(reserved);
            if record.committed {
                self.apply_move_locked(state, intent)?;
            }
        }
        if let Some(tx) = store.pending_topology().map_err(store_error)? {
            if store.directory_move(tx).is_err()
                && !store.move_is_aborted(tx).map_err(store_error)?
            {
                // Incomplete intent has no participant receipt. The coordinator
                // must durably cancel its draft before reopening this adapter.
                return Err(Error::NotSupported);
            }
        }
        state.failed = true;
        Ok(())
    }

    fn move_reservation(&self, intent: &DirectoryMoveIntent) -> Result<MoveReservation> {
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest {
            return Err(Error::Invalid);
        }
        let mut names = Vec::new();
        for name in [&intent.source, &intent.destination] {
            if name
                .directory
                .route(&self.manifest, &name.name)
                .map_err(|_| Error::Invalid)?
                .authority
                == self.authority
            {
                let key = (name.directory.file(), name.name.clone());
                if !names.contains(&key) {
                    names.push(key);
                }
            }
        }
        let mut views = vec![intent.directory.view.clone()];
        if let Some(victim) = &intent.replacement {
            if victim.inode.view.handle.file() != intent.directory.view.handle.file() {
                views.push(victim.inode.view.clone());
            }
        }
        // Only topology operations visit these inode keys. Ordinary child
        // mutations neither update nor acquire the ancestor's inode.
        let mut inodes = std::collections::HashSet::new();
        for file in views
            .iter()
            .map(|v| v.handle.file())
            .chain(intent.ancestry.iter().map(|e| e.file))
        {
            if file.home_authority == self.authority {
                inodes.insert(file);
            }
        }
        Ok(MoveReservation {
            transaction: intent.transaction,
            digest: intent.digest().map_err(|_| Error::Invalid)?,
            keys: ReservationKeys {
                names,
                inodes: inodes.into_iter().collect(),
            },
            views,
        })
    }

    fn owns_move(state: &State, tx: TxId, digest: [u8; 32]) -> Result<()> {
        let reserved = state
            .directory_move
            .as_ref()
            .ok_or(Error::Errno(libc::ESTALE))?;
        if reserved.transaction != tx || reserved.digest != digest {
            return Err(Error::Errno(libc::ESTALE));
        }
        reserved.keys.check(state, tx, true)?;
        for view in &reserved.views {
            let current = state
                .directories
                .get(&view.handle.file())
                .ok_or(Error::Errno(libc::ESTALE))?;
            if current.view != *view || current.frozen != Some(tx) {
                return Err(Error::Errno(libc::ESTALE));
            }
        }
        Ok(())
    }

    /// Views must have been installed through authenticated directory homes.
    /// A root-supplied intent alone cannot establish a remote permission epoch.
    pub fn prepare_directory_move(
        &self,
        source: u32,
        intent: DirectoryMoveIntent,
    ) -> Result<PreparedParticipant> {
        let reserved = self.move_reservation(&intent)?;
        let tx = intent.transaction;
        if source != tx.coordinator_authority {
            return Err(Error::Invalid);
        }
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        if let Ok(previous) = store.directory_move(tx) {
            if previous.intent != intent || previous.aborted {
                return Err(Error::Errno(libc::ESTALE));
            }
            match state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .applied_control(tx)
            {
                Some(digest) if digest == reserved.digest && previous.committed => (),
                Some(_) => return Err(Error::Io),
                None => Self::owns_move(&state, tx, reserved.digest)?,
            }
            return Ok(previous.prepared);
        }
        if state
            .directory_move
            .as_ref()
            .is_some_and(|current| current.transaction != tx || current.digest != reserved.digest)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        reserved.keys.check(&state, tx, false)?;
        for file in &reserved.keys.inodes {
            if state
                .directories
                .get(file)
                .is_some_and(|current| current.frozen.is_some_and(|holder| holder != tx))
            {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        for view in &reserved.views {
            let file = view.handle.file();
            let current = state
                .directories
                .get(&file)
                .ok_or(Error::Errno(libc::ESTALE))?;
            if current.view != *view || current.frozen.is_some_and(|holder| holder != tx) {
                return Err(Error::Errno(libc::ESTALE));
            }
            if state
                .name_reservations
                .get(&file)
                .is_some_and(|names| names.values().any(|holder| *holder != tx))
            {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        for (name, uid) in [
            (&intent.source, Some(intent.directory.view.uid)),
            (
                &intent.destination,
                intent.replacement.as_ref().map(|v| v.inode.view.uid),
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
            let parent = self.admit_directory(&state, &name.directory, &intent.cred, true)?;
            if parent.mode & libc::S_ISVTX != 0
                && !intent.cred.is_root()
                && intent.cred.uid != parent.uid
                && uid.is_some_and(|uid| uid != intent.cred.uid)
            {
                return Err(Error::Errno(libc::EPERM));
            }
        }
        if intent.source.directory.file() != intent.destination.directory.file()
            && !intent.cred.check_access(
                intent.directory.view.mode,
                intent.directory.view.uid,
                intent.directory.view.gid,
                libc::W_OK as u32,
            )
        {
            return Err(Error::PermissionDenied);
        }
        if !intent.is_noop() {
            if let Some(victim) = &intent.replacement {
                if state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .directory_attributes(victim.inode.view.handle.file())
                    .map_err(|_| Error::Io)?
                    .entries
                    != 0
                {
                    return Err(Error::Errno(libc::ENOTEMPTY));
                }
            }
        }
        intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        store
            .prepare_directory_move_with_admission(intent, || {
                reserved.keys.reserve(&mut state, tx);
                for view in &reserved.views {
                    state
                        .directories
                        .get_mut(&view.handle.file())
                        .expect("validated move view")
                        .frozen = Some(tx);
                }
                state.directory_move = Some(reserved);
            })
            .map_err(store_error)
    }

    pub fn apply_directory_move(&self, tx: TxId) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        let record = store.directory_move(tx).map_err(store_error)?;
        if !record.committed {
            return Err(Error::Errno(libc::EBUSY));
        }
        self.apply_move_locked(&mut state, &record.intent)
    }

    pub fn import_directory_move(&self, tx: TxId, decision: DurableStreamRef) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .import_move_commit(tx, decision)
            .map_err(store_error)?;
        let record = store.directory_move(tx).map_err(store_error)?;
        self.apply_move_locked(&mut state, &record.intent)
    }

    fn apply_move_locked(&self, state: &mut State, intent: &DirectoryMoveIntent) -> Result<()> {
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        match state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .applied_control(intent.transaction)
        {
            Some(prior) if prior == digest => return Ok(()),
            Some(_) => return Err(Error::Io),
            None => (),
        }
        Self::owns_move(state, intent.transaction, digest)?;
        let batch = intent
            .publication(state.journal.state().map_err(|_| Error::Io)?)
            .map_err(|_| Error::Errno(libc::ESTALE))?;
        self.commit(state, &batch)?;
        self.finish_move_locked(state, intent.transaction, digest, Some(intent))
    }

    pub fn abort_directory_move(
        &self,
        source: u32,
        intent: DirectoryMoveIntent,
        decision: Option<DurableStreamRef>,
    ) -> Result<()> {
        let reserved = self.move_reservation(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .record_move_abort(intent, decision)
            .map_err(store_error)?;
        self.finish_move_locked(&mut state, reserved.transaction, reserved.digest, None)
    }

    pub fn abort_directory_move_draft(
        &self,
        source: u32,
        cancellation: MoveDraftCancellation,
    ) -> Result<()> {
        if source != cancellation.transaction.coordinator_authority
            || source != self.manifest.root().home_authority
        {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        if source == self.authority {
            if store
                .cancel_move_draft(cancellation.transaction)
                .map_err(store_error)?
                != cancellation
            {
                return Err(Error::Invalid);
            }
        } else {
            store
                .import_move_draft_cancellation(cancellation)
                .map_err(store_error)?;
        }
        self.finish_move_locked(
            &mut state,
            cancellation.transaction,
            cancellation.mutation_digest,
            None,
        )
    }

    fn finish_move_locked(
        &self,
        state: &mut State,
        tx: TxId,
        digest: [u8; 32],
        committed: Option<&DirectoryMoveIntent>,
    ) -> Result<()> {
        let Some(current) = state.directory_move.as_ref() else {
            return Ok(());
        };
        if current.transaction != tx {
            return Ok(());
        }
        if current.digest != digest {
            return Err(Error::Io);
        }
        Self::owns_move(state, tx, digest)?;
        let reserved = state
            .directory_move
            .take()
            .expect("validated move reservation");
        for view in &reserved.views {
            let current = state
                .directories
                .get_mut(&view.handle.file())
                .expect("validated move view");
            if let Some(intent) = committed.filter(|intent| !intent.is_noop()) {
                if intent
                    .replacement
                    .as_ref()
                    .is_some_and(|r| r.inode.view.handle.file() == view.handle.file())
                {
                    current.view.removed = true;
                    current.view.handle = DirectoryHandle::new(
                        &self.manifest,
                        view.handle.file(),
                        view.handle
                            .control_epoch()
                            .checked_add(1)
                            .ok_or(Error::Io)?,
                    )
                    .map_err(|_| Error::Io)?;
                }
            }
            current.frozen = None;
            current.last_install = None;
        }
        reserved.keys.release(state, tx);
        self.directory_installed.notify_waiters();
        Ok(())
    }
}
