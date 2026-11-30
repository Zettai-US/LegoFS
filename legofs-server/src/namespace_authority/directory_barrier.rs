//! Bind the durable authority decision to actual directory admission. No client
//! opcode exposes these control methods; the authority mesh must authenticate
//! the caller before invoking PREPARE. Startup must attach before opening gates.
use super::*;
use legofs_common::namespace::DirectoryBarrierIntent;
use legofs_common::serving_transport::internal::{DurableStreamRef, PreparedParticipant};

impl NamespaceAuthority {
    pub fn accepts_control_store(
        &self,
        store: &Arc<AuthorityTransactionStore>,
        source: u32,
    ) -> bool {
        self.manifest.authorities().contains(&source)
            && source != self.authority
            && self.state().ok().is_some_and(|state| {
                state
                    .transactions
                    .as_ref()
                    .is_some_and(|attached| Arc::ptr_eq(attached, store))
            })
    }

    fn validate_barrier(&self, intent: &DirectoryBarrierIntent) -> Result<()> {
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Explicit startup attachment. Replay restores pending barriers as frozen;
    /// a committed intent replays its home-inode application before admission.
    /// An attachment failure poisons this service and requires closed-gate reopen.
    pub fn attach_directory_transactions(
        &self,
        transactions: Arc<AuthorityTransactionStore>,
    ) -> Result<()> {
        let mut state = self.state()?;
        if state.transactions.is_some()
            || !state.directories.is_empty()
            || transactions.authority() != self.authority
            || transactions.format_generation() != self.manifest.format_generation()
            || transactions.serving_incarnation() != self.incarnation
            || !matches!(
                self.gate.current().map_err(|_| Error::Io)?.state,
                ServingGateState::AdmissionClosed | ServingGateState::Recovering
            )
        {
            return Err(Error::Invalid);
        }
        transactions
            .validate_directory_manifest(&self.manifest)
            .map_err(|_| Error::Invalid)?;
        state.failed = true;
        transactions
            .validate_namespace_move_settlements(&state.journal)
            .map_err(|_| Error::Io)?;
        // Namespace after-images are application evidence, never authority to
        // invent a missing transaction decision. The store has already checked
        // imported coordinator evidence against its continuous durable prefix.
        for (transaction, digest) in state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .applied_controls()
        {
            let decision_digest = match transactions.directory_barrier(transaction) {
                Ok(decided) if decided.committed => decided.intent.digest(),
                _ => match transactions.file_link(transaction) {
                    Ok(decided) if decided.committed => decided.intent.digest(),
                    _ => match transactions.file_rename(transaction) {
                        Ok(decided) if decided.committed => decided.intent.digest(),
                        _ => {
                            let decided = transactions
                                .directory_move(transaction)
                                .map_err(|_| Error::Io)?;
                            if !decided.committed {
                                return Err(Error::Io);
                            }
                            decided.intent.digest()
                        }
                    },
                },
            }
            .map_err(|_| Error::Io)?;
            if decision_digest != digest {
                return Err(Error::Io);
            }
        }
        let barriers = transactions.directory_barriers().map_err(|_| Error::Io)?;
        for barrier in barriers {
            state.failed = true;
            self.validate_barrier(&barrier.intent)?;
            let intent = &barrier.intent;
            if self.authority == intent.before.handle.file().home_authority {
                let actual = self.view_from_inode(&state, intent.before.handle.file())?;
                if actual != intent.before && !(barrier.committed && actual == intent.after) {
                    return Err(Error::Errno(libc::ESTALE));
                }
            }
            if !barrier.aborted
                && state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .applied_control(intent.transaction)
                    .is_none()
            {
                let reservation = self.validate_removal(&state, intent, false)?;
                Self::reserve_removal(&mut state, reservation, intent.transaction);
            }
            state.directories.insert(
                intent.before.handle.file(),
                DirectoryAdmission {
                    view: intent.before.clone(),
                    frozen: if barrier.aborted {
                        None
                    } else {
                        Some(intent.transaction)
                    },
                    last_install: None,
                },
            );
            if barrier.committed {
                self.apply_barrier_locked(&mut state, intent)?;
            }
        }
        self.restore_file_transactions(&mut state, &transactions)?;
        self.restore_rename_transactions(&mut state, &transactions)?;
        self.restore_directory_moves(&mut state, &transactions)?;
        state.transactions = Some(transactions);
        state.failed = false;
        Ok(())
    }

    pub fn prepare_directory_barrier(
        &self,
        source: u32,
        intent: DirectoryBarrierIntent,
    ) -> Result<PreparedParticipant> {
        self.validate_barrier(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let transactions = state.transactions.clone().ok_or(Error::NotSupported)?;
        if state
            .inode_reservations
            .get(&intent.before.handle.file())
            .is_some_and(|tx| *tx != intent.transaction)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        if transactions
            .directory_is_aborted(intent.transaction)
            .map_err(|_| Error::Io)?
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        if source == self.authority
            && self.view_from_inode(&state, intent.before.handle.file())? != intent.before
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        if state
            .name_reservations
            .get(&intent.before.handle.file())
            .is_some_and(|names| !names.is_empty())
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        let reservation = self.validate_removal(&state, &intent, true)?;
        if intent.require_empty
            && state
                .journal
                .state()
                .map_err(|_| Error::Io)?
                .directory_attributes(intent.before.handle.file())
                .map_err(|_| Error::Io)?
                .entries
                != 0
        {
            return Err(Error::Errno(libc::ENOTEMPTY));
        }
        state
            .directories
            .entry(intent.before.handle.file())
            .or_insert_with(|| DirectoryAdmission {
                view: intent.before.clone(),
                frozen: None,
                last_install: None,
            });
        let current = state
            .directories
            .get(&intent.before.handle.file())
            .ok_or(Error::Errno(libc::ESTALE))?;
        if current.view != intent.before
            || current.frozen.is_some_and(|tx| tx != intent.transaction)
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        // Holding the ordinary command application mutex drains earlier work.
        // The store checks immutable intent identity before freezing, under its
        // decision mutex. A rejected TxId reuse cannot freeze another directory;
        // an uncertain durable append still retains the freeze.
        let transaction = intent.transaction;
        let directory = intent.before.handle.file();
        transactions
            .prepare_directory_barrier_with_admission(intent, || {
                state
                    .directories
                    .get_mut(&directory)
                    .expect("validated directory")
                    .frozen = Some(transaction);
                Self::reserve_removal(&mut state, reservation, transaction);
            })
            .map_err(|_| Error::Io)
    }

    pub fn abort_directory_with_decision(
        &self,
        source: u32,
        intent: DirectoryBarrierIntent,
        decision: Option<DurableStreamRef>,
    ) -> Result<()> {
        self.validate_barrier(&intent)?;
        if source != intent.transaction.coordinator_authority {
            return Err(Error::Invalid);
        }
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .record_directory_abort(intent.clone(), decision)
            .map_err(|_| Error::Io)?;
        if let Some(current) = state.directories.get_mut(&intent.before.handle.file()) {
            if current.frozen == Some(intent.transaction) {
                if current.view != intent.before {
                    return Err(Error::Errno(libc::ESTALE));
                }
                current.frozen = None;
            }
        }
        Self::release_removal(&mut state, &intent);
        Ok(())
    }

    pub fn import_directory_barrier(
        &self,
        transaction: TxId,
        decision: DurableStreamRef,
    ) -> Result<()> {
        let mut state = self.state()?;
        let store = state.transactions.clone().ok_or(Error::NotSupported)?;
        store
            .import_directory_commit(transaction, decision)
            .map_err(|_| Error::Io)?;
        let barrier = store
            .directory_barrier(transaction)
            .map_err(|_| Error::Io)?;
        self.validate_barrier(&barrier.intent)?;
        self.apply_barrier_locked(&mut state, &barrier.intent)
    }

    pub fn apply_directory_barrier(&self, transaction: TxId) -> Result<()> {
        let mut state = self.state()?;
        let transactions = state.transactions.as_ref().ok_or(Error::NotSupported)?;
        let barrier = transactions
            .directory_barrier(transaction)
            .map_err(|_| Error::Io)?;
        if !barrier.committed {
            return Err(Error::Errno(libc::EBUSY));
        }
        self.validate_barrier(&barrier.intent)?;
        self.apply_barrier_locked(&mut state, &barrier.intent)
    }

    fn apply_barrier_locked(
        &self,
        state: &mut State,
        intent: &DirectoryBarrierIntent,
    ) -> Result<()> {
        let file = intent.before.handle.file();
        let current = state
            .directories
            .get(&file)
            .ok_or(Error::Errno(libc::ESTALE))?;
        let ack = DirectoryFreezeAck {
            directory: file,
            epoch: intent.before.handle.control_epoch(),
            transaction: intent.transaction,
            authority: self.authority,
            serving_incarnation: self.incarnation,
        };
        if current.frozen.is_none()
            && current.view == intent.after
            && current.last_install == Some(ack)
        {
            return Ok(());
        }
        if current.frozen != Some(intent.transaction) || current.view != intent.before {
            return Err(Error::Errno(libc::ESTALE));
        }
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        let applied = state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .applied_control(intent.transaction);
        if applied.is_some_and(|prior| prior != digest) {
            return Err(Error::Io);
        }
        if applied.is_none() {
            self.validate_removal(state, intent, false)?;
        }
        let mut inodes = Vec::new();
        if file.home_authority == self.authority {
            let actual = self.view_from_inode(state, file)?;
            if applied.is_some() && actual != intent.after {
                return Err(Error::Io);
            }
            if actual != intent.after {
                if actual != intent.before {
                    return Err(Error::Errno(libc::ESTALE));
                }
                let existing = state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .inode(file)
                    .map_err(|_| Error::Io)?
                    .ok_or(Error::NotFound)?;
                let mut after = existing.value.clone();
                after.control_epoch = intent.after.handle.control_epoch();
                after.metadata.mode = intent.after.mode;
                after.metadata.uid = intent.after.uid;
                after.metadata.gid = intent.after.gid;
                after.metadata.ctime = intent.changed_at;
                if intent.after.removed {
                    after.metadata.nlink = 0;
                }
                inodes.push(InodeUpdate {
                    file,
                    expected_version: Some(existing.version),
                    after: Some(after),
                });
            }
        }
        if applied.is_none() {
            self.commit(
                state,
                &NamespaceBatch {
                    control: Some(legofs_common::namespace::NamespaceControlPublication {
                        transaction: intent.transaction,
                        mutation_digest: digest,
                    }),
                    truncate: None,
                    dentries: self.removal_dentries(intent)?,
                    inodes,
                },
            )?;
        }
        Self::release_removal(state, intent);
        state.directories.insert(
            file,
            DirectoryAdmission {
                view: intent.after.clone(),
                frozen: None,
                last_install: Some(ack),
            },
        );
        Ok(())
    }
}
