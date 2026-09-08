//! Bind the durable authority decision to actual directory admission. No client
//! opcode exposes these control methods; the authority mesh must authenticate
//! the caller before invoking PREPARE. Startup must attach before opening gates.
use super::*;
use badfs_common::namespace::DirectoryBarrierIntent;
use badfs_common::serving_transport::internal::{DurableStreamRef, PreparedParticipant};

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
            .get_mut(&intent.before.handle.file())
            .ok_or(Error::Errno(libc::ESTALE))?;
        if current.view != intent.before
            || current.frozen.is_some_and(|tx| tx != intent.transaction)
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        // Holding the ordinary command application mutex drains earlier work.
        // Failed/unknown PREPARE never thaws admission or grants a receipt.
        current.frozen = Some(intent.transaction);
        transactions
            .prepare_directory_barrier(intent)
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
        if file.home_authority == self.authority {
            let actual = self.view_from_inode(state, file)?;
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
                self.commit(
                    state,
                    &NamespaceBatch {
                        dentries: vec![],
                        inodes: vec![InodeUpdate {
                            file,
                            expected_version: Some(existing.version),
                            after: Some(after),
                        }],
                    },
                )?;
            }
        }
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
