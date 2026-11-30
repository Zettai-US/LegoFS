//! Root-owned topology progress. Cold view resolution precedes every freeze;
//! an occupied original caller lane is never used for a reverse cold lookup.
use super::*;
use crate::authority_mesh::AuthorityMesh;
use legofs_common::namespace::DirectoryMoveIntent;
use legofs_common::serving_transport::internal::{
    AuthorityInternalOp, AuthorityInternalResponse, DurableStreamRef, InternalOperationError,
};

fn operation_error(error: InternalOperationError) -> Error {
    match error {
        InternalOperationError::NotEmpty => Error::Errno(libc::ENOTEMPTY),
        InternalOperationError::Rejected(error) => error,
        InternalOperationError::Conflict => Error::Errno(libc::EBUSY),
        InternalOperationError::Invalid => Error::Invalid,
        _ => Error::Io,
    }
}

impl NamespaceAuthority {
    pub(crate) async fn warm_move_views(
        &self,
        source: u32,
        directories: &[DirectoryHandle],
        cache_only: bool,
    ) -> Result<()> {
        if source != self.manifest.root().home_authority
            || directories.is_empty()
            || directories.len() > 4
        {
            return Err(Error::Invalid);
        }
        for directory in directories {
            directory
                .validate(&self.manifest, directory.control_epoch())
                .map_err(|_| Error::Invalid)?;
        }
        if !cache_only {
            for directory in directories {
                self.ensure_directory_view(directory).await?;
            }
        }
        let state = self.state()?;
        for directory in directories {
            let view = state
                .directories
                .get(&directory.file())
                .ok_or(Error::Errno(libc::ESTALE))?;
            if view.view.handle != *directory || view.view.removed || view.frozen.is_some() {
                return Err(Error::Errno(libc::ESTALE));
            }
        }
        Ok(())
    }

    /// The source-name owner must warm its own exact handles before forwarding
    /// an original request to root. Its peer warm request is cache-only, so a
    /// missing precondition fails without waiting behind that original request.
    pub async fn advance_directory_move(
        self: &Arc<Self>,
        intent: DirectoryMoveIntent,
        mesh: Arc<AuthorityMesh>,
    ) -> Result<()> {
        let authority = self.clone();
        tokio::spawn(async move {
            let _order = authority.topology_order.lock().await;
            authority.advance_move_steps(intent, &mesh).await
        })
        .await
        .map_err(|_| Error::Io)?
    }

    /// Recover one retained topology identity from durable state. The caller
    /// supplies no intent or desired decision. Startup must finish every retained
    /// release as well as the pending slot before admitting fresh topology work.
    pub async fn recover_directory_move(
        self: &Arc<Self>,
        tx: TxId,
        mesh: Arc<AuthorityMesh>,
    ) -> Result<()> {
        let authority = self.clone();
        tokio::spawn(async move {
            let _order = authority.topology_order.lock().await;
            authority.recover_move_steps(tx, &mesh).await
        })
        .await
        .map_err(|_| Error::Io)?
    }

    /// Finish the startup snapshot under one topology lock. Ordinary child/data
    /// requests do not take this lock; startup owns their separate serving gate.
    pub async fn recover_directory_moves(self: &Arc<Self>, mesh: Arc<AuthorityMesh>) -> Result<()> {
        let authority = self.clone();
        tokio::spawn(async move {
            let _order = authority.topology_order.lock().await;
            authority.check_mesh(&mesh)?;
            if authority.authority != authority.manifest.root().home_authority {
                return Err(Error::Invalid);
            }
            let store = authority
                .state()?
                .transactions
                .clone()
                .ok_or(Error::NotSupported)?;
            let transactions =
                tokio::task::spawn_blocking(move || store.directory_move_recovery_transactions())
                    .await
                    .map_err(|_| Error::Io)?
                    .map_err(|_| Error::Io)?;
            for tx in transactions {
                authority.recover_move_steps(tx, &mesh).await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Io)?
    }

    async fn recover_move_steps(self: &Arc<Self>, tx: TxId, mesh: &AuthorityMesh) -> Result<()> {
        self.check_mesh(mesh)?;
        if self.authority != self.manifest.root().home_authority
            || tx.coordinator_authority != self.authority
            || tx.coordinator_generation != self.manifest.format_generation()
        {
            return Err(Error::Invalid);
        }
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        if let Some(release) = store.move_release_evidence(tx).map_err(|_| Error::Io)? {
            return self.propagate_move_release(tx, release, mesh).await;
        }
        match store.directory_move(tx) {
            Ok(record) if record.committed => self.advance_move_steps(record.intent, mesh).await,
            Ok(record) => self.cancel_move_steps(record.intent, mesh).await,
            Err(crate::authority_transaction::AuthorityTransactionError::NotFound) => {
                // The store checks its actual accepted prefix before it may
                // decide that no complete PREPARE (and hence no COMMIT) exists.
                let cancelling = store.clone();
                let cancellation =
                    tokio::task::spawn_blocking(move || cancelling.cancel_move_draft(tx))
                        .await
                        .map_err(|_| Error::Io)?
                        .map_err(|_| Error::Io)?;
                let local = self.clone();
                tokio::task::spawn_blocking(move || {
                    local.abort_directory_move_draft(local.authority, cancellation)
                })
                .await
                .map_err(|_| Error::Io)??;
                self.finish_move_steps(
                    tx,
                    AuthorityInternalOp::MoveDraftAbort {
                        transaction: tx,
                        digest: cancellation.mutation_digest,
                        decision: cancellation.decision,
                    },
                    mesh,
                )
                .await
            }
            Err(_) => Err(Error::Io),
        }
    }

    pub async fn cancel_directory_move(
        self: &Arc<Self>,
        tx: TxId,
        mesh: Arc<AuthorityMesh>,
    ) -> Result<()> {
        let authority = self.clone();
        tokio::spawn(async move {
            let _order = authority.topology_order.lock().await;
            authority.check_mesh(&mesh)?;
            if authority.authority != tx.coordinator_authority {
                return Err(Error::Invalid);
            }
            let store = authority
                .state()?
                .transactions
                .clone()
                .ok_or(Error::NotSupported)?;
            let intent = store.directory_move(tx).map_err(|_| Error::Io)?.intent;
            authority.cancel_move_steps(intent, &mesh).await
        })
        .await
        .map_err(|_| Error::Io)?
    }

    pub(super) async fn advance_move_steps(
        self: &Arc<Self>,
        intent: DirectoryMoveIntent,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.check_mesh(mesh)?;
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest
            || intent.transaction.coordinator_authority != self.authority
        {
            return Err(Error::Invalid);
        }
        let tx = intent.transaction;
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let prior = store.directory_move(tx).ok();
        if prior
            .as_ref()
            .is_some_and(|prior| prior.intent != intent || prior.aborted)
        {
            return Err(Error::Errno(libc::ESTALE));
        }
        if let Some(release) = store.move_release_evidence(tx).map_err(|_| Error::Io)? {
            if prior.is_none() {
                return Err(Error::Errno(libc::ESTALE));
            }
            return self.propagate_move_release(tx, release, mesh).await;
        }
        if store
            .pending_topology()
            .map_err(|_| Error::Io)?
            .is_some_and(|pending| pending != tx)
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        if !prior.as_ref().is_some_and(|prior| prior.committed) {
            if prior.is_none() {
                let mut directories = vec![intent.source.directory.clone()];
                for handle in std::iter::once(&intent.destination.directory)
                    .chain(std::iter::once(&intent.directory.view.handle))
                    .chain(
                        intent
                            .replacement
                            .as_ref()
                            .map(|victim| &victim.inode.view.handle),
                    )
                {
                    if !directories.contains(handle) {
                        directories.push(handle.clone());
                    }
                }
                self.warm_move_views(self.authority, &directories, false)
                    .await?;
                let request_owner = intent
                    .source
                    .directory
                    .route(&self.manifest, &intent.source.name)
                    .map_err(|_| Error::Invalid)?
                    .authority;
                let replies = futures::future::join_all(
                    self.manifest
                        .authorities()
                        .iter()
                        .copied()
                        .filter(|peer| *peer != self.authority)
                        .map(|peer| {
                            let op = AuthorityInternalOp::MoveWarm {
                                directories: directories.clone(),
                                cache_only: peer == request_owner,
                            };
                            async move { mesh.call(peer, &op).await }
                        }),
                )
                .await;
                for reply in replies {
                    match reply {
                        Ok(AuthorityInternalResponse::Unit(Ok(()))) => (),
                        Ok(AuthorityInternalResponse::Unit(Err(error))) => {
                            return Err(operation_error(error))
                        }
                        _ => return Err(Error::Io),
                    }
                }
            }
            let local = self.clone();
            let preparing = intent.clone();
            let own = tokio::task::spawn_blocking(move || {
                local.prepare_directory_move(local.authority, preparing)
            })
            .await
            .map_err(|_| Error::Io)??;
            let op = AuthorityInternalOp::MovePrepare {
                transaction: tx,
                digest,
                prepared: own.receipt.durable,
            };
            let replies = futures::future::join_all(
                self.manifest
                    .authorities()
                    .iter()
                    .copied()
                    .filter(|peer| *peer != self.authority)
                    .map(|peer| {
                        let op = &op;
                        async move { (peer, mesh.call(peer, op).await) }
                    }),
            )
            .await;
            let mut receipts = vec![own.receipt];
            for (peer, reply) in replies {
                match reply {
                    Ok(AuthorityInternalResponse::Prepared(Ok(prepared)))
                        if prepared.receipt.authority == peer =>
                    {
                        receipts.push(prepared.receipt)
                    }
                    Ok(AuthorityInternalResponse::Prepared(Err(error))) => {
                        let error = operation_error(error);
                        if Self::definite_removal_rejection(error) {
                            self.cancel_move_steps(intent, mesh).await?;
                        }
                        return Err(error);
                    }
                    _ => return Err(Error::Io),
                }
            }
            let committing = store.clone();
            tokio::task::spawn_blocking(move || committing.commit(tx, digest, receipts))
                .await
                .map_err(|_| Error::Io)?
                .map_err(|_| Error::Io)?;
        }
        let decision = store.move_commit_evidence(tx).map_err(|_| Error::Io)?;
        let local = self.clone();
        tokio::task::spawn_blocking(move || local.apply_directory_move(tx))
            .await
            .map_err(|_| Error::Io)??;
        self.finish_move_steps(
            tx,
            AuthorityInternalOp::MoveApply {
                transaction: tx,
                decision,
            },
            mesh,
        )
        .await
    }

    async fn cancel_move_steps(
        self: &Arc<Self>,
        intent: DirectoryMoveIntent,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        let tx = intent.transaction;
        let digest = intent.digest().map_err(|_| Error::Invalid)?;
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        if store.directory_move(tx).map_err(|_| Error::Io)?.committed {
            return Err(Error::Errno(libc::EBUSY));
        }
        if let Some(release) = store.move_release_evidence(tx).map_err(|_| Error::Io)? {
            return self.propagate_move_release(tx, release, mesh).await;
        }
        let local = self.clone();
        tokio::task::spawn_blocking(move || {
            local.abort_directory_move(local.authority, intent, None)
        })
        .await
        .map_err(|_| Error::Io)??;
        let decision = store.move_abort_evidence(tx).map_err(|_| Error::Io)?;
        self.finish_move_steps(
            tx,
            AuthorityInternalOp::MoveAbort {
                transaction: tx,
                digest,
                decision,
            },
            mesh,
        )
        .await
    }

    async fn finish_move_steps(
        self: &Arc<Self>,
        tx: TxId,
        operation: AuthorityInternalOp,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        let local = self.clone();
        let own = tokio::task::spawn_blocking(move || local.settle_directory_move(tx))
            .await
            .map_err(|_| Error::Io)??;
        let replies = futures::future::join_all(
            self.manifest
                .authorities()
                .iter()
                .copied()
                .filter(|peer| *peer != self.authority)
                .map(|peer| {
                    let op = &operation;
                    async move { (peer, mesh.call(peer, op).await) }
                }),
        )
        .await;
        let mut settled = vec![own];
        for (peer, reply) in replies {
            match reply {
                Ok(AuthorityInternalResponse::MoveSettled(Ok(reference)))
                    if reference.authority == peer =>
                {
                    settled.push(reference)
                }
                _ => return Err(Error::Io),
            }
        }
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let release =
            tokio::task::spawn_blocking(move || store.release_directory_move(tx, settled))
                .await
                .map_err(|_| Error::Io)?
                .map_err(|_| Error::Io)?;
        self.propagate_move_release(tx, release, mesh).await
    }

    async fn propagate_move_release(
        &self,
        tx: TxId,
        release: DurableStreamRef,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        let op = AuthorityInternalOp::MoveRelease {
            transaction: tx,
            release,
        };
        let replies = futures::future::join_all(
            self.manifest
                .authorities()
                .iter()
                .copied()
                .filter(|peer| *peer != self.authority)
                .map(|peer| {
                    let op = &op;
                    async move { mesh.call(peer, op).await }
                }),
        )
        .await;
        for reply in replies {
            if !matches!(reply, Ok(AuthorityInternalResponse::Unit(Ok(())))) {
                return Err(Error::Io);
            }
        }
        Ok(())
    }
}
