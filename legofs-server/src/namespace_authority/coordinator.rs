//! One invocation advances from durable state. There is no timer retry, timeout
//! rollback or early success after only the coordinator's publication. A caller
//! may explicitly resume a failed invocation with the same immutable intent.
use super::*;
use crate::authority_mesh::AuthorityMesh;
use legofs_common::namespace::DirectoryBarrierIntent;
use legofs_common::serving_transport::internal::{AuthorityInternalOp, AuthorityInternalResponse};

impl NamespaceAuthority {
    pub(super) fn check_mesh(&self, mesh: &AuthorityMesh) -> Result<()> {
        if mesh.source() != self.authority
            || mesh.format_generation() != self.manifest.format_generation()
        {
            return Err(Error::Invalid);
        }
        self.manifest
            .verify_membership(&mesh.authority_ids())
            .map_err(|_| Error::Invalid)
    }

    /// Initial view distribution is an authenticated home operation, separate
    /// from permission mutation; installed/frozen epochs cannot be overwritten.
    pub async fn distribute_directory_view(
        self: &Arc<Self>,
        file: FileId,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.check_mesh(mesh)?;
        let view = self.directory_view(file)?;
        self.install_directory_from_home(self.authority, view.clone())?;
        let replies = futures::future::join_all(
            self.manifest
                .authorities()
                .iter()
                .copied()
                .filter(|&peer| peer != self.authority)
                .map(|peer| {
                    let operation = AuthorityInternalOp::DirectoryInstall { view: view.clone() };
                    async move { mesh.call(peer, &operation).await }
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

    /// Startup/recovery entry point: intent is read from the accepted durable
    /// stream, so callers do not have to reconstruct a lost request body.
    pub async fn resume_directory_barriers(self: &Arc<Self>, mesh: &AuthorityMesh) -> Result<()> {
        self.check_mesh(mesh)?;
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let mut barriers = store.directory_barriers().map_err(|_| Error::Io)?;
        barriers
            .retain(|barrier| barrier.intent.transaction.coordinator_authority == self.authority);
        barriers.sort_by_key(|barrier| barrier.intent.transaction.sequence);
        for barrier in barriers {
            if barrier.aborted {
                self.cancel_directory_barrier(barrier.intent.transaction, mesh)
                    .await?;
            } else {
                self.advance_directory_barrier(barrier.intent, mesh).await?;
            }
        }
        Ok(())
    }

    /// Explicit cancellation; transport failures never invoke it automatically.
    pub async fn cancel_directory_barrier(
        self: &Arc<Self>,
        transaction: TxId,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.check_mesh(mesh)?;
        if transaction.coordinator_authority != self.authority {
            return Err(Error::Invalid);
        }
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let progress = store
            .directory_barrier(transaction)
            .map_err(|_| Error::Io)?;
        let intent = progress.intent;
        let local = self.clone();
        let deciding = intent.clone();
        tokio::task::spawn_blocking(move || {
            local.abort_directory_with_decision(local.authority, deciding, None)
        })
        .await
        .map_err(|_| Error::Io)??;
        let evidence = store
            .directory_abort_evidence(transaction)
            .map_err(|_| Error::Io)?;
        let replies = futures::future::join_all(
            self.manifest
                .authorities()
                .iter()
                .copied()
                .filter(|&peer| peer != self.authority)
                .map(|peer| {
                    let operation = AuthorityInternalOp::DirectoryAbort {
                        intent: intent.clone(),
                        decision: evidence,
                    };
                    async move { mesh.call(peer, &operation).await }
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

    pub async fn advance_directory_barrier(
        self: &Arc<Self>,
        intent: DirectoryBarrierIntent,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.check_mesh(mesh)?;
        if intent.validate().map_err(|_| Error::Invalid)? != self.manifest
            || intent.transaction.coordinator_authority != self.authority
        {
            return Err(Error::Invalid);
        }
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let already_committed = match store.directory_barrier(intent.transaction) {
            Ok(progress) if progress.intent == intent && !progress.aborted => progress.committed,
            Ok(_) => return Err(Error::Invalid),
            Err(crate::authority_transaction::AuthorityTransactionError::NotFound) => false,
            Err(_) => return Err(Error::Io),
        };
        if !already_committed {
            let authority = self.clone();
            let preparing = intent.clone();
            let own = tokio::task::spawn_blocking(move || {
                authority.prepare_directory_barrier(authority.authority, preparing)
            })
            .await
            .map_err(|_| Error::Io)??;
            let replies = futures::future::join_all(
                self.manifest
                    .authorities()
                    .iter()
                    .copied()
                    .filter(|&peer| peer != self.authority)
                    .map(|peer| {
                        let operation = AuthorityInternalOp::DirectoryPrepare {
                            intent: intent.clone(),
                        };
                        async move { (peer, mesh.call(peer, &operation).await) }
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
                    Ok(AuthorityInternalResponse::Prepared(Err(
                        legofs_common::serving_transport::internal::InternalOperationError::NotEmpty,
                    ))) => return Err(Error::Errno(libc::ENOTEMPTY)),
                    Ok(AuthorityInternalResponse::Prepared(Err(
                        legofs_common::serving_transport::internal::InternalOperationError::Rejected(
                            error,
                        ),
                    ))) => return Err(error),
                    _ => return Err(Error::Io),
                }
            }
            let authority = self.clone();
            let deciding = intent.clone();
            tokio::task::spawn_blocking(move || {
                // Same local application lock as PREPARE, no lock across awaits.
                let state = authority.state()?;
                let store = state.transactions.as_ref().ok_or(Error::NotSupported)?;
                store
                    .commit(
                        deciding.transaction,
                        deciding.digest().map_err(|_| Error::Invalid)?,
                        receipts,
                    )
                    .map_err(|_| Error::Io)
            })
            .await
            .map_err(|_| Error::Io)??;
        }
        let evidence = store
            .directory_commit_evidence(intent.transaction)
            .map_err(|_| Error::Io)?;
        let authority = self.clone();
        let transaction = intent.transaction;
        tokio::task::spawn_blocking(move || authority.apply_directory_barrier(transaction))
            .await
            .map_err(|_| Error::Io)??;
        let replies = futures::future::join_all(
            self.manifest
                .authorities()
                .iter()
                .copied()
                .filter(|&peer| peer != self.authority)
                .map(|peer| {
                    let operation = AuthorityInternalOp::DirectoryApply {
                        transaction,
                        decision: evidence,
                    };
                    async move { mesh.call(peer, &operation).await }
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
