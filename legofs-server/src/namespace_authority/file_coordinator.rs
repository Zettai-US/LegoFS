//! File decisions contact only coalesced name owners and the inode home.
use super::file_decision::FileDecision;
use super::*;
use crate::authority_mesh::AuthorityMesh;
use legofs_common::namespace::{FileLinkIntent, FileRenameIntent};
use legofs_common::serving_transport::internal::AuthorityInternalResponse;
impl NamespaceAuthority {
    /// Startup/recovery entry point: intent is read from the accepted durable
    /// stream, so callers do not have to reconstruct a lost request body.
    pub async fn resume_file_links(self: &Arc<Self>, mesh: &AuthorityMesh) -> Result<()> {
        self.check_mesh(mesh)?;
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let mut transactions = store.file_links().map_err(|_| Error::Io)?;
        transactions.retain(|transaction| {
            transaction.intent.transaction.coordinator_authority == self.authority
        });
        transactions.sort_by_key(|transaction| transaction.intent.transaction.sequence);
        for transaction in transactions {
            if transaction.aborted {
                self.cancel_file_link(transaction.intent.transaction, mesh)
                    .await?;
            } else {
                self.advance_file_link(transaction.intent, mesh).await?;
            }
        }
        Ok(())
    }

    /// Explicit cancellation; transport failures never invoke it automatically.
    pub async fn cancel_file_link(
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
        let progress = store.file_link(transaction).map_err(|_| Error::Io)?;
        self.cancel_file_decision(FileDecision::Link(progress.intent), mesh)
            .await
    }

    pub async fn resume_file_renames(self: &Arc<Self>, mesh: &AuthorityMesh) -> Result<()> {
        self.check_mesh(mesh)?;
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        for progress in store.file_renames().map_err(|_| Error::Io)? {
            if progress.intent.transaction.coordinator_authority != self.authority {
                continue;
            }
            let intent = FileDecision::Rename(progress.intent);
            if progress.aborted {
                self.cancel_file_decision(intent, mesh).await?;
            } else {
                self.advance_file_decision(intent, mesh).await?;
            }
        }
        Ok(())
    }

    pub async fn cancel_file_rename(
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
        let progress = store.file_rename(transaction).map_err(|_| Error::Io)?;
        self.cancel_file_decision(FileDecision::Rename(progress.intent), mesh)
            .await
    }

    async fn cancel_file_decision(
        self: &Arc<Self>,
        intent: FileDecision,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let local = self.clone();
        let deciding = intent.clone();
        tokio::task::spawn_blocking(move || deciding.abort(&local))
            .await
            .map_err(|_| Error::Io)??;
        let evidence = intent.abort_evidence(&store)?;
        let replies = futures::future::join_all(
            intent
                .participants()
                .map_err(|_| Error::Invalid)?
                .into_iter()
                .filter(|&peer| peer != self.authority)
                .map(|peer| {
                    let operation = intent.abort_op(evidence);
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

    pub async fn advance_file_link(
        self: &Arc<Self>,
        intent: FileLinkIntent,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.advance_file_decision(FileDecision::Link(intent), mesh)
            .await
    }

    pub async fn advance_file_rename(
        self: &Arc<Self>,
        intent: FileRenameIntent,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.advance_file_decision(FileDecision::Rename(intent), mesh)
            .await
    }

    async fn advance_file_decision(
        self: &Arc<Self>,
        intent: FileDecision,
        mesh: &AuthorityMesh,
    ) -> Result<()> {
        self.check_mesh(mesh)?;
        if intent.manifest()? != self.manifest
            || intent.transaction().coordinator_authority != self.authority
        {
            return Err(Error::Invalid);
        }
        let store = self
            .state()?
            .transactions
            .clone()
            .ok_or(Error::NotSupported)?;
        let already_committed = intent.committed(&store)?;
        if !already_committed {
            intent.ensure_views(self).await?;
            let authority = self.clone();
            let preparing = intent.clone();
            let own = tokio::task::spawn_blocking(move || preparing.prepare(&authority))
                .await
                .map_err(|_| Error::Io)??;
            let replies = futures::future::join_all(
                intent
                    .participants()
                    .map_err(|_| Error::Invalid)?
                    .into_iter()
                    .filter(|&peer| peer != self.authority)
                    .map(|peer| {
                        let operation = intent.prepare_op();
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
                    .commit(deciding.transaction(), deciding.digest()?, receipts)
                    .map_err(|_| Error::Io)
            })
            .await
            .map_err(|_| Error::Io)??;
        }
        let evidence = intent.commit_evidence(&store)?;
        let authority = self.clone();
        let applying = intent.clone();
        tokio::task::spawn_blocking(move || applying.apply(&authority))
            .await
            .map_err(|_| Error::Io)??;
        let replies = futures::future::join_all(
            intent
                .participants()
                .map_err(|_| Error::Invalid)?
                .into_iter()
                .filter(|&peer| peer != self.authority)
                .map(|peer| {
                    let operation = intent.apply_op(evidence);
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
