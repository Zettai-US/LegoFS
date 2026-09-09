//! Bounded directory-move control messages never perform a nested mesh call.
//! Directory views must already be admitted before PREPARE can freeze them.
use super::*;
use crate::authority_transaction::MoveDraftCancellation;

impl AuthorityInternalDispatcher {
    pub(super) async fn dispatch_move_control(
        &self,
        operation: &AuthorityInternalOp,
    ) -> Result<Option<AuthorityInternalResponse>, InternalDispatchError> {
        let transaction = match operation {
            AuthorityInternalOp::MovePrepare { transaction, .. }
            | AuthorityInternalOp::MoveApply { transaction, .. }
            | AuthorityInternalOp::MoveAbort { transaction, .. }
            | AuthorityInternalOp::MoveDraftAbort { transaction, .. }
            | AuthorityInternalOp::MoveSettle { transaction }
            | AuthorityInternalOp::MoveRelease { transaction, .. } => *transaction,
            _ => return Ok(None),
        };
        let (service, source) = self
            .namespace
            .clone()
            .ok_or(InternalDispatchError::OpcodeMismatch)?;
        let store = self.store.clone();
        let operation = operation.clone();
        let response = tokio::task::spawn_blocking(move || {
            let authenticate = || {
                if source != transaction.coordinator_authority
                    || !service.accepts_control_store(&store, source)
                {
                    Err(InternalOperationError::Invalid)
                } else {
                    Ok(())
                }
            };
            match operation {
                AuthorityInternalOp::MovePrepare {
                    transaction,
                    digest,
                    prepared,
                } => AuthorityInternalResponse::Prepared((|| {
                    authenticate()?;
                    let intent = store
                        .read_move_prepare(transaction, digest, prepared)
                        .map_err(InternalOperationError::from)?;
                    service
                        .prepare_directory_move(source, intent)
                        .map_err(map_directory_prepare_error)
                })()),
                AuthorityInternalOp::MoveRelease {
                    transaction,
                    release,
                } => AuthorityInternalResponse::Unit((|| {
                    authenticate()?;
                    store
                        .import_move_release(transaction, release)
                        .map_err(InternalOperationError::from)
                })()),
                operation => AuthorityInternalResponse::MoveSettled((|| {
                    authenticate()?;
                    match operation {
                        AuthorityInternalOp::MoveApply {
                            transaction,
                            decision,
                        } => service
                            .import_directory_move(transaction, decision)
                            .map_err(map_namespace_error)?,
                        AuthorityInternalOp::MoveAbort {
                            transaction,
                            digest,
                            decision,
                        } => {
                            let intent = store
                                .read_move_abort(transaction, digest, decision)
                                .map_err(InternalOperationError::from)?;
                            service
                                .abort_directory_move(source, intent, Some(decision))
                                .map_err(map_namespace_error)?;
                        }
                        AuthorityInternalOp::MoveDraftAbort {
                            transaction,
                            digest,
                            decision,
                        } => service
                            .abort_directory_move_draft(
                                source,
                                MoveDraftCancellation {
                                    transaction,
                                    mutation_digest: digest,
                                    decision,
                                },
                            )
                            .map_err(map_namespace_error)?,
                        AuthorityInternalOp::MoveSettle { .. } => (),
                        _ => unreachable!(),
                    }
                    service
                        .settle_directory_move(transaction)
                        .map_err(map_namespace_error)
                })()),
            }
        })
        .await
        .map_err(|_| InternalDispatchError::MalformedBody)?;
        Ok(Some(response))
    }
}
