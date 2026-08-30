use std::sync::Arc;

use badfs_common::serving_transport::internal::{
    decode_internal, encode_internal, AuthorityInternalOp, AuthorityInternalResponse,
    InternalOperationError,
};

use crate::authority_transaction::AuthorityTransactionStore;
use crate::BadfsServer;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum InternalDispatchError {
    MalformedBody,
    OpcodeMismatch,
    ResponseTooLarge,
}

#[derive(Clone)]
pub struct AuthorityInternalDispatcher {
    store: Arc<AuthorityTransactionStore>,
    server: BadfsServer,
}

impl AuthorityInternalDispatcher {
    pub fn new(store: Arc<AuthorityTransactionStore>, server: BadfsServer) -> Self {
        Self { store, server }
    }

    pub async fn dispatch(
        &self,
        opcode: u16,
        body: &[u8],
    ) -> Result<Vec<u8>, InternalDispatchError> {
        let operation: AuthorityInternalOp =
            decode_internal(body).map_err(|_| InternalDispatchError::MalformedBody)?;
        if operation.opcode() != opcode {
            return Err(InternalDispatchError::OpcodeMismatch);
        }
        let store = Arc::clone(&self.store);
        let server = self.server.clone();
        let response = match operation {
            AuthorityInternalOp::Prepare {
                txid,
                participant_authority,
                participants,
                origin_serving_incarnation,
                mutation_digest,
                namespace_intent,
                coordinator_marker,
                namespace_publication,
                cred,
            } => {
                let result = match (
                    namespace_intent,
                    coordinator_marker,
                    namespace_publication,
                    cred,
                ) {
                    (Some(intent), coordinator_marker, Some(publication), Some(cred)) => server
                        .internal_prepare_namespace(
                            txid,
                            participant_authority,
                            participants,
                            origin_serving_incarnation,
                            mutation_digest,
                            intent,
                            coordinator_marker,
                            publication,
                            cred,
                        )
                        .await
                        .map_err(map_namespace_error),
                    (None, None, None, None) => tokio::task::spawn_blocking(move || {
                        store.prepare(
                            txid,
                            participant_authority,
                            participants,
                            origin_serving_incarnation,
                            mutation_digest,
                        )
                    })
                    .await
                    .map_err(|_| InternalDispatchError::MalformedBody)?
                    .map_err(InternalOperationError::from),
                    _ => Err(InternalOperationError::Invalid),
                };
                AuthorityInternalResponse::Prepared(result)
            }
            AuthorityInternalOp::Commit {
                txid,
                mutation_digest,
                dependencies,
            } => {
                let namespace = store.namespace_intent(txid).ok().flatten().is_some();
                let result = if namespace {
                    server
                        .internal_commit_transaction(txid, mutation_digest, dependencies)
                        .await
                        .map_err(map_namespace_error)
                } else {
                    tokio::task::spawn_blocking(move || {
                        store.commit(txid, mutation_digest, dependencies)
                    })
                    .await
                    .map_err(|_| InternalDispatchError::MalformedBody)?
                    .map_err(InternalOperationError::from)
                };
                AuthorityInternalResponse::Unit(result)
            }
            AuthorityInternalOp::Abort {
                txid,
                mutation_digest,
            } => {
                let namespace = store.namespace_intent(txid).ok().flatten().is_some();
                let result = if namespace {
                    server
                        .internal_abort_transaction(txid, mutation_digest)
                        .await
                        .map_err(map_namespace_error)
                } else {
                    tokio::task::spawn_blocking(move || store.abort(txid, mutation_digest))
                        .await
                        .map_err(|_| InternalDispatchError::MalformedBody)?
                        .map_err(InternalOperationError::from)
                };
                AuthorityInternalResponse::Unit(result)
            }
            AuthorityInternalOp::ReadNamespace { path } => AuthorityInternalResponse::Metadata(
                server
                    .internal_read_namespace(path)
                    .await
                    .map_err(map_namespace_error),
            ),
            AuthorityInternalOp::ReadInode { file } => AuthorityInternalResponse::Metadata(
                server
                    .internal_read_inode(file)
                    .await
                    .map_err(map_namespace_error),
            ),
        };
        encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge)
    }
}

fn map_namespace_error(error: badfs_common::error::Error) -> InternalOperationError {
    use badfs_common::error::Error;
    match error {
        Error::NotFound => InternalOperationError::NotFound,
        Error::Exists => InternalOperationError::Conflict,
        Error::Invalid | Error::NotSupported => InternalOperationError::Invalid,
        _ => InternalOperationError::Io,
    }
}
