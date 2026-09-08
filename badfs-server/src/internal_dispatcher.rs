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
    server: Option<BadfsServer>,
    namespace: Option<(Arc<crate::namespace_authority::NamespaceAuthority>, u32)>,
}

impl AuthorityInternalDispatcher {
    pub fn new(store: Arc<AuthorityTransactionStore>, server: BadfsServer) -> Self {
        Self {
            store,
            server: Some(server),
            namespace: None,
        }
    }

    /// Source identity comes from the provisioned authority lane, never a
    /// request field. register_internal_lane verifies this pair against its slot.
    pub fn new_namespace_for_peer(
        store: Arc<AuthorityTransactionStore>,
        namespace: Arc<crate::namespace_authority::NamespaceAuthority>,
        source: u32,
    ) -> Result<Self, InternalDispatchError> {
        if !namespace.accepts_control_store(&store, source) {
            return Err(InternalDispatchError::OpcodeMismatch);
        }
        Ok(Self {
            store,
            server: None,
            namespace: Some((namespace, source)),
        })
    }

    pub(crate) fn accepts_namespace_transport(
        &self,
        mapping: &badfs_common::fabric_mapping::FabricRegionMapping,
        layout: badfs_common::serving_transport::layout::ServingRegionLayout,
        authority: u32,
        format: u32,
    ) -> bool {
        self.namespace.as_ref().map_or(true, |(service, _)| {
            service.accepts_transport(mapping, layout, authority, format, false)
        })
    }

    pub fn bound_peer(&self) -> Option<(u32, u32)> {
        self.namespace
            .as_ref()
            .map(|(_, source)| (*source, self.store.authority()))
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
        let is_directory = matches!(
            &operation,
            AuthorityInternalOp::DirectoryInstall { .. }
                | AuthorityInternalOp::DirectoryPrepare { .. }
                | AuthorityInternalOp::DirectoryApply { .. }
                | AuthorityInternalOp::DirectoryAbort { .. }
                | AuthorityInternalOp::DirectoryResolve { .. }
        );
        if self.namespace.is_some() && !is_directory {
            return Err(InternalDispatchError::OpcodeMismatch);
        }
        if is_directory {
            let namespace = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = tokio::task::spawn_blocking(move || {
                let (service, source) = namespace;
                match operation {
                    AuthorityInternalOp::DirectoryResolve { file } => {
                        AuthorityInternalResponse::DirectoryView(
                            service
                                .resolve_directory_view(file)
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::DirectoryInstall { view } => {
                        AuthorityInternalResponse::Unit(
                            service
                                .install_directory_from_home(source, view)
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::DirectoryPrepare { intent } => {
                        AuthorityInternalResponse::Prepared(
                            service
                                .prepare_directory_barrier(source, intent)
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::DirectoryAbort { intent, decision } => {
                        AuthorityInternalResponse::Unit(
                            service
                                .abort_directory_with_decision(source, intent, Some(decision))
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::DirectoryApply {
                        transaction,
                        decision,
                    } => {
                        let result = if source != transaction.coordinator_authority {
                            Err(InternalOperationError::Invalid)
                        } else {
                            service
                                .import_directory_barrier(transaction, decision)
                                .map_err(map_namespace_error)
                        };
                        AuthorityInternalResponse::Unit(result)
                    }
                    _ => unreachable!(),
                }
            })
            .await
            .map_err(|_| InternalDispatchError::MalformedBody)?;
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        let store = Arc::clone(&self.store);
        let server = self
            .server
            .clone()
            .ok_or(InternalDispatchError::OpcodeMismatch)?;
        let response = match operation {
            AuthorityInternalOp::DirectoryInstall { .. }
            | AuthorityInternalOp::DirectoryPrepare { .. }
            | AuthorityInternalOp::DirectoryApply { .. }
            | AuthorityInternalOp::DirectoryAbort { .. }
            | AuthorityInternalOp::DirectoryResolve { .. } => unreachable!(),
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
