mod move_control;
mod move_request;
use std::sync::Arc;

use legofs_common::serving_transport::internal::{
    decode_internal, encode_internal, AuthorityInternalOp, AuthorityInternalResponse,
    InternalOperationError,
};

use crate::authority_transaction::AuthorityTransactionStore;
use crate::LegofsServer;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum InternalDispatchError {
    MalformedBody,
    OpcodeMismatch,
    ResponseTooLarge,
    RecoveryOnly,
}

#[derive(Clone)]
pub struct AuthorityInternalDispatcher {
    store: Arc<AuthorityTransactionStore>,
    server: Option<LegofsServer>,
    namespace: Option<(Arc<crate::namespace_authority::NamespaceAuthority>, u32)>,
}

impl AuthorityInternalDispatcher {
    pub fn new(store: Arc<AuthorityTransactionStore>, server: LegofsServer) -> Self {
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
        mapping: &legofs_common::fabric_mapping::FabricRegionMapping,
        layout: legofs_common::serving_transport::layout::ServingRegionLayout,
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

    /// Recovering transport may finish already evidenced directory decisions,
    /// but may not admit new names, snapshots, warming or PREPARE work.
    pub async fn dispatch_recovery(
        &self,
        opcode: u16,
        body: &[u8],
    ) -> Result<Vec<u8>, InternalDispatchError> {
        let operation: AuthorityInternalOp =
            decode_internal(body).map_err(|_| InternalDispatchError::MalformedBody)?;
        if operation.opcode() != opcode {
            return Err(InternalDispatchError::OpcodeMismatch);
        }
        if self.namespace.is_none()
            || !matches!(
                operation,
                AuthorityInternalOp::MoveApply { .. }
                    | AuthorityInternalOp::MoveAbort { .. }
                    | AuthorityInternalOp::MoveDraftAbort { .. }
                    | AuthorityInternalOp::MoveSettle { .. }
                    | AuthorityInternalOp::MoveRelease { .. }
            )
        {
            return Err(InternalDispatchError::RecoveryOnly);
        }
        self.dispatch(opcode, body).await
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
        if let Some(response) = self.dispatch_move_request(&operation).await? {
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if let AuthorityInternalOp::MoveWarm {
            directories,
            cache_only,
        } = &operation
        {
            let (service, source) = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = AuthorityInternalResponse::Unit(
                service
                    .warm_move_views(source, directories, *cache_only)
                    .await
                    .map_err(map_namespace_error),
            );
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if let Some(response) = self.dispatch_move_control(&operation).await? {
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if let AuthorityInternalOp::RenameMutate {
            file,
            source,
            source_version,
            destination,
            cred,
        } = operation
        {
            let (service, peer) = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = AuthorityInternalResponse::Renamed(
                service
                    .rename_file_from_owner(peer, file, source, source_version, destination, cred)
                    .await,
            );
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if let AuthorityInternalOp::RenameTarget {
            source_file,
            destination,
            cred,
        } = operation
        {
            let (service, peer) = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = AuthorityInternalResponse::RenameTarget(
                service
                    .snapshot_rename_target(peer, source_file, destination, cred)
                    .await,
            );
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if let AuthorityInternalOp::FileMutate {
            file,
            source,
            source_version,
            kind,
            cred,
        } = operation
        {
            let (service, peer) = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = AuthorityInternalResponse::FileMutated(
                service
                    .mutate_file_from_owner(peer, file, source, source_version, kind, cred)
                    .await,
            );
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        if matches!(
            &operation,
            AuthorityInternalOp::FilePrepare { .. } | AuthorityInternalOp::RenamePrepare { .. }
        ) {
            let (service, source) = self
                .namespace
                .as_ref()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let coordinator = match &operation {
                AuthorityInternalOp::FilePrepare { intent } => {
                    intent.transaction.coordinator_authority
                }
                AuthorityInternalOp::RenamePrepare { intent } => {
                    intent.transaction.coordinator_authority
                }
                _ => unreachable!(),
            };
            let admission = if *source != coordinator {
                Err(legofs_common::error::Error::Invalid)
            } else {
                match &operation {
                    AuthorityInternalOp::FilePrepare { intent } => {
                        service.ensure_file_views(intent).await
                    }
                    AuthorityInternalOp::RenamePrepare { intent } => {
                        service.ensure_rename_views(intent).await
                    }
                    _ => unreachable!(),
                }
            };
            if let Err(error) = admission {
                return encode_internal(&AuthorityInternalResponse::Prepared(Err(
                    map_directory_prepare_error(error),
                )))
                .map_err(|_| InternalDispatchError::ResponseTooLarge);
            }
        }
        if let AuthorityInternalOp::DirectoryRemove { file, removal } = operation {
            let (service, source) = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = AuthorityInternalResponse::Removed(
                service
                    .remove_directory_from_owner(source, file, removal)
                    .await,
            );
            return encode_internal(&response).map_err(|_| InternalDispatchError::ResponseTooLarge);
        }
        let is_namespace_control = matches!(
            &operation,
            AuthorityInternalOp::FilePrepare { .. }
                | AuthorityInternalOp::FileApply { .. }
                | AuthorityInternalOp::FileAbort { .. }
                | AuthorityInternalOp::RenamePrepare { .. }
                | AuthorityInternalOp::RenameApply { .. }
                | AuthorityInternalOp::RenameAbort { .. }
                | AuthorityInternalOp::RenameInode { .. }
                | AuthorityInternalOp::DirectoryInstall { .. }
                | AuthorityInternalOp::DirectoryPrepare { .. }
                | AuthorityInternalOp::DirectoryApply { .. }
                | AuthorityInternalOp::DirectoryAbort { .. }
                | AuthorityInternalOp::DirectoryResolve { .. }
        );
        if self.namespace.is_some() && !is_namespace_control {
            return Err(InternalDispatchError::OpcodeMismatch);
        }
        if is_namespace_control {
            let namespace = self
                .namespace
                .clone()
                .ok_or(InternalDispatchError::OpcodeMismatch)?;
            let response = tokio::task::spawn_blocking(move || {
                let (service, source) = namespace;
                match operation {
                    AuthorityInternalOp::DirectoryResolve { file } => {
                        AuthorityInternalResponse::DirectoryView(
                            service.resolve_directory_view(file),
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
                                .map_err(map_directory_prepare_error),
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
                    AuthorityInternalOp::RenameInode { file } => {
                        AuthorityInternalResponse::RenameInode(service.snapshot_rename_inode(file))
                    }
                    AuthorityInternalOp::RenamePrepare { intent } => {
                        AuthorityInternalResponse::Prepared(
                            service
                                .prepare_file_rename(source, intent)
                                .map_err(map_directory_prepare_error),
                        )
                    }
                    AuthorityInternalOp::RenameAbort { intent, decision } => {
                        AuthorityInternalResponse::Unit(
                            service
                                .abort_rename_with_decision(source, intent, Some(decision))
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::RenameApply {
                        transaction,
                        decision,
                    } => {
                        let result = if source != transaction.coordinator_authority {
                            Err(InternalOperationError::Invalid)
                        } else {
                            service
                                .import_file_rename(transaction, decision)
                                .map_err(map_namespace_error)
                        };
                        AuthorityInternalResponse::Unit(result)
                    }
                    AuthorityInternalOp::FilePrepare { intent } => {
                        AuthorityInternalResponse::Prepared(
                            service
                                .prepare_file_link(source, intent)
                                .map_err(map_directory_prepare_error),
                        )
                    }
                    AuthorityInternalOp::FileAbort { intent, decision } => {
                        AuthorityInternalResponse::Unit(
                            service
                                .abort_file_with_decision(source, intent, Some(decision))
                                .map_err(map_namespace_error),
                        )
                    }
                    AuthorityInternalOp::FileApply {
                        transaction,
                        decision,
                    } => {
                        let result = if source != transaction.coordinator_authority {
                            Err(InternalOperationError::Invalid)
                        } else {
                            service
                                .import_file_link(transaction, decision)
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
            AuthorityInternalOp::MoveInode { .. }
            | AuthorityInternalOp::MoveTarget { .. }
            | AuthorityInternalOp::MoveMutate { .. }
            | AuthorityInternalOp::MoveWarm { .. }
            | AuthorityInternalOp::MovePrepare { .. }
            | AuthorityInternalOp::MoveApply { .. }
            | AuthorityInternalOp::MoveAbort { .. }
            | AuthorityInternalOp::MoveDraftAbort { .. }
            | AuthorityInternalOp::MoveSettle { .. }
            | AuthorityInternalOp::MoveRelease { .. }
            | AuthorityInternalOp::FilePrepare { .. }
            | AuthorityInternalOp::FileApply { .. }
            | AuthorityInternalOp::FileAbort { .. }
            | AuthorityInternalOp::RenamePrepare { .. }
            | AuthorityInternalOp::RenameApply { .. }
            | AuthorityInternalOp::RenameAbort { .. }
            | AuthorityInternalOp::RenameTarget { .. }
            | AuthorityInternalOp::RenameInode { .. }
            | AuthorityInternalOp::RenameMutate { .. }
            | AuthorityInternalOp::DirectoryInstall { .. }
            | AuthorityInternalOp::DirectoryPrepare { .. }
            | AuthorityInternalOp::DirectoryApply { .. }
            | AuthorityInternalOp::DirectoryAbort { .. }
            | AuthorityInternalOp::DirectoryResolve { .. }
            | AuthorityInternalOp::DirectoryRemove { .. }
            | AuthorityInternalOp::FileMutate { .. } => unreachable!(),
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

fn map_namespace_error(error: legofs_common::error::Error) -> InternalOperationError {
    use legofs_common::error::Error;
    match error {
        Error::Errno(libc::ENOTEMPTY) => InternalOperationError::NotEmpty,
        Error::NotFound => InternalOperationError::NotFound,
        Error::Exists => InternalOperationError::Conflict,
        Error::Invalid | Error::NotSupported => InternalOperationError::Invalid,
        _ => InternalOperationError::Io,
    }
}

fn map_directory_prepare_error(error: legofs_common::error::Error) -> InternalOperationError {
    if crate::namespace_authority::NamespaceAuthority::definite_removal_rejection(error) {
        InternalOperationError::Rejected(error)
    } else {
        map_namespace_error(error)
    }
}
