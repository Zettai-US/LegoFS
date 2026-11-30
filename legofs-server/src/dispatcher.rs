use std::convert::TryFrom;
use std::sync::{Arc, Mutex};

use legofs_common::fs_ops::{
    decode_op, encode_response, semantic_family_for_opcode, DirectoryPage, FsOp, FsResponse,
    DIRECTORY_PAGE_BYTES,
};
use legofs_common::lifecycle::LifecycleOperationStatus;
use legofs_common::observation::{
    ComponentId, ObservationContext, ObservationKey, ObservationKind, ObservationResult,
    ObserverHandle, RootSyscallFamily, SemanticOperationFamily, StageId,
};
use legofs_common::rpc::LegofsService;
use legofs_common::rpc::CxlMetadataResponse;
use tarpc::context::Context;

use crate::direct_mutation::{
    DirectMutationGrantOutcome, DirectMutationLaneIdentity, DirectMutationService,
};
use crate::LegofsServer;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DispatchError {
    MalformedBody,
    OpcodeMismatch,
    ResponseTooLarge,
    DirectMutation,
}

enum DirectMutationBarrierScope<'a> {
    None,
    Read {
        paths: Vec<&'a str>,
        file_ids: Vec<u64>,
    },
    CleanMutation {
        paths: Vec<&'a str>,
        file_ids: Vec<u64>,
    },
    LegacyGlobal,
}

/// Select the narrowest already-proven conflict boundary. Read/open commands
/// hold a parent-scoped membership barrier through authoritative dispatch.
/// Mutations retain the previous global materialization until their overlay
/// revoke/tombstone protocol is implemented; merely reopening an old overlay
/// after unlink/rename would resurrect stale state.
fn direct_mutation_barrier_scope(op: &FsOp) -> DirectMutationBarrierScope<'_> {
    match op {
        FsOp::Namespace(_) => DirectMutationBarrierScope::None,
        FsOp::ReadMetadata { path }
        | FsOp::ReadLifecycleMetadata { path, .. }
        | FsOp::AccessCheck { path, .. }
        | FsOp::OpenPath { path, .. }
        | FsOp::OpenLifecyclePath { path, .. }
        | FsOp::Readlink { path }
        | FsOp::LockProbe { path, .. } => DirectMutationBarrierScope::Read {
            paths: vec![path],
            file_ids: Vec::new(),
        },
        // CXL clients jointly read the authoritative base and the immutable
        // direct-mutation overlay under one read admission.  Draining every
        // producer lane here turns one readdir into O(all pending writes)
        // synchronous materialization and can block the CQ for minutes.
        FsOp::ReadDirents { .. } | FsOp::ReadDirentsPage { .. } => DirectMutationBarrierScope::None,
        FsOp::ReadMetadataByInode { file_id }
        | FsOp::LifecycleFileInfo { file_id }
        | FsOp::LifecycleRangeGeneration { file_id, .. }
        | FsOp::LifecycleRead { file_id, .. }
        | FsOp::LifecycleAcquireRead { file_id, .. }
        | FsOp::LifecycleAcquireReads { file_id, .. }
        | FsOp::LifecycleAcquireReadSnapshot { file_id }
        | FsOp::LockProbeByInode { file_id, .. } => DirectMutationBarrierScope::Read {
            paths: Vec::new(),
            file_ids: vec![*file_id],
        },
        FsOp::RemoveMetadata { path, .. } => DirectMutationBarrierScope::CleanMutation {
            paths: vec![path],
            file_ids: Vec::new(),
        },
        FsOp::LifecycleGrantOperationIds { .. }
        | FsOp::LifecycleAcquireDirectWriteArena { .. }
        | FsOp::LifecycleReleaseDirectWriteArena { .. }
        | FsOp::LifecycleStatus { .. }
        | FsOp::LifecycleValidateRead { .. }
        | FsOp::LifecycleReleaseRead { .. }
        | FsOp::LifecycleReleaseReads { .. }
        | FsOp::LifecycleReleaseReadSnapshot { .. }
        | FsOp::LifecycleAudit
        | FsOp::LifecycleWaitDurable { .. }
        | FsOp::LifecyclePayloadPersistReceipts { .. }
        | FsOp::MaterializeDirectOfdPin { .. }
        | FsOp::FabricStats
        | FsOp::OpenOrCreateLifecyclePath { .. }
        | FsOp::ReleaseOwner { .. } => DirectMutationBarrierScope::None,
        _ => DirectMutationBarrierScope::LegacyGlobal,
    }
}

#[derive(Clone)]
pub struct CxlFsDispatcher {
    server: Option<LegofsServer>,
    observer: ObserverHandle,
    direct_mutation: Option<(Arc<DirectMutationService>, DirectMutationLaneIdentity)>,
    cxl_lane: Option<(u32, DirectMutationLaneIdentity)>,
    directory_read: Arc<Mutex<DirectoryReadCursor>>,
    namespace: Option<Arc<crate::namespace_authority::NamespaceAuthority>>,
}

/// One captured base directory per lane. A new read replaces an abandoned
/// capture; the final chunk and lane retirement release its storage. Neither
/// continuation nor retry reconstructs the directory from changing state.
#[derive(Default)]
struct DirectoryReadCursor {
    next_id: u64,
    active: Option<(u64, String, Vec<u8>, usize)>,
}

impl DirectoryReadCursor {
    fn page(
        &mut self,
        path: String,
        snapshot_id: u64,
        offset: u64,
        capture: impl FnOnce() -> Result<Vec<u8>, legofs_common::error::Error>,
    ) -> Result<DirectoryPage, legofs_common::error::Error> {
        use legofs_common::error::Error;
        if snapshot_id == 0 {
            if offset != 0 {
                return Err(Error::Invalid);
            }
            let bytes = capture()?;
            self.next_id = self.next_id.checked_add(1).ok_or(Error::NoSpace)?;
            self.active = Some((self.next_id, path.clone(), bytes, 0));
        }
        let (id, captured_path, bytes, next) = self.active.as_mut().ok_or(Error::Invalid)?;
        if (snapshot_id != 0 && snapshot_id != *id)
            || *captured_path != path
            || offset != *next as u64
        {
            return Err(Error::Invalid);
        }
        let end = next.saturating_add(DIRECTORY_PAGE_BYTES).min(bytes.len());
        let page = DirectoryPage {
            snapshot_id: *id,
            offset,
            total_bytes: bytes.len() as u64,
            bytes: bytes[*next..end].to_vec(),
        };
        *next = end;
        if end == bytes.len() {
            self.active = None;
        }
        Ok(page)
    }
}

impl CxlFsDispatcher {
    /// Explicit identity-only dispatcher. Production bootstrap activation is
    /// separate: this constructor never falls through to the legacy namespace.
    pub fn new_namespace(
        authority: Arc<crate::namespace_authority::NamespaceAuthority>,
        observer: ObserverHandle,
    ) -> Self {
        Self {
            server: None,
            observer,
            direct_mutation: None,
            cxl_lane: None,
            directory_read: Arc::default(),
            namespace: Some(authority),
        }
    }
    pub fn new_namespace_for_lane(
        authority: Arc<crate::namespace_authority::NamespaceAuthority>,
        observer: ObserverHandle,
        authority_id: u32,
        lane: DirectMutationLaneIdentity,
    ) -> Self {
        let mut dispatcher = Self::new_namespace(authority, observer);
        dispatcher.cxl_lane = Some((authority_id, lane));
        dispatcher
    }
    pub fn new(server: LegofsServer) -> Self {
        let observer = server.observer_handle();
        Self {
            server: Some(server),
            observer,
            direct_mutation: None,
            cxl_lane: None,
            directory_read: Arc::default(),
            namespace: None,
        }
    }

    pub fn new_for_lane(
        server: LegofsServer,
        direct_mutation: Arc<DirectMutationService>,
        lane: DirectMutationLaneIdentity,
    ) -> Self {
        let observer = server.observer_handle();
        Self {
            server: Some(server),
            observer,
            direct_mutation: Some((direct_mutation, lane)),
            cxl_lane: Some((0, lane)),
            directory_read: Arc::default(),
            namespace: None,
        }
    }

    pub fn new_for_cxl_lane(
        server: LegofsServer,
        direct_mutation: Option<Arc<DirectMutationService>>,
        authority_id: u32,
        lane: DirectMutationLaneIdentity,
    ) -> Self {
        let observer = server.observer_handle();
        Self {
            server: Some(server),
            observer,
            direct_mutation: direct_mutation.map(|service| (service, lane)),
            cxl_lane: Some((authority_id, lane)),
            directory_read: Arc::default(),
            namespace: None,
        }
    }

    pub async fn dispatch(&self, opcode: u16, body: &[u8]) -> Result<Vec<u8>, DispatchError> {
        let mut context = self.observer.begin_root(RootSyscallFamily::Other);
        context.semantic =
            semantic_family_for_opcode(opcode).unwrap_or(SemanticOperationFamily::Other);
        self.dispatch_with_context(context, opcode, body).await
    }

    pub(crate) async fn dispatch_with_context(
        &self,
        context: ObservationContext,
        opcode: u16,
        body: &[u8],
    ) -> Result<Vec<u8>, DispatchError> {
        let decode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::DispatcherCodec,
                stage: StageId::DispatcherDecode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let decoded = decode_op(body).map_err(|_| DispatchError::MalformedBody);
        decode_scope.finish(
            if decoded.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            body.len() as u64,
        );
        let op = decoded?;
        if op.opcode() != opcode {
            return Err(DispatchError::OpcodeMismatch);
        }
        if self.namespace.is_some() && !matches!(&op, FsOp::Namespace(_) | FsOp::StatFs) {
            return Err(DispatchError::OpcodeMismatch);
        }
        let post_remove_lease = match (&self.direct_mutation, &op) {
            (
                Some((service, lane)),
                FsOp::RemoveMetadata {
                    cred,
                    path,
                    exhausted_direct_mutation,
                },
            ) => Some((
                Arc::clone(service),
                *lane,
                cred.clone(),
                path.clone(),
                *exhausted_direct_mutation,
            )),
            _ => None,
        };
        let route_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::DispatcherCodec,
                stage: StageId::DispatcherRoute,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let mut read_barrier = None;
        let mut mutation_barrier = None;
        let mut mutation_barrier_reopen = false;
        let mut direct_remove_redirect = None;
        let barrier = match (&self.direct_mutation, direct_mutation_barrier_scope(&op)) {
            (Some((service, _)), DirectMutationBarrierScope::Read { paths, file_ids }) => {
                match service.begin_read_barrier(&paths, &file_ids).await {
                    Ok(barrier) => {
                        read_barrier = Some((Arc::clone(service), barrier));
                        Ok(())
                    }
                    Err(_) => Err(DispatchError::DirectMutation),
                }
            }
            (Some((service, _)), DirectMutationBarrierScope::CleanMutation { paths, file_ids }) => {
                match service
                    .begin_clean_mutation_barrier(&paths, &file_ids)
                    .await
                {
                    Ok(Some(barrier)) => {
                        mutation_barrier = Some((Arc::clone(service), barrier));
                        Ok(())
                    }
                    // A live direct OFD prevents full overlay revocation. Use
                    // a producer redirect when capacity is immediately
                    // available. At pool capacity, close the membership only
                    // across this authoritative remove, then reopen the same
                    // lanes. This keeps the live OFD valid and does not make
                    // correctness depend on allocating another producer.
                    Ok(None) => match post_remove_lease.as_ref() {
                        Some((service, lane, cred, path, exhausted)) => {
                            // RemoveMetadata carries both unlink and rmdir.
                            // A direct-only name has no authoritative record
                            // yet, while an authoritative single-link regular
                            // file is also eligible for a direct tombstone.
                            // Directories, symlinks and hard links must stay on
                            // the authority path because direct unlink cannot
                            // establish their recursive/link-count semantics.
                            let direct_unlink_eligible = match self
                                .server
                                .as_ref()
                                .ok_or(DispatchError::OpcodeMismatch)?
                                .internal_read_namespace(path.clone())
                                .await
                            {
                                Ok(None) => true,
                                Ok(Some(metadata)) => {
                                    !metadata.is_dir()
                                        && !metadata.is_symlink()
                                        && metadata.nlink == 1
                                }
                                Err(_) => return Err(DispatchError::DirectMutation),
                            };
                            // An exhausted producer cannot gain physical slots by
                            // reissuing its lease. Complete this continuation under
                            // the transient barrier, preserving live peer OFDs.
                            let redirect = if direct_unlink_eligible && exhausted.is_none() {
                                match service
                                    .try_grant_directory_for_open(
                                        *lane,
                                        cred.clone(),
                                        path.clone(),
                                        *exhausted,
                                    )
                                    .await
                                {
                                    Ok(DirectMutationGrantOutcome::Granted(lease)) => {
                                        lease.encode_le().ok().map(Vec::from)
                                    }
                                    _ => None,
                                }
                            } else {
                                None
                            };
                            if let Some(lease) = redirect {
                                direct_remove_redirect = Some(lease);
                                Ok(())
                            } else {
                                match service
                                    .begin_transient_mutation_barrier(&paths, &file_ids)
                                    .await
                                {
                                    Ok(barrier) => {
                                        mutation_barrier = Some((Arc::clone(service), barrier));
                                        mutation_barrier_reopen = true;
                                        Ok(())
                                    }
                                    Err(_) => Err(DispatchError::DirectMutation),
                                }
                            }
                        }
                        None => Err(DispatchError::DirectMutation),
                    },
                    Err(_) => Err(DispatchError::DirectMutation),
                }
            }
            (Some((service, _)), DirectMutationBarrierScope::LegacyGlobal) => service
                .drain_visible_prefixes()
                .await
                .map(|_| ())
                .map_err(|_| DispatchError::DirectMutation),
            _ => Ok(()),
        };
        let mut dispatched = match (barrier, direct_remove_redirect) {
            (Ok(()), Some(lease)) => Ok(FsResponse::UnitWithDirectMutationLease(
                legofs_common::rpc::CxlMetadataResponse {
                    result: Ok(()),
                    direct_metadata_hint: None,
                    direct_mutation_lease: Some(lease),
                    direct_mutation_retry: true,
                },
            )),
            (Ok(()), None) => self.dispatch_owned(op).await,
            (Err(error), _) => Err(error),
        };
        if let Some((service, read_barrier)) = read_barrier {
            if service.finish_read_barrier(read_barrier).is_err() {
                dispatched = Err(DispatchError::DirectMutation);
            }
        }
        if let Some((service, mutation_barrier)) = mutation_barrier {
            let completed = matches!(&dispatched, Ok(FsResponse::Unit(Ok(()))));
            let closed = if mutation_barrier_reopen {
                service.abort_clean_mutation_barrier(mutation_barrier)
            } else if completed && post_remove_lease.is_some() {
                // A remove must never hold one SPSC command completion while
                // waiting for a reader epoch owned by another lane. Retire
                // immediately when the captured readers are quiet; otherwise
                // reopen the same arena and let nonblocking idle reclaim
                // collect it later. No client retry or timeout is involved.
                service
                    .finish_or_reopen_remove_mutation_barrier(mutation_barrier)
                    .await
                    .map(|_| ())
            } else if completed {
                service
                    .finish_clean_mutation_barrier(mutation_barrier)
                    .await
            } else {
                service.abort_clean_mutation_barrier(mutation_barrier)
            };
            if closed.is_err() {
                dispatched = Err(DispatchError::DirectMutation);
            }
        }
        // Successful authoritative remove is complete in this CQ. Do not
        // speculate by granting an arena for an unknown future operation:
        // an unused grant is deliberately non-revocable until the client has
        // had a chance to publish, so speculative grants can fill the bounded
        // pool and force unrelated creates into a retry loop.
        route_scope.finish(
            if dispatched.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            0,
        );
        let response = dispatched?;
        let encode_scope = self.observer.scope(
            context,
            ObservationKey {
                component: ComponentId::DispatcherCodec,
                stage: StageId::DispatcherEncode,
                kind: ObservationKind::ExclusiveWork,
            },
        );
        let encoded = encode_response(&response).map_err(|_| DispatchError::ResponseTooLarge);
        let response_bytes = encoded.as_ref().map_or(0, Vec::len) as u64;
        encode_scope.finish(
            if encoded.is_ok() {
                ObservationResult::Success
            } else {
                ObservationResult::Error
            },
            1,
            response_bytes,
        );
        encoded
    }

    pub async fn dispatch_owned(&self, op: FsOp) -> Result<FsResponse, DispatchError> {
        if let (Some(authority), FsOp::StatFs) = (&self.namespace, &op) {
            return authority
                .filesystem_stats()
                .map(FsResponse::StatFs)
                .map_err(|_| DispatchError::OpcodeMismatch);
        }
        if let FsOp::Namespace(operation) = op {
            let result = match self.namespace.clone() {
                Some(authority) => {
                    authority
                        .execute_for_session(
                            operation,
                            self.cxl_lane.map(|(_, lane)| {
                                legofs_common::namespace::NamespaceSession {
                                    lane_id: lane.lane_id,
                                    session_generation: lane.session_generation,
                                    lane_generation: lane.lane_generation,
                                }
                            }),
                        )
                        .await
                }
                None => Err(legofs_common::error::Error::NotSupported),
            };
            return Ok(FsResponse::NamespaceResult(result));
        }
        if self.namespace.is_some() {
            return Err(DispatchError::OpcodeMismatch);
        }
        let server = self.server.clone().ok_or(DispatchError::OpcodeMismatch)?;
        let cxl_lane = self.cxl_lane;
        let context = Context::current();
        Ok(match op {
            FsOp::Namespace(_) => unreachable!("namespace handled before legacy dispatcher"),
            FsOp::CreateMetadata {
                cred,
                path,
                metadata,
            } => {
                let result = LegofsService::create_metadata(
                    server.clone(),
                    context,
                    cred,
                    path.clone(),
                    metadata,
                )
                .await;
                if server.direct_metadata_enabled_for_connection() {
                    let direct_metadata_hint =
                        direct_hint(&server, &path, result.as_ref().is_ok(), false);
                    FsResponse::MetadataResultWithHint(CxlMetadataResponse {
                        result,
                        direct_metadata_hint,
                        direct_mutation_lease: None,
                        direct_mutation_retry: false,
                    })
                } else {
                    FsResponse::MetadataResult(result)
                }
            }
            FsOp::ReadMetadata { path } => {
                let result =
                    LegofsService::read_metadata(server.clone(), context, path.clone()).await;
                if server.direct_metadata_enabled_for_connection() {
                    let direct_metadata_hint = direct_hint(&server, &path, result.is_some(), false);
                    FsResponse::MetadataOptionWithHint(CxlMetadataResponse {
                        result,
                        direct_metadata_hint,
                        direct_mutation_lease: None,
                        direct_mutation_retry: false,
                    })
                } else {
                    FsResponse::MetadataOption(result)
                }
            }
            FsOp::ReadLifecycleMetadata {
                path,
                acquire_read_snapshot,
            } => {
                let result = LegofsService::read_lifecycle_metadata(
                    server.clone(),
                    context,
                    path.clone(),
                    acquire_read_snapshot,
                )
                .await;
                if server.direct_metadata_enabled_for_connection() {
                    let direct_metadata_hint =
                        direct_hint(&server, &path, matches!(&result, Ok(Some(_))), false);
                    FsResponse::LifecycleMetadataResultWithHint(CxlMetadataResponse {
                        result,
                        direct_metadata_hint,
                        direct_mutation_lease: None,
                        direct_mutation_retry: false,
                    })
                } else {
                    FsResponse::LifecycleMetadataResult(result)
                }
            }
            FsOp::OpenLifecyclePath {
                cred,
                owner,
                ofd_id,
                path,
                acquire_read_snapshot,
            } => {
                let result = server
                    .clone()
                    .open_lifecycle_path(cred, owner, ofd_id, path.clone(), acquire_read_snapshot)
                    .await;
                if server.direct_metadata_enabled_for_connection() {
                    let direct_metadata_hint = direct_hint(
                        &server,
                        &path,
                        matches!(&result, Ok(Some(_))),
                        acquire_read_snapshot,
                    );
                    FsResponse::LifecycleOpenResultWithHint(CxlMetadataResponse {
                        result,
                        direct_metadata_hint,
                        direct_mutation_lease: None,
                        direct_mutation_retry: false,
                    })
                } else {
                    FsResponse::LifecycleOpenResult(result)
                }
            }
            FsOp::OpenOrCreateLifecyclePath {
                cred,
                owner,
                ofd_id,
                path,
                metadata,
                exclusive,
                acquire_read_snapshot,
                exhausted_direct_mutation,
            } => {
                let direct_metadata = server.direct_metadata_enabled_for_connection();
                let direct_mutation_grant = if direct_metadata {
                    match &self.direct_mutation {
                        Some((service, lane)) => match service
                            .try_grant_directory_for_open(
                                *lane,
                                cred.clone(),
                                path.clone(),
                                exhausted_direct_mutation,
                            )
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) => {
                                log::error!(
                                    "LEGOFS_DIRECT_OPEN_FAILED stage=directory-grant path={:?} exhausted={:?} error={}",
                                    path,
                                    exhausted_direct_mutation,
                                    error,
                                );
                                return Err(DispatchError::DirectMutation);
                            }
                        },
                        None => DirectMutationGrantOutcome::Unavailable,
                    }
                } else {
                    DirectMutationGrantOutcome::Unavailable
                };
                match direct_mutation_grant {
                    DirectMutationGrantOutcome::Granted(lease) => {
                        let direct_mutation_lease = lease
                            .encode_le()
                            .map(Vec::from)
                            .map_err(|_| DispatchError::DirectMutation)?;
                        FsResponse::LifecycleOpenResultWithHint(CxlMetadataResponse {
                            result: Ok(None),
                            direct_metadata_hint: None,
                            direct_mutation_lease: Some(direct_mutation_lease),
                            direct_mutation_retry: true,
                        })
                    }
                    DirectMutationGrantOutcome::Retry => {
                        FsResponse::LifecycleOpenResultWithHint(CxlMetadataResponse {
                            result: Ok(None),
                            direct_metadata_hint: None,
                            direct_mutation_lease: None,
                            direct_mutation_retry: true,
                        })
                    }
                    DirectMutationGrantOutcome::Unavailable => {
                        let (result, retry_without_lease) = if let Some((service, _)) =
                            &self.direct_mutation
                        {
                            let mutation_barrier = match service
                                .begin_open_or_create_mutation_barrier(cred.clone(), path.clone())
                                .await
                            {
                                Ok(barrier) => barrier,
                                Err(error) => {
                                    log::error!(
                                    "LEGOFS_DIRECT_OPEN_FAILED stage=parent-mutation-barrier path={:?} error={}",
                                    path,
                                    error,
                                );
                                    return Err(DispatchError::DirectMutation);
                                }
                            };
                            if let Some(barrier) = mutation_barrier {
                                // Adding a base dentry invalidates the old
                                // overlay's NotFound result, so successful
                                // open-or-create retires the captured lease.
                                // Semantic failure reopens the unchanged view.
                                let result = server
                                    .clone()
                                    .open_or_create_lifecycle_path(
                                        cred.clone(),
                                        owner,
                                        ofd_id,
                                        path.clone(),
                                        metadata.clone(),
                                        exclusive,
                                        acquire_read_snapshot,
                                    )
                                    .await;
                                let closed = if result.is_ok() {
                                    service.finish_clean_mutation_barrier(barrier).await
                                } else {
                                    service.abort_clean_mutation_barrier(barrier)
                                };
                                if let Err(error) = closed {
                                    log::error!(
                                    "LEGOFS_DIRECT_OPEN_FAILED stage=finish-parent-mutation-barrier path={:?} error={}",
                                    path,
                                    error,
                                );
                                    return Err(DispatchError::DirectMutation);
                                }
                                (result, false)
                            } else {
                                // A live direct OFD prevents safe lease revoke.
                                // Under a read barrier we may open an existing
                                // dentry, but we must not create a new base dentry
                                // that the still-live producer cannot observe.
                                let read_barrier = match service
                                    .begin_open_or_create_barrier(cred.clone(), path.clone())
                                    .await
                                {
                                    Ok(barrier) => barrier,
                                    Err(error) => {
                                        log::error!(
                                        "LEGOFS_DIRECT_OPEN_FAILED stage=parent-read-barrier path={:?} error={}",
                                        path,
                                        error,
                                    );
                                        return Err(DispatchError::DirectMutation);
                                    }
                                };
                                let existing = server
                                    .clone()
                                    .open_lifecycle_path(
                                        cred.clone(),
                                        owner,
                                        ofd_id,
                                        path.clone(),
                                        acquire_read_snapshot,
                                    )
                                    .await;
                                if let Err(error) = service.finish_read_barrier(read_barrier) {
                                    log::error!(
                                    "LEGOFS_DIRECT_OPEN_FAILED stage=finish-parent-read-barrier path={:?} error={}",
                                    path,
                                    error,
                                );
                                    return Err(DispatchError::DirectMutation);
                                }
                                match existing {
                                    Ok(Some(view)) if exclusive => {
                                        if view.open_pinned
                                            && server
                                                .clone()
                                                .close_path_identity(
                                                    cred.clone(),
                                                    owner,
                                                    ofd_id,
                                                    path.clone(),
                                                    Some(view.view.metadata.ino),
                                                )
                                                .await
                                                .is_err()
                                        {
                                            (Err(legofs_common::error::Error::Io), false)
                                        } else {
                                            (Err(legofs_common::error::Error::Exists), false)
                                        }
                                    }
                                    Ok(Some(view)) => (Ok(Some(view)), false),
                                    // Complete this CQ request and let the client
                                    // resubmit. Waiting here is a circular
                                    // dependency when the caller owns the only
                                    // lease capable of publishing the name.
                                    Ok(None) => (Ok(None), true),
                                    Err(error) => (Err(error), false),
                                }
                            }
                        } else {
                            (
                                server
                                    .clone()
                                    .open_or_create_lifecycle_path(
                                        cred,
                                        owner,
                                        ofd_id,
                                        path.clone(),
                                        metadata,
                                        exclusive,
                                        acquire_read_snapshot,
                                    )
                                    .await,
                                false,
                            )
                        };
                        if let Err(error) = &result {
                            log::error!(
                            "LEGOFS_DIRECT_OPEN_FAILED stage=authoritative-open path={:?} error={:?}",
                            path,
                            error,
                        );
                        }
                        if !direct_metadata {
                            FsResponse::LifecycleOpenResult(result)
                        } else {
                            let direct_metadata_hint =
                                direct_hint(&server, &path, matches!(&result, Ok(Some(_))), false);
                            FsResponse::LifecycleOpenResultWithHint(CxlMetadataResponse {
                                result,
                                direct_metadata_hint,
                                direct_mutation_lease: None,
                                direct_mutation_retry: retry_without_lease,
                            })
                        }
                    }
                }
            }
            FsOp::ReadMetadataByInode { file_id } => FsResponse::MetadataOption(
                LegofsService::read_metadata_by_inode(server, context, file_id).await,
            ),
            FsOp::UpdateMetadataSize {
                cred,
                path,
                new_file_size,
            } => FsResponse::Unit(match usize::try_from(new_file_size) {
                Ok(new_file_size) => {
                    LegofsService::update_file_metadata_size(
                        server,
                        context,
                        cred,
                        path,
                        new_file_size,
                    )
                    .await
                }
                Err(_) => Err(legofs_common::error::Error::Invalid),
            }),
            FsOp::UpdateMetadataSizeByInode {
                cred,
                file_id,
                new_file_size,
            } => FsResponse::Unit(match usize::try_from(new_file_size) {
                Ok(new_file_size) => {
                    LegofsService::update_file_metadata_size_by_inode(
                        server,
                        context,
                        cred,
                        file_id,
                        new_file_size,
                    )
                    .await
                }
                Err(_) => Err(legofs_common::error::Error::Invalid),
            }),
            FsOp::RemoveMetadata {
                cred,
                path,
                exhausted_direct_mutation: _,
            } => FsResponse::Unit(server.routed_remove_metadata(context, cred, path).await),
            FsOp::Rename {
                cred,
                from,
                to,
                flags,
                source_authority,
                destination_authority,
            } => FsResponse::Unit(
                server
                    .routed_rename(
                        context,
                        cred,
                        from,
                        to,
                        flags,
                        source_authority,
                        destination_authority,
                    )
                    .await,
            ),
            FsOp::Truncate {
                cred,
                path,
                new_size,
            } => FsResponse::Unit(match usize::try_from(new_size) {
                Ok(new_size) => LegofsService::truncate(server, context, cred, path, new_size).await,
                Err(_) => Err(legofs_common::error::Error::Invalid),
            }),
            FsOp::TruncateByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                new_size,
            } => FsResponse::Unit(match usize::try_from(new_size) {
                Ok(new_size) => {
                    LegofsService::truncate_by_inode(
                        server, context, cred, owner, ofd_id, file_id, new_size,
                    )
                    .await
                }
                Err(_) => Err(legofs_common::error::Error::Invalid),
            }),
            FsOp::Fsync { cred, path } => {
                FsResponse::Unit(LegofsService::fsync(server, context, cred, path).await)
            }
            FsOp::AccessCheck { cred, path, want } => FsResponse::Unit(
                LegofsService::access_check(server, context, cred, path, want).await,
            ),
            FsOp::StatFs => FsResponse::StatFs(LegofsService::statfs(server, context).await),
            FsOp::ReadDirents { father_path } => {
                FsResponse::Blob(LegofsService::read_dirents(server, context, father_path).await)
            }
            FsOp::ReadDirentsPage {
                father_path,
                snapshot_id,
                offset,
            } => {
                let result = self
                    .directory_read
                    .lock()
                    .map_err(|_| legofs_common::error::Error::Io)
                    .and_then(|mut cursor| {
                        cursor.page(father_path.clone(), snapshot_id, offset, || {
                            server.read_directory_base(&father_path)
                        })
                    });
                FsResponse::DirectoryPageResult(result)
            }
            FsOp::LifecycleEnsureFile { file_id, name } => FsResponse::Unit(
                LegofsService::lifecycle_ensure_file(server, context, file_id, name).await,
            ),
            FsOp::LifecycleUnlinkDataShard { file_id } => FsResponse::Unit(
                LegofsService::lifecycle_unlink_data_shard(server, context, file_id).await,
            ),
            FsOp::LifecycleFileInfo { file_id } => FsResponse::FileInfoResult(
                LegofsService::lifecycle_file_info(server, context, file_id).await,
            ),
            FsOp::LifecycleGrantOperationIds { count } => FsResponse::OperationIdGrantResult(
                LegofsService::lifecycle_grant_operation_ids(server, context, count).await,
            ),
            FsOp::LifecycleRangeGeneration { file_id, range } => FsResponse::U64Result(
                LegofsService::lifecycle_range_generation(server, context, file_id, range).await,
            ),
            FsOp::LifecyclePrepareDirectWrite { request } => FsResponse::DirectPrepareResult(
                LegofsService::lifecycle_prepare_direct_write(server, context, request).await,
            ),
            FsOp::LifecycleAcquireDirectWriteArena { count, slot_length } => {
                FsResponse::DirectGrantsResult(
                    LegofsService::lifecycle_acquire_direct_write_arena(
                        server,
                        context,
                        count,
                        slot_length,
                    )
                    .await,
                )
            }
            FsOp::LifecycleCommitDirectWriteArenaBatch {
                cred,
                file_id,
                new_file_size,
                items,
            } => FsResponse::DirectWriteOutcomesResult(
                match new_file_size.map(usize::try_from).transpose() {
                    Ok(new_file_size) => {
                        server
                            .commit_direct_write_outcomes(cred, file_id, new_file_size, items)
                            .await
                    }
                    Err(_) => Err(legofs_common::error::Error::Invalid),
                },
            ),
            FsOp::LifecycleCommitDirectWriteArenaBatchAndClose {
                cred,
                owner,
                ofd_id,
                path,
                file_id,
                new_file_size,
                items,
            } => {
                let identity_matches =
                    !items.is_empty() && items.iter().all(|item| item.request.owner == owner);
                let result = if !identity_matches {
                    Err(legofs_common::error::Error::Invalid)
                } else {
                    match new_file_size.map(usize::try_from).transpose() {
                        Ok(new_file_size) => {
                            let committed = server
                                .commit_direct_write_outcomes(
                                    cred.clone(),
                                    file_id,
                                    new_file_size,
                                    items,
                                )
                                .await;
                            match committed {
                                Ok(results)
                                    if results.iter().all(|result| {
                                        result.status == LifecycleOperationStatus::Success
                                    }) =>
                                {
                                    match server
                                        .close_path_identity(
                                            cred,
                                            owner,
                                            ofd_id,
                                            path.clone(),
                                            Some(file_id),
                                        )
                                        .await
                                    {
                                        Ok(()) => match &self.direct_mutation {
                                            Some((service, lane)) => service
                                                .complete_generic_close_handoff(
                                                    *lane, &path, file_id, owner, ofd_id,
                                                )
                                                .map(|_| results)
                                                .map_err(|_| legofs_common::error::Error::Io),
                                            None => Ok(results),
                                        },
                                        Err(error) => Err(error),
                                    }
                                }
                                other => other,
                            }
                        }
                        Err(_) => Err(legofs_common::error::Error::Invalid),
                    }
                };
                FsResponse::DirectWriteOutcomesResult(result)
            }
            FsOp::LifecycleReleaseDirectWriteArena { leases } => FsResponse::UsizeResult(
                LegofsService::lifecycle_release_direct_write_arena(server, context, leases).await,
            ),
            FsOp::LifecycleStatus { op_id } => FsResponse::OperationResult(
                LegofsService::lifecycle_status(server, context, op_id).await,
            ),
            FsOp::LifecycleRead { file_id, range } => FsResponse::ReadResult(
                LegofsService::lifecycle_read(server, context, file_id, range).await,
            ),
            FsOp::LifecycleAcquireRead { file_id, range } => FsResponse::ReadGrantResult(
                LegofsService::lifecycle_acquire_read(server, context, file_id, range).await,
            ),
            FsOp::LifecycleAcquireReads { file_id, ranges } => FsResponse::ReadGrantsResult(
                LegofsService::lifecycle_acquire_reads(server, context, file_id, ranges).await,
            ),
            FsOp::LifecycleAcquireReadSnapshot { file_id } => FsResponse::ReadSnapshotGrantResult(
                LegofsService::lifecycle_acquire_read_snapshot(server, context, file_id).await,
            ),
            FsOp::LifecycleReleaseRead { lease, completed } => FsResponse::ReadReleaseResult(
                LegofsService::lifecycle_release_read(server, context, lease, completed).await,
            ),
            FsOp::LifecycleReleaseReads { leases, completed } => FsResponse::ReadReleasesResult(
                LegofsService::lifecycle_release_reads(server, context, leases, completed).await,
            ),
            FsOp::LifecycleReleaseReadSnapshot {
                lease,
                mapped_ranges,
                completed,
            } => FsResponse::ReadSnapshotReleaseResult(
                LegofsService::lifecycle_release_read_snapshot(
                    server,
                    context,
                    lease,
                    mapped_ranges,
                    completed,
                )
                .await,
            ),
            FsOp::LifecycleAudit => FsResponse::LifecycleAuditResult(
                LegofsService::lifecycle_audit(server, context).await,
            ),
            FsOp::LifecycleWaitDurable { file_id } => {
                let direct = match &self.direct_mutation {
                    Some((service, _)) => service.close_durable_dependencies(file_id).await,
                    None => Ok(0),
                };
                FsResponse::Unit(match direct {
                    Ok(_) => LegofsService::lifecycle_wait_durable(server, context, file_id).await,
                    Err(error) => {
                        eprintln!(
                            "LEGOFS_SYSTEM_SYNC_FAILED stage=direct file={:?} error={:?}",
                            file_id, error,
                        );
                        Err(legofs_common::error::Error::Io)
                    }
                })
            }
            FsOp::LifecyclePayloadPersistReceipts { receipts } => {
                let result = match cxl_lane {
                    Some((authority_id, lane)) => server.record_host_persist_receipts(
                        authority_id,
                        lane.session_generation,
                        &receipts,
                    ),
                    None => Err(legofs_common::error::Error::NotSupported),
                };
                FsResponse::Unit(result)
            }
            FsOp::MaterializeDirectOfdPin {
                owner,
                ofd_id,
                file,
                lane_id,
                slot_index,
                slot_generation,
            } => {
                let result = match cxl_lane {
                    Some((_, lane)) => server.materialize_direct_ofd_pin(
                        lane.lane_id,
                        lane.session_generation,
                        lane.lane_generation,
                        owner,
                        ofd_id,
                        file,
                        lane_id,
                        slot_index,
                        slot_generation,
                    ),
                    None => Err(legofs_common::error::Error::NotSupported),
                };
                FsResponse::Unit(result)
            }
            FsOp::LifecycleAuditSummary => {
                FsResponse::LifecycleAuditResult(server.lifecycle_audit_summary().await)
            }
            FsOp::LifecycleAuditExtentStatesPage {
                audit_snapshot_id,
                after_extent_id,
                limit,
            } => FsResponse::LifecycleAuditExtentStatesPageResult(
                server
                    .lifecycle_audit_extent_states_page(audit_snapshot_id, after_extent_id, limit)
                    .await,
            ),
            FsOp::FabricStats => {
                FsResponse::FabricStats(LegofsService::fabric_stats(server, context).await)
            }
            FsOp::OpenPath {
                cred,
                owner,
                ofd_id,
                path,
                file_id,
            } => FsResponse::Unit(
                server
                    .open_path_identity(cred, owner, ofd_id, path, file_id)
                    .await,
            ),
            FsOp::ClosePath {
                cred,
                owner,
                ofd_id,
                path,
                file_id,
            } => {
                let result = server
                    .close_path_identity(cred, owner, ofd_id, path.clone(), file_id)
                    .await;
                let result = match (result, file_id, &self.direct_mutation) {
                    (Ok(()), Some(file_id), Some((service, lane))) => service
                        .complete_generic_close_handoff(*lane, &path, file_id, owner, ofd_id)
                        .map(|_| ())
                        .map_err(|_| legofs_common::error::Error::Io),
                    (result, _, _) => result,
                };
                FsResponse::Unit(result)
            }
            FsOp::CloseLifecyclePath {
                cred,
                owner,
                ofd_id,
                path,
                file_id,
                read_snapshot,
            } => {
                let result = server
                    .close_lifecycle_path(cred, owner, ofd_id, path.clone(), file_id, read_snapshot)
                    .await;
                let result = match (result, file_id, &self.direct_mutation) {
                    (Ok(closed), Some(file_id), Some((service, lane))) => service
                        .complete_generic_close_handoff(*lane, &path, file_id, owner, ofd_id)
                        .map(|_| closed)
                        .map_err(|_| legofs_common::error::Error::Io),
                    (result, _, _) => result,
                };
                FsResponse::LifecycleCloseResult(result)
            }
            FsOp::CloseLifecyclePaths { cred, owner, items } => {
                let identities = items
                    .iter()
                    .map(|item| (item.file_id, item.ofd_id))
                    .collect::<Vec<_>>();
                let result = server.close_lifecycle_paths(cred, owner, items).await;
                let result = match (result, &self.direct_mutation) {
                    (Ok(closed), Some((service, lane))) => {
                        let handoff = identities.into_iter().try_for_each(|(file_id, ofd_id)| {
                            service
                                .complete_generic_close_handoff_by_identity(
                                    *lane, file_id, owner, ofd_id,
                                )
                                .map(|_| ())
                        });
                        match handoff {
                            Ok(()) => Ok(closed),
                            Err(_) => Err(legofs_common::error::Error::Io),
                        }
                    }
                    (result, _) => result,
                };
                FsResponse::LifecycleCloseBatchResult(result)
            }
            FsOp::ReleaseOwner {
                owner,
                never_mapped_arena_op_ids,
            } => {
                let started = std::time::Instant::now();
                let attestations = never_mapped_arena_op_ids.len();
                let direct = match &self.direct_mutation {
                    Some((service, lane)) => {
                        service.close_requester_dependencies(*lane, owner).await
                    }
                    None => Ok(0),
                };
                FsResponse::Unit(match direct {
                    Ok(_) => match server
                        .clone()
                        .release_owner_by_op_ids(owner, never_mapped_arena_op_ids)
                        .await
                    {
                        Ok(()) => server.checkpoint_clean_owner_boundary().await.map_err(|error| {
                            eprintln!("LEGOFS_OWNER_RELEASE_FAILED stage=durable-checkpoint owner={} attestations={} elapsed_ns={} error={:?}", owner, attestations, started.elapsed().as_nanos(), error);
                            error
                        }),
                        Err(error) => {
                            eprintln!("LEGOFS_OWNER_RELEASE_FAILED stage=lifecycle owner={} attestations={} elapsed_ns={} error={:?}", owner, attestations, started.elapsed().as_nanos(), error);
                            Err(error)
                        },
                    },
                    Err(error) => {
                        eprintln!("LEGOFS_OWNER_RELEASE_FAILED stage=direct owner={} attestations={} elapsed_ns={} error={:?}", owner, attestations, started.elapsed().as_nanos(), error);
                        Err(legofs_common::error::Error::Io)
                    },
                })
            }
            FsOp::Readlink { path } => {
                FsResponse::StringResult(LegofsService::readlink(server, context, path).await)
            }
            FsOp::Chmod { cred, path, mode } => {
                FsResponse::Unit(LegofsService::chmod(server, context, cred, path, mode).await)
            }
            FsOp::ChmodByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                mode,
            } => FsResponse::Unit(
                LegofsService::chmod_by_inode(server, context, cred, owner, ofd_id, file_id, mode)
                    .await,
            ),
            FsOp::Chown {
                cred,
                path,
                uid,
                gid,
            } => FsResponse::Unit(LegofsService::chown(server, context, cred, path, uid, gid).await),
            FsOp::ChownByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                uid,
                gid,
            } => FsResponse::Unit(
                LegofsService::chown_by_inode(
                    server, context, cred, owner, ofd_id, file_id, uid, gid,
                )
                .await,
            ),
            FsOp::Utimens {
                cred,
                path,
                atime,
                mtime,
            } => FsResponse::Unit(
                LegofsService::utimens(server, context, cred, path, atime, mtime).await,
            ),
            FsOp::Link {
                cred,
                existing,
                new_path,
                source_authority,
                destination_authority,
            } => FsResponse::Unit(
                server
                    .routed_link(
                        context,
                        cred,
                        existing,
                        new_path,
                        source_authority,
                        destination_authority,
                    )
                    .await,
            ),
            FsOp::Symlink { cred, target, path } => {
                FsResponse::Unit(LegofsService::symlink(server, context, cred, target, path).await)
            }
            FsOp::LockAcquire {
                cred,
                owner,
                path,
                kind,
                scope,
                nonblock,
            } => FsResponse::Unit(
                LegofsService::lock_acquire(
                    server, context, cred, owner, path, kind, scope, nonblock,
                )
                .await,
            ),
            FsOp::LockProbe {
                cred,
                owner,
                path,
                kind,
                scope,
            } => FsResponse::LockProbeResult(
                LegofsService::lock_probe(server, context, cred, owner, path, kind, scope).await,
            ),
            FsOp::LockAcquireByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                kind,
                scope,
                nonblock,
            } => FsResponse::Unit(
                LegofsService::lock_acquire_by_inode(
                    server, context, cred, owner, ofd_id, file_id, kind, scope, nonblock,
                )
                .await,
            ),
            FsOp::LockProbeByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                kind,
                scope,
            } => FsResponse::LockProbeResult(
                LegofsService::lock_probe_by_inode(
                    server, context, cred, owner, ofd_id, file_id, kind, scope,
                )
                .await,
            ),
            FsOp::LifecycleCommitDirectWriteArenaSlot {
                arena_lease,
                request,
            } => FsResponse::OperationResult(
                LegofsService::lifecycle_commit_direct_write_arena_slot(
                    server,
                    context,
                    arena_lease,
                    request,
                )
                .await,
            ),
            FsOp::LifecycleValidateRead { lease } => FsResponse::ReadValidationResult(
                LegofsService::lifecycle_validate_read(server, context, lease).await,
            ),
            FsOp::LifecycleReserve { request } => FsResponse::OperationResult(
                LegofsService::lifecycle_reserve(server, context, request).await,
            ),
            FsOp::LifecyclePrepare { lease, failpoint } => FsResponse::OperationResult(
                LegofsService::lifecycle_prepare(server, context, lease, failpoint).await,
            ),
            FsOp::LifecycleDirectGrant { lease } => FsResponse::DirectGrantResult(
                LegofsService::lifecycle_direct_grant(server, context, lease).await,
            ),
            FsOp::LifecycleStoreDirect {
                lease,
                dirty_offset,
                dirty_length,
                checksum,
                failpoint,
            } => FsResponse::OperationResult(
                LegofsService::lifecycle_store_direct(
                    server,
                    context,
                    lease,
                    dirty_offset,
                    dirty_length,
                    checksum,
                    failpoint,
                )
                .await,
            ),
            FsOp::LifecycleFinishDirectWrite {
                lease,
                dirty_offset,
                dirty_length,
                checksum,
            } => FsResponse::OperationResult(
                LegofsService::lifecycle_finish_direct_write(
                    server,
                    context,
                    lease,
                    dirty_offset,
                    dirty_length,
                    checksum,
                )
                .await,
            ),
            FsOp::LifecyclePersist { lease, failpoint } => FsResponse::OperationResult(
                LegofsService::lifecycle_persist(server, context, lease, failpoint).await,
            ),
            FsOp::LifecycleCommit {
                lease,
                checksum,
                failpoint,
            } => FsResponse::OperationResult(
                LegofsService::lifecycle_commit(server, context, lease, checksum, failpoint).await,
            ),
            FsOp::LifecyclePublish { lease, failpoint } => FsResponse::OperationResult(
                LegofsService::lifecycle_publish(server, context, lease, failpoint).await,
            ),
        })
    }
}

fn direct_hint(
    server: &LegofsServer,
    path: &str,
    eligible: bool,
    warm_layouts: bool,
) -> Option<legofs_common::serving_transport::direct_metadata::DirectMetadataHint> {
    if !eligible {
        return None;
    }
    match server.direct_metadata_hint(path, warm_layouts) {
        Ok(hint) => hint,
        Err(error) => {
            log::warn!(
                "legofs: direct metadata hint unavailable for {:?}: {:?}",
                path,
                error
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn directory_continuations_reject_replaced_ids_and_noncontiguous_offsets() {
        use legofs_common::{error::Error, fs_ops::DIRECTORY_PAGE_BYTES};
        let mut cursor = super::DirectoryReadCursor::default();
        let first = cursor
            .page("/d".into(), 0, 0, || Ok(vec![1; DIRECTORY_PAGE_BYTES + 2]))
            .unwrap();
        let second = cursor
            .page("/d".into(), 0, 0, || Ok(vec![2; DIRECTORY_PAGE_BYTES + 2]))
            .unwrap();
        assert_ne!(first.snapshot_id, second.snapshot_id);
        for (path, id, offset) in [
            ("/d", first.snapshot_id, DIRECTORY_PAGE_BYTES as u64),
            ("/d", second.snapshot_id, DIRECTORY_PAGE_BYTES as u64 + 1),
            ("/other", second.snapshot_id, DIRECTORY_PAGE_BYTES as u64),
        ] {
            assert!(matches!(
                cursor.page(path.into(), id, offset, || panic!(
                    "continuation must not recapture"
                )),
                Err(Error::Invalid)
            ));
        }
        let tail = cursor
            .page(
                "/d".into(),
                second.snapshot_id,
                DIRECTORY_PAGE_BYTES as u64,
                || panic!("continuation must not recapture"),
            )
            .unwrap();
        assert_eq!(tail.bytes, vec![2, 2]);
        assert!(cursor.active.is_none());
        let empty = cursor
            .page("/empty".into(), 0, 0, || Ok(Vec::new()))
            .unwrap();
        assert_eq!(empty.total_bytes, 0);
        assert!(cursor.active.is_none());
    }

    use std::fs::OpenOptions;
    use std::sync::Arc;

    use legofs_common::cred::Cred;
    use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
    use legofs_common::fs_ops::{decode_response, encode_op, FsOp, FsResponse};
    use legofs_common::metadata::metadata::Metadata;
    use legofs_common::rpc::LegofsService;
    use legofs_common::serving_transport::direct_metadata::{
        CxlDirectMetadataStore, DirectStatMetadata,
    };
    use legofs_common::serving_transport::direct_mutation::{
        DirectDirectoryCatalog, DirectMutationError, DirectMutationLease, DirectMutationWriter,
    };
    use legofs_common::serving_transport::internal::{DentryKey, FileId, TxId};
    use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
    use tarpc::context::Context;

    use super::{direct_mutation_barrier_scope, CxlFsDispatcher, DirectMutationBarrierScope};
    use crate::cxl_serving::CxlServingAuthority;
    use crate::direct_mutation::{
        DirectMutationCoordinator, DirectMutationLaneIdentity, DirectMutationService,
    };
    use crate::{LegofsServer, ServerConfig};

    #[test]
    fn direct_mutation_dispatch_barriers_distinguish_reads_mutations_and_resources() {
        let read = FsOp::ReadMetadata {
            path: "/parent/file".to_owned(),
        };
        assert!(matches!(
            direct_mutation_barrier_scope(&read),
            DirectMutationBarrierScope::Read { paths, file_ids }
                if paths == ["/parent/file"] && file_ids.is_empty()
        ));
        assert!(matches!(
            direct_mutation_barrier_scope(&FsOp::ReadDirents {
                father_path: "/parent".to_owned(),
            }),
            DirectMutationBarrierScope::None
        ));
        assert!(matches!(
            direct_mutation_barrier_scope(&FsOp::RemoveMetadata {
                cred: Cred::root(),
                path: "/parent/file".to_owned(),
                exhausted_direct_mutation: None,
            }),
            DirectMutationBarrierScope::CleanMutation { paths, file_ids }
                if paths == ["/parent/file"] && file_ids.is_empty()
        ));
        assert!(matches!(
            direct_mutation_barrier_scope(&FsOp::LifecycleGrantOperationIds { count: 64 }),
            DirectMutationBarrierScope::None
        ));
    }

    #[tokio::test]
    async fn negotiated_dispatch_responses_carry_a_direct_metadata_hint() {
        let path = std::env::temp_dir().join(format!(
            "legofs-cxl-dispatch-direct-metadata-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(&path, 0, layout.region_length, FabricMapAccess::ReadWrite)
                .unwrap(),
        );
        let server = LegofsServer::new(&ServerConfig::memory_for_test());
        server
            .install_direct_metadata_store(Arc::new(
                CxlDirectMetadataStore::initialize(
                    mapping,
                    layout,
                    0,
                    10,
                    1,
                    FileId {
                        home_authority: 0,
                        home_generation: 10,
                        local_ino: 1,
                    },
                )
                .unwrap(),
            ))
            .unwrap();
        let connection = server.for_connection();
        connection.enable_direct_metadata_for_connection_for_test();
        let dispatcher = CxlFsDispatcher::new(connection);

        let created = dispatcher
            .dispatch_owned(FsOp::CreateMetadata {
                cred: Cred::root(),
                path: "/file".to_owned(),
                metadata: Metadata::new_file(0o644, 0, 0, 1),
            })
            .await
            .unwrap();
        assert!(matches!(
            created,
            FsResponse::MetadataResultWithHint(legofs_common::rpc::CxlMetadataResponse {
                result: Ok(_),
                direct_metadata_hint: Some(_),
                direct_mutation_lease: None,
                direct_mutation_retry: false,
            })
        ));
        let read = dispatcher
            .dispatch_owned(FsOp::ReadMetadata {
                path: "/file".to_owned(),
            })
            .await
            .unwrap();
        assert!(matches!(
            read,
            FsResponse::MetadataOptionWithHint(legofs_common::rpc::CxlMetadataResponse {
                result: Some(_),
                direct_metadata_hint: Some(_),
                direct_mutation_lease: None,
                direct_mutation_retry: false,
            })
        ));

        drop(dispatcher);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn open_or_create_lease_miss_retries_through_direct_publication() {
        let root = std::env::temp_dir().join(format!(
            "legofs-cxl-dispatch-direct-create-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let region = root.join("region");
        let layout =
            ServingRegionLayout::new(0, 128 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&region)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(&region, 0, layout.region_length, FabricMapAccess::ReadWrite)
                .unwrap(),
        );
        let authority = CxlServingAuthority::initialize_transport_only(
            Arc::clone(&mapping),
            layout,
            10,
            0,
            1,
            1,
            1,
            1,
        )
        .unwrap();
        authority.publish_genesis_serving().unwrap();
        let mut config = ServerConfig::memory_for_test();
        config.data_dir = Some(root.join("metadata"));
        config.wal_enabled = true;
        config.lifecycle_blob = true;
        let server = LegofsServer::new(&config);
        server
            .install_direct_metadata_store(Arc::new(
                CxlDirectMetadataStore::initialize(
                    Arc::clone(&mapping),
                    layout,
                    0,
                    10,
                    1,
                    FileId {
                        home_authority: 0,
                        home_generation: 10,
                        local_ino: 1,
                    },
                )
                .unwrap(),
            ))
            .unwrap();
        let service = DirectMutationService::new_command_free(
            DirectMutationCoordinator::open(Arc::clone(&mapping), layout, 0, 10).unwrap(),
            server.clone(),
        );
        let connection = server.for_connection();
        connection.enable_direct_metadata_for_connection_for_test();
        let dispatcher = CxlFsDispatcher::new_for_lane(
            connection,
            Arc::clone(&service),
            DirectMutationLaneIdentity {
                lane_id: 0,
                session_generation: 11,
                lane_generation: 13,
            },
        );
        let response = dispatcher
            .dispatch_owned(FsOp::OpenOrCreateLifecyclePath {
                cred: Cred::root(),
                owner: 7,
                ofd_id: 9,
                path: "/alpha".to_owned(),
                metadata: Metadata::new_file(0o640, 0, 0, 20),
                exclusive: false,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            })
            .await
            .unwrap();
        let FsResponse::LifecycleOpenResultWithHint(response) = response else {
            panic!("lease miss did not use the CXL response envelope")
        };
        assert!(matches!(response.result, Ok(None)));
        assert!(response.direct_mutation_retry);
        let lease = DirectMutationLease::decode_le(
            response
                .direct_mutation_lease
                .as_deref()
                .expect("lease response missing"),
        )
        .unwrap();
        service
            .accept_grant_handoff_for_test(DirectMutationLaneIdentity {
                lane_id: 0,
                session_generation: 11,
                lane_generation: 13,
            })
            .unwrap();
        assert_eq!(lease.parent.local_ino, 1);
        assert!(server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .is_none());

        let writer = DirectMutationWriter::open(
            Arc::new(
                FabricRegionMapping::open(
                    &region,
                    0,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            ),
            layout,
            lease,
        )
        .unwrap();
        let file = FileId {
            home_authority: 0,
            home_generation: lease.inode_home_generation,
            local_ino: lease.inode_start,
        };
        let dentry = DentryKey::new(lease.parent, b"alpha").unwrap();
        let guard = writer.lock_create(&dentry).unwrap();
        let prepared = writer
            .prepare_create(
                &guard,
                &dentry,
                file,
                DirectStatMetadata::from_metadata(&Metadata::new_file(0o640, 0, 0, 20)).unwrap(),
                TxId {
                    coordinator_authority: 0,
                    coordinator_generation: 10,
                    sequence: 1,
                },
                7,
                9,
            )
            .unwrap();
        let sealed = writer.seal_create(prepared).unwrap();
        writer.publish_create_visible(&guard, sealed).unwrap();
        drop(guard);

        // A client can receive its lease and then lose catalog admission to
        // a concurrent participant join before it publishes its first
        // create. Its retry must receive the exact existing lease promptly;
        // entering the authoritative fallback would wait for the caller's
        // own, not-yet-published dentry and deadlock the CQ request.
        let replay = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            dispatcher.dispatch_owned(FsOp::OpenOrCreateLifecyclePath {
                cred: Cred::root(),
                owner: 7,
                ofd_id: 10,
                path: "/lease-replay".to_owned(),
                metadata: Metadata::new_file(0o640, 0, 0, 20),
                exclusive: false,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            }),
        )
        .await
        .expect("existing-lease retry held a dispatcher permit")
        .unwrap();
        let FsResponse::LifecycleOpenResultWithHint(replay) = replay else {
            panic!("existing-lease retry did not use the CXL response envelope")
        };
        assert!(matches!(replay.result, Ok(None)));
        assert!(replay.direct_mutation_retry);
        assert_eq!(
            DirectMutationLease::decode_le(
                replay
                    .direct_mutation_lease
                    .as_deref()
                    .expect("existing lease was not reissued"),
            )
            .unwrap(),
            lease
        );
        service
            .accept_grant_handoff_for_test(DirectMutationLaneIdentity {
                lane_id: 0,
                session_generation: 11,
                lane_generation: 13,
            })
            .unwrap();
        assert!(server
            .internal_read_namespace("/lease-replay".to_owned())
            .await
            .unwrap()
            .is_none());

        // A resource/control command is deliberately not an ordering edge.
        // Arena refill and operation-id grants are allowed between direct
        // create and close without synchronously materializing the create.
        let stats = FsOp::FabricStats;
        let stats_response = decode_response(
            &dispatcher
                .dispatch(stats.opcode(), &encode_op(&stats).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(stats_response, FsResponse::FabricStats(_)));
        assert!(server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .is_none());
        assert_eq!(service.coordinator().pending_durable(0), None);

        // A peer remove must not reject the SQE merely because the producer
        // still has a live direct OFD. It receives a joined directory lane
        // and can publish the one-name tombstone without revoking the peer.
        let redirect_connection = server.for_connection();
        redirect_connection.enable_direct_metadata_for_connection_for_test();
        let redirect_dispatcher = CxlFsDispatcher::new_for_lane(
            redirect_connection,
            DirectMutationService::new_command_free(
                Arc::clone(service.coordinator()),
                server.clone(),
            ),
            DirectMutationLaneIdentity {
                lane_id: 1,
                session_generation: 17,
                lane_generation: 19,
            },
        );
        let redirected_remove = FsOp::RemoveMetadata {
            cred: Cred::root(),
            path: "/alpha".to_owned(),
            exhausted_direct_mutation: None,
        };
        let redirected_remove = decode_response(
            &redirect_dispatcher
                .dispatch(
                    redirected_remove.opcode(),
                    &encode_op(&redirected_remove).unwrap(),
                )
                .await
                .unwrap(),
        )
        .unwrap();
        let FsResponse::UnitWithDirectMutationLease(redirected_remove) = redirected_remove else {
            panic!("peer remove did not receive a direct publication lease")
        };
        assert!(matches!(redirected_remove.result, Ok(())));
        assert!(redirected_remove.direct_mutation_retry);
        let redirected_lease = DirectMutationLease::decode_le(
            redirected_remove
                .direct_mutation_lease
                .as_deref()
                .expect("peer remove lease missing"),
        )
        .unwrap();
        service
            .accept_grant_handoff_for_test(DirectMutationLaneIdentity {
                lane_id: 1,
                session_generation: 17,
                lane_generation: 19,
            })
            .unwrap();

        // A capacity continuation must complete at the authority even when
        // the current producer still exists and a peer holds a direct OFD.
        LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            "/capacity-remove".to_owned(),
            Metadata::new_file(0o644, 0, 0, 21),
        )
        .await
        .unwrap();
        let capacity_remove = FsOp::RemoveMetadata {
            cred: Cred::root(),
            path: "/capacity-remove".to_owned(),
            exhausted_direct_mutation: Some(legofs_common::fs_ops::DirectMutationCapacitySignal {
                lane_id: redirected_lease.lane_id,
                lease_generation: redirected_lease.lease_generation,
            }),
        };
        let capacity_response = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            redirect_dispatcher.dispatch(
                capacity_remove.opcode(),
                &encode_op(&capacity_remove).unwrap(),
            ),
        )
        .await
        .expect("capacity remove must not wait for the peer's open OFD")
        .unwrap();
        assert!(matches!(
            decode_response(&capacity_response).unwrap(),
            FsResponse::Unit(Ok(()))
        ));
        assert!(server
            .internal_read_namespace("/capacity-remove".to_owned())
            .await
            .unwrap()
            .is_none());

        LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            "/redirect-directory".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 21),
        )
        .await
        .unwrap();
        let remove_directory = FsOp::RemoveMetadata {
            cred: Cred::root(),
            path: "/redirect-directory".to_owned(),
            exhausted_direct_mutation: None,
        };
        let remove_directory = decode_response(
            &redirect_dispatcher
                .dispatch(
                    remove_directory.opcode(),
                    &encode_op(&remove_directory).unwrap(),
                )
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(remove_directory, FsResponse::Unit(Ok(()))));
        assert!(server
            .internal_read_namespace("/redirect-directory".to_owned())
            .await
            .unwrap()
            .is_none());
        assert!(server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .is_some());
        assert!(
            service
                .retire_lane_for_reassignment(redirected_lease.lane_id)
                .await
                .unwrap(),
            "an unused redirect lease must be explicitly retired before the later clean-remove case"
        );

        // A connection without lease publication still has to order an
        // existing open through the parent barrier. It must materialize the
        // producer's visible prefix and complete through the CXL dispatcher.
        let fallback_service =
            DirectMutationService::new_disabled(Arc::clone(service.coordinator()), server.clone());
        let second_connection = server.for_connection();
        second_connection.enable_direct_metadata_for_connection_for_test();
        let second_dispatcher = CxlFsDispatcher::new_for_lane(
            second_connection,
            fallback_service,
            DirectMutationLaneIdentity {
                lane_id: 1,
                session_generation: 17,
                lane_generation: 19,
            },
        );
        let second_open = second_dispatcher
            .dispatch_owned(FsOp::OpenOrCreateLifecyclePath {
                cred: Cred::root(),
                owner: 8,
                ofd_id: 10,
                path: "/alpha".to_owned(),
                metadata: Metadata::new_file(0o640, 0, 0, 20),
                exclusive: false,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            })
            .await
            .unwrap();
        assert!(matches!(
            second_open,
            FsResponse::LifecycleOpenResultWithHint(legofs_common::rpc::CxlMetadataResponse {
                result: Ok(Some(ref metadata)),
                direct_mutation_lease: None,
                direct_mutation_retry: false,
                ..
            }) if metadata.view.metadata.ino == file.local_ino
        ));

        // If the same no-grant connection asks to create a different name,
        // the live direct OFD prevents an authoritative mutation. The server
        // must release its dispatch permit and return an internal retry; it
        // must never poll the absent dentry inside the request forever.
        let blocked_create = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            second_dispatcher.dispatch_owned(FsOp::OpenOrCreateLifecyclePath {
                cred: Cred::root(),
                owner: 8,
                ofd_id: 11,
                path: "/blocked-create".to_owned(),
                metadata: Metadata::new_file(0o640, 0, 0, 20),
                exclusive: false,
                acquire_read_snapshot: false,
                exhausted_direct_mutation: None,
            }),
        )
        .await
        .expect("live-OFD fallback polled an absent dentry inside the dispatcher")
        .unwrap();
        assert!(matches!(
            blocked_create,
            FsResponse::LifecycleOpenResultWithHint(legofs_common::rpc::CxlMetadataResponse {
                result: Ok(None),
                direct_mutation_lease: None,
                direct_mutation_retry: true,
                ..
            })
        ));
        let second_close = second_dispatcher
            .dispatch_owned(FsOp::ClosePath {
                cred: Cred::root(),
                owner: 8,
                ofd_id: 10,
                path: "/alpha".to_owned(),
                file_id: Some(file.local_ino),
            })
            .await
            .unwrap();
        assert!(matches!(second_close, FsResponse::Unit(Ok(()))));

        // A fallback namespace command is an explicit conflict edge: it must
        // materialize the visible prefix before consulting legacy state.
        let read = FsOp::ReadMetadata {
            path: "/alpha".to_owned(),
        };
        let read_response = decode_response(
            &dispatcher
                .dispatch(read.opcode(), &encode_op(&read).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            read_response,
            FsResponse::MetadataOptionWithHint(legofs_common::rpc::CxlMetadataResponse {
                result: Some(ref metadata),
                ..
            }) if metadata.ino == file.local_ino
        ));
        assert_eq!(
            server
                .internal_read_namespace("/alpha".to_owned())
                .await
                .unwrap()
                .unwrap()
                .ino,
            file.local_ino
        );
        assert_eq!(
            service.coordinator().pending_durable(0),
            Some((0, file.local_ino, 7))
        );

        let close = FsOp::ClosePath {
            cred: Cred::root(),
            owner: 7,
            ofd_id: 9,
            path: "/alpha".to_owned(),
            file_id: Some(file.local_ino),
        };
        let close_response = decode_response(
            &dispatcher
                .dispatch(close.opcode(), &encode_op(&close).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(close_response, FsResponse::Unit(Ok(()))));

        LegofsService::create_metadata(
            server.clone(),
            Context::current(),
            Cred::root(),
            "/sibling".to_owned(),
            Metadata::new_dir(0o755, 0, 0, 30),
        )
        .await
        .unwrap();

        // With the provisional OFD closed, remove may materialize the
        // captured prefix, mutate the authoritative namespace, and retire
        // the complete old overlay.  The old writer cannot resurrect alpha.
        let durable_before_remove = service.coordinator().counters().records_durable;
        let remove = FsOp::RemoveMetadata {
            cred: Cred::root(),
            path: "/alpha".to_owned(),
            exhausted_direct_mutation: None,
        };
        let remove_response = decode_response(
            &dispatcher
                .dispatch(remove.opcode(), &encode_op(&remove).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(remove_response, FsResponse::Unit(Ok(()))));
        assert!(server
            .internal_read_namespace("/alpha".to_owned())
            .await
            .unwrap()
            .is_none());
        assert!(
            DirectDirectoryCatalog::open(Arc::clone(&mapping), layout)
                .unwrap()
                .lookup_all(lease.parent)
                .unwrap()
                .iter()
                .map(|entry| entry.lane_id)
                .collect::<Vec<_>>()
                .is_empty(),
            "authoritative remove must not leave a speculative virgin lease"
        );
        assert!(matches!(
            writer.lock_create(&DentryKey::new(lease.parent, b"resurrect").unwrap()),
            Err(DirectMutationError::InvalidTransition)
        ));
        assert!(
            service.coordinator().publication_lane_ids().is_empty(),
            "the drainer must stop polling the detached old publication generation"
        );
        let teardown_progress = service
            .close_requester_dependencies(
                DirectMutationLaneIdentity {
                    lane_id: 0,
                    session_generation: 11,
                    lane_generation: 13,
                },
                7,
            )
            .await
            .unwrap();
        assert!(teardown_progress <= 1);
        assert_eq!(
            service.coordinator().counters().records_durable,
            durable_before_remove + 1,
            "remove's reaper or teardown must observe the one closed D record before reuse"
        );
        assert!(service.coordinator().active_lane_ids().is_empty());

        // Removing the final sibling must not allocate another empty arena:
        // there is no same-parent follow-up operation left to accelerate.
        let remove_last = FsOp::RemoveMetadata {
            cred: Cred::root(),
            path: "/sibling".to_owned(),
            exhausted_direct_mutation: None,
        };
        let remove_last_response = decode_response(
            &dispatcher
                .dispatch(remove_last.opcode(), &encode_op(&remove_last).unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(remove_last_response, FsResponse::Unit(Ok(()))));
        assert!(service.coordinator().active_lane_ids().is_empty());

        drop(dispatcher);
        drop(authority);
        drop(server);
        std::fs::remove_dir_all(root).unwrap();
    }
}
