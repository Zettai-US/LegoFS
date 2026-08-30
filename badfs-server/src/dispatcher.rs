use std::convert::TryFrom;

use badfs_common::fs_ops::{decode_op, encode_response, FsOp, FsResponse};
use badfs_common::rpc::BadfsService;
use tarpc::context::Context;

use crate::BadfsServer;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DispatchError {
    MalformedBody,
    OpcodeMismatch,
    ResponseTooLarge,
}

#[derive(Clone)]
pub struct CxlFsDispatcher {
    server: BadfsServer,
}

impl CxlFsDispatcher {
    pub fn new(server: BadfsServer) -> Self {
        Self { server }
    }

    pub async fn dispatch(&self, opcode: u16, body: &[u8]) -> Result<Vec<u8>, DispatchError> {
        let op = decode_op(body).map_err(|_| DispatchError::MalformedBody)?;
        if op.opcode() != opcode {
            return Err(DispatchError::OpcodeMismatch);
        }
        let response = self.dispatch_owned(op).await?;
        encode_response(&response).map_err(|_| DispatchError::ResponseTooLarge)
    }

    pub async fn dispatch_owned(&self, op: FsOp) -> Result<FsResponse, DispatchError> {
        let server = self.server.clone();
        let context = Context::current();
        Ok(match op {
            FsOp::CreateMetadata {
                cred,
                path,
                metadata,
            } => FsResponse::MetadataResult(
                BadfsService::create_metadata(server, context, cred, path, metadata).await,
            ),
            FsOp::ReadMetadata { path } => {
                FsResponse::MetadataOption(BadfsService::read_metadata(server, context, path).await)
            }
            FsOp::ReadLifecycleMetadata {
                path,
                acquire_read_snapshot,
            } => FsResponse::LifecycleMetadataResult(
                BadfsService::read_lifecycle_metadata(server, context, path, acquire_read_snapshot)
                    .await,
            ),
            FsOp::ReadMetadataByInode { file_id } => FsResponse::MetadataOption(
                BadfsService::read_metadata_by_inode(server, context, file_id).await,
            ),
            FsOp::UpdateMetadataSize {
                cred,
                path,
                new_file_size,
            } => FsResponse::Unit(match usize::try_from(new_file_size) {
                Ok(new_file_size) => {
                    BadfsService::update_file_metadata_size(
                        server,
                        context,
                        cred,
                        path,
                        new_file_size,
                    )
                    .await
                }
                Err(_) => Err(badfs_common::error::Error::Invalid),
            }),
            FsOp::UpdateMetadataSizeByInode {
                cred,
                file_id,
                new_file_size,
            } => FsResponse::Unit(match usize::try_from(new_file_size) {
                Ok(new_file_size) => {
                    BadfsService::update_file_metadata_size_by_inode(
                        server,
                        context,
                        cred,
                        file_id,
                        new_file_size,
                    )
                    .await
                }
                Err(_) => Err(badfs_common::error::Error::Invalid),
            }),
            FsOp::RemoveMetadata { cred, path } => {
                FsResponse::Unit(server.routed_remove_metadata(context, cred, path).await)
            }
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
                Ok(new_size) => BadfsService::truncate(server, context, cred, path, new_size).await,
                Err(_) => Err(badfs_common::error::Error::Invalid),
            }),
            FsOp::TruncateByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                new_size,
            } => FsResponse::Unit(match usize::try_from(new_size) {
                Ok(new_size) => {
                    BadfsService::truncate_by_inode(
                        server, context, cred, owner, ofd_id, file_id, new_size,
                    )
                    .await
                }
                Err(_) => Err(badfs_common::error::Error::Invalid),
            }),
            FsOp::Fsync { cred, path } => {
                FsResponse::Unit(BadfsService::fsync(server, context, cred, path).await)
            }
            FsOp::AccessCheck { cred, path, want } => FsResponse::Unit(
                BadfsService::access_check(server, context, cred, path, want).await,
            ),
            FsOp::StatFs => FsResponse::StatFs(BadfsService::statfs(server, context).await),
            FsOp::ReadDirents { father_path } => {
                FsResponse::Blob(BadfsService::read_dirents(server, context, father_path).await)
            }
            FsOp::LifecycleEnsureFile { file_id, name } => FsResponse::Unit(
                BadfsService::lifecycle_ensure_file(server, context, file_id, name).await,
            ),
            FsOp::LifecycleUnlinkDataShard { file_id } => FsResponse::Unit(
                BadfsService::lifecycle_unlink_data_shard(server, context, file_id).await,
            ),
            FsOp::LifecycleFileInfo { file_id } => FsResponse::FileInfoResult(
                BadfsService::lifecycle_file_info(server, context, file_id).await,
            ),
            FsOp::LifecycleGrantOperationIds { count } => FsResponse::OperationIdGrantResult(
                BadfsService::lifecycle_grant_operation_ids(server, context, count).await,
            ),
            FsOp::LifecycleRangeGeneration { file_id, range } => FsResponse::U64Result(
                BadfsService::lifecycle_range_generation(server, context, file_id, range).await,
            ),
            FsOp::LifecyclePrepareDirectWrite { request } => FsResponse::DirectPrepareResult(
                BadfsService::lifecycle_prepare_direct_write(server, context, request).await,
            ),
            FsOp::LifecycleAcquireDirectWriteArena { count, slot_length } => {
                FsResponse::DirectGrantsResult(
                    BadfsService::lifecycle_acquire_direct_write_arena(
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
            } => FsResponse::OperationResultsResult(
                match new_file_size.map(usize::try_from).transpose() {
                    Ok(new_file_size) => {
                        BadfsService::lifecycle_commit_direct_write_arena_batch(
                            server,
                            context,
                            cred,
                            file_id,
                            new_file_size,
                            items,
                        )
                        .await
                    }
                    Err(_) => Err(badfs_common::error::Error::Invalid),
                },
            ),
            FsOp::LifecycleReleaseDirectWriteArena { leases } => FsResponse::UsizeResult(
                BadfsService::lifecycle_release_direct_write_arena(server, context, leases).await,
            ),
            FsOp::LifecycleStatus { op_id } => FsResponse::OperationResult(
                BadfsService::lifecycle_status(server, context, op_id).await,
            ),
            FsOp::LifecycleRead { file_id, range } => FsResponse::ReadResult(
                BadfsService::lifecycle_read(server, context, file_id, range).await,
            ),
            FsOp::LifecycleAcquireRead { file_id, range } => FsResponse::ReadGrantResult(
                BadfsService::lifecycle_acquire_read(server, context, file_id, range).await,
            ),
            FsOp::LifecycleAcquireReads { file_id, ranges } => FsResponse::ReadGrantsResult(
                BadfsService::lifecycle_acquire_reads(server, context, file_id, ranges).await,
            ),
            FsOp::LifecycleAcquireReadSnapshot { file_id } => FsResponse::ReadSnapshotGrantResult(
                BadfsService::lifecycle_acquire_read_snapshot(server, context, file_id).await,
            ),
            FsOp::LifecycleReleaseRead { lease, completed } => FsResponse::ReadReleaseResult(
                BadfsService::lifecycle_release_read(server, context, lease, completed).await,
            ),
            FsOp::LifecycleReleaseReads { leases, completed } => FsResponse::ReadReleasesResult(
                BadfsService::lifecycle_release_reads(server, context, leases, completed).await,
            ),
            FsOp::LifecycleReleaseReadSnapshot {
                lease,
                mapped_ranges,
                completed,
            } => FsResponse::ReadSnapshotReleaseResult(
                BadfsService::lifecycle_release_read_snapshot(
                    server,
                    context,
                    lease,
                    mapped_ranges,
                    completed,
                )
                .await,
            ),
            FsOp::LifecycleAudit => FsResponse::LifecycleAuditResult(
                BadfsService::lifecycle_audit(server, context).await,
            ),
            FsOp::FabricStats => {
                FsResponse::FabricStats(BadfsService::fabric_stats(server, context).await)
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
            } => FsResponse::Unit(
                server
                    .close_path_identity(cred, owner, ofd_id, path, file_id)
                    .await,
            ),
            FsOp::ReleaseOwner {
                owner,
                never_mapped_arena_op_ids,
            } => FsResponse::Unit(
                server
                    .release_owner_by_op_ids(owner, never_mapped_arena_op_ids)
                    .await,
            ),
            FsOp::Readlink { path } => {
                FsResponse::StringResult(BadfsService::readlink(server, context, path).await)
            }
            FsOp::Chmod { cred, path, mode } => {
                FsResponse::Unit(BadfsService::chmod(server, context, cred, path, mode).await)
            }
            FsOp::ChmodByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                mode,
            } => FsResponse::Unit(
                BadfsService::chmod_by_inode(server, context, cred, owner, ofd_id, file_id, mode)
                    .await,
            ),
            FsOp::Chown {
                cred,
                path,
                uid,
                gid,
            } => FsResponse::Unit(BadfsService::chown(server, context, cred, path, uid, gid).await),
            FsOp::ChownByInode {
                cred,
                owner,
                ofd_id,
                file_id,
                uid,
                gid,
            } => FsResponse::Unit(
                BadfsService::chown_by_inode(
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
                BadfsService::utimens(server, context, cred, path, atime, mtime).await,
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
                FsResponse::Unit(BadfsService::symlink(server, context, cred, target, path).await)
            }
            FsOp::LockAcquire {
                cred,
                owner,
                path,
                kind,
                scope,
                nonblock,
            } => FsResponse::Unit(
                BadfsService::lock_acquire(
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
                BadfsService::lock_probe(server, context, cred, owner, path, kind, scope).await,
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
                BadfsService::lock_acquire_by_inode(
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
                BadfsService::lock_probe_by_inode(
                    server, context, cred, owner, ofd_id, file_id, kind, scope,
                )
                .await,
            ),
            FsOp::LifecycleCommitDirectWriteArenaSlot {
                arena_lease,
                request,
            } => FsResponse::OperationResult(
                BadfsService::lifecycle_commit_direct_write_arena_slot(
                    server,
                    context,
                    arena_lease,
                    request,
                )
                .await,
            ),
            FsOp::LifecycleValidateRead { lease } => FsResponse::ReadValidationResult(
                BadfsService::lifecycle_validate_read(server, context, lease).await,
            ),
            FsOp::LifecycleReserve { request } => FsResponse::OperationResult(
                BadfsService::lifecycle_reserve(server, context, request).await,
            ),
            FsOp::LifecyclePrepare { lease, failpoint } => FsResponse::OperationResult(
                BadfsService::lifecycle_prepare(server, context, lease, failpoint).await,
            ),
            FsOp::LifecycleDirectGrant { lease } => FsResponse::DirectGrantResult(
                BadfsService::lifecycle_direct_grant(server, context, lease).await,
            ),
            FsOp::LifecycleStoreDirect {
                lease,
                dirty_offset,
                dirty_length,
                checksum,
                failpoint,
            } => FsResponse::OperationResult(
                BadfsService::lifecycle_store_direct(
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
                BadfsService::lifecycle_finish_direct_write(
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
                BadfsService::lifecycle_persist(server, context, lease, failpoint).await,
            ),
            FsOp::LifecycleCommit {
                lease,
                checksum,
                failpoint,
            } => FsResponse::OperationResult(
                BadfsService::lifecycle_commit(server, context, lease, checksum, failpoint).await,
            ),
            FsOp::LifecyclePublish { lease, failpoint } => FsResponse::OperationResult(
                BadfsService::lifecycle_publish(server, context, lease, failpoint).await,
            ),
        })
    }
}
