use super::*;
impl AuthorityInternalDispatcher {
    pub(super) async fn dispatch_move_request(
        &self,
        operation: &AuthorityInternalOp,
    ) -> Result<Option<AuthorityInternalResponse>, InternalDispatchError> {
        if !matches!(
            operation,
            AuthorityInternalOp::MoveInode { .. }
                | AuthorityInternalOp::MoveTarget { .. }
                | AuthorityInternalOp::MoveMutate { .. }
        ) {
            return Ok(None);
        }
        let (service, peer) = self
            .namespace
            .clone()
            .ok_or(InternalDispatchError::OpcodeMismatch)?;
        let reply = match operation.clone() {
            AuthorityInternalOp::MoveInode { file } => AuthorityInternalResponse::MoveInode(
                tokio::task::spawn_blocking(move || service.snapshot_move_inode(file))
                    .await
                    .map_err(|_| InternalDispatchError::MalformedBody)?,
            ),
            AuthorityInternalOp::MoveTarget {
                source,
                destination,
                cred,
            } => AuthorityInternalResponse::MoveTarget(
                service
                    .snapshot_move_target(peer, source, destination, cred)
                    .await,
            ),
            AuthorityInternalOp::MoveMutate { request } => {
                AuthorityInternalResponse::DirectoryMoved(
                    service.rename_directory_from_owner(peer, request).await,
                )
            }
            _ => unreachable!(),
        };
        Ok(Some(reply))
    }
}
