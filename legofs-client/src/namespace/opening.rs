//! Own multi-command open initialization until descriptor handoff or cleanup.
use super::*;
use legofs_common::namespace::{NamespaceOpenAccess, NamespaceOpenFile};

pub(super) struct PendingOpen {
    endpoint: Arc<CxlServingClient>,
    handle: Option<NamespaceOpenFile>,
    runtime: tokio::runtime::Handle,
}
impl PendingOpen {
    pub(super) fn take(mut self) -> NamespaceOpenFile {
        self.handle.take().unwrap()
    }
    async fn truncate(mut self, sync: bool) -> Result<Self, NamespaceClientError> {
        let handle = self
            .handle
            .ok_or(NamespaceClientError::UnexpectedResponse)?;
        let file = handle.file;
        let result = async {
            match self
                .endpoint
                .namespace_managed_command(NamespaceOp::TruncateFile { handle, size: 0 })
                .await
                .map_err(NamespaceClientError::Transport)?
                .map_err(NamespaceClientError::Filesystem)?
            {
                NamespaceReply::FileTruncated {
                    file: actual,
                    size: 0,
                } if actual == file => (),
                _ => return Err(NamespaceClientError::UnexpectedResponse),
            }
            if sync {
                match self
                    .endpoint
                    .namespace_managed_command(NamespaceOp::SyncFile { handle })
                    .await
                    .map_err(NamespaceClientError::Transport)?
                    .map_err(NamespaceClientError::Filesystem)?
                {
                    NamespaceReply::FileSynced { file: actual } if actual == file => (),
                    _ => return Err(NamespaceClientError::UnexpectedResponse),
                }
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            self.close().await;
            return Err(error);
        }
        Ok(self)
    }
    async fn close(&mut self) {
        if let Some(handle) = self.handle.take() {
            // An uncertain endpoint cannot prove cleanup; retain its protocol
            // quarantine rather than retrying or inventing successful close.
            let _ = self
                .endpoint
                .namespace_managed_command(NamespaceOp::CloseFile { handle })
                .await;
        }
    }
}
impl Drop for PendingOpen {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let endpoint = self.endpoint.clone();
            self.runtime.spawn(async move {
                let _ = endpoint
                    .namespace_managed_command(NamespaceOp::CloseFile { handle })
                    .await;
            });
        }
    }
}

pub(super) async fn open_owned(
    endpoint: Arc<CxlServingClient>,
    file: FileId,
    cred: Cred,
    access: NamespaceOpenAccess,
    truncate: bool,
    sync: bool,
) -> Result<PendingOpen, NamespaceClientError> {
    let runtime =
        tokio::runtime::Handle::try_current().map_err(|_| NamespaceClientError::Configuration)?;
    // Dropping the JoinHandle does not cancel initialization. If its result is
    // unclaimed, PendingOpen closes the known OFD, including a result which
    // completed just before the waiting future was dropped.
    runtime
        .clone()
        .spawn(async move {
            let handle = NamespaceClient::open_on_endpoint(&endpoint, file, &cred, access).await?;
            let pending = PendingOpen {
                endpoint,
                handle: Some(handle),
                runtime,
            };
            if truncate {
                pending.truncate(sync).await
            } else {
                Ok(pending)
            }
        })
        .await
        .map_err(|_| NamespaceClientError::Filesystem(Error::Io))?
}

pub(super) enum CreateOpenResult {
    Opened(PendingOpen),
    Symlink(Vec<u8>),
}

/// Keep creation's returned OFD owned until the numeric descriptor is installed.
pub(super) async fn create_open(
    endpoint: Arc<CxlServingClient>,
    directory: DirectoryHandle,
    name: Vec<u8>,
    cred: Cred,
    mode: u32,
    access: NamespaceOpenAccess,
    authority: u32,
    generation: u32,
    flags: i32,
) -> Result<CreateOpenResult, NamespaceClientError> {
    let runtime =
        tokio::runtime::Handle::try_current().map_err(|_| NamespaceClientError::Configuration)?;
    runtime
        .clone()
        .spawn(async move {
            let reply = endpoint
                .namespace_managed_command(NamespaceOp::CreateOpenFile {
                    exclusive: flags & libc::O_EXCL != 0,
                    directory,
                    name,
                    cred,
                    mode,
                    access,
                })
                .await
                .map_err(NamespaceClientError::Transport)?
                .map_err(NamespaceClientError::Filesystem)?;
            match reply {
                NamespaceReply::Opened(handle)
                    if handle.file.home_authority == authority
                        && handle.file.home_generation == generation
                        && handle.file.local_ino != 0
                        && handle.access == access
                        && handle.ofd_id != 0
                        && handle.serving_incarnation != 0
                        && handle.session == endpoint.namespace_session() =>
                {
                    let pending = PendingOpen {
                        endpoint,
                        handle: Some(handle),
                        runtime,
                    };
                    if flags & libc::O_EXCL == 0 && flags & libc::O_TRUNC != 0 {
                        pending
                            .truncate(flags & (libc::O_SYNC | libc::O_DSYNC) != 0)
                            .await
                            .map(CreateOpenResult::Opened)
                    } else {
                        Ok(CreateOpenResult::Opened(pending))
                    }
                }
                NamespaceReply::OpenSymlink { file, target }
                    if flags & libc::O_EXCL == 0
                        && file.home_authority == authority
                        && file.home_generation == generation
                        && file.local_ino != 0
                        && !target.is_empty()
                        && target.len() <= 4095
                        && !target.contains(&0) =>
                {
                    if flags & libc::O_NOFOLLOW != 0 {
                        Err(NamespaceClientError::Filesystem(Error::Errno(libc::ELOOP)))
                    } else {
                        Ok(CreateOpenResult::Symlink(target))
                    }
                }
                _ => Err(NamespaceClientError::UnexpectedResponse),
            }
        })
        .await
        .map_err(|_| NamespaceClientError::Filesystem(Error::Io))?
}
