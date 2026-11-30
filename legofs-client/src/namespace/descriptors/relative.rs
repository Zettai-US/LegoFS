//! Relative operations retain the directory OFD admission through completion.
use super::super::{NamespaceFileStat, NamespacePathContext};
use super::*;
use legofs_common::namespace::DirectoryHandle;
use tokio::sync::OwnedRwLockReadGuard;

impl NamespaceClient {
    async fn context_at_fd(
        &self,
        fd: i64,
        fallback: &NamespacePathContext,
        path: &[u8],
    ) -> Result<(NamespacePathContext, Option<OwnedRwLockReadGuard<bool>>), NamespaceClientError>
    {
        if path.is_empty() {
            return Err(fs(Error::NotFound));
        }
        if path.starts_with(b"/") || fd == i64::from(libc::AT_FDCWD) {
            return Ok((fallback.clone(), None));
        }
        let open = self.descriptor(fd)?;
        let admission = open.lifetime().enter().await.map_err(fs)?;
        let handle = handle(&open)?;
        if handle.access != NamespaceOpenAccess::DirectoryRead {
            return Err(fs(Error::NotDir));
        }
        let resolved = self.resolved_inode(handle.file, None).await?;
        if !resolved.inode.metadata.is_dir() {
            return Err(fs(Error::NotDir));
        }
        let start = DirectoryHandle::new(&self.manifest, handle.file, resolved.inode.control_epoch)
            .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
        Ok((
            NamespacePathContext {
                root: fallback.root.clone(),
                start,
            },
            Some(admission),
        ))
    }

    pub async fn openat_fd(
        &self,
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        flags: i32,
        mode: u32,
    ) -> Result<i64, NamespaceClientError> {
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        if flags & libc::O_CREAT != 0 {
            self.create_open_path(&context, path, cred, mode, flags)
                .await
        } else {
            self.open_path(&context, path, cred, flags).await
        }
    }

    pub async fn statat_fd(
        &self,
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        flags: i32,
    ) -> Result<NamespaceFileStat, NamespaceClientError> {
        if flags & !(libc::AT_SYMLINK_NOFOLLOW | libc::AT_EMPTY_PATH | libc::AT_NO_AUTOMOUNT) != 0 {
            return Err(fs(Error::NotSupported));
        }
        if path.is_empty() && flags & libc::AT_EMPTY_PATH != 0 {
            if dirfd != i64::from(libc::AT_FDCWD) {
                return self.stat_fd(dirfd).await;
            }
            context
                .root
                .validate(&self.manifest, context.root.control_epoch())
                .map_err(|_| fs(Error::Invalid))?;
            if context.root.file() != self.manifest.root() {
                return Err(fs(Error::Invalid));
            }
            context
                .start
                .validate(&self.manifest, context.start.control_epoch())
                .map_err(|_| fs(Error::Invalid))?;
            let resolved = self.resolved_inode(context.start.file(), None).await?;
            if resolved.inode.control_epoch != context.start.control_epoch() {
                return Err(fs(Error::Errno(libc::ESTALE)));
            }
            return self.stat_resolved(resolved, cred).await;
        }
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        self.stat_path(&context, path, cred, flags & libc::AT_SYMLINK_NOFOLLOW == 0)
            .await
    }

    pub async fn readlinkat_fd(
        &self,
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
    ) -> Result<Vec<u8>, NamespaceClientError> {
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        self.readlink_path(&context, path, cred).await
    }
    pub async fn mkdirat_fd(
        &self,
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        mode: u32,
    ) -> Result<DirectoryHandle, NamespaceClientError> {
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        let (directory, name, _) = self.creation_parent(&context, path, cred, &mut 0).await?;
        if name.is_empty() || name == b"." || name == b".." {
            return Err(fs(Error::Exists));
        }
        self.mkdir_at(&directory, &name, cred, mode).await
    }

    pub async fn symlinkat_fd(
        &self,
        target: &[u8],
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
    ) -> Result<FileId, NamespaceClientError> {
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        let (directory, name, trailing) =
            self.creation_parent(&context, path, cred, &mut 0).await?;
        if trailing {
            self.resolve_path(&context, path, cred, false).await?;
            return Err(fs(Error::Exists));
        }
        if name == b"." || name == b".." {
            return Err(fs(Error::Exists));
        }
        self.symlink_at(&directory, &name, target, cred).await
    }

    /// Retain dirfd admission through unlink or the distributed removal decision.
    pub async fn unlinkat_fd(
        &self,
        dirfd: i64,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        flags: i32,
    ) -> Result<(), NamespaceClientError> {
        if flags != 0 && flags != libc::AT_REMOVEDIR {
            return Err(fs(Error::Invalid));
        }
        let (context, _pin) = self.context_at_fd(dirfd, context, path).await?;
        let (directory, name, trailing) =
            self.creation_parent(&context, path, cred, &mut 0).await?;
        if flags == libc::AT_REMOVEDIR {
            if name == b"." || name == b".." {
                // Dot errors follow search permission on the containing
                // directory. Checking W_OK here would incorrectly reject a
                // searchable read-only directory before its dot-name error.
                match self
                    .command(
                        directory.file().home_authority,
                        super::super::NamespaceOp::TraverseDirectory {
                            directory: directory.clone(),
                            cred: cred.clone(),
                            parent: false,
                        },
                    )
                    .await?
                {
                    super::super::NamespaceReply::Entry { file, .. }
                        if file == directory.file() =>
                    {
                        ()
                    }
                    _ => return Err(NamespaceClientError::UnexpectedResponse),
                }
            }
            if name == b"." {
                return Err(fs(Error::Invalid));
            }
            if name == b".." {
                return Err(fs(Error::NotEmpty));
            }
            if name.is_empty() {
                return Err(fs(Error::Errno(libc::EBUSY)));
            }
            return self.rmdir_at(&directory, &name, cred).await;
        }
        if trailing {
            self.resolve_path(&context, path, cred, true).await?;
            return Err(fs(Error::IsDir));
        }
        if name == b"." || name == b".." {
            return Err(fs(Error::IsDir));
        }
        match self.unlink_at(&directory, &name, cred).await? {
            super::super::NamespaceReply::Removed { .. } => Ok(()),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
}

impl NamespaceClient {
    /// Both directory descriptors remain admitted through the distributed link.
    pub async fn linkat_fd(
        &self,
        olddirfd: i64,
        oldpath: &[u8],
        newdirfd: i64,
        newpath: &[u8],
        fallback: &NamespacePathContext,
        cred: &Cred,
        flags: i32,
    ) -> Result<(), NamespaceClientError> {
        if flags & libc::AT_EMPTY_PATH != 0 {
            return Err(fs(Error::NotSupported));
        }
        if flags & !libc::AT_SYMLINK_FOLLOW != 0 {
            return Err(fs(Error::Invalid));
        }
        let (source, _source_pin) = self.context_at_fd(olddirfd, fallback, oldpath).await?;
        let (destination, _destination_pin) =
            self.context_at_fd(newdirfd, fallback, newpath).await?;
        self.link_paths(
            &source,
            oldpath,
            &destination,
            newpath,
            cred,
            flags & libc::AT_SYMLINK_FOLLOW != 0,
        )
        .await
    }
}

impl NamespaceClient {
    /// POSIX renameat: retain both directory admissions through the request.
    pub async fn renameat_fd(
        &self,
        olddirfd: i64,
        oldpath: &[u8],
        newdirfd: i64,
        newpath: &[u8],
        fallback: &NamespacePathContext,
        cred: &Cred,
    ) -> Result<(), NamespaceClientError> {
        let (source, _source_pin) = self.context_at_fd(olddirfd, fallback, oldpath).await?;
        let (destination, _destination_pin) =
            self.context_at_fd(newdirfd, fallback, newpath).await?;
        self.rename_paths(&source, oldpath, &destination, newpath, cred)
            .await
    }
}
