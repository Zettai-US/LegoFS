//! Namespace regular-file descriptors use the same alias table and lifetime
//! primitive as the existing POSIX client. These methods never resolve a path
//! after open; every authority call uses the exact namespace OFD handle.
mod directory;
mod relative;
mod vectors;

use super::{NamespaceClient, NamespaceClientError};
use legofs_common::{
    cred::Cred,
    error::Error,
    fd_table::fd_wrapper::{
        FileDescriptorManager, FileDescriptorWrapper,
        RwLockRefCellFileDescriptorWrapper as Descriptor,
    },
    file::{OpenFile, SomethingOpen},
    namespace::{NamespaceOpenAccess, NamespaceOpenFile},
    serving_transport::internal::FileId,
};
fn fs(error: Error) -> NamespaceClientError {
    NamespaceClientError::Filesystem(error)
}
fn handle(open: &Descriptor) -> Result<NamespaceOpenFile, NamespaceClientError> {
    open.access_ref(|file| file.namespace_handle())
        .ok_or_else(|| fs(Error::Errno(libc::EBADF)))
}
impl NamespaceClient {
    fn descriptor(&self, fd: i64) -> Result<Descriptor, NamespaceClientError> {
        self.descriptors
            .get(fd)
            .ok_or_else(|| fs(Error::Errno(libc::EBADF)))
    }

    /// Open an already resolved file/directory identity with owned OFD handoff.
    /// Append still requires its own protocol before activation.
    pub async fn open_identity(
        &self,
        file: FileId,
        cred: &Cred,
        flags: i32,
    ) -> Result<i64, NamespaceClientError> {
        let supported = libc::O_ACCMODE
            | libc::O_CLOEXEC
            | libc::O_NONBLOCK
            | libc::O_SYNC
            | libc::O_DSYNC
            | libc::O_LARGEFILE
            | libc::O_TRUNC
            | libc::O_DIRECTORY;
        if flags & !supported != 0 {
            return Err(fs(Error::NotSupported));
        }
        let mut access = match flags & libc::O_ACCMODE {
            libc::O_RDONLY => NamespaceOpenAccess::Read,
            libc::O_WRONLY => NamespaceOpenAccess::Write,
            libc::O_RDWR => NamespaceOpenAccess::ReadWrite,
            _ => return Err(fs(Error::Invalid)),
        };
        if flags & libc::O_DIRECTORY != 0 {
            if access != NamespaceOpenAccess::Read || flags & libc::O_TRUNC != 0 {
                return Err(fs(Error::IsDir));
            }
            access = NamespaceOpenAccess::DirectoryRead;
        }
        if flags & libc::O_TRUNC != 0 && access == NamespaceOpenAccess::Read {
            return Err(fs(Error::Invalid));
        }
        self.manifest
            .validate_file_id(file)
            .map_err(|_| NamespaceClientError::Configuration)?;
        let endpoint = self
            .endpoints
            .get(&file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .clone();
        let opened = super::opening::open_owned(
            endpoint,
            file,
            cred.clone(),
            access,
            flags & libc::O_TRUNC != 0,
            flags & (libc::O_SYNC | libc::O_DSYNC) != 0,
        )
        .await?
        .take();
        Ok(self
            .descriptors
            .add(SomethingOpen::OpenFile(OpenFile::new_namespace(
                opened, flags,
            ))))
    }

    /// Resolve a byte path once, then retain only its stable open identity.
    /// Creation and append flags are rejected before any open action.
    pub async fn open_path(
        &self,
        context: &super::NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        flags: i32,
    ) -> Result<i64, NamespaceClientError> {
        let supported = libc::O_ACCMODE
            | libc::O_CLOEXEC
            | libc::O_NONBLOCK
            | libc::O_SYNC
            | libc::O_DSYNC
            | libc::O_LARGEFILE
            | libc::O_NOFOLLOW
            | libc::O_TRUNC
            | libc::O_DIRECTORY;
        if flags & !supported != 0 {
            return Err(fs(Error::NotSupported));
        }
        let resolved = self
            .resolve_path(context, path, cred, flags & libc::O_NOFOLLOW == 0)
            .await?;
        if resolved.inode.symlink_target.is_some() {
            return Err(fs(Error::Errno(libc::ELOOP)));
        }
        let flags = if resolved.inode.metadata.is_dir() {
            flags | libc::O_DIRECTORY
        } else {
            flags
        };
        self.open_identity(resolved.file, cred, flags & !libc::O_NOFOLLOW)
            .await
    }

    /// Follow intermediate and nonexclusive final symlinks with one path-wide
    /// budget. Each final-link target is sampled by the atomic open command.
    pub async fn create_open_path(
        &self,
        context: &super::NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        mode: u32,
        flags: i32,
    ) -> Result<i64, NamespaceClientError> {
        self.create_path_with_budget(context, path, cred, mode, flags, 0)
            .await
    }

    async fn create_path_with_budget(
        &self,
        context: &super::NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        mode: u32,
        flags: i32,
        mut followed: usize,
    ) -> Result<i64, NamespaceClientError> {
        Self::create_open_access(flags)?;
        let mut context = context.clone();
        let mut path = path.to_vec();
        loop {
            let (directory, name, trailing_slash) = self
                .creation_parent(&context, &path, cred, &mut followed)
                .await?;
            if trailing_slash {
                return Err(fs(Error::IsDir));
            }
            if name == b"." || name == b".." {
                return Err(fs(if flags & libc::O_EXCL != 0 {
                    Error::Exists
                } else {
                    Error::IsDir
                }));
            }
            match self
                .create_open_attempt(&directory, &name, cred, mode, flags)
                .await?
            {
                super::opening::CreateOpenResult::Opened(pending) => {
                    return Ok(self.install_descriptor(pending, flags))
                }
                super::opening::CreateOpenResult::Symlink(target) => {
                    followed += 1;
                    if followed > 40 {
                        return Err(fs(Error::Errno(libc::ELOOP)));
                    }
                    context.start = directory;
                    path = target;
                }
            }
        }
    }

    fn create_open_access(flags: i32) -> Result<NamespaceOpenAccess, NamespaceClientError> {
        let required = libc::O_CREAT;
        let supported = required
            | libc::O_CLOEXEC
            | libc::O_NONBLOCK
            | libc::O_EXCL
            | libc::O_ACCMODE
            | libc::O_SYNC
            | libc::O_DSYNC
            | libc::O_LARGEFILE
            | libc::O_TRUNC
            | libc::O_NOFOLLOW;
        if flags & required != required || flags & !supported != 0 {
            return Err(fs(Error::NotSupported));
        }
        if flags & libc::O_EXCL == 0
            && flags & libc::O_TRUNC != 0
            && flags & libc::O_ACCMODE == libc::O_RDONLY
        {
            return Err(fs(Error::Invalid));
        }
        match flags & libc::O_ACCMODE {
            libc::O_RDONLY => Ok(NamespaceOpenAccess::Read),
            libc::O_WRONLY => Ok(NamespaceOpenAccess::Write),
            libc::O_RDWR => Ok(NamespaceOpenAccess::ReadWrite),
            _ => Err(fs(Error::Invalid)),
        }
    }

    /// Resolve a single name relative to a stable parent; absolute symlink
    /// targets use the manifest root. Foreign-home pins remain unsupported.
    pub async fn create_open_at(
        &self,
        directory: &legofs_common::namespace::DirectoryHandle,
        name: &[u8],
        cred: &Cred,
        mode: u32,
        flags: i32,
    ) -> Result<i64, NamespaceClientError> {
        match self
            .create_open_attempt(directory, name, cred, mode, flags)
            .await?
        {
            super::opening::CreateOpenResult::Opened(pending) => {
                Ok(self.install_descriptor(pending, flags))
            }
            super::opening::CreateOpenResult::Symlink(target) => {
                let context = super::NamespacePathContext {
                    root: self.root_handle().await?,
                    start: directory.clone(),
                };
                self.create_path_with_budget(&context, &target, cred, mode, flags, 1)
                    .await
            }
        }
    }

    fn install_descriptor(&self, pending: super::opening::PendingOpen, flags: i32) -> i64 {
        self.descriptors
            .add(SomethingOpen::OpenFile(OpenFile::new_namespace(
                pending.take(),
                flags,
            )))
    }

    async fn create_open_attempt(
        &self,
        directory: &legofs_common::namespace::DirectoryHandle,
        name: &[u8],
        cred: &Cred,
        mode: u32,
        flags: i32,
    ) -> Result<super::opening::CreateOpenResult, NamespaceClientError> {
        let access = Self::create_open_access(flags)?;
        let authority = self.owner(directory, name)?;
        let endpoint = self
            .endpoints
            .get(&authority)
            .ok_or(NamespaceClientError::Configuration)?
            .clone();
        super::opening::create_open(
            endpoint,
            directory.clone(),
            name.to_vec(),
            cred.clone(),
            mode,
            access,
            authority,
            self.manifest.format_generation(),
            flags,
        )
        .await
    }

    pub fn dup_fd(&self, fd: i64) -> Result<i64, NamespaceClientError> {
        let alias = self.descriptors.dup(fd);
        if alias < 0 {
            Err(fs(Error::Errno(libc::EBADF)))
        } else {
            Ok(alias)
        }
    }

    pub async fn close_fd(&self, fd: i64) -> Result<(), NamespaceClientError> {
        // Establish execution ownership before the irreversible numeric removal.
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| NamespaceClientError::Configuration)?;
        let (open, last) = self
            .descriptors
            .remove(fd)
            .ok_or_else(|| fs(Error::Errno(libc::EBADF)))?;
        if !last {
            return Ok(());
        }
        let handle = handle(&open)?;
        let endpoint = self
            .endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .clone();
        let lifetime = open.lifetime();
        let directories = (handle.access == NamespaceOpenAccess::DirectoryRead)
            .then(|| self.directory_streams.clone());
        runtime
            .spawn(async move {
                lifetime.close().await.map_err(fs)?;
                if let Some(directories) = directories {
                    directories
                        .lock()
                        .map_err(|_| fs(Error::Io))?
                        .remove(&(handle.file.home_authority, handle.ofd_id));
                }
                Self::close_on_endpoint(&endpoint, handle).await
            })
            .await
            .map_err(|_| fs(Error::Io))?
    }

    pub async fn read_fd(&self, fd: i64, output: &mut [u8]) -> Result<usize, NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = lifetime.position().await;
        let offset = open.access_ref(|file| file.offset()) as u64;
        let count = self.read_at(handle(&open)?, offset, output).await?;
        open.access_mut(|file| file.set_offset(offset as usize + count));
        Ok(count)
    }

    pub async fn pread_fd(
        &self,
        fd: i64,
        offset: i64,
        output: &mut [u8],
    ) -> Result<usize, NamespaceClientError> {
        if offset < 0 {
            return Err(fs(Error::Invalid));
        }
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        self.read_at(handle(&open)?, offset as u64, output).await
    }

    async fn write_open(
        &self,
        open: &Descriptor,
        offset: u64,
        input: &[u8],
    ) -> Result<usize, NamespaceClientError> {
        if offset
            .checked_add(input.len() as u64)
            .filter(|end| *end <= i64::MAX as u64)
            .is_none()
        {
            return Err(fs(Error::Errno(libc::EFBIG)));
        }
        let handle = handle(open)?;
        let count = self.write_at(handle, offset, input).await?;
        if open.access_ref(|file| file.flags()) & (libc::O_SYNC | libc::O_DSYNC) != 0 {
            self.sync_file(handle).await?;
        }
        Ok(count)
    }

    pub async fn write_fd(&self, fd: i64, input: &[u8]) -> Result<usize, NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = lifetime.position().await;
        let offset = open.access_ref(|file| file.offset()) as u64;
        let count = self.write_open(&open, offset, input).await?;
        open.access_mut(|file| file.set_offset(offset as usize + count));
        Ok(count)
    }

    pub async fn pwrite_fd(
        &self,
        fd: i64,
        offset: i64,
        input: &[u8],
    ) -> Result<usize, NamespaceClientError> {
        if offset < 0 {
            return Err(fs(Error::Invalid));
        }
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        self.write_open(&open, offset as u64, input).await
    }

    /// Query a pinned regular-file identity even after its final name is gone.
    /// fstat does not acquire or change the OFD position.
    pub async fn stat_fd(&self, fd: i64) -> Result<super::NamespaceFileStat, NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let file = handle(&open)?.file;
        let resolved = self.resolved_inode(file, None).await?;
        self.stat_resolved(resolved, &Cred::from_current_process())
            .await
    }

    pub async fn truncate_fd(&self, fd: i64, size: i64) -> Result<(), NamespaceClientError> {
        if size < 0 {
            return Err(fs(Error::Invalid));
        }
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        // ftruncate does not change the shared file position.
        self.truncate_file(handle(&open)?, size as u64).await
    }

    pub async fn sync_fd(&self, fd: i64) -> Result<(), NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        self.sync_file(handle(&open)?).await
    }

    pub async fn seek_fd(
        &self,
        fd: i64,
        offset: i64,
        whence: i32,
    ) -> Result<i64, NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = lifetime.position().await;
        if handle(&open)?.access == NamespaceOpenAccess::DirectoryRead {
            return if whence == libc::SEEK_CUR && offset == 0 {
                Ok(open.access_ref(|file| file.offset()) as i64)
            } else {
                Err(fs(Error::NotSupported))
            };
        }
        let base = match whence {
            libc::SEEK_SET => 0,
            libc::SEEK_CUR => open.access_ref(|file| file.offset()) as u64,
            libc::SEEK_END => self
                .file_info(handle(&open)?)
                .await?
                .attributes
                .map_or(0, |attributes| attributes.size),
            _ => return Err(fs(Error::Invalid)),
        };
        let target = i128::from(base) + i128::from(offset);
        if target < 0 {
            return Err(fs(Error::Invalid));
        }
        if target > i64::MAX as i128 || target > usize::MAX as i128 {
            return Err(fs(Error::Errno(libc::EOVERFLOW)));
        }
        open.access_mut(|file| file.set_offset(target as usize));
        Ok(target as i64)
    }
}
