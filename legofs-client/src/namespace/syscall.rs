//! POSIX ABI projection; namespace descriptor methods retain protocol ownership.
use super::*;
use legofs_common::fd_table::fd_wrapper::{FileDescriptorManager, FileDescriptorWrapper};
use libc::c_long;

pub(super) fn errno(error: NamespaceClientError) -> Error {
    match error {
        NamespaceClientError::Filesystem(error) => error,
        NamespaceClientError::Configuration => Error::Invalid,
        NamespaceClientError::Transport(_) | NamespaceClientError::UnexpectedResponse => Error::Io,
    }
}

impl NamespaceClient {
    pub fn owns_fd(&self, fd: i64) -> bool {
        self.descriptors.get(fd).is_some()
    }

    /// Dispatch descriptor syscalls without resolving a pathname. A foreign fd
    /// is forwarded; an unsupported operation on an owned fd is not.
    ///
    /// # Safety
    /// The pointer arguments must denote valid syscall buffers, writable for
    /// output and readable for input, for the entire awaited operation. Output
    /// memory must not alias other buffers used by this call.
    pub async unsafe fn dispatch_fd_syscall(
        &self,
        number: c_long,
        args: [c_long; 6],
        cred: &Cred,
    ) -> Result<c_long, Error> {
        let fd = args[0] as i64;
        if !self.owns_fd(fd) {
            return Err(Error::ForwardToKernel);
        }
        match number {
            libc::SYS_fadvise64 => {
                // Namespace descriptors denote regular files/directories,
                // not host page-cache files. Follow Linux generic_fadvise's
                // DAX branch: validate length/advice, then ignore the hint.
                // Offset (including a range beyond EOF) needs no arithmetic.
                // Do not flush data, revoke read grants, or forward this fd
                // to the shared-region backing file. Success is not eviction.
                if args[2] < 0
                    || !matches!(
                        args[3] as i32,
                        libc::POSIX_FADV_NORMAL
                            | libc::POSIX_FADV_RANDOM
                            | libc::POSIX_FADV_SEQUENTIAL
                            | libc::POSIX_FADV_WILLNEED
                            | libc::POSIX_FADV_DONTNEED
                            | libc::POSIX_FADV_NOREUSE
                    )
                {
                    Err(Error::Invalid)
                } else {
                    Ok(0)
                }
            }
            libc::SYS_fcntl => match args[1] as i32 {
                libc::F_GETFD => self
                    .descriptors
                    .descriptor_flags(fd)
                    .map(|flags| flags as c_long),
                libc::F_SETFD => self
                    .descriptors
                    .set_descriptor_flags(fd, args[2] as i32)
                    .map(|()| 0),
                libc::F_GETFL => {
                    let file = self.descriptors.get(fd).ok_or(Error::Errno(libc::EBADF))?;
                    Ok(file.access_ref(|file| {
                        file.flags()
                            & !(libc::O_CLOEXEC | libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC)
                    }) as c_long)
                }
                _ => Err(Error::NotSupported),
            },
            libc::SYS_close => self.close_fd(fd).await.map(|()| 0).map_err(errno),
            libc::SYS_dup => self.dup_fd(fd).map(|fd| fd as c_long).map_err(errno),
            libc::SYS_fsync | libc::SYS_fdatasync => {
                self.sync_fd(fd).await.map(|()| 0).map_err(errno)
            }
            libc::SYS_ftruncate => self
                .truncate_fd(fd, args[1] as i64)
                .await
                .map(|()| 0)
                .map_err(errno),
            libc::SYS_lseek => self
                .seek_fd(fd, args[1] as i64, args[2] as i32)
                .await
                .map(|pos| pos as c_long)
                .map_err(errno),
            libc::SYS_fstat => {
                if args[1] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                let stat = self
                    .stat_fd(fd)
                    .await
                    .map_err(errno)?
                    .to_stat()
                    .map_err(errno)?;
                std::ptr::write_unaligned(args[1] as *mut libc::stat, stat);
                Ok(0)
            }
            libc::SYS_read | libc::SYS_pread64 | libc::SYS_getdents64 => {
                let length = length(args[2])?;
                if length != 0 && args[1] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                let mut empty = [];
                let output = if length == 0 {
                    &mut empty[..]
                } else {
                    std::slice::from_raw_parts_mut(args[1] as *mut u8, length)
                };
                let count = match number {
                    libc::SYS_read => self.read_fd(fd, output).await,
                    libc::SYS_pread64 => self.pread_fd(fd, args[3] as i64, output).await,
                    _ => self.getdents_fd(fd, cred, output).await,
                }
                .map_err(errno)?;
                Ok(count as c_long)
            }
            libc::SYS_write | libc::SYS_pwrite64 => {
                let length = length(args[2])?;
                if length != 0 && args[1] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                let input = if length == 0 {
                    &[]
                } else {
                    std::slice::from_raw_parts(args[1] as *const u8, length)
                };
                let count = if number == libc::SYS_write {
                    self.write_fd(fd, input).await
                } else {
                    self.pwrite_fd(fd, args[3] as i64, input).await
                }
                .map_err(errno)?;
                Ok(count as c_long)
            }
            _ => Err(Error::NotSupported),
        }
    }
}
fn length(value: c_long) -> Result<usize, Error> {
    if value < 0 || value as u64 > isize::MAX as u64 {
        return Err(Error::Invalid);
    }
    Ok(value as usize)
}
