//! Explicit virtual mount routing for the POSIX interceptor.
use super::syscall::errno;
use super::*;
use libc::c_long;
use std::{ffi::CString, os::unix::ffi::OsStrExt};

fn two_path_syscall(number: c_long) -> bool {
    // RISC-V has renameat2 but no legacy renameat. Reuse the same ABI
    // selection as the lifecycle interceptor instead of inventing a number.
    matches!(number, libc::SYS_renameat2 | libc::SYS_linkat)
        || Some(number) == crate::BadfsClient::sys_renameat()
}

pub struct NamespaceMount {
    client: NamespaceClient,
    root: Vec<u8>,
    context: NamespacePathContext,
    process: u32,
}

#[cfg(test)]
mod tests {
    use super::two_path_syscall;

    #[test]
    fn two_path_syscalls_keep_portable_at_abis() {
        assert!(two_path_syscall(libc::SYS_renameat2));
        assert!(two_path_syscall(libc::SYS_linkat));
        for number in [libc::SYS_openat, libc::SYS_symlinkat, -1] {
            assert!(!two_path_syscall(number));
        }
    }

    #[test]
    fn legacy_renameat_is_selected_by_target_architecture() {
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            assert_eq!(crate::BadfsClient::sys_renameat(), Some(libc::SYS_renameat));
            assert!(two_path_syscall(libc::SYS_renameat));
        }
        #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
        assert_eq!(crate::BadfsClient::sys_renameat(), None);
    }
}

impl NamespaceMount {
    /// Snapshot existing endpoint counters without submitting filesystem work.
    /// The caller must stop its own operations before using this as a final cut.
    pub fn serving_evidence(&self) -> Result<Vec<crate::cxl_serving::CxlServingEvidence>, Error> {
        if self.process != std::process::id() {
            return Err(Error::Invalid);
        }
        self.client
            .endpoints
            .iter()
            .map(|(&id, endpoint)| endpoint.evidence(id).map_err(|_| Error::Io))
            .collect()
    }

    pub async fn new(client: NamespaceClient, root: &[u8]) -> Result<Self, Error> {
        if root.len() <= 1
            || root[0] != b'/'
            || root.ends_with(b"/")
            || root.contains(&0)
            || root[1..]
                .split(|b| *b == b'/')
                .any(|c| c.is_empty() || c == b"." || c == b"..")
        {
            return Err(Error::Invalid);
        }
        let handle = client.root_handle().await.map_err(errno)?;
        Ok(Self {
            client,
            root: root.to_vec(),
            context: NamespacePathContext {
                root: handle.clone(),
                start: handle,
            },
            process: std::process::id(),
        })
    }

    /// Allocation-free admission before entering Tokio. libc/UCX can invoke
    /// intercepted memory syscalls while holding malloc locks.
    ///
    /// # Safety
    /// Non-null pathname arguments must reference valid terminated strings.
    pub unsafe fn should_dispatch(&self, number: c_long, args: [c_long; 6]) -> bool {
        let at = libc::AT_FDCWD as i64;
        let path = |fd: i64, pointer: c_long| {
            if pointer == 0 {
                return false;
            }
            let path = std::ffi::CStr::from_ptr(pointer as *const libc::c_char).to_bytes();
            if path.starts_with(b"/") {
                return self.absolute_owned(path);
            }
            if self.client.owns_fd(fd) {
                return true;
            }
            if fd != at {
                return false;
            }
            // Raw getcwd under the interceptor recursion guard does not invoke
            // std path allocation or canonicalize away symlink components.
            let mut cwd = [0u8; 4096];
            let count = libc::syscall(libc::SYS_getcwd, cwd.as_mut_ptr(), cwd.len());
            count > 0 && self.absolute_owned(&cwd[..count as usize - 1])
        };
        match number {
            libc::SYS_openat
            | libc::SYS_mkdirat
            | libc::SYS_unlinkat
            | libc::SYS_newfstatat
            | libc::SYS_statx
            | libc::SYS_faccessat
            | libc::SYS_faccessat2
            | libc::SYS_readlinkat
            | libc::SYS_fchmodat
            | libc::SYS_utimensat => path(args[0] as i64, args[1]),
            number if two_path_syscall(number) => {
                path(args[0] as i64, args[1]) || path(args[2] as i64, args[3])
            }
            libc::SYS_symlinkat => path(args[1] as i64, args[2]),
            #[cfg(target_arch = "x86_64")]
            libc::SYS_open
            | libc::SYS_mkdir
            | libc::SYS_unlink
            | libc::SYS_rmdir
            | libc::SYS_stat
            | libc::SYS_lstat
            | libc::SYS_access
            | libc::SYS_chdir
            | libc::SYS_truncate
            | libc::SYS_statfs
            | libc::SYS_readlink
            | libc::SYS_chmod
            | libc::SYS_chown
            | libc::SYS_lchown
            | libc::SYS_utime
            | libc::SYS_utimes => path(at, args[0]),
            #[cfg(target_arch = "x86_64")]
            libc::SYS_rename | libc::SYS_link => path(at, args[0]) || path(at, args[1]),
            #[cfg(target_arch = "x86_64")]
            libc::SYS_symlink => path(at, args[1]),
            #[cfg(target_arch = "x86_64")]
            libc::SYS_dup2 => self.client.owns_fd(args[0] as i64),
            libc::SYS_execve => self.process == std::process::id() || path(at, args[0]),
            libc::SYS_execveat => {
                self.process == std::process::id() || path(args[0] as i64, args[1])
            }
            libc::SYS_sync => true,
            libc::SYS_syncfs => self.client.owns_fd(args[0] as i64),
            libc::SYS_read
            | libc::SYS_write
            | libc::SYS_pread64
            | libc::SYS_pwrite64
            | libc::SYS_close
            | libc::SYS_lseek
            | libc::SYS_fstat
            | libc::SYS_fsync
            | libc::SYS_fdatasync
            | libc::SYS_ftruncate
            | libc::SYS_getdents64
            | libc::SYS_dup
            | libc::SYS_dup3
            | libc::SYS_fcntl
            | libc::SYS_ioctl
            | libc::SYS_readv
            | libc::SYS_writev
            | libc::SYS_fchdir
            | libc::SYS_fchmod
            | libc::SYS_fchown
            | libc::SYS_fstatfs => self.client.owns_fd(args[0] as i64),
            libc::SYS_mmap => self.client.owns_fd(args[4] as i64),
            _ => false,
        }
    }

    fn absolute_owned(&self, path: &[u8]) -> bool {
        path == self.root
            || (path.starts_with(&self.root) && path.get(self.root.len()) == Some(&b'/'))
    }

    pub fn owns_path(&self, path: &[u8]) -> Result<bool, Error> {
        self.route(libc::AT_FDCWD as i64, path)
            .map(|path| path.is_some())
    }

    pub async fn canonicalize(&self, path: &[u8]) -> Result<Vec<u8>, Error> {
        let path = self
            .route(libc::AT_FDCWD as i64, path)?
            .ok_or(Error::ForwardToKernel)?;
        if self.process != std::process::id() {
            return Err(Error::Errno(libc::ECHILD));
        }
        let suffix = self
            .client
            .canonicalize_path(
                &self.context,
                path.as_bytes(),
                &Cred::from_current_process(),
            )
            .await
            .map_err(errno)?;
        let mut result = self.root.clone();
        if suffix != b"/" {
            result.extend(suffix);
        }
        if result.len() > 4095 {
            return Err(Error::Errno(libc::ENAMETOOLONG));
        }
        Ok(result)
    }

    fn route(&self, dirfd: i64, path: &[u8]) -> Result<Option<CString>, Error> {
        if !path.starts_with(b"/") && self.client.owns_fd(dirfd) {
            return CString::new(path).map(Some).map_err(|_| Error::Invalid);
        }
        if !path.starts_with(b"/") && dirfd != i64::from(libc::AT_FDCWD) {
            return Ok(None);
        }
        let absolute = if path.starts_with(b"/") {
            path.to_vec()
        } else {
            let cwd = std::env::current_dir().map_err(|_| Error::Io)?;
            let mut joined = cwd.as_os_str().as_bytes().to_vec();
            joined.push(b'/');
            joined.extend_from_slice(path);
            joined
        };
        if absolute != self.root
            && !(absolute.starts_with(&self.root) && absolute.get(self.root.len()) == Some(&b'/'))
        {
            return Ok(None);
        }
        let relative = &absolute[self.root.len()..];
        // Crossing the virtual mount root needs host/namespace joint resolution.
        // Until that is implemented, reject rather than silently clamp or forward.
        let mut depth = 0;
        for part in relative.split(|b| *b == b'/') {
            match part {
                b"" | b"." => (),
                b".." => {
                    if depth == 0 {
                        return Err(Error::NotSupported);
                    }
                    depth -= 1;
                }
                _ => depth += 1,
            }
        }
        CString::new(if relative.is_empty() { b"/" } else { relative })
            .map(Some)
            .map_err(|_| Error::Invalid)
    }

    /// # Safety
    /// Arguments must satisfy the corresponding Linux syscall pointer contracts
    /// throughout this awaited call, including NUL-terminated path buffers.
    pub async unsafe fn dispatch(
        &self,
        number: c_long,
        mut args: [c_long; 6],
    ) -> Result<c_long, Error> {
        // No parent-to-successor lane/OFD handoff exists yet. Reject replacing
        // this client before exec mutates its image; a forked host helper has
        // no namespace authority and may still exec its host executable.
        if number == libc::SYS_execve || number == libc::SYS_execveat {
            return Err(Error::NotSupported);
        }
        if number == libc::SYS_sync || number == libc::SYS_syncfs {
            if number == libc::SYS_syncfs && !self.client.owns_fd(args[0] as i64) {
                return Err(Error::ForwardToKernel);
            }
            if self.process != std::process::id() {
                return Err(Error::Errno(libc::ECHILD));
            }
            self.client.sync_filesystem().await.map_err(errno)?;
            return Ok(0);
        }
        if number == libc::SYS_statfs || number == libc::SYS_fstatfs {
            if number == libc::SYS_statfs {
                if args[0] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                let path = std::ffi::CStr::from_ptr(args[0] as *const libc::c_char).to_bytes();
                let path = self
                    .route(libc::AT_FDCWD as i64, path)?
                    .ok_or(Error::ForwardToKernel)?;
                if self.process != std::process::id() {
                    return Err(Error::Errno(libc::ECHILD));
                }
                self.client
                    .resolve_path(
                        &self.context,
                        path.as_bytes(),
                        &Cred::from_current_process(),
                        true,
                    )
                    .await
                    .map_err(super::syscall::errno)?;
            } else if !self.client.owns_fd(args[0] as i64) {
                return Err(Error::ForwardToKernel);
            }
            if self.process != std::process::id() {
                return Err(Error::Errno(libc::ECHILD));
            }
            if args[1] == 0 {
                return Err(Error::Errno(libc::EFAULT));
            }
            let stat = self
                .client
                .filesystem_stats()
                .await
                .map_err(super::syscall::errno)?;
            std::ptr::write_unaligned(args[1] as *mut libc::statfs, stat);
            return Ok(0);
        }
        if number == libc::SYS_mmap && self.client.owns_fd(args[4] as i64) {
            return Err(Error::NotSupported);
        }
        let mut number = number;
        #[cfg(target_arch = "x86_64")]
        match number {
            libc::SYS_access => {
                number = libc::SYS_faccessat;
                args = [libc::AT_FDCWD as c_long, args[0], args[1], 0, 0, 0];
            }
            libc::SYS_open => {
                number = libc::SYS_openat;
                args = [libc::AT_FDCWD as c_long, args[0], args[1], args[2], 0, 0];
            }
            libc::SYS_mkdir => {
                number = libc::SYS_mkdirat;
                args = [libc::AT_FDCWD as c_long, args[0], args[1], 0, 0, 0];
            }
            libc::SYS_unlink | libc::SYS_rmdir => {
                let flags = if number == libc::SYS_rmdir {
                    libc::AT_REMOVEDIR
                } else {
                    0
                };
                number = libc::SYS_unlinkat;
                args = [libc::AT_FDCWD as c_long, args[0], flags as c_long, 0, 0, 0];
            }
            libc::SYS_stat | libc::SYS_lstat => {
                let flags = if number == libc::SYS_lstat {
                    libc::AT_SYMLINK_NOFOLLOW
                } else {
                    0
                };
                number = libc::SYS_newfstatat;
                args = [
                    libc::AT_FDCWD as c_long,
                    args[0],
                    args[1],
                    flags as c_long,
                    0,
                    0,
                ];
            }
            libc::SYS_link => {
                number = libc::SYS_linkat;
                args = [
                    libc::AT_FDCWD as c_long,
                    args[0],
                    libc::AT_FDCWD as c_long,
                    args[1],
                    0,
                    0,
                ];
            }
            libc::SYS_rename => {
                number = libc::SYS_renameat;
                args = [
                    libc::AT_FDCWD as c_long,
                    args[0],
                    libc::AT_FDCWD as c_long,
                    args[1],
                    0,
                    0,
                ];
            }
            _ => (),
        }
        // Symlink targets are data; only their destination names select a mount.
        if number == libc::SYS_symlinkat {
            if args[2] == 0 {
                return Err(Error::Errno(libc::EFAULT));
            }
            let destination = std::ffi::CStr::from_ptr(args[2] as *const libc::c_char).to_bytes();
            return if self.route(args[1] as i64, destination)?.is_some() {
                Err(Error::NotSupported)
            } else {
                Err(Error::ForwardToKernel)
            };
        }
        #[cfg(target_arch = "x86_64")]
        if number == libc::SYS_symlink {
            if args[1] == 0 {
                return Err(Error::Errno(libc::EFAULT));
            }
            let destination = std::ffi::CStr::from_ptr(args[1] as *const libc::c_char).to_bytes();
            return if self.owns_path(destination)? {
                Err(Error::NotSupported)
            } else {
                Err(Error::ForwardToKernel)
            };
        }
        let cred = Cred::from_current_process();
        let path_call = matches!(
            number,
            libc::SYS_openat
                | libc::SYS_mkdirat
                | libc::SYS_unlinkat
                | libc::SYS_newfstatat
                | libc::SYS_linkat
                | libc::SYS_renameat2
                | libc::SYS_statx
                | libc::SYS_faccessat
                | libc::SYS_faccessat2
                | libc::SYS_readlinkat
                | libc::SYS_fchmodat
                | libc::SYS_utimensat
        ) || Some(number) == crate::BadfsClient::sys_renameat();
        if path_call {
            if args[1] == 0 {
                return Err(Error::Errno(libc::EFAULT));
            }
            let original = std::ffi::CStr::from_ptr(args[1] as *const libc::c_char).to_bytes();
            let first = self.route(args[0] as i64, original)?;
            let second = if two_path_syscall(number) {
                if args[3] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                Some(self.route(
                    args[2] as i64,
                    std::ffi::CStr::from_ptr(args[3] as *const libc::c_char).to_bytes(),
                )?)
            } else {
                None
            };
            if first.is_none() {
                return if second.as_ref().is_some_and(|p| p.is_some()) {
                    Err(Error::Errno(libc::EXDEV))
                } else {
                    Err(Error::ForwardToKernel)
                };
            }
            if second.as_ref().is_some_and(|p| p.is_none()) {
                return Err(Error::Errno(libc::EXDEV));
            }
            if self.process != std::process::id() {
                return Err(Error::Errno(libc::ECHILD));
            }
            let first = first.unwrap();
            args[1] = first.as_ptr() as c_long;
            let second = second.flatten();
            if let Some(second) = &second {
                args[3] = second.as_ptr() as c_long;
            }
            let result = self
                .client
                .dispatch_at_syscall(number, args, &self.context, &cred)
                .await;
            if number == libc::SYS_unlinkat && args[2] == libc::AT_REMOVEDIR as c_long {
                if let Err(error) = &result {
                    if std::env::var_os("BADFS_NAMESPACE_DIAGNOSTICS").is_some() {
                        eprintln!(
                            "BADFS_NAMESPACE_RMDIR_ERROR process={} path={:?} error={:?}",
                            self.process, first, error
                        );
                    }
                }
            }
            return result;
        }
        // Host-only path operations must not accidentally operate on an owned
        // path merely because their namespace implementation is still missing.
        #[cfg(target_arch = "x86_64")]
        if matches!(
            number,
            libc::SYS_access
                | libc::SYS_chdir
                | libc::SYS_truncate
                | libc::SYS_statfs
                | libc::SYS_readlink
                | libc::SYS_chmod
                | libc::SYS_chown
                | libc::SYS_lchown
                | libc::SYS_utime
                | libc::SYS_utimes
        ) {
            if args[0] == 0 {
                return Err(Error::Errno(libc::EFAULT));
            }
            let path = std::ffi::CStr::from_ptr(args[0] as *const libc::c_char).to_bytes();
            return if self.route(libc::AT_FDCWD as i64, path)?.is_some() {
                Err(Error::NotSupported)
            } else {
                Err(Error::ForwardToKernel)
            };
        }
        if self.client.owns_fd(args[0] as i64) && self.process != std::process::id() {
            return Err(Error::Errno(libc::ECHILD));
        }
        self.client.dispatch_fd_syscall(number, args, &cred).await
    }
}
