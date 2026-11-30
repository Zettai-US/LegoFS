//! Path ABI for requests already selected into the mounted namespace.
use super::syscall::errno;
use super::*;
use libc::c_long;

impl NamespaceClient {
    /// Dispatch namespace-relative `*at` syscalls. Mount selection and translation
    /// precede this method; path arguments are raw bytes, never UTF-8-normalized.
    ///
    /// # Safety
    /// Path pointers must reference readable NUL-terminated strings. Output
    /// pointers must remain valid and exclusively writable through completion.
    pub async unsafe fn dispatch_at_syscall(
        &self,
        number: c_long,
        args: [c_long; 6],
        context: &NamespacePathContext,
        cred: &Cred,
    ) -> Result<c_long, Error> {
        match number {
            libc::SYS_faccessat | libc::SYS_faccessat2 => {
                let path = path(args[1])?;
                let mode = args[2] as i32;
                let flags = if number == libc::SYS_faccessat2 {
                    args[3] as i32
                } else {
                    0
                };
                if mode & !(libc::R_OK | libc::W_OK | libc::X_OK) != 0
                    || flags & !(libc::AT_EACCESS | libc::AT_SYMLINK_NOFOLLOW | libc::AT_EMPTY_PATH)
                        != 0
                {
                    return Err(Error::Invalid);
                }
                let caller = access_credentials(flags & libc::AT_EACCESS != 0)?;
                let stat = self
                    .statat_fd(
                        args[0] as i64,
                        context,
                        &path,
                        &caller,
                        flags & (libc::AT_SYMLINK_NOFOLLOW | libc::AT_EMPTY_PATH),
                    )
                    .await
                    .map_err(errno)?;
                let metadata = stat.metadata;
                if !caller.check_access(metadata.mode, metadata.uid, metadata.gid, mode as u32)
                    || (caller.is_root()
                        && mode & libc::X_OK != 0
                        && !metadata.is_dir()
                        && metadata.mode & 0o111 == 0)
                {
                    return Err(Error::PermissionDenied);
                }
                Ok(0)
            }
            libc::SYS_openat => {
                let path = path(args[1])?;
                self.openat_fd(
                    args[0] as i64,
                    context,
                    &path,
                    cred,
                    args[2] as i32,
                    args[3] as u32,
                )
                .await
                .map(|fd| fd as c_long)
                .map_err(errno)
            }
            libc::SYS_mkdirat => {
                let path = path(args[1])?;
                self.mkdirat_fd(args[0] as i64, context, &path, cred, args[2] as u32)
                    .await
                    .map(|_| 0)
                    .map_err(errno)
            }
            libc::SYS_unlinkat => {
                let path = path(args[1])?;
                self.unlinkat_fd(args[0] as i64, context, &path, cred, args[2] as i32)
                    .await
                    .map(|()| 0)
                    .map_err(errno)
            }
            libc::SYS_newfstatat => {
                let path = path(args[1])?;
                if args[2] == 0 {
                    return Err(Error::Errno(libc::EFAULT));
                }
                let stat = self
                    .statat_fd(args[0] as i64, context, &path, cred, args[3] as i32)
                    .await
                    .map_err(errno)?
                    .to_stat()
                    .map_err(errno)?;
                std::ptr::write_unaligned(args[2] as *mut libc::stat, stat);
                Ok(0)
            }
            number if Some(number) == crate::LegofsClient::sys_renameat() => {
                let old = path(args[1])?;
                let new = path(args[3])?;
                self.renameat_fd(args[0] as i64, &old, args[2] as i64, &new, context, cred)
                    .await
                    .map(|()| 0)
                    .map_err(errno)
            }
            _ => Err(Error::NotSupported),
        }
    }
}
fn access_credentials(effective: bool) -> Result<Cred, Error> {
    // access uses real IDs; AT_EACCESS uses effective IDs. Supplementary groups
    // still participate. A concurrent group-list change fails rather than
    // silently checking an incomplete credential set.
    unsafe {
        let count = libc::getgroups(0, std::ptr::null_mut());
        if count < 0 {
            return Err(Error::Io);
        }
        let mut groups = vec![0; count as usize];
        if count > 0 {
            let actual = libc::getgroups(count, groups.as_mut_ptr());
            if actual < 0 {
                return Err(Error::Io);
            }
            groups.truncate(actual as usize);
        }
        Ok(Cred {
            uid: if effective {
                libc::geteuid()
            } else {
                libc::getuid()
            },
            gid: if effective {
                libc::getegid()
            } else {
                libc::getgid()
            },
            groups,
        })
    }
}
unsafe fn path(pointer: c_long) -> Result<Vec<u8>, Error> {
    if pointer == 0 {
        return Err(Error::Errno(libc::EFAULT));
    }
    let bytes = std::ffi::CStr::from_ptr(pointer as *const libc::c_char).to_bytes();
    if bytes.len() >= 4096 {
        return Err(Error::Errno(libc::ENAMETOOLONG));
    }
    Ok(bytes.to_vec())
}
