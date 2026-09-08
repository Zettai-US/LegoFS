use serde::{Deserialize, Serialize};

#[repr(i32)]
#[derive(thiserror::Error, Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum Error {
    #[error("file not found")]
    NotFound,
    #[error("not dir")]
    NotDir,
    #[error("is a directory")]
    IsDir,
    #[error("already exists")]
    Exists,
    #[error("permission denied")]
    PermissionDenied,
    #[error("directory not empty")]
    NotEmpty,
    #[error("invalid argument")]
    Invalid,
    #[error("io error")]
    Io,
    #[error("not supported")]
    NotSupported,
    #[error("no space left on device")]
    NoSpace,
    #[error("forward to kernel")]
    ForwardToKernel,
    #[error("errno {0}")]
    Errno(i32),
}

impl Error {
    /// Map to the negative errno value a syscall should return to the kernel.
    pub fn to_errno(self) -> i32 {
        match self {
            Error::NotFound => libc::ENOENT,
            Error::NotDir => libc::ENOTDIR,
            Error::IsDir => libc::EISDIR,
            Error::Exists => libc::EEXIST,
            Error::PermissionDenied => libc::EACCES,
            Error::NotEmpty => libc::ENOTEMPTY,
            Error::Invalid => libc::EINVAL,
            Error::Io => libc::EIO,
            Error::NotSupported => libc::ENOTSUP,
            Error::NoSpace => libc::ENOSPC,
            Error::ForwardToKernel => libc::ENOSYS,
            Error::Errno(e) => e,
        }
    }
}
