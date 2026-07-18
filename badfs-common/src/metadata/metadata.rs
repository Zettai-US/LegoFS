use crate::file::FileType;

/// File metadata (inode-equivalent).
///
/// Mirrors POSIX `struct stat` closely enough for the syscall surface BadFS
/// intercepts. Time fields are seconds since Unix epoch.
use serde::{Deserialize, Serialize};
pub const CHUNK_SIZE: usize = 0x80000;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Metadata {
    /// Stable inode/layout identity. Zero is accepted on the wire for a new
    /// object and is replaced by the authoritative metadata server.
    pub ino: u64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: usize,
    pub atime: i64,
    pub mtime: i64,
    pub ctime: i64,
    /// Exact link text for symlinks; absent for regular files/directories.
    pub symlink_target: Option<String>,
}

impl Metadata {
    pub fn new_file(mode: u32, uid: u32, gid: u32, now: i64) -> Self {
        Self {
            ino: 0,
            mode: mode | libc::S_IFREG as u32,
            uid,
            gid,
            nlink: 1,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            symlink_target: None,
        }
    }

    pub fn new_dir(mode: u32, uid: u32, gid: u32, now: i64) -> Self {
        Self {
            ino: 0,
            mode: mode | libc::S_IFDIR as u32,
            uid,
            gid,
            nlink: 2,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            symlink_target: None,
        }
    }

    pub fn new_symlink(target: String, uid: u32, gid: u32, now: i64) -> Self {
        Self {
            ino: 0,
            mode: libc::S_IFLNK as u32 | 0o777,
            uid,
            gid,
            nlink: 1,
            size: target.as_bytes().len(),
            atime: now,
            mtime: now,
            ctime: now,
            symlink_target: Some(target),
        }
    }

    pub fn get_file_type(&self) -> FileType {
        match self.mode & libc::S_IFMT as u32 {
            value if value == libc::S_IFREG as u32 => FileType::Regular,
            value if value == libc::S_IFLNK as u32 => FileType::Symlink,
            _ => FileType::Directory,
        }
    }

    pub fn is_dir(&self) -> bool {
        self.mode & libc::S_IFMT as u32 == libc::S_IFDIR as u32
    }

    pub fn is_symlink(&self) -> bool {
        self.mode & libc::S_IFMT as u32 == libc::S_IFLNK as u32
    }

    pub fn set_stat(&self, stat: &mut libc::stat) {
        stat.st_dev = 0;
        stat.st_ino = self.ino as _;
        stat.st_nlink = self.nlink as _;
        stat.st_mode = self.mode as _;
        stat.st_uid = self.uid as _;
        stat.st_gid = self.gid as _;
        stat.st_rdev = 0;
        stat.st_size = self.size as _;
        stat.st_blksize = CHUNK_SIZE as _;
        stat.st_blocks = ((self.size + 511) / 512) as _;
        stat.st_atime = self.atime as _;
        stat.st_atime_nsec = 0;
        stat.st_mtime = self.mtime as _;
        stat.st_mtime_nsec = 0;
        stat.st_ctime = self.ctime as _;
        stat.st_ctime_nsec = 0;
    }

    #[cfg(target_os = "linux")]
    pub fn set_statx(&self, statx: &mut libc::statx) {
        *statx = unsafe { std::mem::zeroed() };
        statx.stx_mask = libc::STATX_BASIC_STATS;
        statx.stx_blksize = CHUNK_SIZE as _;
        statx.stx_nlink = self.nlink as _;
        statx.stx_uid = self.uid as _;
        statx.stx_gid = self.gid as _;
        statx.stx_mode = self.mode as _;
        statx.stx_ino = self.ino;
        statx.stx_size = self.size as _;
        statx.stx_blocks = ((self.size + 511) / 512) as _;
        statx.stx_atime.tv_sec = self.atime as _;
        statx.stx_mtime.tv_sec = self.mtime as _;
        statx.stx_ctime.tv_sec = self.ctime as _;
    }
}
