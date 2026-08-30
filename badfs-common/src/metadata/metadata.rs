use crate::file::FileType;

/// File metadata (inode-equivalent).
///
/// Mirrors POSIX `struct stat` closely enough for the syscall surface BadFS
/// intercepts. Time fields are seconds since Unix epoch.
use serde::{Deserialize, Serialize};
pub const CHUNK_SIZE: usize = 0x80000;
pub const STATX_BASIC_STATS: u32 = 0x0000_07ff;

/// Linux's stable 256-byte statx ABI. Some libc targets, including RV64
/// musl, intentionally do not expose `libc::statx`, so the wire-facing
/// syscall shim owns this layout instead of depending on a libc typedef.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct LinuxStatxTimestamp {
    pub tv_sec: i64,
    pub tv_nsec: u32,
    pub reserved: i32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct LinuxStatx {
    pub stx_mask: u32,
    pub stx_blksize: u32,
    pub stx_attributes: u64,
    pub stx_nlink: u32,
    pub stx_uid: u32,
    pub stx_gid: u32,
    pub stx_mode: u16,
    pub spare0: u16,
    pub stx_ino: u64,
    pub stx_size: u64,
    pub stx_blocks: u64,
    pub stx_attributes_mask: u64,
    pub stx_atime: LinuxStatxTimestamp,
    pub stx_btime: LinuxStatxTimestamp,
    pub stx_ctime: LinuxStatxTimestamp,
    pub stx_mtime: LinuxStatxTimestamp,
    pub stx_rdev_major: u32,
    pub stx_rdev_minor: u32,
    pub stx_dev_major: u32,
    pub stx_dev_minor: u32,
    pub stx_mnt_id: u64,
    pub stx_dio_mem_align: u32,
    pub stx_dio_offset_align: u32,
    pub stx_subvol: u64,
    pub stx_atomic_write_unit_min: u32,
    pub stx_atomic_write_unit_max: u32,
    pub stx_atomic_write_segments_max: u32,
    pub stx_dio_read_offset_align: u32,
    pub spare3: [u64; 9],
}

#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize)]
pub struct Metadata {
    /// Stable inode/layout identity. Zero is accepted on the wire for a new
    /// object and is replaced by the authoritative metadata server.
    pub ino: u64,
    /// Namespace authority that owns the stable inode identity when this
    /// metadata record is a remote dentry alias. `None` means the inode is
    /// local to the authority serving this name (the common fast path).
    #[serde(default)]
    pub home_authority: Option<u32>,
    /// Durable generation of the inode-home allocation namespace.  Local
    /// dentries may use zero as an in-memory shorthand for the serving
    /// authority's current format generation.  A remote alias must carry a
    /// nonzero value so `(home_authority, home_generation, ino)` remains a
    /// complete `FileId` after further renames and recovery.
    #[serde(default)]
    pub home_generation: u32,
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
            home_authority: None,
            home_generation: 0,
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
            home_authority: None,
            home_generation: 0,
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
            home_authority: None,
            home_generation: 0,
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

    pub fn bind_remote_home(&mut self, authority: u32, generation: u32) -> bool {
        if generation == 0 {
            return false;
        }
        match self.home_authority {
            None => {
                self.home_authority = Some(authority);
                self.home_generation = generation;
                true
            }
            Some(existing) => existing == authority && self.home_generation == generation,
        }
    }

    pub fn has_complete_remote_home(&self) -> bool {
        self.home_authority.is_none() || self.home_generation != 0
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
    pub fn set_statx(&self, statx: &mut LinuxStatx) {
        *statx = unsafe { std::mem::zeroed() };
        statx.stx_mask = STATX_BASIC_STATS;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_statx_layout_is_the_kernel_abi_size() {
        assert_eq!(std::mem::size_of::<LinuxStatxTimestamp>(), 16);
        assert_eq!(std::mem::size_of::<LinuxStatx>(), 256);
    }
}
