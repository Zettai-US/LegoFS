//! Local lifecycle recovery boundary for the identity namespace. This does not
//! authorize serving/recovery or verify a physical backend: runtime must check
//! its gate and pool binding before using the backend factory.
use super::{NamespaceJournal, NamespaceManifest};
use crate::{
    backend::BlockBackend,
    error::Error,
    lifecycle::{LifecycleFileInfo, LifecycleStore},
    serving_transport::internal::FileId,
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
};

const MAGIC: &[u8; 8] = b"LGNL0002";
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn identity(
    manifest: &NamespaceManifest,
    authority: u32,
    pool_binding: [u8; 32],
) -> io::Result<Vec<u8>> {
    if !manifest.authorities().contains(&authority) {
        return Err(invalid(
            "lifecycle authority is outside namespace membership",
        ));
    }
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&manifest.fingerprint());
    bytes.extend_from_slice(&authority.to_le_bytes());
    bytes.extend_from_slice(&pool_binding);
    Ok(bytes)
}
fn lock_directory(path: &Path) -> io::Result<(File, PathBuf)> {
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    // SAFETY: directory owns the live descriptor. Keep it until after store drop.
    if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // Pin relative state access to the locked directory even if renamed. This
    // is a Linux runtime, like the shared-region backend it will accompany.
    let pinned = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));
    Ok((directory, pinned))
}

pub struct NamespaceLifecycleStorage {
    // Drop the store before releasing the directory lock.
    store: LifecycleStore,
    manifest: NamespaceManifest,
    authority: u32,
    _directory: File,
}
/// Read-only identity validation plus exclusive ownership, held across serving
/// gate admission. Dropping this object never starts lifecycle recovery.
pub struct NamespaceLifecyclePrepared {
    manifest: NamespaceManifest,
    authority: u32,
    max_extents: usize,
    directory: File,
    pinned: PathBuf,
}
impl NamespaceLifecyclePrepared {
    pub fn open(
        self,
        backend: impl FnOnce() -> io::Result<Arc<dyn BlockBackend>>,
    ) -> io::Result<NamespaceLifecycleStorage> {
        let store = LifecycleStore::open_bounded(
            backend()?,
            self.pinned.join("state"),
            self.pinned.join("trace.jsonl"),
            "namespace",
            false,
            self.max_extents,
        )
        .map_err(|error| io::Error::other(format!("namespace lifecycle recovery: {error:?}")))?;
        Ok(NamespaceLifecycleStorage {
            store,
            manifest: self.manifest,
            authority: self.authority,
            _directory: self.directory,
        })
    }
}
impl NamespaceLifecycleStorage {
    /// Offline formatting only. Never adopt an existing directory, even empty.
    /// An interrupted format is rejected by open; it is not recovery authority.
    pub fn format_new(
        path: &Path,
        manifest: &NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
    ) -> io::Result<()> {
        let bytes = identity(manifest, authority, pool_binding)?;
        std::fs::create_dir(path)?;
        let (directory, pinned) = lock_directory(path)?;
        let mut marker = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(pinned.join("identity"))?;
        marker.write_all(&bytes)?;
        marker.sync_all()?;
        directory.sync_all()?;
        File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?
        .sync_all()
    }

    /// Verify identity and ownership before invoking a possibly mutating backend
    /// factory, then recover the existing lifecycle protocol inside that domain.
    pub fn open(
        path: &Path,
        manifest: NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
        max_extents: usize,
        backend: impl FnOnce() -> io::Result<Arc<dyn BlockBackend>>,
    ) -> io::Result<Self> {
        Self::prepare(path, manifest, authority, pool_binding, max_extents)?.open(backend)
    }

    pub fn prepare(
        path: &Path,
        manifest: NamespaceManifest,
        authority: u32,
        pool_binding: [u8; 32],
        max_extents: usize,
    ) -> io::Result<NamespaceLifecyclePrepared> {
        let expected = identity(&manifest, authority, pool_binding)?;
        if max_extents == 0 {
            return Err(invalid("zero lifecycle extent limit"));
        }
        let (directory, pinned) = lock_directory(path)?;
        let mut marker = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(pinned.join("identity"))?;
        if !marker.metadata()?.is_file() || marker.metadata()?.len() != expected.len() as u64 {
            return Err(invalid("invalid lifecycle identity file"));
        }
        let mut stored = vec![0; expected.len()];
        marker.read_exact(&mut stored)?;
        if stored != expected {
            return Err(invalid("lifecycle namespace identity mismatch"));
        }
        // The underlying lifecycle opener predates identity namespaces. Do not
        // let pre-existing links redirect its snapshot, WAL or diagnostic trace.
        for name in ["state", "state.wal", "trace.jsonl"] {
            match std::fs::symlink_metadata(pinned.join(name)) {
                Ok(metadata) if !metadata.is_file() || metadata.nlink() != 1 => {
                    return Err(invalid(
                        "lifecycle state entry is not an exclusive regular file",
                    ));
                }
                Ok(_) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        Ok(NamespaceLifecyclePrepared {
            manifest,
            authority,
            max_extents,
            directory,
            pinned,
        })
    }

    pub fn matches_namespace(&self, manifest: &NamespaceManifest, authority: u32) -> bool {
        &self.manifest == manifest && self.authority == authority
    }

    fn local_id(&self, file: FileId) -> Result<u64, Error> {
        // Lifecycle reserves the high half for remote shards and its arena.
        if file.validate().is_err()
            || file.local_ino >= (1u64 << 63)
            || file.home_authority != self.authority
            || file.home_generation != self.manifest.format_generation()
        {
            return Err(Error::Invalid);
        }
        Ok(file.local_ino)
    }

    /// Call after namespace admission. Only the accepted home inode authorizes
    /// materialization, never a local name scan. The namespace WAL already owns
    /// empty-file recovery, so this adds no second synchronous durability cut.
    pub fn materialize(&self, journal: &NamespaceJournal, file: FileId) -> Result<(), Error> {
        let local = self.local_id(file)?;
        let shard = journal.state().map_err(|_| Error::Io)?;
        if shard.manifest() != &self.manifest || shard.authority() != self.authority {
            return Err(Error::Invalid);
        }
        let inode = shard
            .inode(file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        if inode.value.metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32
            || inode.value.symlink_target.is_some()
        {
            return Err(Error::Invalid);
        }
        self.store.ensure_files_deferred(&[(
            local,
            format!(
                "inode:{}:{}:{}",
                file.home_authority, file.home_generation, local
            ),
        )])
    }

    pub fn file_info(&self, file: FileId) -> Result<LifecycleFileInfo, Error> {
        self.store.file_info(self.local_id(file)?)
    }
}
