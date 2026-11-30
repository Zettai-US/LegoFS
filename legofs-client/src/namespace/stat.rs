//! POSIX identity projection keeps the full authority identity internally.
use super::*;
use legofs_common::metadata::metadata::{LinuxStatx, Metadata};
use std::convert::TryInto;

impl NamespaceClient {
    /// Sum disjoint authority pools. Concurrent allocations need not share one
    /// cluster-wide cut; this advisory query never authorizes allocation.
    pub async fn filesystem_stats(&self) -> Result<libc::statfs, NamespaceClientError> {
        use legofs_common::fs_ops::{FsOp, FsResponse};
        let replies =
            futures::future::join_all(self.endpoints.values().map(|peer| peer.call(FsOp::StatFs)))
                .await;
        let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
        stat.f_bsize = 4096;
        stat.f_frsize = 4096;
        stat.f_namelen = 255;
        for reply in replies {
            let FsResponse::StatFs(peer) = reply.map_err(NamespaceClientError::Transport)? else {
                return Err(NamespaceClientError::UnexpectedResponse);
            };
            if peer.block_size != 4096
                || peer.max_name_len != 255
                || peer.bfree > peer.blocks
                || peer.bavail > peer.bfree
            {
                return Err(NamespaceClientError::UnexpectedResponse);
            }
            stat.f_blocks = stat
                .f_blocks
                .checked_add(peer.blocks)
                .ok_or(NamespaceClientError::UnexpectedResponse)?;
            stat.f_bfree = stat
                .f_bfree
                .checked_add(peer.bfree)
                .ok_or(NamespaceClientError::UnexpectedResponse)?;
            stat.f_bavail = stat
                .f_bavail
                .checked_add(peer.bavail)
                .ok_or(NamespaceClientError::UnexpectedResponse)?;
        }
        Ok(stat)
    }
}

#[derive(Debug, Clone)]
pub struct NamespaceFileStat {
    pub file: FileId,
    pub metadata: Metadata,
    pub inode_number: u64,
}
pub(super) fn posix_inode_number(
    manifest: &NamespaceManifest,
    file: FileId,
) -> Result<u64, NamespaceClientError> {
    manifest
        .validate_file_id(file)
        .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
    let rank = manifest
        .authorities()
        .binary_search(&file.home_authority)
        .map_err(|_| NamespaceClientError::UnexpectedResponse)? as u64;
    // The manifest is immutable, so this injective interleaving is stable
    // across clients/restarts. No hash collision or lossy inode truncation.
    let inode_number = file
        .local_ino
        .checked_sub(1)
        .and_then(|n| n.checked_mul(manifest.authorities().len() as u64))
        .and_then(|n| n.checked_add(rank + 1))
        .ok_or(NamespaceClientError::Filesystem(Error::Errno(
            libc::EOVERFLOW,
        )))?;
    Ok(inode_number)
}

impl NamespaceFileStat {
    pub(super) fn new(
        manifest: &NamespaceManifest,
        file: FileId,
        metadata: Metadata,
    ) -> Result<Self, NamespaceClientError> {
        let inode_number = posix_inode_number(manifest, file)?;
        Ok(Self {
            file,
            metadata,
            inode_number,
        })
    }

    pub fn to_stat(&self) -> Result<libc::stat, NamespaceClientError> {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        self.metadata.set_stat(&mut stat);
        stat.st_ino = self
            .inode_number
            .try_into()
            .map_err(|_| NamespaceClientError::Filesystem(Error::Errno(libc::EOVERFLOW)))?;
        stat.st_size = self
            .metadata
            .size
            .try_into()
            .map_err(|_| NamespaceClientError::Filesystem(Error::Errno(libc::EOVERFLOW)))?;
        Ok(stat)
    }

    pub fn to_statx(&self) -> LinuxStatx {
        let mut stat: LinuxStatx = unsafe { std::mem::zeroed() };
        self.metadata.set_statx(&mut stat);
        stat.stx_ino = self.inode_number;
        stat
    }
}

impl NamespaceClient {
    /// Resolve ancestors with search permission, then stat the final object.
    /// A directory's own search permission is not required to read its stat.
    pub async fn stat_path(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        follow_final_symlink: bool,
    ) -> Result<NamespaceFileStat, NamespaceClientError> {
        let resolved = self
            .resolve_path(context, path, cred, follow_final_symlink)
            .await?;
        self.stat_resolved(resolved, cred).await
    }

    pub(super) async fn stat_resolved(
        &self,
        resolved: NamespaceResolvedPath,
        cred: &Cred,
    ) -> Result<NamespaceFileStat, NamespaceClientError> {
        let metadata = if resolved.inode.metadata.is_dir() {
            let directory =
                DirectoryHandle::new(&self.manifest, resolved.file, resolved.inode.control_epoch)
                    .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
            self.directory_attributes(&directory, cred, false)
                .await?
                .inode
                .metadata
        } else {
            resolved.inode.metadata
        };
        NamespaceFileStat::new(&self.manifest, resolved.file, metadata)
    }

    /// Return the raw symlink bytes. The syscall adapter handles truncation to
    /// the caller's buffer; no NUL is added and no UTF-8 conversion is performed.
    pub async fn readlink_path(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
    ) -> Result<Vec<u8>, NamespaceClientError> {
        let resolved = self.resolve_path(context, path, cred, false).await?;
        if !resolved.inode.metadata.is_symlink() {
            return Err(NamespaceClientError::Filesystem(Error::Invalid));
        }
        resolved
            .inode
            .symlink_target
            .ok_or(NamespaceClientError::UnexpectedResponse)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn posix_identity_is_injective_stable_and_checked() {
        let manifest = NamespaceManifest::new([7; 16], 3, &[0, 1, 2, 3]).unwrap();
        let reopened = NamespaceManifest::decode(&manifest.encode()).unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for &home_authority in manifest.authorities() {
            for local_ino in [1, 2, 100, u64::MAX / 4] {
                let file = FileId {
                    home_authority,
                    home_generation: 3,
                    local_ino,
                };
                let metadata = Metadata::new_file(0o600, 1, 1, 0);
                let one = NamespaceFileStat::new(&manifest, file, metadata.clone()).unwrap();
                let two = NamespaceFileStat::new(&reopened, file, metadata).unwrap();
                assert!(seen.insert(one.inode_number));
                assert_eq!(one.inode_number, two.inode_number);
                assert_eq!(one.to_stat().unwrap().st_ino, one.to_statx().stx_ino);
            }
        }
        let file = FileId {
            home_authority: 3,
            home_generation: 3,
            local_ino: u64::MAX,
        };
        assert!(matches!(
            NamespaceFileStat::new(&manifest, file, Metadata::new_file(0o600, 1, 1, 0)),
            Err(NamespaceClientError::Filesystem(Error::Errno(
                libc::EOVERFLOW
            )))
        ));
        let file = FileId {
            local_ino: 1,
            ..file
        };
        let mut metadata = Metadata::new_file(0o600, 1, 1, 0);
        metadata.size = usize::MAX;
        let huge = NamespaceFileStat::new(&manifest, file, metadata).unwrap();
        assert!(huge.to_stat().is_err());
        assert_eq!(huge.to_statx().stx_blocks, (usize::MAX / 512 + 1) as u64);
    }
}
