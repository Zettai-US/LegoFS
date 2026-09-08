//! Identity-relative namespace commands and byte-path resolution. A stable
//! directory handle names an inode across renames; it is neither a pathname
//! cache nor an open-file description. POSIX syscall/OFD integration remains
//! separate from these protocol operations.

mod enumeration;
mod path;
pub use enumeration::NamespaceDirectoryReader;
pub use path::{NamespacePathContext, NamespaceResolvedPath};

use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::Arc;

use crate::cxl_serving::{CxlServingClient, CxlServingClientError};
use badfs_common::cred::Cred;
use badfs_common::error::Error;
use badfs_common::namespace::{
    DirectoryHandle, NamespaceInode, NamespaceManifest, NamespaceOp, NamespaceReply,
};
use badfs_common::serving_transport::internal::FileId;

#[derive(Debug)]
pub enum NamespaceClientError {
    Configuration,
    Transport(CxlServingClientError),
    Filesystem(Error),
    UnexpectedResponse,
}

/// A complete gather, exact while quiescent, with per-authority versions.
/// Concurrent mutations may be observed at different cuts; this is not an
/// emptiness proof or an atomic distributed snapshot and cannot authorize rmdir.
#[derive(Debug)]
pub struct DirectoryStat {
    pub inode: NamespaceInode,
    pub entries: u64,
    pub versions: Vec<(u32, u64)>,
}

/// Endpoint keys are negotiated authority identities, never vector positions.
/// Requests visit the selected owner only; no directory broadcast or automatic
/// retry/legacy fallback is hidden by this API.
pub struct NamespaceClient {
    manifest: NamespaceManifest,
    endpoints: HashMap<u32, Arc<CxlServingClient>>,
}

impl NamespaceClient {
    pub fn new(
        manifest: NamespaceManifest,
        endpoints: Vec<(u32, Arc<CxlServingClient>)>,
    ) -> Result<Self, NamespaceClientError> {
        let ids: Vec<_> = endpoints.iter().map(|(id, _)| *id).collect();
        manifest
            .verify_membership(&ids)
            .map_err(|_| NamespaceClientError::Configuration)?;
        Ok(Self {
            manifest,
            endpoints: endpoints.into_iter().collect(),
        })
    }

    async fn command(
        &self,
        authority: u32,
        operation: NamespaceOp,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.endpoints
            .get(&authority)
            .ok_or(NamespaceClientError::Configuration)?
            .namespace_command(operation)
            .await
            .map_err(NamespaceClientError::Transport)?
            .map_err(NamespaceClientError::Filesystem)
    }

    fn owner(&self, directory: &DirectoryHandle, name: &[u8]) -> Result<u32, NamespaceClientError> {
        directory
            .route(&self.manifest, name)
            .map(|route| route.authority)
            .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))
    }

    pub async fn root_handle(&self) -> Result<DirectoryHandle, NamespaceClientError> {
        match self.read_inode(self.manifest.root()).await? {
            NamespaceReply::Inode(inode) if inode.metadata.is_dir() => {
                DirectoryHandle::new(&self.manifest, self.manifest.root(), inode.control_epoch)
                    .map_err(|_| NamespaceClientError::UnexpectedResponse)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn lookup_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.command(
            self.owner(directory, name)?,
            NamespaceOp::Lookup {
                directory: directory.clone(),
                name: name.to_vec(),
                cred: cred.clone(),
            },
        )
        .await
    }

    pub async fn create_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
        mode: u32,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.command(
            self.owner(directory, name)?,
            NamespaceOp::CreateFile {
                directory: directory.clone(),
                name: name.to_vec(),
                cred: cred.clone(),
                mode,
            },
        )
        .await
    }

    pub async fn mkdir_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
        mode: u32,
    ) -> Result<DirectoryHandle, NamespaceClientError> {
        match self
            .command(
                self.owner(directory, name)?,
                NamespaceOp::CreateDirectory {
                    directory: directory.clone(),
                    name: name.to_vec(),
                    cred: cred.clone(),
                    mode,
                },
            )
            .await?
        {
            NamespaceReply::Entry {
                file,
                inode: Some(inode),
            } if inode.metadata.is_dir() && inode.parent == Some(directory.file()) => {
                DirectoryHandle::new(&self.manifest, file, inode.control_epoch)
                    .map_err(|_| NamespaceClientError::UnexpectedResponse)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn unlink_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.command(
            self.owner(directory, name)?,
            NamespaceOp::UnlinkFile {
                directory: directory.clone(),
                name: name.to_vec(),
                cred: cred.clone(),
            },
        )
        .await
    }

    /// Only queries fan out. A missing, frozen or stale authority fails the
    /// entire gather; normal creates and unlinks still visit one selected shard.
    /// This directory-handle API requires search permission, like lookup_at.
    pub async fn directory_stat(
        &self,
        directory: &DirectoryHandle,
        cred: &Cred,
    ) -> Result<DirectoryStat, NamespaceClientError> {
        directory
            .validate(&self.manifest, directory.control_epoch())
            .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?;
        let replies =
            futures::future::join_all(self.manifest.authorities().iter().map(|&authority| {
                self.command(
                    authority,
                    NamespaceOp::ReadDirectoryAttributes {
                        directory: directory.clone(),
                        cred: cred.clone(),
                    },
                )
            }))
            .await;
        let mut entries = 0u64;
        let mut subdirectories = 0u64;
        let mut modified_at: Option<i64> = None;
        let mut versions = Vec::with_capacity(replies.len());
        let mut base = None;
        for (&expected, reply) in self.manifest.authorities().iter().zip(replies) {
            match reply? {
                NamespaceReply::DirectoryAttributes {
                    directory: returned,
                    authority,
                    attributes,
                    inode,
                } if returned == *directory && authority == expected => {
                    if attributes.subdirectories > attributes.entries
                        || (attributes.version == 0
                            && (attributes.entries != 0 || attributes.modified_at.is_some()))
                        || (attributes.version != 0 && attributes.modified_at.is_none())
                    {
                        return Err(NamespaceClientError::UnexpectedResponse);
                    }
                    entries = entries.checked_add(attributes.entries).ok_or(
                        NamespaceClientError::Filesystem(Error::Errno(libc::EOVERFLOW)),
                    )?;
                    subdirectories = subdirectories
                        .checked_add(attributes.subdirectories)
                        .ok_or(NamespaceClientError::Filesystem(Error::Errno(
                            libc::EOVERFLOW,
                        )))?;
                    if let Some(time) = attributes.modified_at {
                        modified_at = Some(modified_at.map_or(time, |t| t.max(time)));
                    }
                    versions.push((authority, attributes.version));
                    if authority == directory.file().home_authority {
                        let inode = inode.ok_or(NamespaceClientError::UnexpectedResponse)?;
                        if inode.control_epoch != directory.control_epoch()
                            || !inode.metadata.is_dir()
                            || inode.metadata.ino != directory.file().local_ino
                            || inode.metadata.home_authority != Some(authority)
                            || inode.metadata.home_generation != directory.file().home_generation
                        {
                            return Err(NamespaceClientError::UnexpectedResponse);
                        }
                        base = Some(inode);
                    } else if inode.is_some() {
                        return Err(NamespaceClientError::UnexpectedResponse);
                    }
                }
                _ => return Err(NamespaceClientError::UnexpectedResponse),
            }
        }
        let mut inode = base.ok_or(NamespaceClientError::UnexpectedResponse)?;
        inode.metadata.nlink = u32::try_from(subdirectories)
            .ok()
            .and_then(|n| n.checked_add(2))
            .ok_or(NamespaceClientError::Filesystem(Error::Errno(
                libc::EOVERFLOW,
            )))?;
        if let Some(time) = modified_at {
            inode.metadata.mtime = inode.metadata.mtime.max(time);
            inode.metadata.ctime = inode.metadata.ctime.max(time);
        }
        // Directory byte size is filesystem-specific; preserve the home value.
        Ok(DirectoryStat {
            inode,
            entries,
            versions,
        })
    }

    pub async fn read_inode(&self, file: FileId) -> Result<NamespaceReply, NamespaceClientError> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?;
        self.command(file.home_authority, NamespaceOp::ReadInode { file })
            .await
    }
}
