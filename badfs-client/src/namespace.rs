//! Identity-relative namespace commands. A stable directory handle is analogous
//! to a directory FD, not a cached pathname resolution: using it after rename
//! still names that directory. Full POSIX pathname/symlink resolution and peer
//! bootstrap negotiation are separate integration steps.

use std::collections::HashMap;
use std::sync::Arc;

use crate::cxl_serving::{CxlServingClient, CxlServingClientError};
use badfs_common::cred::Cred;
use badfs_common::error::Error;
use badfs_common::namespace::{DirectoryHandle, NamespaceManifest, NamespaceOp, NamespaceReply};
use badfs_common::serving_transport::internal::FileId;

#[derive(Debug)]
pub enum NamespaceClientError {
    Configuration,
    Transport(CxlServingClientError),
    Filesystem(Error),
    UnexpectedResponse,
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

    pub async fn read_inode(&self, file: FileId) -> Result<NamespaceReply, NamespaceClientError> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?;
        self.command(file.home_authority, NamespaceOp::ReadInode { file })
            .await
    }
}
