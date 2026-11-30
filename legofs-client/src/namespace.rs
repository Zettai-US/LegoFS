//! Identity-relative namespace commands and byte-path resolution. A stable
//! directory handle names an inode across renames; it is neither a pathname
//! cache nor an open-file description. POSIX syscall/OFD integration remains
//! separate from these protocol operations.

mod mount;
pub use mount::NamespaceMount;
mod config;
pub use config::{NamespaceClientConfig, NamespaceClientEndpoint};
mod descriptors;
mod dirents;
mod enumeration;
pub use dirents::NamespaceDirectoryStream;
mod opening;
mod path;
mod payload;
mod stat;
mod syscall;
mod syscall_path;
pub use enumeration::NamespaceDirectoryReader;
pub use path::{NamespacePathContext, NamespaceResolvedPath};
pub use stat::NamespaceFileStat;

use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::Arc;

use crate::cxl_serving::{CxlServingClient, CxlServingClientError};
use legofs_common::cred::Cred;
use legofs_common::error::Error;
use legofs_common::namespace::{
    DirectoryHandle, NamespaceInode, NamespaceManifest, NamespaceOp, NamespaceReply,
};
use legofs_common::serving_transport::internal::FileId;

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
    descriptors: legofs_common::fd_table::fd_table::HashmapFDTable,
    directory_streams: dirents::DirectoryStreams,
    endpoints: HashMap<u32, Arc<CxlServingClient>>,
}

impl NamespaceClient {
    pub async fn sync_filesystem(&self) -> Result<(), NamespaceClientError> {
        let replies = futures::future::join_all(self.manifest.authorities().iter().map(
            |&authority| async move {
                match self.command(authority, NamespaceOp::SyncFilesystem).await? {
                    NamespaceReply::FilesystemSynced { authority: actual }
                        if actual == authority =>
                    {
                        Ok(())
                    }
                    _ => Err(NamespaceClientError::UnexpectedResponse),
                }
            },
        ))
        .await;
        for reply in replies {
            reply?;
        }
        Ok(())
    }

    pub fn new(
        manifest: NamespaceManifest,
        endpoints: Vec<(u32, Arc<CxlServingClient>)>,
    ) -> Result<Self, NamespaceClientError> {
        let ids: Vec<_> = endpoints.iter().map(|(id, _)| *id).collect();
        manifest
            .verify_membership(&ids)
            .map_err(|_| NamespaceClientError::Configuration)?;
        use legofs_common::fd_table::fd_wrapper::FileDescriptorManager;
        Ok(Self {
            descriptors: legofs_common::fd_table::fd_table::HashmapFDTable::new(),
            directory_streams: Default::default(),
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
            .namespace_managed_command(operation)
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

    pub async fn open_file(
        &self,
        file: FileId,
        cred: &Cred,
        access: legofs_common::namespace::NamespaceOpenAccess,
    ) -> Result<legofs_common::namespace::NamespaceOpenFile, NamespaceClientError> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| NamespaceClientError::Configuration)?;
        let endpoint = self
            .endpoints
            .get(&file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?;
        Self::open_on_endpoint(endpoint, file, cred, access).await
    }

    async fn open_on_endpoint(
        endpoint: &CxlServingClient,
        file: FileId,
        cred: &Cred,
        access: legofs_common::namespace::NamespaceOpenAccess,
    ) -> Result<legofs_common::namespace::NamespaceOpenFile, NamespaceClientError> {
        match endpoint
            .namespace_managed_command(NamespaceOp::OpenFile {
                file,
                cred: cred.clone(),
                access,
            })
            .await
            .map_err(NamespaceClientError::Transport)?
            .map_err(NamespaceClientError::Filesystem)?
        {
            NamespaceReply::Opened(handle)
                if handle.file == file
                    && handle.access == access
                    && handle.ofd_id != 0
                    && handle.serving_incarnation != 0
                    && handle.session == endpoint.namespace_session() =>
            {
                Ok(handle)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
    pub async fn close_file(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
    ) -> Result<(), NamespaceClientError> {
        let endpoint = self
            .endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?;
        Self::close_on_endpoint(endpoint, handle).await
    }

    async fn close_on_endpoint(
        endpoint: &CxlServingClient,
        handle: legofs_common::namespace::NamespaceOpenFile,
    ) -> Result<(), NamespaceClientError> {
        match endpoint
            .namespace_managed_command(NamespaceOp::CloseFile { handle })
            .await
            .map_err(NamespaceClientError::Transport)?
            .map_err(NamespaceClientError::Filesystem)?
        {
            NamespaceReply::Closed { file } if file == handle.file => Ok(()),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn acquire_byte_read(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        offset: u64,
        length: u64,
    ) -> Result<legofs_common::lifecycle::LifecycleByteReadPlan, NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::AcquireByteRead {
                    handle,
                    offset,
                    length,
                },
            )
            .await?
        {
            NamespaceReply::ByteReadPlan(plan)
                if plan.matches_request(
                    offset,
                    length,
                    legofs_common::namespace::NAMESPACE_READ_BATCH_MAX,
                ) =>
            {
                Ok(plan)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn acquire_reads(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        ranges: &[legofs_common::lifecycle::LogicalRange],
    ) -> Result<Vec<Option<legofs_common::lifecycle::LifecycleReadGrant>>, NamespaceClientError>
    {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::AcquireReads {
                    handle,
                    ranges: ranges.to_vec(),
                },
            )
            .await?
        {
            NamespaceReply::ReadGrants(grants)
                if grants.len() == ranges.len()
                    && grants.iter().zip(ranges).all(|(grant, range)| {
                        grant.is_none_or(|g| {
                            g.lease.file_id == handle.file.local_ino
                                && g.lease.owner == handle.ofd_id
                                && g.lease.range == *range
                        })
                    }) =>
            {
                Ok(grants)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
    /// Copy bytes under an acquired immutable read lease. The retained local
    /// view is destroyed by release_reads before the server receives completion.
    pub async fn copy_read(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        grant: legofs_common::lifecycle::LifecycleReadGrant,
        offset: u32,
        destination: &mut [u8],
    ) -> Result<(), NamespaceClientError> {
        self.endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .namespace_copy_read(handle, grant, offset, destination)
            .await
            .map_err(NamespaceClientError::Filesystem)
    }

    /// completed=true is sent only after every acquired payload mapping has
    /// been destroyed; a failed completion quarantines the physical generation.
    pub async fn release_reads(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        leases: &[legofs_common::lifecycle::LifecycleReadLease],
        completed: bool,
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::ReleaseReads {
                    handle,
                    leases: leases.to_vec(),
                    completed,
                },
            )
            .await?
        {
            NamespaceReply::ReadReleases(releases)
                if releases.len() == leases.len()
                    && releases.iter().zip(leases).all(|(release, lease)| {
                        release.lease == *lease && release.completed == completed
                    }) =>
            {
                Ok(())
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    /// The authority's chosen geometry wins across all OFDs. Call before
    /// staging first-write payload; no client retry selects a different value.
    pub async fn select_write_geometry(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        preferred: u32,
    ) -> Result<u32, NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::SelectWriteGeometry { handle, preferred },
            )
            .await?
        {
            NamespaceReply::WriteGeometry { file, range_length }
                if file == handle.file
                    && legofs_common::lifecycle::lifecycle_direct_semantic_range_length_valid(
                        range_length,
                    ) =>
            {
                Ok(range_length)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn acquire_write_arena(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        count: u32,
        slot_length: u32,
    ) -> Result<Vec<legofs_common::namespace::NamespaceWriteTicket>, NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::AcquireWriteArena {
                    handle,
                    count,
                    slot_length,
                },
            )
            .await?
        {
            NamespaceReply::WriteArena(tickets)
                if tickets.len() == count as usize
                    && tickets.iter().all(|ticket| {
                        ticket.operation_id != 0
                            && ticket.grant.lease.owner == handle.session.session_generation
                            && ticket.grant.data_length == slot_length
                    }) =>
            {
                Ok(tickets)
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
    /// Stage one private arena source using the already bound shared region.
    /// Returns the exact dirty span to pass to commit_writes; no payload RPC.
    pub async fn stage_write(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        ticket: legofs_common::namespace::NamespaceWriteTicket,
        range: legofs_common::lifecycle::LogicalRange,
        offset: u32,
        bytes: &[u8],
    ) -> Result<legofs_common::namespace::NamespaceWrite, NamespaceClientError> {
        self.endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .namespace_stage_write(handle, ticket, range, offset, bytes)
            .await
            .map_err(NamespaceClientError::Filesystem)
    }

    /// The client has stopped using and unmapped every source ticket before
    /// publication. Persistence policy is selected by the server, not this body.
    pub async fn commit_writes(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        writes: &[legofs_common::namespace::NamespaceWrite],
    ) -> Result<Vec<legofs_common::namespace::NamespaceWriteOutcome>, NamespaceClientError> {
        // Validate transport partitioning before publishing any prefix. This
        // is a sequence of commit groups, not an atomic cross-frame write.
        if writes.is_empty() {
            return Err(NamespaceClientError::Filesystem(Error::Invalid));
        }
        let mut groups = Vec::new();
        let mut start = 0;
        while start < writes.len() {
            let count =
                legofs_common::fs_ops::fixed_namespace_commit_prefix_len(handle, &writes[start..]);
            if count == 0 {
                return Err(NamespaceClientError::Transport(
                    CxlServingClientError::Codec(legofs_common::fs_ops::CodecError::TooLarge),
                ));
            }
            groups.push(start..start + count);
            start += count;
        }
        let mut completed = Vec::with_capacity(writes.len());
        for group in groups {
            let batch = &writes[group];
            match self
                .command(
                    handle.file.home_authority,
                    NamespaceOp::CommitWrites {
                        handle,
                        writes: batch.to_vec(),
                    },
                )
                .await?
            {
                NamespaceReply::WriteOutcomes(outcomes)
                    if outcomes.len() == batch.len()
                        && outcomes.iter().zip(batch).all(|(outcome, write)| {
                            outcome.validate_for(handle, write).is_ok()
                        }) =>
                {
                    completed.extend(outcomes)
                }
                _ => return Err(NamespaceClientError::UnexpectedResponse),
            }
        }
        Ok(completed)
    }
    /// Call only after the writer's persistence provider has completed every
    /// exact ticket range. Acceptance is payload proof, not a durable state cut.
    pub async fn submit_write_receipts(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        receipts: &[legofs_common::lifecycle::HostPersistReceipt],
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::SubmitWriteReceipts {
                    handle,
                    receipts: receipts.to_vec(),
                },
            )
            .await?
        {
            NamespaceReply::WriteReceiptsAccepted { count } if count as usize == receipts.len() => {
                Ok(())
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
    /// All pending write receipts on this session must be submitted first,
    /// including closed/other OFDs. The authority rejects an unsafe wait.
    pub async fn truncate_file(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        size: u64,
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::TruncateFile { handle, size },
            )
            .await?
        {
            NamespaceReply::FileTruncated { file, size: actual }
                if file == handle.file && actual == size =>
            {
                Ok(())
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn sync_file(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(handle.file.home_authority, NamespaceOp::SyncFile { handle })
            .await?
        {
            NamespaceReply::FileSynced { file } if file == handle.file => Ok(()),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    pub async fn release_write_arena(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
        tickets: &[legofs_common::namespace::NamespaceWriteTicket],
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::ReleaseWriteArena {
                    handle,
                    tickets: tickets.to_vec(),
                },
            )
            .await?
        {
            NamespaceReply::WriteArenaReleased { count } if count as usize == tickets.len() => {
                Ok(())
            }
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
    pub async fn file_info(
        &self,
        handle: legofs_common::namespace::NamespaceOpenFile,
    ) -> Result<legofs_common::lifecycle::LifecycleFileInfo, NamespaceClientError> {
        match self
            .command(
                handle.file.home_authority,
                NamespaceOp::ReadFileInfo { handle },
            )
            .await?
        {
            NamespaceReply::FileInfo(info) if info.file_id == handle.file.local_ino => Ok(info),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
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

    pub async fn rmdir_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        cred: &Cred,
    ) -> Result<(), NamespaceClientError> {
        match self
            .command(
                self.owner(directory, name)?,
                NamespaceOp::RemoveDirectory {
                    directory: directory.clone(),
                    name: name.to_vec(),
                    cred: cred.clone(),
                },
            )
            .await?
        {
            NamespaceReply::Removed { .. } => Ok(()),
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

    /// Link a raw source name to a destination name, preserving stable FileId.
    pub async fn link_at(
        &self,
        source: &DirectoryHandle,
        source_name: &[u8],
        destination: &DirectoryHandle,
        destination_name: &[u8],
        cred: &Cred,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.owner(destination, destination_name)?;
        self.command(
            self.owner(source, source_name)?,
            NamespaceOp::LinkFile {
                source: legofs_common::namespace::FileLinkName {
                    directory: source.clone(),
                    name: source_name.to_vec(),
                },
                destination: legofs_common::namespace::FileLinkName {
                    directory: destination.clone(),
                    name: destination_name.to_vec(),
                },
                cred: cred.clone(),
            },
        )
        .await
    }

    /// Atomically move/replace a regular-file or symlink name, preserving FileId.
    pub async fn rename_at(
        &self,
        source: &DirectoryHandle,
        source_name: &[u8],
        destination: &DirectoryHandle,
        destination_name: &[u8],
        cred: &Cred,
    ) -> Result<NamespaceReply, NamespaceClientError> {
        self.owner(destination, destination_name)?;
        self.command(
            self.owner(source, source_name)?,
            NamespaceOp::RenameFile {
                source: legofs_common::namespace::FileLinkName {
                    directory: source.clone(),
                    name: source_name.to_vec(),
                },
                destination: legofs_common::namespace::FileLinkName {
                    directory: destination.clone(),
                    name: destination_name.to_vec(),
                },
                cred: cred.clone(),
            },
        )
        .await
    }

    /// Only queries fan out. A missing, frozen or stale authority fails the
    /// entire gather; ordinary creates and lookups visit one shard; linked-file unlink may coordinate with its inode home.
    /// This directory-handle API requires search permission, like lookup_at.
    pub async fn directory_stat(
        &self,
        directory: &DirectoryHandle,
        cred: &Cred,
    ) -> Result<DirectoryStat, NamespaceClientError> {
        self.directory_attributes(directory, cred, true).await
    }

    async fn directory_attributes(
        &self,
        directory: &DirectoryHandle,
        cred: &Cred,
        require_search: bool,
    ) -> Result<DirectoryStat, NamespaceClientError> {
        directory
            .validate(&self.manifest, directory.control_epoch())
            .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?;
        let replies =
            futures::future::join_all(self.manifest.authorities().iter().map(|&authority| {
                self.command(
                    authority,
                    NamespaceOp::ReadDirectoryAttributes {
                        require_search,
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
        if inode.metadata.nlink == 0 {
            if entries != 0 {
                return Err(NamespaceClientError::UnexpectedResponse);
            }
        } else {
            inode.metadata.nlink = u32::try_from(subdirectories)
                .ok()
                .and_then(|n| n.checked_add(2))
                .ok_or(NamespaceClientError::Filesystem(Error::Errno(
                    libc::EOVERFLOW,
                )))?;
        }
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
