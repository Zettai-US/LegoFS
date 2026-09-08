use super::*;
use std::collections::VecDeque;

/// Mount-root and starting-directory identities, not cached pathname results.
/// Reuse these handles across operations; a stale permission epoch is returned
/// to the caller rather than silently retried/refreshed.
#[derive(Clone, Debug)]
pub struct NamespacePathContext {
    pub root: DirectoryHandle,
    pub start: DirectoryHandle,
}
#[derive(Clone, Debug)]
pub struct NamespaceResolvedPath {
    pub file: FileId,
    pub inode: NamespaceInode,
}
enum Position {
    Directory(DirectoryHandle),
    Node(NamespaceResolvedPath),
}
fn fs(error: Error) -> NamespaceClientError {
    NamespaceClientError::Filesystem(error)
}
fn components(path: &[u8]) -> Result<VecDeque<Vec<u8>>, NamespaceClientError> {
    if path.is_empty() {
        return Err(fs(Error::NotFound));
    }
    if path.contains(&0) {
        return Err(fs(Error::Invalid));
    }
    if path.len() > 4095 {
        return Err(fs(Error::Errno(libc::ENAMETOOLONG)));
    }
    path.split(|&b| b == b'/')
        .filter(|part| !part.is_empty())
        .map(|part| {
            if part.len() > 255 {
                Err(fs(Error::Errno(libc::ENAMETOOLONG)))
            } else {
                Ok(part.to_vec())
            }
        })
        .collect()
}
impl NamespaceClient {
    async fn resolved_inode(
        &self,
        file: FileId,
        inode: Option<NamespaceInode>,
    ) -> Result<NamespaceResolvedPath, NamespaceClientError> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
        let inode = match inode {
            Some(inode) => inode,
            None => match self.read_inode(file).await? {
                NamespaceReply::Inode(inode) => inode,
                _ => return Err(NamespaceClientError::UnexpectedResponse),
            },
        };
        if inode.metadata.ino != file.local_ino
            || inode.metadata.home_authority != Some(file.home_authority)
            || inode.metadata.home_generation != file.home_generation
            || inode.control_epoch == 0
        {
            return Err(NamespaceClientError::UnexpectedResponse);
        }
        Ok(NamespaceResolvedPath { file, inode })
    }

    async fn resolved_reply(
        &self,
        reply: NamespaceReply,
    ) -> Result<NamespaceResolvedPath, NamespaceClientError> {
        match reply {
            NamespaceReply::Entry { file, inode } => self.resolved_inode(file, inode).await,
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }

    /// Resolve byte paths through identity namespace operations. Dot-dot is an
    /// authorized topology lookup, never a lexical cancellation of a component.
    /// This resolver does not create an OFD or follow host-filesystem paths.
    pub async fn resolve_path(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        follow_final_symlink: bool,
    ) -> Result<NamespaceResolvedPath, NamespaceClientError> {
        let mut pending = components(path)?;
        context
            .root
            .validate(&self.manifest, context.root.control_epoch())
            .map_err(|_| fs(Error::Invalid))?;
        if context.root.file() != self.manifest.root() {
            return Err(fs(Error::Invalid));
        }
        let start = if path.starts_with(b"/") {
            &context.root
        } else {
            &context.start
        };
        start
            .validate(&self.manifest, start.control_epoch())
            .map_err(|_| fs(Error::Invalid))?;
        let mut current = Position::Directory(start.clone());
        let mut require_directory = path.ends_with(b"/");
        let mut followed = 0;
        while let Some(name) = pending.pop_front() {
            let directory = match &current {
                Position::Directory(directory) => directory.clone(),
                Position::Node(node) => {
                    if !node.inode.metadata.is_dir() {
                        return Err(fs(Error::NotDir));
                    }
                    DirectoryHandle::new(&self.manifest, node.file, node.inode.control_epoch)
                        .map_err(|_| NamespaceClientError::UnexpectedResponse)?
                }
            };
            let reply = if name == b"." || name == b".." {
                self.command(
                    directory.file().home_authority,
                    NamespaceOp::TraverseDirectory {
                        directory: directory.clone(),
                        cred: cred.clone(),
                        parent: name == b"..",
                    },
                )
                .await?
            } else {
                self.lookup_at(&directory, &name, cred).await?
            };
            let node = self.resolved_reply(reply).await?;
            if node.inode.metadata.is_symlink()
                && (follow_final_symlink || !pending.is_empty() || require_directory)
            {
                followed += 1;
                if followed > 40 {
                    return Err(fs(Error::Errno(libc::ELOOP)));
                }
                let target = node
                    .inode
                    .symlink_target
                    .as_ref()
                    .ok_or(NamespaceClientError::UnexpectedResponse)?;
                let mut expanded = components(target)?;
                let length = target
                    .len()
                    .checked_add(pending.iter().map(|part| part.len() + 1).sum::<usize>())
                    .ok_or(fs(Error::Errno(libc::ENAMETOOLONG)))?;
                if length > 4095 {
                    return Err(fs(Error::Errno(libc::ENAMETOOLONG)));
                }
                if pending.is_empty() && target.ends_with(b"/") {
                    require_directory = true;
                }
                expanded.append(&mut pending);
                pending = expanded;
                current = Position::Directory(if target.starts_with(b"/") {
                    context.root.clone()
                } else {
                    directory
                });
            } else {
                current = Position::Node(node);
            }
        }
        let result = match current {
            Position::Node(node) => node,
            Position::Directory(directory) => {
                let node = self.resolved_inode(directory.file(), None).await?;
                if node.inode.control_epoch != directory.control_epoch() {
                    return Err(fs(Error::Errno(libc::ESTALE)));
                }
                node
            }
        };
        if require_directory && !result.inode.metadata.is_dir() {
            return Err(fs(Error::NotDir));
        }
        Ok(result)
    }

    pub async fn symlink_at(
        &self,
        directory: &DirectoryHandle,
        name: &[u8],
        target: &[u8],
        cred: &Cred,
    ) -> Result<FileId, NamespaceClientError> {
        let reply = self
            .command(
                self.owner(directory, name)?,
                NamespaceOp::CreateSymlink {
                    directory: directory.clone(),
                    name: name.to_vec(),
                    cred: cred.clone(),
                    target: target.to_vec(),
                },
            )
            .await?;
        let node = self.resolved_reply(reply).await?;
        if !node.inode.metadata.is_symlink() || node.inode.symlink_target.as_deref() != Some(target)
        {
            return Err(NamespaceClientError::UnexpectedResponse);
        }
        Ok(node.file)
    }
}
