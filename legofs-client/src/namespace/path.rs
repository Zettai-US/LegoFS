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
    pub(super) async fn resolved_inode(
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
        self.resolve_path_with_budget(context, path, cred, follow_final_symlink, &mut 0)
            .await
    }

    pub(super) async fn resolve_path_with_budget(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        follow_final_symlink: bool,
        followed: &mut usize,
    ) -> Result<NamespaceResolvedPath, NamespaceClientError> {
        self.resolve_path_traced(context, path, cred, follow_final_symlink, followed, None)
            .await
    }

    /// Canonical names come from successful traversal, including symlink
    /// expansion and authorized dot-dot. A changed parent fails with ESTALE.
    pub async fn canonicalize_path(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
    ) -> Result<Vec<u8>, NamespaceClientError> {
        if !path.starts_with(b"/") {
            return Err(fs(Error::Invalid));
        }
        let mut trace = Vec::new();
        self.resolve_path_traced(context, path, cred, true, &mut 0, Some(&mut trace))
            .await?;
        let mut result = Vec::new();
        for (name, _) in trace {
            result.push(b'/');
            result.extend(name);
        }
        if result.is_empty() {
            result.push(b'/');
        }
        if result.len() > 4095 {
            return Err(fs(Error::Errno(libc::ENAMETOOLONG)));
        }
        Ok(result)
    }

    async fn resolve_path_traced(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        follow_final_symlink: bool,
        followed: &mut usize,
        mut trace: Option<&mut Vec<(Vec<u8>, FileId)>>,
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
                *followed += 1;
                if *followed > 40 {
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
                if target.starts_with(b"/") {
                    if let Some(trace) = trace.as_mut() {
                        trace.clear();
                    }
                }
                current = Position::Directory(if target.starts_with(b"/") {
                    context.root.clone()
                } else {
                    directory
                });
            } else {
                if let Some(trace) = trace.as_mut() {
                    if name == b".." {
                        trace.pop();
                        let expected = trace.last().map_or(context.root.file(), |(_, file)| *file);
                        if node.file != expected {
                            return Err(fs(Error::Errno(libc::ESTALE)));
                        }
                    } else if name != b"." {
                        trace.push((name, node.file));
                    }
                }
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

    /// Resolve only the parent of a creation path. Keep dot-dot and symlink
    /// traversal in the ordinary resolver; never lexically cancel components.
    pub(super) async fn creation_parent(
        &self,
        context: &NamespacePathContext,
        path: &[u8],
        cred: &Cred,
        followed: &mut usize,
    ) -> Result<(DirectoryHandle, Vec<u8>, bool), NamespaceClientError> {
        components(path)?;
        let end = path
            .iter()
            .rposition(|byte| *byte != b'/')
            .map_or(0, |i| i + 1);
        let start = path[..end]
            .iter()
            .rposition(|byte| *byte == b'/')
            .map_or(0, |i| i + 1);
        let parent_path = if end == 0 {
            b"/".as_slice()
        } else if start == 0 {
            b".".as_slice()
        } else {
            &path[..start]
        };
        let parent = self
            .resolve_path_with_budget(context, parent_path, cred, true, followed)
            .await?;
        if !parent.inode.metadata.is_dir() {
            return Err(fs(Error::NotDir));
        }
        let directory =
            DirectoryHandle::new(&self.manifest, parent.file, parent.inode.control_epoch)
                .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
        Ok((directory, path[start..end].to_vec(), path.ends_with(b"/")))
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

impl NamespaceClient {
    /// Resolve raw paths independently. The transaction captures the final
    /// source name at its owner; a path string is never the durable identity.
    pub async fn link_paths(
        &self,
        source_context: &NamespacePathContext,
        source_path: &[u8],
        destination_context: &NamespacePathContext,
        destination_path: &[u8],
        cred: &Cred,
        follow_source: bool,
    ) -> Result<(), NamespaceClientError> {
        let mut context = source_context.clone();
        let mut path = source_path.to_vec();
        let mut followed = 0;
        let (source, source_name) = loop {
            let (directory, name, trailing) = self
                .creation_parent(&context, &path, cred, &mut followed)
                .await?;
            if trailing || name.is_empty() || name == b"." || name == b".." {
                self.resolve_path_with_budget(&context, &path, cred, true, &mut followed)
                    .await?;
                return Err(fs(Error::Errno(libc::EPERM)));
            }
            if follow_source {
                let node = self
                    .resolved_reply(self.lookup_at(&directory, &name, cred).await?)
                    .await?;
                if node.inode.metadata.is_symlink() {
                    followed += 1;
                    if followed > 40 {
                        return Err(fs(Error::Errno(libc::ELOOP)));
                    }
                    path = node
                        .inode
                        .symlink_target
                        .ok_or(NamespaceClientError::UnexpectedResponse)?;
                    context.start = directory;
                    continue;
                }
            }
            break (directory, name);
        };
        let (destination, destination_name, trailing) = self
            .creation_parent(destination_context, destination_path, cred, &mut 0)
            .await?;
        if destination_name.is_empty() || destination_name == b"." || destination_name == b".." {
            self.resolve_path(destination_context, destination_path, cred, true)
                .await?;
            return Err(fs(Error::Exists));
        }
        if trailing {
            self.lookup_at(&destination, &destination_name, cred)
                .await?;
            return Err(fs(Error::Exists));
        }
        match self
            .link_at(&source, &source_name, &destination, &destination_name, cred)
            .await?
        {
            NamespaceReply::Entry { .. } => Ok(()),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
}

impl NamespaceClient {
    /// Resolve parents only: rename moves the final symlink itself. Trailing
    /// separators constrain the source type; they do not follow its link text.
    pub async fn rename_paths(
        &self,
        source_context: &NamespacePathContext,
        source_path: &[u8],
        destination_context: &NamespacePathContext,
        destination_path: &[u8],
        cred: &Cred,
    ) -> Result<(), NamespaceClientError> {
        let (source, source_name, source_slash) = self
            .creation_parent(source_context, source_path, cred, &mut 0)
            .await?;
        let (destination, destination_name, destination_slash) = self
            .creation_parent(destination_context, destination_path, cred, &mut 0)
            .await?;
        for name in [&source_name, &destination_name] {
            if name.is_empty() || name == b"." || name == b".." {
                return Err(fs(Error::Errno(libc::EBUSY)));
            }
        }
        if source_slash || destination_slash {
            let source_node = self
                .resolved_reply(self.lookup_at(&source, &source_name, cred).await?)
                .await?;
            if !source_node.inode.metadata.is_dir() {
                return Err(fs(Error::NotDir));
            }
        }
        match self
            .rename_at(&source, &source_name, &destination, &destination_name, cred)
            .await?
        {
            NamespaceReply::Entry { .. } => Ok(()),
            _ => Err(NamespaceClientError::UnexpectedResponse),
        }
    }
}
