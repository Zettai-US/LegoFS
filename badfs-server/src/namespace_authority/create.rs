use super::*;
pub(super) enum CreateKind {
    File(u32),
    Directory(u32),
    Symlink(Vec<u8>),
}
impl NamespaceAuthority {
    pub(super) fn create_entry(
        &self,
        state: &mut State,
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
        kind: CreateKind,
        now: i64,
    ) -> Result<NamespaceReply> {
        let view = self.admit(state, &directory, &name, &cred, true)?;
        let (mode, is_dir, target) = match kind {
            CreateKind::File(mode) => (mode, false, None),
            CreateKind::Directory(mode) => (mode, true, None),
            CreateKind::Symlink(target) => {
                if target.is_empty() {
                    return Err(Error::NotFound);
                }
                if target.contains(&0) {
                    return Err(Error::Invalid);
                }
                if target.len() > 4095 {
                    return Err(Error::Errno(libc::ENAMETOOLONG));
                }
                (0o777, false, Some(target))
            }
        };
        if mode & !(if is_dir { 0o7777 } else { 0o777 }) != 0 {
            return Err(Error::Invalid);
        }
        let shard = state.journal.state().map_err(|_| Error::Io)?;
        if shard
            .lookup(directory.file(), &name)
            .map_err(|_| Error::Invalid)?
            .is_some()
        {
            return Err(Error::Exists);
        }
        let file = FileId {
            home_authority: self.authority,
            home_generation: self.manifest.format_generation(),
            local_ino: shard.next_inode(),
        };
        // Reserve lifecycle's remote-shard/arena range before accepting the
        // namespace WAL entry, rather than failing materialization afterwards.
        if self.data.get().is_some()
            && !is_dir
            && target.is_none()
            && file.local_ino >= (1u64 << 63)
        {
            return Err(Error::NoSpace);
        }
        let gid = if view.mode & libc::S_ISGID != 0 {
            view.gid
        } else {
            cred.gid
        };
        let mut metadata = if is_dir {
            Metadata::new_dir(mode | (view.mode & libc::S_ISGID), cred.uid, gid, now)
        } else if let Some(target) = &target {
            let mut metadata = Metadata::new_symlink(String::new(), cred.uid, gid, now);
            metadata.symlink_target = None;
            metadata.size = target.len();
            metadata
        } else {
            Metadata::new_file(mode, cred.uid, gid, now)
        };
        metadata.ino = file.local_ino;
        metadata.home_authority = Some(self.authority);
        metadata.home_generation = file.home_generation;
        let inode = NamespaceInode {
            metadata,
            parent: is_dir.then_some(directory.file()),
            control_epoch: 1,
            symlink_target: target,
        };
        self.commit(
            state,
            &NamespaceBatch {
                control: None,
                truncate: None,
                dentries: vec![DentryUpdate {
                    parent: directory.file(),
                    name,
                    expected_version: None,
                    after: Some(file),
                    after_is_directory: is_dir,
                    modified_at: now,
                }],
                inodes: vec![InodeUpdate {
                    file,
                    expected_version: None,
                    after: Some(inode.clone()),
                }],
            },
        )?;
        if is_dir {
            let view = self.view_from_inode(state, file)?;
            state.directories.insert(
                file,
                DirectoryAdmission {
                    view,
                    frozen: None,
                    last_install: None,
                },
            );
            self.directory_installed.notify_waiters();
        }
        Ok(NamespaceReply::Entry {
            file,
            inode: Some(inode),
        })
    }
}
