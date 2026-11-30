//! One admission/lookup cut serves both local deletion and foreign-home routing.
use super::*;
use legofs_common::namespace::FileLinkName;

pub(super) struct CapturedUnlink {
    pub(super) file: FileId,
    pub(super) version: u64,
    pub(super) source: FileLinkName,
    pub(super) cred: Cred,
    view: DirectoryView,
}

impl NamespaceAuthority {
    pub(super) fn capture_unlink(
        &self,
        state: &State,
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
    ) -> Result<CapturedUnlink> {
        if self.gate.current().map_err(|_| Error::Io)?.state != ServingGateState::Serving {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let view = self.admit(state, &directory, &name, &cred, true)?;
        let entry = state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .lookup(directory.file(), &name)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        Ok(CapturedUnlink {
            file: entry.value,
            version: entry.version,
            source: FileLinkName { directory, name },
            cred,
            view,
        })
    }

    /// Caller retains the same namespace lock from capture through publication.
    pub(super) fn unlink_local(
        &self,
        state: &mut State,
        captured: CapturedUnlink,
    ) -> Result<NamespaceReply> {
        let CapturedUnlink {
            file,
            version,
            source,
            cred,
            view,
        } = captured;
        if file.home_authority != self.authority {
            return Err(Error::NotSupported);
        }
        let existing = state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .inode(file)
            .map_err(|_| Error::Io)?
            .ok_or(Error::Io)?;
        if existing.value.metadata.is_dir() {
            return Err(Error::IsDir);
        }
        if view.mode & libc::S_ISVTX != 0
            && !cred.is_root()
            && cred.uid != view.uid
            && cred.uid != existing.value.metadata.uid
        {
            return Err(Error::Errno(libc::EPERM));
        }
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Io)?
                .as_secs(),
        )
        .map_err(|_| Error::Errno(libc::EOVERFLOW))?;
        let mut inode = existing.value.clone();
        inode.metadata.nlink = inode.metadata.nlink.checked_sub(1).ok_or(Error::Io)?;
        inode.metadata.ctime = now;
        let batch = NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![DentryUpdate {
                after_is_directory: false,
                modified_at: now,
                parent: source.directory.file(),
                name: source.name,
                expected_version: Some(version),
                after: None,
            }],
            inodes: vec![InodeUpdate {
                file,
                expected_version: Some(existing.version),
                after: Some(inode),
            }],
        };
        self.commit(state, &batch)?;
        // nlink0 does not authorize OFD/data reclamation.
        Ok(NamespaceReply::Removed { file })
    }
}
