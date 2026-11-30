//! Directory streams belong to OFDs, so dup aliases share one cursor/cache.
use super::*;

impl NamespaceClient {
    fn directory_slot(
        &self,
        handle: NamespaceOpenFile,
    ) -> Result<super::super::dirents::DirectorySlot, NamespaceClientError> {
        if handle.access != NamespaceOpenAccess::DirectoryRead {
            return Err(fs(Error::NotDir));
        }
        Ok(self
            .directory_streams
            .lock()
            .map_err(|_| fs(Error::Io))?
            .entry((handle.file.home_authority, handle.ofd_id))
            .or_default()
            .clone())
    }

    async fn fresh_directory_stream(
        &self,
        handle: NamespaceOpenFile,
        cred: &Cred,
    ) -> Result<super::super::NamespaceDirectoryStream, NamespaceClientError> {
        let resolved = self.resolved_inode(handle.file, None).await?;
        let directory = legofs_common::namespace::DirectoryHandle::new(
            &self.manifest,
            handle.file,
            resolved.inode.control_epoch,
        )
        .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
        self.open_directory_stream(&directory, cred).await
    }

    pub async fn getdents_fd(
        &self,
        fd: i64,
        cred: &Cred,
        output: &mut [u8],
    ) -> Result<usize, NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = lifetime.position().await;
        let handle = handle(&open)?;
        let slot = self.directory_slot(handle)?;
        let mut state = slot.lock().await;
        if state.is_none() {
            *state = Some(self.fresh_directory_stream(handle, cred).await?);
        }
        let stream = state.as_mut().unwrap();
        let count = self.read_directory_bytes(stream, cred, output).await?;
        open.access_mut(|file| file.set_offset(stream.position() as usize));
        Ok(count)
    }

    pub async fn rewind_directory_fd(
        &self,
        fd: i64,
        cred: &Cred,
    ) -> Result<(), NamespaceClientError> {
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = lifetime.position().await;
        let handle = handle(&open)?;
        let slot = self.directory_slot(handle)?;
        let mut state = slot.lock().await;
        if let Some(stream) = state.as_mut() {
            self.rewind_directory_stream(stream, cred).await?;
        } else {
            *state = Some(self.fresh_directory_stream(handle, cred).await?);
        }
        open.access_mut(|file| file.set_offset(0));
        Ok(())
    }
}
