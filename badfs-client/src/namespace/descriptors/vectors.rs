//! One offset transaction across every vector, using the existing OFD lifetime.
use super::*;
use std::io::{IoSlice, IoSliceMut};

fn checked_length(
    count: usize,
    mut lengths: impl Iterator<Item = usize>,
) -> Result<usize, NamespaceClientError> {
    if count > 1024 {
        return Err(fs(Error::Invalid));
    }
    lengths.try_fold(0usize, |total, length| {
        total
            .checked_add(length)
            .filter(|total| *total <= isize::MAX as usize)
            .ok_or_else(|| fs(Error::Invalid))
    })
}

impl NamespaceClient {
    pub async fn readv_fd(
        &self,
        fd: i64,
        output: &mut [IoSliceMut<'_>],
    ) -> Result<usize, NamespaceClientError> {
        self.read_vectors(fd, None, output).await
    }

    pub async fn preadv_fd(
        &self,
        fd: i64,
        offset: i64,
        output: &mut [IoSliceMut<'_>],
    ) -> Result<usize, NamespaceClientError> {
        if offset < 0 {
            return Err(fs(Error::Invalid));
        }
        self.read_vectors(fd, Some(offset as u64), output).await
    }

    async fn read_vectors(
        &self,
        fd: i64,
        explicit_offset: Option<u64>,
        output: &mut [IoSliceMut<'_>],
    ) -> Result<usize, NamespaceClientError> {
        let requested = checked_length(output.len(), output.iter().map(|part| part.len()))?;
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = match explicit_offset {
            None => Some(lifetime.position().await),
            Some(_) => None,
        };
        let handle = handle(&open)?;
        let mut offset =
            explicit_offset.unwrap_or_else(|| open.access_ref(|file| file.offset()) as u64);
        if requested == 0 {
            return self.read_at(handle, offset, &mut []).await;
        }
        let mut total = 0;
        for part in output {
            if part.is_empty() {
                continue;
            }
            match self.read_at(handle, offset, part).await {
                Ok(count) => {
                    total += count;
                    offset += count as u64;
                    if explicit_offset.is_none() {
                        open.access_mut(|file| file.set_offset(offset as usize));
                    }
                    if count < part.len() {
                        break;
                    }
                }
                Err(error) if total == 0 => return Err(error),
                Err(_) => break,
            }
        }
        Ok(total)
    }

    pub async fn writev_fd(
        &self,
        fd: i64,
        input: &[IoSlice<'_>],
    ) -> Result<usize, NamespaceClientError> {
        self.write_vectors(fd, None, input).await
    }

    pub async fn pwritev_fd(
        &self,
        fd: i64,
        offset: i64,
        input: &[IoSlice<'_>],
    ) -> Result<usize, NamespaceClientError> {
        if offset < 0 {
            return Err(fs(Error::Invalid));
        }
        self.write_vectors(fd, Some(offset as u64), input).await
    }

    async fn write_vectors(
        &self,
        fd: i64,
        explicit_offset: Option<u64>,
        input: &[IoSlice<'_>],
    ) -> Result<usize, NamespaceClientError> {
        let requested = checked_length(input.len(), input.iter().map(|part| part.len()))?;
        let open = self.descriptor(fd)?;
        let lifetime = open.lifetime();
        let _admission = lifetime.enter().await.map_err(fs)?;
        let _position = match explicit_offset {
            None => Some(lifetime.position().await),
            Some(_) => None,
        };
        let handle = handle(&open)?;
        let mut offset =
            explicit_offset.unwrap_or_else(|| open.access_ref(|file| file.offset()) as u64);
        if offset
            .checked_add(requested as u64)
            .filter(|end| *end <= i64::MAX as u64)
            .is_none()
        {
            return Err(fs(Error::Errno(libc::EFBIG)));
        }
        if requested == 0 {
            return self.write_at(handle, offset, &[]).await;
        }
        let mut total = 0;
        for part in input {
            if part.is_empty() {
                continue;
            }
            match self.write_at(handle, offset, part).await {
                Ok(count) => {
                    total += count;
                    offset += count as u64;
                    if explicit_offset.is_none() {
                        open.access_mut(|file| file.set_offset(offset as usize));
                    }
                    if count < part.len() {
                        break;
                    }
                }
                Err(error) if total == 0 => return Err(error),
                Err(_) => break,
            }
        }
        // One synchronous completion for the successful prefix, including a
        // short result after a later vector failed. Do not sync each element.
        if total != 0 && open.access_ref(|file| file.flags()) & (libc::O_SYNC | libc::O_DSYNC) != 0
        {
            self.sync_file(handle).await?;
        }
        Ok(total)
    }
}
