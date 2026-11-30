//! Offset I/O over the authority's established logical geometry. Payload stays
//! on shared mappings; bounded control groups preserve confirmed-prefix results.
use super::{NamespaceClient, NamespaceClientError};
use legofs_common::{
    error::Error,
    lifecycle::LogicalRange,
    namespace::{NamespaceOpenAccess, NamespaceOpenFile},
};
use std::convert::TryFrom;

impl NamespaceClient {
    /// Publish offset writes in bounded control frames without changing the
    /// OFD position. Success is visibility, not fsync. An uncertain group is
    /// never counted or replayed; prior confirmed groups may return short success.
    pub async fn write_at(
        &self,
        handle: NamespaceOpenFile,
        offset: u64,
        source: &[u8],
    ) -> Result<usize, NamespaceClientError> {
        if handle.access == NamespaceOpenAccess::DirectoryRead {
            return Err(NamespaceClientError::Filesystem(Error::IsDir));
        }
        if handle.access == NamespaceOpenAccess::Read {
            return Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBADF)));
        }
        offset
            .checked_add(
                u64::try_from(source.len())
                    .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?,
            )
            .ok_or(NamespaceClientError::Filesystem(Error::Invalid))?;
        if source.is_empty() {
            self.file_info(handle).await?;
            return Ok(0);
        }
        // Reuse the current client's adaptive classes. The authority, not a
        // cached empty-file observation, decides concurrent first-write geometry.
        let preferred = crate::LegofsClient::adaptive_lifecycle_range_length(source.len());
        let geometry = self
            .endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .namespace_write_geometry(handle, preferred)
            .await
            .map_err(NamespaceClientError::Transport)?
            .map_err(NamespaceClientError::Filesystem)?;
        let slot = crate::LegofsClient::lifecycle_arena_slot_length(geometry)
            .map_err(NamespaceClientError::Filesystem)?;
        let mut completed = 0;
        while completed < source.len() {
            let mut pieces = Vec::with_capacity(32);
            let mut planned = completed;
            while planned < source.len() && pieces.len() < 32 {
                let position = offset + planned as u64;
                let within = position % u64::from(geometry);
                let count = (source.len() - planned).min(geometry as usize - within as usize);
                pieces.push((
                    LogicalRange {
                        start: position - within,
                        length: geometry,
                    },
                    within as u32,
                    planned,
                    count,
                ));
                planned += count;
            }
            let tickets = match self
                .acquire_write_arena(handle, pieces.len() as u32, slot)
                .await
            {
                Ok(tickets) => tickets,
                Err(_) if completed != 0 => return Ok(completed),
                Err(error) => return Err(error),
            };
            let mut writes = Vec::with_capacity(pieces.len());
            for (ticket, &(range, within, start, count)) in tickets.iter().zip(&pieces) {
                match self
                    .stage_write(
                        handle,
                        *ticket,
                        range,
                        within,
                        &source[start..start + count],
                    )
                    .await
                {
                    Ok(write) => writes.push(write),
                    Err(error) => {
                        // Return only sources whose local unmap is confirmed.
                        // Failed/unknown sources stay retained and fail closed.
                        let _ = self.release_write_arena(handle, &tickets).await;
                        return if completed != 0 {
                            Ok(completed)
                        } else {
                            Err(error)
                        };
                    }
                }
            }
            let mut start = 0;
            while start < writes.len() {
                let count = legofs_common::fs_ops::fixed_namespace_commit_prefix_len(
                    handle,
                    &writes[start..],
                );
                if count == 0 {
                    let _ = self.release_write_arena(handle, &tickets[start..]).await;
                    return if completed != 0 {
                        Ok(completed)
                    } else {
                        Err(NamespaceClientError::UnexpectedResponse)
                    };
                }
                // Pass exactly one encodable group, so a later error cannot
                // conceal earlier successful frames inside commit_writes.
                if let Err(error) = self
                    .commit_writes(handle, &writes[start..start + count])
                    .await
                {
                    return if completed != 0 {
                        Ok(completed)
                    } else {
                        Err(error)
                    };
                }
                completed += pieces[start..start + count]
                    .iter()
                    .map(|piece| piece.3)
                    .sum::<usize>();
                start += count;
            }
        }
        Ok(completed)
    }

    /// Read up to the observed EOF without changing the OFD offset. Concurrent
    /// writes may be observed across batches; this is not a whole-file snapshot.
    /// Short success reports only bytes copied and whose leases were released.
    pub async fn read_at(
        &self,
        handle: NamespaceOpenFile,
        offset: u64,
        destination: &mut [u8],
    ) -> Result<usize, NamespaceClientError> {
        if handle.access == NamespaceOpenAccess::DirectoryRead {
            return Err(NamespaceClientError::Filesystem(Error::IsDir));
        }
        if handle.access == NamespaceOpenAccess::Write {
            return Err(NamespaceClientError::Filesystem(Error::Errno(libc::EBADF)));
        }
        offset
            .checked_add(
                u64::try_from(destination.len())
                    .map_err(|_| NamespaceClientError::Filesystem(Error::Invalid))?,
            )
            .ok_or(NamespaceClientError::Filesystem(Error::Invalid))?;
        if destination.is_empty() {
            self.acquire_byte_read(handle, offset, 0).await?;
            return Ok(0);
        }
        if let Some(count) = self
            .endpoints
            .get(&handle.file.home_authority)
            .ok_or(NamespaceClientError::Configuration)?
            .namespace_snapshot_read(handle, offset, destination)
            .await
            .map_err(NamespaceClientError::Transport)?
            .map_err(NamespaceClientError::Filesystem)?
        {
            return Ok(count);
        }
        let mut completed = 0;
        while completed < destination.len() {
            let position = offset + completed as u64;
            let plan = match self
                .acquire_byte_read(handle, position, (destination.len() - completed) as u64)
                .await
            {
                Ok(plan) => plan,
                Err(_) if completed != 0 => return Ok(completed),
                Err(error) => return Err(error),
            };
            let length = plan.length as usize;
            if length == 0 {
                break;
            }
            if plan.range_length == 0 {
                destination[completed..completed + length].fill(0);
                completed += length;
                break;
            }
            let granularity = u64::from(plan.range_length);
            let mut pieces = Vec::with_capacity(plan.grants.len());
            let mut planned = completed;
            while planned < completed + length {
                let within = (offset + planned as u64) % granularity;
                let count = (completed + length - planned).min((granularity - within) as usize);
                pieces.push((planned, within as u32, count));
                planned += count;
            }
            let grants = plan.grants;
            let leases: Vec<_> = grants.iter().flatten().map(|grant| grant.lease).collect();
            let mut failure = None;
            for (grant, &(start, within, count)) in grants.iter().zip(&pieces) {
                if let Some(grant) = grant {
                    if let Err(error) = self
                        .copy_read(
                            handle,
                            *grant,
                            within,
                            &mut destination[start..start + count],
                        )
                        .await
                    {
                        failure = Some(error);
                        break;
                    }
                } else {
                    destination[start..start + count].fill(0);
                }
            }
            if !leases.is_empty() {
                if let Err(error) = self.release_reads(handle, &leases, failure.is_none()).await {
                    failure = Some(error);
                }
            }
            if let Some(error) = failure {
                return if completed != 0 {
                    Ok(completed)
                } else {
                    Err(error)
                };
            }
            completed = planned;
        }
        Ok(completed)
    }
}
