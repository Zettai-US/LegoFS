use super::*;
use legofs_common::{
    lifecycle::LifecycleReadSnapshotGrant,
    namespace::{
        NamespaceFileReadGrant, NamespaceOpenAccess, NamespaceReadIndexAllocation, NamespaceSession,
    },
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct FileReads {
    current: Option<u64>,
    snapshots: BTreeMap<u64, SharedSnapshot>,
}
struct SharedSnapshot {
    grant: NamespaceFileReadGrant,
    lifetime: LifecycleReadSnapshotGrant,
    allocation: NamespaceReadIndexAllocation,
    readers: BTreeSet<u64>,
    poisoned: bool,
}
impl NamespaceAuthority {
    /// The caller holds publication read/write across invalidation and data
    /// change. Taking a new snapshot holds its exclusive side, so no old cut
    /// can be reinstalled between this invalidation and a later publication.
    pub(super) fn invalidate_file_read(&self, record: &ofd::OpenRecord) -> Result<()> {
        let mut reads = record.file_reads.lock().map_err(|_| Error::Io)?;
        if let Some(id) = reads.current {
            self.read_index
                .as_ref()
                .ok_or(Error::Io)?
                .lock()
                .map_err(|_| Error::Io)?
                .invalidate(reads.snapshots.get(&id).ok_or(Error::Io)?.grant)?;
            reads.current = None;
        }
        Ok(())
    }
    pub(super) fn execute_file_read(
        &self,
        operation: NamespaceOp,
        session: NamespaceSession,
    ) -> Result<NamespaceReply> {
        let handle = match &operation {
            NamespaceOp::AcquireFileRead { handle }
            | NamespaceOp::ReleaseFileRead { handle, .. } => *handle,
            _ => return Err(Error::Invalid),
        };
        let record = self.open_data_record(handle, session)?;
        let mut io = record.io.lock().map_err(|_| Error::Io)?;
        let data = self.data.get().ok_or(Error::NotSupported)?;
        let arena = self.read_index.as_ref().ok_or(Error::NotSupported)?;
        match operation {
            NamespaceOp::AcquireFileRead { .. } => {
                if io.closed || handle.access == NamespaceOpenAccess::Write {
                    return Err(Error::Errno(libc::EBADF));
                }
                if io.failed
                    || record
                        .session_failed
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(Error::Io);
                }
                if io.file_read.is_some() {
                    return Err(Error::Invalid);
                }
                // No namespace application lock or polling. Only actual file
                // writers participate in this cut of geometry, EOF and layout.
                let _publication = record.publication.write().map_err(|_| Error::Io)?;
                let mut reads = record.file_reads.lock().map_err(|_| Error::Io)?;
                let grant = if let Some(id) = reads.current {
                    let shared = reads.snapshots.get_mut(&id).ok_or(Error::Io)?;
                    if shared.poisoned || !shared.readers.insert(handle.ofd_id) {
                        return Err(Error::Io);
                    }
                    NamespaceFileReadGrant {
                        owner: handle.ofd_id,
                        ..shared.grant
                    }
                } else {
                    let info = data.storage.file_info(handle.file)?;
                    let lifetime = data.storage.acquire_file_read_snapshot(
                        handle.file,
                        handle.ofd_id,
                        data.region,
                    )?;
                    let prepared = (|| {
                        let mut arena = arena.lock().map_err(|_| Error::Io)?;
                        let allocation = arena.allocate(lifetime.entries.len())?;
                        let grant = NamespaceFileReadGrant {
                            file: handle.file,
                            owner: handle.ofd_id,
                            snapshot_id: lifetime.lease.read_snapshot_id,
                            server_epoch: lifetime.lease.server_epoch,
                            region_id: data.region,
                            index_offset: allocation.offset,
                            index_length: NamespaceFileReadGrant::index_bytes(
                                lifetime.entries.len(),
                            )?,
                            entry_count: lifetime.entries.len() as u32,
                            range_length: info.range_length,
                            file_size: info.attributes.map_or(0, |attributes| attributes.size),
                        };
                        if let Err(error) = arena.publish(allocation, grant, &lifetime.entries) {
                            // No grant has escaped; no client could map this cut.
                            arena.release(allocation)?;
                            return Err(error);
                        }
                        Ok((allocation, grant))
                    })();
                    let (allocation, grant) = match prepared {
                        Ok(value) => value,
                        Err(error) => {
                            data.storage.release_file_read_snapshot(&lifetime, true)?;
                            return Err(error);
                        }
                    };
                    reads.current = Some(grant.snapshot_id);
                    reads.snapshots.insert(
                        grant.snapshot_id,
                        SharedSnapshot {
                            grant,
                            lifetime,
                            allocation,
                            readers: BTreeSet::from([handle.ofd_id]),
                            poisoned: false,
                        },
                    );
                    grant
                };
                io.file_read = Some(grant);
                Ok(NamespaceReply::FileReadSnapshot(grant))
            }
            NamespaceOp::ReleaseFileRead {
                grant,
                completed,
                close,
                ..
            } => {
                if io.file_read != Some(grant) || (close && io.closed) {
                    return Err(Error::Invalid);
                }
                let mut reads = record.file_reads.lock().map_err(|_| Error::Io)?;
                let shared = reads
                    .snapshots
                    .get_mut(&grant.snapshot_id)
                    .ok_or(Error::Invalid)?;
                if grant
                    != (NamespaceFileReadGrant {
                        owner: handle.ofd_id,
                        ..shared.grant
                    })
                    || !shared.readers.contains(&handle.ofd_id)
                {
                    return Err(Error::Invalid);
                }
                // Retain all state on uncertain release. A negative reader can
                // never be overruled by the remaining readers' successful ACKs.
                shared.poisoned |= !completed;
                if shared.readers.len() == 1 {
                    arena
                        .lock()
                        .map_err(|_| Error::Io)?
                        .invalidate(shared.grant)?;
                    data.storage
                        .release_file_read_snapshot(&shared.lifetime, !shared.poisoned)?;
                    if !shared.poisoned {
                        arena
                            .lock()
                            .map_err(|_| Error::Io)?
                            .release(shared.allocation)?;
                    }
                    reads.snapshots.remove(&grant.snapshot_id);
                    if reads.current == Some(grant.snapshot_id) {
                        reads.current = None;
                    }
                } else {
                    shared.readers.remove(&handle.ofd_id);
                    if shared.poisoned && reads.current == Some(grant.snapshot_id) {
                        arena.lock().map_err(|_| Error::Io)?.invalidate(grant)?;
                        reads.current = None;
                    }
                }
                io.file_read = None;
                if !completed {
                    io.failed = true;
                    record
                        .session_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                if close {
                    io.closed = true;
                }
                drop(reads);
                drop(io);
                self.retire_closed(&record)?;
                if close {
                    Ok(NamespaceReply::Closed { file: handle.file })
                } else {
                    Ok(NamespaceReply::FileReadReleased {
                        snapshot_id: grant.snapshot_id,
                    })
                }
            }
            _ => Err(Error::Invalid),
        }
    }
}
