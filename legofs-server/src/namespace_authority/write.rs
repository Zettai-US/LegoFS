use super::*;
use legofs_common::{
    lifecycle::{
        LifecycleDirectWriteBatchItem, LifecycleFileAttributes, LifecycleReserveRequest,
        LifecycleWritePrecondition,
    },
    namespace::{NamespaceOpenAccess, NamespaceSession, NamespaceWriteTicket},
};
const MAX_WRITE_BATCH: usize = 128;
const MAX_WRITE_TICKETS: usize = 256;
impl NamespaceAuthority {
    pub(super) fn execute_write(
        &self,
        operation: NamespaceOp,
        session: NamespaceSession,
    ) -> Result<NamespaceReply> {
        let handle = match &operation {
            NamespaceOp::AcquireWriteArena { handle, .. }
            | NamespaceOp::CommitWrites { handle, .. }
            | NamespaceOp::ReleaseWriteArena { handle, .. }
            | NamespaceOp::SelectWriteGeometry { handle, .. }
            | NamespaceOp::ReadFileInfo { handle }
            | NamespaceOp::SubmitWriteReceipts { handle, .. } => *handle,
            _ => return Err(Error::Invalid),
        };
        let record = self.open_data_record(handle, session)?;
        let mut io = record.io.lock().map_err(|_| Error::Io)?;
        let data = self.data.get().ok_or(Error::NotSupported)?;
        if matches!(&operation, NamespaceOp::ReadFileInfo { .. }) {
            if io.closed {
                return Err(Error::Errno(libc::EBADF));
            }
            return data
                .storage
                .file_info(handle.file)
                .map(NamespaceReply::FileInfo);
        }
        if handle.access == NamespaceOpenAccess::Read {
            return Err(Error::Errno(libc::EBADF));
        }
        match operation {
            NamespaceOp::SelectWriteGeometry { preferred, .. } => {
                if io.closed {
                    return Err(Error::Errno(libc::EBADF));
                }
                if io.failed {
                    return Err(Error::Io);
                }
                let _publication = record.publication.read().map_err(|_| Error::Io)?;
                self.invalidate_file_read(&record)?;
                let range_length = data.storage.select_write_geometry(handle.file, preferred)?;
                Ok(NamespaceReply::WriteGeometry {
                    file: handle.file,
                    range_length,
                })
            }
            NamespaceOp::AcquireWriteArena {
                count, slot_length, ..
            } => {
                if io.closed {
                    return Err(Error::Errno(libc::EBADF));
                }
                if io.failed {
                    return Err(Error::Io);
                }
                if count == 0
                    || count as usize > MAX_WRITE_BATCH
                    || io.writes.len() + io.receipts.len() + count as usize > MAX_WRITE_TICKETS
                    || !legofs_common::lifecycle::lifecycle_direct_arena_slot_length_valid(
                        slot_length,
                    )
                {
                    return Err(Error::Invalid);
                }
                let first_operation =
                    data.reserve_operation_ids(handle.session.session_generation, count)?;
                let grants = match data.storage.acquire_write_arena(
                    handle.session.session_generation,
                    count,
                    slot_length,
                    data.region,
                ) {
                    Ok(grants) => grants,
                    Err(error) => {
                        io.failed = true;
                        record
                            .session_failed
                            .store(true, std::sync::atomic::Ordering::Release);
                        return Err(error);
                    }
                };
                let mut tickets = Vec::with_capacity(grants.len());
                for (index, grant) in grants.into_iter().enumerate() {
                    let ticket = NamespaceWriteTicket {
                        grant,
                        operation_id: first_operation + index as u64,
                    };
                    io.writes.insert(ticket.operation_id, ticket);
                    tickets.push(ticket);
                }
                Ok(NamespaceReply::WriteArena(tickets))
            }
            NamespaceOp::CommitWrites { writes, .. } => {
                if io.failed {
                    return Err(Error::Io);
                }
                if writes.is_empty() || writes.len() > MAX_WRITE_BATCH {
                    return Err(Error::Invalid);
                }
                let mut ids = std::collections::HashSet::new();
                let mut items = Vec::with_capacity(writes.len());
                let mut size = 0;
                for write in &writes {
                    if !ids.insert(write.ticket.operation_id)
                        || io.writes.get(&write.ticket.operation_id) != Some(&write.ticket)
                    {
                        return Err(Error::Invalid);
                    }
                    legofs_common::lifecycle::LogicalRange::new(
                        write.range.start,
                        write.range.length,
                    )?;
                    if !legofs_common::lifecycle::lifecycle_direct_semantic_range_length_valid(
                        write.range.length,
                    ) || write.range.start % u64::from(write.range.length) != 0
                        || write.range.length > write.ticket.grant.data_length
                        || write.dirty_spans.is_empty()
                    {
                        return Err(Error::Invalid);
                    }
                    let mut previous_end = 0;
                    for span in &write.dirty_spans {
                        let end = span.offset.checked_add(span.length).ok_or(Error::Invalid)?;
                        if span.length == 0
                            || end > write.range.length
                            || span.offset < previous_end
                        {
                            return Err(Error::Invalid);
                        }
                        previous_end = end;
                        size = size.max(
                            write
                                .range
                                .start
                                .checked_add(u64::from(end))
                                .ok_or(Error::Invalid)?,
                        );
                    }
                    items.push(LifecycleDirectWriteBatchItem {
                        arena_lease: write.ticket.grant.lease,
                        request: LifecycleReserveRequest {
                            op_id: write.ticket.operation_id,
                            owner: handle.session.session_generation,
                            file_id: handle.file.local_ino,
                            range: write.range,
                            precondition: LifecycleWritePrecondition::CurrentRange,
                            failpoint: None,
                        },
                        dirty_spans: write.dirty_spans.clone(),
                        writer_persisted: false,
                        zero_initialized: write.zero_initialized,
                    });
                }
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Error::Io)?
                    .as_secs() as i64;
                let _publication = record.publication.read().map_err(|_| Error::Io)?;
                self.invalidate_file_read(&record)?;
                // Lifecycle atomically merges EOF with the current file's high
                // watermark under its existing state lock, including other OFDs.
                let outcomes = match data.storage.commit_write_batch_with_mode(
                    handle.file,
                    handle.session.session_generation,
                    &items,
                    LifecycleFileAttributes {
                        size,
                        mtime: now,
                        ctime: now,
                    },
                    data.publication.mode(),
                ) {
                    Ok(outcomes) => outcomes,
                    Err(error) => {
                        io.failed = true;
                        record
                            .session_failed
                            .store(true, std::sync::atomic::Ordering::Release);
                        return Err(error);
                    }
                };
                // Lifecycle state is unlocked here. Sample current attributes
                // under the publisher lock so out-of-order OFD completions
                // cannot restore an older EOF or namespace permission state.
                if let Err(error) = self.publish_data_attributes(&[], &[handle.file]) {
                    io.failed = true;
                    record
                        .session_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    let _ = self.publisher.disable();
                    return Err(error);
                }
                let replies = (|| {
                    if outcomes.len() != items.len() {
                        return Err(Error::Io);
                    }
                    outcomes.into_iter().zip(&items).map(|(result, item)| {
                        let persistence = if result.writer_receipt_for(&item.request, item.arena_lease)? {
                            Some(data.storage.pending_write_ticket(handle.file,
                                handle.session.session_generation,
                                legofs_common::lifecycle::PayloadPublicationIdentity::LayoutEpoch(result.layout_epoch),
                                result.op_id)?)
                        } else { None };
                        Ok(legofs_common::namespace::NamespaceWriteOutcome { result, persistence })
                    }).collect::<Result<Vec<_>>>()
                })();
                let replies = match replies {
                    Ok(replies) => replies,
                    Err(error) => {
                        io.failed = true;
                        record
                            .session_failed
                            .store(true, std::sync::atomic::Ordering::Release);
                        return Err(error);
                    }
                };
                for reply in &replies {
                    if let Some(ticket) = reply.persistence {
                        io.receipts.insert(ticket.op_id, ticket);
                        record
                            .session_receipts
                            .fetch_add(1, std::sync::atomic::Ordering::Release);
                    }
                }
                for write in &writes {
                    io.writes.remove(&write.ticket.operation_id);
                }
                // retire_closed reacquires the OFD lock: release publication
                // admission first, so a truncate holding OFD -> publication
                // cannot form a cycle with this completed writer.
                drop(_publication);
                drop(io);
                self.retire_closed(&record)?;
                Ok(NamespaceReply::WriteOutcomes(replies))
            }
            NamespaceOp::SubmitWriteReceipts { receipts, .. } => {
                if receipts.is_empty()
                    || receipts.len() > legofs_common::lifecycle::HOST_PERSIST_RECEIPT_BATCH_MAX
                {
                    return Err(Error::Invalid);
                }
                let mut ids = std::collections::HashSet::new();
                if receipts.iter().any(|receipt| {
                    !ids.insert(receipt.ticket.op_id)
                        || io.receipts.get(&receipt.ticket.op_id) != Some(&receipt.ticket)
                }) {
                    return Err(Error::Invalid);
                }
                data.storage.record_write_receipts(
                    handle.file,
                    handle.session.session_generation,
                    &receipts,
                )?;
                for receipt in &receipts {
                    io.receipts.remove(&receipt.ticket.op_id);
                    record
                        .session_receipts
                        .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                }
                drop(io);
                self.retire_closed(&record)?;
                data.notify_proofs();
                Ok(NamespaceReply::WriteReceiptsAccepted {
                    count: receipts.len() as u32,
                })
            }
            NamespaceOp::ReleaseWriteArena { tickets, .. } => {
                if tickets.is_empty() || tickets.len() > MAX_WRITE_BATCH {
                    return Err(Error::Invalid);
                }
                let mut ids = std::collections::HashSet::new();
                if tickets.iter().any(|ticket| {
                    !ids.insert(ticket.operation_id)
                        || io.writes.get(&ticket.operation_id) != Some(ticket)
                }) {
                    return Err(Error::Invalid);
                }
                let leases = tickets
                    .iter()
                    .map(|ticket| ticket.grant.lease)
                    .collect::<Vec<_>>();
                let count = data
                    .storage
                    .release_write_arena(handle.session.session_generation, &leases)?;
                if count != tickets.len() {
                    io.failed = true;
                    record
                        .session_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(Error::Io);
                }
                for ticket in tickets {
                    io.writes.remove(&ticket.operation_id);
                }
                drop(io);
                self.retire_closed(&record)?;
                Ok(NamespaceReply::WriteArenaReleased {
                    count: count as u32,
                })
            }
            _ => Err(Error::Invalid),
        }
    }
}
