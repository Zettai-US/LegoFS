//! Session capabilities and writer obligations. Command serialization follows
//! one SPSC session; payload copies hold only their own source/lease lock.
use super::*;
use legofs_common::error::Error;
use legofs_common::lifecycle::{PayloadPersistTicket, HOST_PERSIST_RECEIPT_BATCH_MAX};
use legofs_common::namespace::{NamespaceOp, NamespaceOpenFile, NamespaceReply};
use std::collections::BTreeMap;
mod read_snapshot;
pub(super) use read_snapshot::NamespaceFileReadCounters;
pub use read_snapshot::NamespaceFileReadStats;

#[derive(Debug)]
struct PendingWrite {
    handle: NamespaceOpenFile,
    ticket: PayloadPersistTicket,
    ranges: Vec<(u64, u64)>,
}
#[derive(Debug)]
struct WriteSource {
    handle: NamespaceOpenFile,
    ticket: legofs_common::namespace::NamespaceWriteTicket,
    live: std::sync::Mutex<bool>,
}
#[derive(Debug)]
struct ReadSource {
    handle: NamespaceOpenFile,
    grant: legofs_common::lifecycle::LifecycleReadGrant,
    view: std::sync::Mutex<ReadView>,
}
#[derive(Debug)]
struct ReadView {
    live: bool,
    mapping: Option<legofs_common::fabric_mapping::FabricReadView>,
}
#[derive(Default, Debug)]
pub(super) struct NamespaceIo {
    geometry: std::collections::HashMap<legofs_common::serving_transport::internal::FileId, u32>,
    reads: BTreeMap<u64, Arc<ReadSource>>,
    file_reads: BTreeMap<u64, Arc<read_snapshot::CachedFileRead>>,
    uncached_files: std::collections::BTreeSet<u64>,
    pending: BTreeMap<u64, PendingWrite>,
    sources: BTreeMap<u64, Arc<WriteSource>>,
    sequence: u64,
    failed: bool,
}
impl CxlServingClient {
    /// Track obligations across every OFD sharing this endpoint. The raw
    /// namespace_command remains the explicit protocol/testing interface.
    pub async fn namespace_managed_command(
        &self,
        operation: NamespaceOp,
    ) -> Result<legofs_common::rpc::RPCResult<NamespaceReply>, CxlServingClientError> {
        if !matches!(
            &operation,
            NamespaceOp::SyncFilesystem
                | NamespaceOp::CommitWrites { .. }
                | NamespaceOp::AcquireByteRead { .. }
                | NamespaceOp::AcquireReads { .. }
                | NamespaceOp::ReleaseReads { .. }
                | NamespaceOp::SelectWriteGeometry { .. }
                | NamespaceOp::AcquireWriteArena { .. }
                | NamespaceOp::ReleaseWriteArena { .. }
                | NamespaceOp::SubmitWriteReceipts { .. }
                | NamespaceOp::TruncateFile { .. }
                | NamespaceOp::SyncFile { .. }
                | NamespaceOp::CloseFile { .. }
        ) {
            return self.namespace_command(operation).await;
        }
        let mut state = self.namespace_io.lock().await;
        if state.failed {
            return Ok(Err(Error::Io));
        }
        // Hold the same session lock across revocation and its dependent
        // close/truncate/write, so a concurrent read cannot reinstall the OFD.
        let drain_file_read = match &operation {
            NamespaceOp::CloseFile { handle } => Some((*handle, true)),
            NamespaceOp::TruncateFile { handle, .. }
            | NamespaceOp::CommitWrites { handle, .. }
            | NamespaceOp::SelectWriteGeometry { handle, .. } => Some((*handle, false)),
            _ => None,
        };
        if let Some((handle, close)) = drain_file_read {
            state.uncached_files.remove(&handle.ofd_id);
            if state.file_reads.contains_key(&handle.ofd_id) {
                state.failed = true;
                if let Err(error) = self.drain_namespace_writes(&mut state).await? {
                    return Ok(Err(error));
                }
                if let Err(error) = self
                    .release_namespace_file_read(&mut state, handle, close)
                    .await?
                {
                    return Ok(Err(error));
                }
                state.failed = false;
                if close {
                    state.geometry.remove(&handle.file);
                    return Ok(Ok(NamespaceReply::Closed { file: handle.file }));
                }
            }
        }
        let consumed = match &operation {
            NamespaceOp::CommitWrites { handle, writes } => writes
                .iter()
                .map(|write| (*handle, write.ticket))
                .collect::<Vec<_>>(),
            NamespaceOp::ReleaseWriteArena { handle, tickets } => {
                tickets.iter().map(|ticket| (*handle, *ticket)).collect()
            }
            _ => Vec::new(),
        };
        let mut unique = std::collections::BTreeSet::new();
        if consumed.iter().any(|(handle, ticket)| {
            !unique.insert(ticket.operation_id)
                || !state
                    .sources
                    .get(&ticket.operation_id)
                    .is_some_and(|source| source.handle == *handle && source.ticket == *ticket)
        }) {
            return Ok(Err(Error::Invalid));
        }
        let released = match &operation {
            NamespaceOp::ReleaseReads {
                handle,
                leases,
                completed,
            } => {
                let mut ids = std::collections::BTreeSet::new();
                if leases.iter().any(|lease| {
                    !ids.insert(lease.read_lease_id)
                        || !state.reads.get(&lease.read_lease_id).is_some_and(|source| {
                            source.handle == *handle && source.grant.lease == *lease
                        })
                }) {
                    return Ok(Err(Error::Invalid));
                }
                state.failed = true;
                for lease in leases {
                    let mut view = state.reads[&lease.read_lease_id]
                        .view
                        .lock()
                        .map_err(|_| CxlServingClientError::NotDurableUnknown)?;
                    if *completed && !view.live {
                        return Ok(Err(Error::Io));
                    }
                    view.live = false;
                    if let Some(mapping) = view.mapping.take() {
                        mapping
                            .unmap()
                            .map_err(|_| CxlServingClientError::NotDurableUnknown)?;
                    }
                }
                leases.clone()
            }
            _ => Vec::new(),
        };
        state.failed = true;
        for (_, ticket) in &consumed {
            let source = &state.sources[&ticket.operation_id];
            let mut live = source
                .live
                .lock()
                .map_err(|_| CxlServingClientError::NotDurableUnknown)?;
            if !*live {
                return Ok(Err(Error::Io));
            }
            *live = false;
        }
        // Cancellation or an uncertain transport result keeps the session
        // failed. Never silently forget a possibly published source obligation.
        state.failed = true;
        if matches!(
            &operation,
            NamespaceOp::SyncFilesystem
                | NamespaceOp::TruncateFile { .. }
                | NamespaceOp::SyncFile { .. }
                | NamespaceOp::CloseFile { .. }
        ) || state.pending.len() >= 128
            || matches!(&operation, NamespaceOp::AcquireWriteArena { count, .. }
                if state.pending.len().saturating_add(*count as usize) >= 128)
        {
            match self.drain_namespace_writes(&mut state).await? {
                Ok(()) => (),
                Err(error) => return Ok(Err(error)),
            }
        }
        let result = self.namespace_command(operation.clone()).await?;
        let reply = match result {
            Ok(reply) => reply,
            Err(error) => {
                state.failed = matches!(&error, Error::Io);
                if !state.failed {
                    // Read views stay disabled after a rejected release. The
                    // caller may explicitly release with completed=false;
                    // failure must never manufacture successful unmapping.
                    for (_, ticket) in &consumed {
                        *state.sources[&ticket.operation_id]
                            .live
                            .lock()
                            .map_err(|_| CxlServingClientError::NotDurableUnknown)? = true;
                    }
                }
                return Ok(Err(error));
            }
        };
        match (&operation, &reply) {
            (
                NamespaceOp::SelectWriteGeometry { handle, .. },
                NamespaceReply::WriteGeometry { file, range_length },
            ) if *file == handle.file
                && legofs_common::lifecycle::lifecycle_direct_semantic_range_length_valid(
                    *range_length,
                ) =>
            {
                if state.geometry.len() >= 1024 {
                    state.geometry.clear();
                }
                state.geometry.insert(*file, *range_length);
            }
            (
                NamespaceOp::AcquireByteRead {
                    handle,
                    offset,
                    length,
                },
                NamespaceReply::ByteReadPlan(plan),
            ) if plan.matches_request(
                *offset,
                *length,
                legofs_common::namespace::NAMESPACE_READ_BATCH_MAX,
            ) && plan.grants.iter().flatten().all(|g| {
                g.lease.file_id == handle.file.local_ino
                    && g.lease.owner == handle.ofd_id
                    && g.lease.read_lease_id != 0
                    && Some(g.region_id) == self.namespace_payload_region
            }) =>
            {
                for grant in plan.grants.iter().flatten() {
                    if state.reads.contains_key(&grant.lease.read_lease_id) {
                        return Err(CxlServingClientError::Codec(CodecError::Malformed));
                    }
                    state.reads.insert(
                        grant.lease.read_lease_id,
                        Arc::new(ReadSource {
                            handle: *handle,
                            grant: *grant,
                            view: std::sync::Mutex::new(ReadView {
                                live: true,
                                mapping: None,
                            }),
                        }),
                    );
                }
            }
            (
                NamespaceOp::AcquireByteRead { offset, length, .. },
                NamespaceReply::ByteReadPlan(plan),
            ) => {
                eprintln!("LEGOFS_NAMESPACE_READ_PLAN_REJECT offset={} requested={} returned_offset={} returned_length={} range_length={} grants={} geometry_valid={}",
                    offset, length, plan.offset, plan.length, plan.range_length, plan.grants.len(),
                    plan.matches_request(*offset, *length, legofs_common::namespace::NAMESPACE_READ_BATCH_MAX));
                return Err(CxlServingClientError::Codec(CodecError::Malformed));
            }
            (NamespaceOp::AcquireReads { handle, ranges }, NamespaceReply::ReadGrants(grants))
                if grants.len() == ranges.len()
                    && grants.iter().zip(ranges).all(|(grant, range)| {
                        grant.is_none_or(|g| {
                            g.lease.file_id == handle.file.local_ino
                                && g.lease.owner == handle.ofd_id
                                && g.lease.range == *range
                                && g.lease.read_lease_id != 0
                                && Some(g.region_id) == self.namespace_payload_region
                        })
                    }) =>
            {
                for grant in grants.iter().flatten() {
                    if state
                        .reads
                        .insert(
                            grant.lease.read_lease_id,
                            Arc::new(ReadSource {
                                handle: *handle,
                                grant: *grant,
                                view: std::sync::Mutex::new(ReadView {
                                    live: true,
                                    mapping: None,
                                }),
                            }),
                        )
                        .is_some()
                    {
                        return Err(CxlServingClientError::Codec(CodecError::Malformed));
                    }
                }
            }
            (
                NamespaceOp::ReleaseReads {
                    leases, completed, ..
                },
                NamespaceReply::ReadReleases(releases),
            ) if releases.len() == leases.len()
                && releases.iter().zip(leases).all(|(release, lease)| {
                    release.lease == *lease && release.completed == *completed
                }) =>
            {
                ()
            }
            (
                NamespaceOp::AcquireWriteArena {
                    handle,
                    count,
                    slot_length,
                },
                NamespaceReply::WriteArena(grants),
            ) if grants.len() == *count as usize
                && grants.iter().all(|ticket| {
                    ticket.operation_id != 0
                        && ticket.grant.lease.owner == handle.session.session_generation
                        && ticket.grant.data_length == *slot_length
                        && Some(ticket.grant.region_id) == self.namespace_payload_region
                }) =>
            {
                for ticket in grants {
                    if state
                        .sources
                        .insert(
                            ticket.operation_id,
                            Arc::new(WriteSource {
                                handle: *handle,
                                ticket: *ticket,
                                live: std::sync::Mutex::new(true),
                            }),
                        )
                        .is_some()
                    {
                        return Err(CxlServingClientError::Codec(CodecError::Malformed));
                    }
                }
            }
            (
                NamespaceOp::CommitWrites { handle, writes },
                NamespaceReply::WriteOutcomes(outcomes),
            ) => {
                if outcomes.len() != writes.len()
                    || outcomes
                        .iter()
                        .zip(writes)
                        .any(|(outcome, write)| outcome.validate_for(*handle, write).is_err())
                {
                    return Err(CxlServingClientError::Codec(CodecError::Malformed));
                }
                for (outcome, write) in outcomes.iter().zip(writes) {
                    if let Some(ticket) = outcome.persistence {
                        if Some(ticket.region_id) != self.namespace_payload_region
                            || state.pending.contains_key(&ticket.op_id)
                        {
                            return Err(CxlServingClientError::Codec(CodecError::Malformed));
                        }
                        let ranges = if write.zero_initialized {
                            vec![(
                                ticket.mapping_offset + u64::from(ticket.data_offset),
                                u64::from(write.range.length),
                            )]
                        } else {
                            write
                                .dirty_spans
                                .iter()
                                .map(|span| {
                                    (
                                        ticket.mapping_offset
                                            + u64::from(ticket.data_offset)
                                            + u64::from(span.offset),
                                        u64::from(span.length),
                                    )
                                })
                                .collect()
                        };
                        state.pending.insert(
                            ticket.op_id,
                            PendingWrite {
                                handle: *handle,
                                ticket,
                                ranges,
                            },
                        );
                    }
                }
            }
            (
                NamespaceOp::SubmitWriteReceipts { receipts, .. },
                NamespaceReply::WriteReceiptsAccepted { count },
            ) if *count as usize == receipts.len() => {
                for receipt in receipts {
                    state.pending.remove(&receipt.ticket.op_id);
                    state.sequence = state.sequence.max(receipt.completion_sequence);
                }
            }
            (
                NamespaceOp::ReleaseWriteArena { tickets, .. },
                NamespaceReply::WriteArenaReleased { count },
            ) if *count as usize == tickets.len() => (),
            (
                NamespaceOp::TruncateFile { handle, size },
                NamespaceReply::FileTruncated { file, size: actual },
            ) if *file == handle.file && actual == size => (),
            (NamespaceOp::SyncFile { handle }, NamespaceReply::FileSynced { file })
                if *file == handle.file =>
            {
                ()
            }
            (NamespaceOp::SyncFilesystem, NamespaceReply::FilesystemSynced { .. }) => (),
            (NamespaceOp::CloseFile { handle }, NamespaceReply::Closed { file })
                if *file == handle.file =>
            {
                state.geometry.remove(file);
            }
            _ => return Err(CxlServingClientError::Codec(CodecError::Malformed)),
        }
        for lease in released {
            state.reads.remove(&lease.read_lease_id);
        }
        for (_, ticket) in consumed {
            state.sources.remove(&ticket.operation_id);
        }
        state.failed = false;
        Ok(Ok(reply))
    }

    /// Geometry is a format fact, never OFD authorization. Every write still
    /// acquires server-validated source capabilities before payload access.
    pub async fn namespace_write_geometry(
        &self,
        handle: NamespaceOpenFile,
        preferred: u32,
    ) -> Result<legofs_common::rpc::RPCResult<u32>, CxlServingClientError> {
        {
            let state = self.namespace_io.lock().await;
            if state.failed {
                return Ok(Err(Error::Io));
            }
            if let Some(length) = state.geometry.get(&handle.file) {
                return Ok(Ok(*length));
            }
        }
        match self
            .namespace_managed_command(NamespaceOp::SelectWriteGeometry { handle, preferred })
            .await?
        {
            Ok(NamespaceReply::WriteGeometry { file, range_length }) if file == handle.file => {
                Ok(Ok(range_length))
            }
            Err(error) => Ok(Err(error)),
            _ => Err(CxlServingClientError::Codec(CodecError::Malformed)),
        }
    }

    fn validate_namespace_payload_handle(&self, handle: NamespaceOpenFile) -> Result<(), Error> {
        use legofs_common::serving_transport::gate::ServingGateState;
        self.lane
            .validate_live_identity()
            .map_err(|_| Error::Errno(libc::EHOSTDOWN))?;
        let gate = self
            .namespace_payload_gate
            .as_ref()
            .ok_or(Error::NotSupported)?
            .current()
            .map_err(|_| Error::Errno(libc::EHOSTDOWN))?;
        if gate.state != ServingGateState::Serving
            || gate.serving_incarnation != handle.serving_incarnation
            || handle.session != self.namespace_session()
        {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        if !self
            .direct_metadata_reader
            .as_ref()
            .ok_or(Error::NotSupported)?
            .namespace_payload_ready(&self.lane)
            .map_err(|_| Error::Io)?
        {
            return Err(Error::Io);
        }
        Ok(())
    }

    /// Copy from an exact locally tracked read lease. A read-only view is
    /// retained until release, which holds the same per-lease lock and revokes
    /// it before reporting completion. The pool preserves other live readers'
    /// protection references. No payload access holds the session gate.
    pub async fn namespace_copy_read(
        &self,
        handle: NamespaceOpenFile,
        grant: legofs_common::lifecycle::LifecycleReadGrant,
        offset: u32,
        destination: &mut [u8],
    ) -> Result<(), Error> {
        let length = u32::try_from(destination.len()).map_err(|_| Error::Invalid)?;
        if offset
            .checked_add(length)
            .filter(|end| *end <= grant.data_length && *end <= grant.lease.range.length)
            .is_none()
        {
            return Err(Error::Invalid);
        }
        let source = {
            let state = self.namespace_io.lock().await;
            if state.failed {
                return Err(Error::Io);
            }
            let source = state
                .reads
                .get(&grant.lease.read_lease_id)
                .ok_or(Error::Invalid)?;
            if source.handle != handle || source.grant != grant {
                return Err(Error::Invalid);
            }
            source.clone()
        };
        let mut view = source.view.lock().map_err(|_| Error::Io)?;
        if !view.live {
            return Err(Error::Invalid);
        }
        self.validate_namespace_payload_handle(handle)?;
        let end = grant
            .mapping_offset
            .checked_add(grant.mapping_length)
            .ok_or(Error::Invalid)?;
        let (pool_start, pool_length) = self.namespace_payload_bounds;
        let pool_end = pool_start.checked_add(pool_length).ok_or(Error::Invalid)?;
        let data = grant
            .mapping_offset
            .checked_add(u64::from(grant.data_offset))
            .ok_or(Error::Invalid)?;
        if grant.mapping_offset < pool_start
            || end > pool_end
            || data
                .checked_add(u64::from(grant.data_length))
                .filter(|last| *last <= end)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let copied = (|| -> std::io::Result<()> {
            if destination.is_empty() {
                return Ok(());
            }
            let position = data + u64::from(offset);
            if !view
                .mapping
                .as_ref()
                .is_some_and(|mapping| mapping.contains_bytes(position, destination.len()))
            {
                let pool = self
                    .namespace_read_pool
                    .as_ref()
                    .ok_or_else(|| std::io::Error::other("namespace read region is not bound"))?;
                let replacement = pool.acquire_for_read(position, destination.len())?;
                if let Some(previous) = view.mapping.replace(replacement) {
                    previous.unmap()?;
                }
            }
            view.mapping
                .as_ref()
                .unwrap()
                .read_into(position, destination)?;
            Ok(())
        })();
        if copied.is_err() {
            view.live = false;
            return Err(Error::Io);
        }
        if let Err(error) = self.validate_namespace_payload_handle(handle) {
            view.live = false;
            return Err(error);
        }
        Ok(())
    }

    /// Copy only an issued private source. The per-source lock excludes
    /// commit/return without serializing copies on unrelated source grants.
    pub async fn namespace_stage_write(
        &self,
        handle: NamespaceOpenFile,
        ticket: legofs_common::namespace::NamespaceWriteTicket,
        range: legofs_common::lifecycle::LogicalRange,
        offset: u32,
        bytes: &[u8],
    ) -> Result<legofs_common::namespace::NamespaceWrite, Error> {
        use legofs_common::lifecycle::{
            lifecycle_direct_semantic_range_length_valid, LifecycleDirtySpan, LogicalRange,
        };
        LogicalRange::new(range.start, range.length)?;
        let length = u32::try_from(bytes.len()).map_err(|_| Error::Invalid)?;
        if length == 0
            || !lifecycle_direct_semantic_range_length_valid(range.length)
            || range.start % u64::from(range.length) != 0
            || range.length > ticket.grant.data_length
            || offset
                .checked_add(length)
                .filter(|end| *end <= range.length)
                .is_none()
        {
            return Err(Error::Invalid);
        }
        let source = {
            let state = self.namespace_io.lock().await;
            if state.failed {
                return Err(Error::Io);
            }
            let source = state
                .sources
                .get(&ticket.operation_id)
                .ok_or(Error::Invalid)?;
            if source.handle != handle || source.ticket != ticket {
                return Err(Error::Invalid);
            }
            source.clone()
        };
        let mut live = source.live.lock().map_err(|_| Error::Io)?;
        if !*live {
            return Err(Error::Invalid);
        }
        self.validate_namespace_payload_handle(handle)?;
        let grant = ticket.grant;
        let alignment = self.namespace_payload_alignment;
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(Error::Invalid);
        }
        let data_start = grant
            .mapping_offset
            .checked_add(u64::from(grant.data_offset))
            .ok_or(Error::Invalid)?;
        let data_end = data_start
            .checked_add(u64::from(grant.data_length))
            .ok_or(Error::Invalid)?;
        let start = data_start / alignment * alignment;
        let end =
            data_end.checked_add(alignment - 1).ok_or(Error::Invalid)? / alignment * alignment;
        if start < grant.mapping_offset
            || end
                > grant
                    .mapping_offset
                    .checked_add(grant.mapping_length)
                    .ok_or(Error::Invalid)?
        {
            return Err(Error::Invalid);
        }
        let pool = self
            .namespace_payload_pool
            .as_ref()
            .ok_or(Error::NotSupported)?;
        let copied = (|| -> std::io::Result<()> {
            let mapping = pool.acquire(start, end - start)?;
            if offset != 0 || length != grant.data_length {
                mapping.zero(data_start, grant.data_length as usize)?;
            }
            mapping.write(data_start + u64::from(offset), bytes)?;
            mapping.unmap()
        })();
        if copied.is_err() {
            *live = false;
            return Err(Error::Io);
        }
        if let Err(error) = self.validate_namespace_payload_handle(handle) {
            *live = false;
            return Err(error);
        }
        Ok(legofs_common::namespace::NamespaceWrite {
            ticket,
            range,
            dirty_spans: vec![LifecycleDirtySpan { offset, length }],
            zero_initialized: true,
        })
    }

    async fn drain_namespace_writes(
        &self,
        state: &mut NamespaceIo,
    ) -> Result<legofs_common::rpc::RPCResult<()>, CxlServingClientError> {
        if state.pending.is_empty() {
            return Ok(Ok(()));
        }
        let handle = state
            .pending
            .values()
            .next()
            .ok_or(CxlServingClientError::Configuration)?
            .handle;
        if let Err(error) = self.validate_namespace_payload_handle(handle) {
            return Ok(Err(error));
        }
        if state.pending.values().any(|pending| {
            pending.handle.session != handle.session
                || pending.handle.serving_incarnation != handle.serving_incarnation
        }) {
            return Err(CxlServingClientError::Configuration);
        }
        let pool = self
            .namespace_payload_pool
            .clone()
            .ok_or(CxlServingClientError::Configuration)?;
        let alignment = self.namespace_payload_alignment;
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(CxlServingClientError::Configuration);
        }
        let mut ranges: Vec<_> = state
            .pending
            .values()
            .flat_map(|pending| pending.ranges.iter().copied())
            .collect();
        // Coalesce page envelopes only for the provider. Ticket digests still
        // describe the exact logical bytes, not expanded msync pages.
        for (offset, length) in &mut ranges {
            let end = offset
                .checked_add(*length)
                .and_then(|end| end.checked_add(alignment - 1))
                .ok_or(CxlServingClientError::Configuration)?
                / alignment
                * alignment;
            *offset = *offset / alignment * alignment;
            *length = end - *offset;
        }
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for (offset, length) in ranges {
            let end = offset + length;
            if let Some((start, previous_length)) = merged.last_mut() {
                if offset <= *start + *previous_length {
                    *previous_length = (*start + *previous_length).max(end) - *start;
                    continue;
                }
            }
            merged.push((offset, length));
        }
        let persisted = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            for (offset, length) in merged {
                let mapping = pool.acquire(offset, length)?;
                mapping.persist_all()?;
                mapping.unmap()?;
            }
            Ok(())
        })
        .await
        .map_err(|_| CxlServingClientError::NotDurableUnknown)?;
        if persisted.is_err() {
            return Ok(Err(Error::Io));
        }

        if let Err(error) = self.validate_namespace_payload_handle(handle) {
            return Ok(Err(error));
        }

        let mut cohorts: BTreeMap<u64, (NamespaceOpenFile, Vec<HostPersistReceipt>)> =
            BTreeMap::new();
        for pending in state.pending.values() {
            state.sequence = state
                .sequence
                .checked_add(1)
                .ok_or(CxlServingClientError::RequestIdentityExhausted)?;
            // The current namespace runtime explicitly selects regular-file
            // shared mapping + msync. Generation 1 identifies this provider;
            // it is not hardware or power-loss completion evidence.
            let receipt = HostPersistReceipt::new(pending.ticket, 1, state.sequence)
                .map_err(|_| CxlServingClientError::Configuration)?;
            cohorts
                .entry(pending.handle.ofd_id)
                .or_insert_with(|| (pending.handle, Vec::new()))
                .1
                .push(receipt);
        }
        for (_, (handle, receipts)) in cohorts {
            for batch in receipts.chunks(HOST_PERSIST_RECEIPT_BATCH_MAX) {
                match self
                    .namespace_command(NamespaceOp::SubmitWriteReceipts {
                        handle,
                        receipts: batch.to_vec(),
                    })
                    .await?
                {
                    Ok(NamespaceReply::WriteReceiptsAccepted { count })
                        if count as usize == batch.len() =>
                    {
                        for receipt in batch {
                            state.pending.remove(&receipt.ticket.op_id);
                        }
                    }
                    Err(error) => return Ok(Err(error)),
                    _ => return Err(CxlServingClientError::Codec(CodecError::Malformed)),
                }
            }
        }
        Ok(Ok(()))
    }
}
