//! File-local read capabilities, independent of dentry cache/grace. Metadata is
//! copied and verified once; file bytes always come from the shared data pool.
use super::*;
use legofs_common::{
    fabric_mapping::FabricReadView,
    namespace::{NamespaceFileReadGrant, NamespaceReadIndex},
};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{fence, AtomicU64, Ordering},
        Mutex,
    },
};

const MAX_FILES: usize = 16;
const MAX_VIEWS: usize = 512;
const MAX_VIEW_BYTES: u64 = 1 << 30;

#[derive(Default, Debug, Clone, Copy, Eq, PartialEq, serde::Serialize)]
pub struct NamespaceFileReadStats {
    pub grants: u64,
    pub reads: u64,
    pub bytes: u64,
    pub invalidations: u64,
    pub byte_plan_resolutions: u64,
    pub releases: u64,
}
#[derive(Default, Debug)]
pub(in super::super) struct NamespaceFileReadCounters {
    grants: AtomicU64,
    reads: AtomicU64,
    bytes: AtomicU64,
    invalidations: AtomicU64,
    byte_plan_resolutions: AtomicU64,
    releases: AtomicU64,
}
impl NamespaceFileReadCounters {
    pub(in super::super::super) fn snapshot(&self) -> NamespaceFileReadStats {
        NamespaceFileReadStats {
            grants: self.grants.load(Ordering::Relaxed),
            reads: self.reads.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            invalidations: self.invalidations.load(Ordering::Relaxed),
            byte_plan_resolutions: self.byte_plan_resolutions.load(Ordering::Relaxed),
            releases: self.releases.load(Ordering::Relaxed),
        }
    }
}
#[derive(Debug)]
pub(super) struct CachedFileRead {
    handle: NamespaceOpenFile,
    grant: NamespaceFileReadGrant,
    view: Mutex<FileView>,
}
#[derive(Debug)]
struct FileView {
    live: bool,
    index: Option<NamespaceReadIndex>,
    windows: BTreeMap<(u64, u64), (u64, u64)>,
    mappings: BTreeMap<(u64, u64), FabricReadView>,
    order: VecDeque<(u64, u64)>,
    bytes: u64,
}
// Aggregate the captured file's page coverage once. A tiny file sharing a
// large arena does not repeatedly change protection on unrelated arena pages.
fn file_windows(
    index: &NamespaceReadIndex,
    alignment: u64,
) -> Result<BTreeMap<(u64, u64), (u64, u64)>, Error> {
    if alignment == 0 {
        return Err(Error::Invalid);
    }
    let mut windows = BTreeMap::<(u64, u64), (u64, u64)>::new();
    for entry in &index.entries {
        let position = entry
            .mapping_offset
            .checked_add(u64::from(entry.data_offset))
            .ok_or(Error::Invalid)?;
        let start = position / alignment * alignment;
        let end = position
            .checked_add(u64::from(entry.data_length))
            .and_then(|v| v.checked_add(alignment - 1))
            .ok_or(Error::Invalid)?
            / alignment
            * alignment;
        if start < entry.mapping_offset
            || end
                > entry
                    .mapping_offset
                    .checked_add(entry.mapping_length)
                    .ok_or(Error::Invalid)?
        {
            return Err(Error::Invalid);
        }
        windows
            .entry((entry.mapping_offset, entry.mapping_length))
            .and_modify(|window| {
                window.0 = window.0.min(start);
                window.1 = window.1.max(end);
            })
            .or_insert((start, end));
    }
    for window in windows.values_mut() {
        window.1 -= window.0;
    }
    Ok(windows)
}

impl CachedFileRead {
    fn revoke(&self) -> Result<(), Error> {
        let mut view = self.view.lock().map_err(|_| Error::Io)?;
        // Completion is never derived from a timeout, Drop or another OFD.
        view.live = false;
        for (_, mapping) in std::mem::take(&mut view.mappings) {
            mapping.unmap().map_err(|_| Error::Io)?;
        }
        view.order.clear();
        view.bytes = 0;
        view.index = None;
        view.windows.clear();
        Ok(())
    }
    fn copy(
        &self,
        client: &CxlServingClient,
        offset: u64,
        destination: &mut [u8],
    ) -> Result<Option<usize>, Error> {
        let mut view = self.view.lock().map_err(|_| Error::Io)?;
        if !view.live {
            return Ok(None);
        }
        client.validate_namespace_payload_handle(self.handle)?;
        if !self.grant.is_current(client.lane.mapping())? {
            return Ok(None);
        }
        let length = destination
            .len()
            .min(self.grant.file_size.saturating_sub(offset) as usize);
        let geometry = u64::from(self.grant.range_length);
        let mut copied = 0;
        while copied < length {
            if geometry == 0 {
                // A verified empty layout with truncate-created sparse EOF.
                destination[..length].fill(0);
                break;
            }
            let position = offset + copied as u64;
            let start = position / geometry * geometry;
            let within = position - start;
            let count = (length - copied).min((geometry - within) as usize);
            let index = view.index.as_ref().ok_or(Error::Io)?;
            let entry = index
                .entries
                .binary_search_by_key(&start, |entry| entry.start)
                .ok()
                .map(|i| index.entries[i]);
            if let Some(entry) = entry {
                let key = *view
                    .windows
                    .get(&(entry.mapping_offset, entry.mapping_length))
                    .ok_or(Error::Io)?;
                if !view.mappings.contains_key(&key) {
                    if key.1 > MAX_VIEW_BYTES {
                        return Ok(None);
                    }
                    while view.mappings.len() >= MAX_VIEWS || view.bytes + key.1 > MAX_VIEW_BYTES {
                        let oldest = view.order.pop_front().ok_or(Error::Io)?;
                        let mapping = view.mappings.remove(&oldest).ok_or(Error::Io)?;
                        mapping.unmap().map_err(|_| Error::Io)?;
                        view.bytes -= oldest.1;
                    }
                    // Keep the physical envelope while this snapshot pins it.
                    // Unlike per-call 2 MiB protection changes, subsequent
                    // small reads require no mprotect or server round trip.
                    let mapping = client
                        .namespace_read_pool
                        .as_ref()
                        .ok_or(Error::NotSupported)?
                        .acquire(key.0, key.1)
                        .map_err(|_| Error::Io)?;
                    view.mappings.insert(key, mapping);
                    view.order.push_back(key);
                    view.bytes += key.1;
                }
                let data = entry.mapping_offset + u64::from(entry.data_offset) + within;
                view.mappings
                    .get(&key)
                    .ok_or(Error::Io)?
                    .read_into(data, &mut destination[copied..copied + count])
                    .map_err(|_| Error::Io)?;
            } else {
                destination[copied..copied + count].fill(0);
            }
            copied += count;
        }
        // Captured data is COW-pinned. If invalidation overlaps the copy, use
        // one authoritative byte plan instead of reporting a cached result.
        fence(Ordering::SeqCst);
        client.validate_namespace_payload_handle(self.handle)?;
        if !self.grant.is_current(client.lane.mapping())? {
            return Ok(None);
        }
        Ok(Some(length))
    }
}
impl CxlServingClient {
    pub async fn namespace_snapshot_read(
        &self,
        handle: NamespaceOpenFile,
        offset: u64,
        destination: &mut [u8],
    ) -> Result<legofs_common::rpc::RPCResult<Option<usize>>, CxlServingClientError> {
        if let Err(error) = self.validate_namespace_payload_handle(handle) {
            return Ok(Err(error));
        }
        if handle.access == legofs_common::namespace::NamespaceOpenAccess::Write {
            return Ok(Err(Error::Errno(libc::EBADF)));
        }
        if offset.checked_add(destination.len() as u64).is_none() {
            return Ok(Err(Error::Invalid));
        }
        let source = {
            let mut state = self.namespace_io.lock().await;
            if state.failed {
                return Ok(Err(Error::Io));
            }
            if state.uncached_files.contains(&handle.ofd_id) {
                self.namespace_file_reads
                    .byte_plan_resolutions
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(Ok(None));
            }
            let cached = state.file_reads.get(&handle.ofd_id).cloned();
            let current = match cached.as_ref() {
                Some(source) if source.handle == handle => {
                    source.grant.is_current(self.lane.mapping())
                }
                Some(_) => return Ok(Err(Error::Invalid)),
                None => Ok(false),
            };
            let current = match current {
                Ok(value) => value,
                Err(error) => return Ok(Err(error)),
            };
            if current {
                cached.unwrap()
            } else {
                // Cancellation after this point retains a failed session and
                // every known grant. It cannot silently authorize physical reuse.
                state.failed = true;
                if cached.is_some() {
                    self.namespace_file_reads
                        .invalidations
                        .fetch_add(1, Ordering::Relaxed);
                    if let Err(error) = self
                        .release_namespace_file_read(&mut state, handle, false)
                        .await?
                    {
                        return Ok(Err(error));
                    }
                }
                if state.file_reads.len() >= MAX_FILES {
                    let oldest = state
                        .file_reads
                        .first_key_value()
                        .ok_or(CxlServingClientError::Configuration)?
                        .1
                        .handle;
                    if let Err(error) = self
                        .release_namespace_file_read(&mut state, oldest, false)
                        .await?
                    {
                        return Ok(Err(error));
                    }
                }
                if let Err(error) = self.drain_namespace_writes(&mut state).await? {
                    return Ok(Err(error));
                }
                let grant = match self
                    .namespace_command(NamespaceOp::AcquireFileRead { handle })
                    .await?
                {
                    Ok(NamespaceReply::FileReadSnapshot(grant)) => grant,
                    Err(Error::NoSpace | Error::NotSupported) => {
                        state.uncached_files.insert(handle.ofd_id);
                        state.failed = false;
                        self.namespace_file_reads
                            .byte_plan_resolutions
                            .fetch_add(1, Ordering::Relaxed);
                        return Ok(Ok(None));
                    }
                    Err(error) => {
                        state.failed = error == Error::Io;
                        return Ok(Err(error));
                    }
                    _ => return Err(CxlServingClientError::Codec(CodecError::Malformed)),
                };
                if grant.file != handle.file
                    || grant.owner != handle.ofd_id
                    || Some(grant.region_id) != self.namespace_payload_region
                {
                    return Err(CxlServingClientError::Codec(CodecError::Malformed));
                }
                let source = Arc::new(CachedFileRead {
                    handle,
                    grant,
                    view: Mutex::new(FileView {
                        live: true,
                        index: None,
                        windows: BTreeMap::new(),
                        mappings: BTreeMap::new(),
                        order: VecDeque::new(),
                        bytes: 0,
                    }),
                });
                state.file_reads.insert(handle.ofd_id, source.clone());
                self.namespace_file_reads
                    .grants
                    .fetch_add(1, Ordering::Relaxed);
                let layout = self.lane.region_layout();
                let index = match NamespaceReadIndex::read(
                    self.lane.mapping(),
                    grant,
                    (layout.metadata_layout_offset, layout.metadata_layout_length),
                    self.namespace_payload_bounds,
                ) {
                    Ok(Some(index)) => index,
                    Ok(None) => {
                        if let Err(error) = self
                            .release_namespace_file_read(&mut state, handle, false)
                            .await?
                        {
                            return Ok(Err(error));
                        }
                        state.failed = false;
                        self.namespace_file_reads
                            .byte_plan_resolutions
                            .fetch_add(1, Ordering::Relaxed);
                        return Ok(Ok(None));
                    }
                    Err(error) => return Ok(Err(error)),
                };
                let windows = match file_windows(&index, self.namespace_payload_alignment) {
                    Ok(windows) => windows,
                    Err(error) => return Ok(Err(error)),
                };
                {
                    let mut view = source
                        .view
                        .lock()
                        .map_err(|_| CxlServingClientError::NotDurableUnknown)?;
                    view.windows = windows;
                    view.index = Some(index);
                }
                state.failed = false;
                source
            }
        };
        match source.copy(self, offset, destination) {
            Ok(Some(length)) => {
                self.namespace_file_reads
                    .reads
                    .fetch_add(1, Ordering::Relaxed);
                self.namespace_file_reads
                    .bytes
                    .fetch_add(length as u64, Ordering::Relaxed);
                Ok(Ok(Some(length)))
            }
            Ok(None) => {
                let mut state = self.namespace_io.lock().await;
                if state.failed {
                    return Ok(Err(Error::Io));
                }
                // Another thread may already have released/replaced this cut.
                // Never release its successor capability by OFD number alone.
                if state
                    .file_reads
                    .get(&handle.ofd_id)
                    .is_some_and(|s| Arc::ptr_eq(s, &source))
                {
                    state.failed = true;
                    if let Err(error) = self
                        .release_namespace_file_read(&mut state, handle, false)
                        .await?
                    {
                        return Ok(Err(error));
                    }
                    state.failed = false;
                }
                self.namespace_file_reads
                    .byte_plan_resolutions
                    .fetch_add(1, Ordering::Relaxed);
                Ok(Ok(None))
            }
            Err(error) => {
                // Failed view protection/copy is not a successful revoke ACK.
                self.namespace_io.lock().await.failed = true;
                Ok(Err(error))
            }
        }
    }

    pub(super) async fn release_namespace_file_read(
        &self,
        state: &mut NamespaceIo,
        handle: NamespaceOpenFile,
        close: bool,
    ) -> Result<legofs_common::rpc::RPCResult<()>, CxlServingClientError> {
        let source = state
            .file_reads
            .get(&handle.ofd_id)
            .ok_or(CxlServingClientError::Configuration)?;
        if source.handle != handle {
            return Ok(Err(Error::Invalid));
        }
        if let Err(error) = source.revoke() {
            return Ok(Err(error));
        }
        let grant = source.grant;
        match self
            .namespace_command(NamespaceOp::ReleaseFileRead {
                handle,
                grant,
                completed: true,
                close,
            })
            .await?
        {
            Ok(NamespaceReply::Closed { file }) if close && file == handle.file => (),
            Ok(NamespaceReply::FileReadReleased { snapshot_id })
                if !close && snapshot_id == grant.snapshot_id =>
            {
                ()
            }
            Err(error) => return Ok(Err(error)),
            _ => return Err(CxlServingClientError::Codec(CodecError::Malformed)),
        }
        state.file_reads.remove(&handle.ofd_id);
        self.namespace_file_reads
            .releases
            .fetch_add(1, Ordering::Relaxed);
        Ok(Ok(()))
    }
}
