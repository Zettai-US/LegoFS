//! Explicit layout-v7 data-pool assembly; startup never formats a pool.
use legofs_common::{
    backend::{CxlDaxBackend, CxlFreshPoolAuthorization, CxlPoolGeometry, CxlPoolOpenIntent},
    fabric::FabricRegionId,
    namespace::{NamespaceLifecyclePrepared, NamespaceLifecycleStorage, NamespaceManifest},
    range_persist::MsyncRangePersistProvider,
    serving_transport::layout::ServingRegionLayout,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceDataConfig {
    pub storage: PathBuf,
    pub max_general_extents: usize,
    pub small_segments: Option<u32>,
    #[serde(default)]
    pub publication: NamespacePublicationPolicy,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NamespacePublicationPolicy {
    #[default]
    Durable,
    WriterReceipt,
}
impl NamespacePublicationPolicy {
    pub(crate) fn mode(self) -> legofs_common::lifecycle::LifecyclePublicationMode {
        use legofs_common::lifecycle::LifecyclePublicationMode as Mode;
        match self {
            Self::Durable => Mode::Durable,
            Self::WriterReceipt => Mode::DeferredPayloadAndState,
        }
    }
}
#[derive(Default)]
struct OperationIds {
    next: u64,
    end: u64,
}
pub(crate) struct NamespaceData {
    pub storage: NamespaceLifecycleStorage,
    pub region: FabricRegionId,
    pub publication: NamespacePublicationPolicy,
    operation_ids: Mutex<OperationIds>,
    sync_lock: Arc<tokio::sync::Mutex<()>>,
    proofs_changed: tokio::sync::Notify,
    #[cfg(test)]
    pub sync_waiting: tokio::sync::Notify,
    completed_sync: std::sync::atomic::AtomicU64,
    // Backend persistence requests retain the pinned descriptor path.
    _device: File,
}
impl NamespaceData {
    pub fn notify_proofs(&self) {
        self.proofs_changed.notify_one();
    }

    pub async fn sync(self: Arc<Self>) -> Result<(), legofs_common::error::Error> {
        use legofs_common::error::Error;
        use std::sync::atomic::Ordering;
        let mut guard = self.sync_lock.clone().lock_owned().await;
        // Capture after taking coordinator ownership: queued or cancelled syncs
        // must never submit an older label than an existing pending cut.
        let target = self.storage.visible_data_epoch()?.max(1);
        if self.completed_sync.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        loop {
            let changed = self.proofs_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let data = self.clone();
            let (returned, result) = tokio::task::spawn_blocking(move || {
                // Keep coordinator ownership in the worker if its caller is
                // cancelled during persistence. A successor cannot overtake it.
                let result = data.storage.persist_ready_writes(target);
                if let Ok(Some(done)) = result {
                    data.completed_sync.fetch_max(done, Ordering::Release);
                }
                (guard, result)
            })
            .await
            .map_err(|_| Error::Io)?;
            guard = returned;
            match result? {
                Some(done) if done >= target => return Ok(()),
                Some(_) => continue, // An older captured prefix actually completed.
                None => {
                    #[cfg(test)]
                    self.sync_waiting.notify_one();
                    changed.await;
                }
            }
        }
    }

    /// Number reservation is authority-local and amortized across OFDs. Numbers
    /// alone confer no writer capability; the issued ticket binds the actual
    /// OFD/source owner. Payload and commit never hold this small allocator lock.
    pub fn reserve_operation_ids(
        &self,
        owner: u64,
        count: u32,
    ) -> Result<u64, legofs_common::error::Error> {
        use legofs_common::error::Error;
        if count == 0 || count > 128 {
            return Err(Error::Invalid);
        }
        let mut ids = self.operation_ids.lock().map_err(|_| Error::Io)?;
        if ids.end - ids.next < u64::from(count) {
            let grant = self.storage.grant_operation_ids(owner, 65536)?;
            ids.next = grant.first;
            ids.end = grant
                .first
                .checked_add(u64::from(grant.count))
                .ok_or(Error::NoSpace)?;
        }
        let first = ids.next;
        ids.next += u64::from(count);
        Ok(first)
    }
}
pub(crate) struct NamespacePreparedData {
    prepared: NamespaceLifecyclePrepared,
    region: FabricRegionId,
    config: NamespaceDataConfig,
    device: File,
    pinned: String,
    region_size: u64,
    layout: ServingRegionLayout,
    alignment: u64,
}
impl NamespacePreparedData {
    pub(crate) fn open(self) -> io::Result<NamespaceData> {
        let storage = self.prepared.open(|| {
            Ok(Arc::new(
                CxlDaxBackend::open_packed_coherent_publication_at(
                    &self.pinned,
                    self.region_size,
                    self.layout.data_pool_offset,
                    self.layout.data_pool_length,
                    self.config.max_general_extents,
                    self.config.small_segments,
                    self.alignment as usize,
                    CxlPoolOpenIntent::OpenExisting,
                    Arc::new(MsyncRangePersistProvider::new(None, self.alignment)),
                )?,
            ))
        })?;
        Ok(NamespaceData {
            storage,
            region: self.region,
            publication: self.config.publication,
            operation_ids: Mutex::default(),
            sync_lock: Arc::new(tokio::sync::Mutex::new(())),
            proofs_changed: tokio::sync::Notify::new(),
            #[cfg(test)]
            sync_waiting: tokio::sync::Notify::new(),
            completed_sync: std::sync::atomic::AtomicU64::new(0),
            _device: self.device,
        })
    }
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
impl NamespaceDataConfig {
    pub fn geometry(
        &self,
        layout: ServingRegionLayout,
        alignment: u64,
    ) -> io::Result<CxlPoolGeometry> {
        CxlPoolGeometry::new_packed_small_segments_for_pool(
            layout.data_pool_length,
            self.max_general_extents,
            self.small_segments,
            usize::try_from(alignment).map_err(|_| invalid("data alignment overflow"))?,
        )
    }
    pub fn binding(
        &self,
        region: FabricRegionId,
        region_size: u64,
        layout: ServingRegionLayout,
        alignment: u64,
    ) -> io::Result<[u8; 32]> {
        let geometry = self.geometry(layout, alignment)?;
        let mut hash = Sha256::new();
        hash.update(b"legofs-namespace-data-v1");
        hash.update(region.as_bytes());
        for value in [
            region_size,
            layout.region_offset,
            layout.region_length,
            layout.data_pool_offset,
            layout.data_pool_length,
            alignment,
            geometry.format_checksum(),
        ] {
            hash.update(value.to_le_bytes());
        }
        Ok(hash.finalize().into())
    }
    fn device(
        &self,
        path: &Path,
        region: FabricRegionId,
        region_size: u64,
    ) -> io::Result<(File, String)> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        let pinned = format!("/proc/self/fd/{}", file.as_raw_fd());
        // This activation is the regular-file volatile shared-region model.
        // Device/power-loss persistence requires a separately selected provider.
        if !file.metadata()?.is_file()
            || file.metadata()?.len() != region_size
            || FabricRegionId::derive_from_local_path(&pinned)? != region
        {
            return Err(invalid(
                "namespace data region identity/type/length mismatch",
            ));
        }
        Ok((file, pinned))
    }
    pub(crate) fn prepare(
        &self,
        manifest: NamespaceManifest,
        authority: u32,
        device: &Path,
        region: FabricRegionId,
        region_size: u64,
        layout: ServingRegionLayout,
        alignment: u64,
    ) -> io::Result<NamespacePreparedData> {
        let binding = self.binding(region, region_size, layout, alignment)?;
        let (file, pinned) = self.device(device, region, region_size)?;
        let prepared = NamespaceLifecycleStorage::prepare(
            &self.storage,
            manifest,
            authority,
            binding,
            self.max_general_extents,
        )?;
        Ok(NamespacePreparedData {
            prepared,
            region,
            config: self.clone(),
            device: file,
            pinned,
            region_size,
            layout,
            alignment,
        })
    }

    /// Offline functional-model provisioning only. The caller owns a newly
    /// provisioned zero-filled partition; this method does not establish that
    /// fact or sanitize arbitrary media. It never runs from server startup.
    pub fn format_functional_model_new(
        &self,
        manifest: &NamespaceManifest,
        authority: u32,
        device: &Path,
        region: FabricRegionId,
        region_size: u64,
        layout: ServingRegionLayout,
        alignment: u64,
        provisioner_generation: u64,
    ) -> io::Result<()> {
        let geometry = self.geometry(layout, alignment)?;
        let binding = self.binding(region, region_size, layout, alignment)?;
        let authorization = CxlFreshPoolAuthorization::functional_model_only(
            provisioner_generation,
            region_size,
            layout.data_pool_offset,
            layout.data_pool_length,
            &geometry,
        )?;
        let (_file, pinned) = self.device(device, region, region_size)?;
        // Exclusive create fails before pool mutation if state already exists.
        NamespaceLifecycleStorage::format_new(&self.storage, manifest, authority, binding)?;
        // Retain the state lock while formatting. A failed format leaves an
        // explicit rejected artifact, never an automatic startup reformat.
        let _storage = NamespaceLifecycleStorage::open(
            &self.storage,
            manifest.clone(),
            authority,
            binding,
            self.max_general_extents,
            || {
                Ok(Arc::new(
                    CxlDaxBackend::open_packed_coherent_publication_at(
                        &pinned,
                        region_size,
                        layout.data_pool_offset,
                        layout.data_pool_length,
                        self.max_general_extents,
                        self.small_segments,
                        alignment as usize,
                        CxlPoolOpenIntent::FormatProvisionedFresh(authorization),
                        Arc::new(MsyncRangePersistProvider::new(None, alignment)),
                    )?,
                ))
            },
        )?;
        Ok(())
    }
}
