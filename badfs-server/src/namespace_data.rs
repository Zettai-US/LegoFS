//! Explicit layout-v7 data-pool assembly; startup never formats a pool.
use badfs_common::{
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
    sync::Arc,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceDataConfig {
    pub storage: PathBuf,
    pub max_general_extents: usize,
    pub small_segments: Option<u32>,
}
pub(crate) struct NamespaceData {
    pub storage: NamespaceLifecycleStorage,
    // Backend persistence requests retain the pinned descriptor path.
    _device: File,
}
pub(crate) struct NamespacePreparedData {
    prepared: NamespaceLifecyclePrepared,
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
