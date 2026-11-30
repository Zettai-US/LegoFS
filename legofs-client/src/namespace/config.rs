//! Explicit client bootstrap configuration for native POSIX applications.
use super::*;
use legofs_common::{
    fabric::FabricRegionId,
    serving_transport::{
        bootstrap::ServingLaneRole,
        layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
        namespace_bootstrap::NamespaceBootstrapRequest,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceClientEndpoint {
    pub authority: u32,
    pub address: SocketAddr,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceClientConfig {
    pub version: u32,
    pub manifest: PathBuf,
    pub device: PathBuf,
    pub region_size: u64,
    pub max_clients: u32,
    pub alignment: u64,
    pub lane_id: u32,
    pub exec_incarnation: u64,
    pub endpoints: Vec<NamespaceClientEndpoint>,
}
impl NamespaceClientConfig {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, NamespaceClientError> {
        let bytes = std::fs::read(path).map_err(|_| NamespaceClientError::Configuration)?;
        serde_json::from_slice(&bytes).map_err(|_| NamespaceClientError::Configuration)
    }

    pub async fn connect(&self) -> Result<NamespaceClient, NamespaceClientError> {
        let invalid = || NamespaceClientError::Configuration;
        let manifest = NamespaceManifest::open(&self.manifest).map_err(|_| invalid())?;
        let count = manifest.authorities().len() as u32;
        if self.version != 1
            || self.exec_incarnation == 0
            || ![1, 2, 4].contains(&count)
            || self.region_size == 0
            || self.region_size % u64::from(count) != 0
        {
            return Err(invalid());
        }
        manifest
            .verify_membership(&(0..count).collect::<Vec<_>>())
            .map_err(|_| invalid())?;
        manifest
            .verify_membership(
                &self
                    .endpoints
                    .iter()
                    .map(|peer| peer.authority)
                    .collect::<Vec<_>>(),
            )
            .map_err(|_| invalid())?;
        let device = self.device.to_str().ok_or_else(invalid)?;
        let region = FabricRegionId::derive_from_local_path(&self.device).map_err(|_| invalid())?;
        let metadata = std::fs::metadata(&self.device).map_err(|_| invalid())?;
        if metadata.is_file() && metadata.len() < self.region_size {
            return Err(invalid());
        }
        let partition = self.region_size / u64::from(count);
        // Validate every local request before consuming any remote lane. Endpoint
        // order is not authority identity; the persisted manifest owns membership.
        let mut requests = Vec::with_capacity(count as usize);
        for peer in &self.endpoints {
            if peer.address.port() == 0 || peer.address.ip().is_unspecified() {
                return Err(invalid());
            }
            let layout = ServingRegionLayout::new(
                u64::from(peer.authority) * partition,
                partition,
                self.max_clients,
                DEFAULT_LANE_DEPTH,
                self.alignment,
            )
            .map_err(|_| invalid())?;
            if !layout.lane_accepts_role(self.lane_id, ServingLaneRole::CLIENT_FS) {
                return Err(invalid());
            }
            requests.push((
                peer.address,
                NamespaceBootstrapRequest {
                    manifest: manifest.fingerprint(),
                    authority: peer.authority,
                    format_generation: manifest.format_generation(),
                    region,
                    layout_digest: layout.layout_digest(),
                    lane_id: self.lane_id,
                    process_id: std::process::id(),
                    exec_incarnation: self.exec_incarnation,
                },
            ));
        }
        let mut endpoints = Vec::with_capacity(count as usize);
        for (address, request) in requests {
            let authority = request.authority;
            let endpoint = CxlServingClient::bootstrap_namespace(
                &address.to_string(),
                device,
                &manifest,
                request,
                self.alignment,
            )
            .await
            .map_err(NamespaceClientError::Transport)?;
            endpoints.push((authority, Arc::new(endpoint)));
        }
        NamespaceClient::new(manifest, endpoints)
    }
}
