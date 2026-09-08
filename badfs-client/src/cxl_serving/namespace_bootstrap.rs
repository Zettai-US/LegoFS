use super::*;
use badfs_common::{
    namespace::NamespaceManifest,
    serving_transport::{
        gate::{CxlServingGate, ServingGateState},
        namespace_bootstrap::{NamespaceBootstrapRequest, NamespaceBootstrapResponse},
    },
};

impl CxlServingClient {
    /// Bind a namespace lane to an explicit immutable manifest. The supplied
    /// device is resolved locally; no server path or legacy fallback is used.
    pub async fn bootstrap_namespace(
        address: &str,
        device: &str,
        manifest: &NamespaceManifest,
        request: NamespaceBootstrapRequest,
        required_alignment: u64,
    ) -> Result<Self, CxlServingClientError> {
        if !request.matches_manifest(manifest) {
            return Err(CxlServingClientError::Bootstrap);
        }
        let wait_mode = CqWaitMode::from_env()?;
        let frame = request
            .encode()
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .write_u32_le(frame.len() as u32)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .write_all(&frame)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let len = stream
            .read_u32_le()
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)? as usize;
        if len == 0 || len > MAX_BOOTSTRAP_BYTES {
            return Err(CxlServingClientError::Bootstrap);
        }
        let mut response_frame = vec![0; len];
        stream
            .read_exact(&mut response_frame)
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        let response = NamespaceBootstrapResponse::decode(&response_frame)
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        stream
            .shutdown()
            .await
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        drop(stream);
        let (echo, layout, incarnation, session) = match response {
            NamespaceBootstrapResponse::Rejected(errno) => {
                return Err(CxlServingClientError::BootstrapRejected(errno))
            }
            NamespaceBootstrapResponse::Accepted {
                request,
                layout,
                serving_incarnation,
                session_generation,
            } => (request, layout, serving_incarnation, session_generation),
        };
        if echo != request {
            return Err(CxlServingClientError::Bootstrap);
        }
        let mapping = Arc::new(
            FabricRegionMapping::open_aligned(
                device,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
                required_alignment,
            )
            .map_err(|_| CxlServingClientError::Bootstrap)?,
        );
        let gate = CxlServingGate::open(
            mapping.clone(),
            layout,
            request.authority,
            request.format_generation,
        )
        .map_err(|_| CxlServingClientError::Bootstrap)?;
        let before = gate
            .current()
            .map_err(|_| CxlServingClientError::Bootstrap)?;
        if before.state != ServingGateState::Serving || before.serving_incarnation != incarnation {
            return Err(CxlServingClientError::Bootstrap);
        }
        let lane = ClientLane::open(
            mapping.clone(),
            layout,
            request.lane_id,
            ServingLaneRole::CLIENT_FS,
            request.format_generation,
            request.layout_digest,
            session,
            request.exec_incarnation,
        )?;
        let reader = CxlDirectMetadataReader::open(
            mapping,
            layout,
            request.authority,
            request.format_generation,
        )
        .map_err(|_| CxlServingClientError::Bootstrap)?;
        if !reader
            .validate_namespace_binding(&lane, manifest)
            .map_err(|_| CxlServingClientError::Bootstrap)?
            || gate.current().ok() != Some(before)
        {
            return Err(CxlServingClientError::Bootstrap);
        }
        Ok(Self::from_lane_with_bootstrap(
            lane,
            ServingLaneRole::CLIENT_FS,
            wait_mode,
            1,
            1,
            (8 + frame.len() + response_frame.len()) as u64,
            Some(reader),
            0,
            request.authority,
            request.process_id,
            request.exec_incarnation,
        ))
    }
}
