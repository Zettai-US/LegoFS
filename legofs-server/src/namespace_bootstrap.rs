//! Namespace-only registrar, attached to the recovered authority before accepting
//! connections. No legacy backend, payload capability or automatic retry.
use crate::{cxl_serving::CxlServingAuthority, namespace_authority::NamespaceAuthority};
use legofs_common::{
    fabric::FabricRegionId,
    observation::ObserverHandle,
    serving_transport::{
        bootstrap::{ServingLaneRole, MAX_BOOTSTRAP_BYTES},
        layout::ServingRegionLayout,
        namespace_bootstrap::{NamespaceBootstrapRequest, NamespaceBootstrapResponse},
    },
};
use std::{
    io,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// All registrars in a process share the allocator. Reconstructing a registrar
// must not recycle a session identity after retiring a lane.
static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);

pub struct NamespaceRegistrar {
    authority: Arc<CxlServingAuthority>,
    namespace: Arc<NamespaceAuthority>,
    region: FabricRegionId,
    layout: ServingRegionLayout,
    observer: ObserverHandle,
}

impl NamespaceRegistrar {
    pub fn new(
        authority: Arc<CxlServingAuthority>,
        namespace: Arc<NamespaceAuthority>,
        region: FabricRegionId,
        observer: ObserverHandle,
    ) -> io::Result<Self> {
        let layout = authority.namespace_layout(&namespace).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "namespace authority mismatch")
        })?;
        Ok(Self {
            authority,
            namespace,
            region,
            layout,
            observer,
        })
    }

    pub fn register(&self, request: NamespaceBootstrapRequest) -> NamespaceBootstrapResponse {
        use NamespaceBootstrapResponse::{Accepted, Rejected};
        if !self.namespace.matches_bootstrap_manifest(&request)
            || request.authority != self.namespace.authority()
            || request.region != self.region
            || request.layout_digest != self.layout.layout_digest()
            || !self
                .layout
                .lane_accepts_role(request.lane_id, ServingLaneRole::CLIENT_FS)
            || request.process_id == 0
            || request.exec_incarnation == 0
        {
            return Rejected(libc::EINVAL);
        }
        let Ok(gate) = self.authority.serving_gate_snapshot() else {
            return Rejected(libc::EIO);
        };
        let Ok(session_generation) =
            NEXT_SESSION.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
        else {
            return Rejected(libc::EOVERFLOW);
        };
        if gate.serving_incarnation as u32 != request.authority + 1 {
            return Rejected(libc::EINVAL);
        }
        let Ok(session_generation) = crate::authority_mesh::serving_session_generation(
            gate.serving_incarnation >> 32,
            session_generation,
        ) else {
            return Rejected(libc::EOVERFLOW);
        };
        if self
            .authority
            .register_namespace_lane(
                request.lane_id,
                session_generation,
                request.exec_incarnation,
                request.process_id,
                request.exec_incarnation,
                self.namespace.clone(),
                self.observer.clone(),
            )
            .is_err()
        {
            return Rejected(libc::EBUSY);
        }
        Accepted {
            request,
            layout: self.layout,
            serving_incarnation: gate.serving_incarnation,
            session_generation,
        }
    }

    /// Exactly one length-bounded request/response. A failed or cancelled write
    /// does not reclaim an allocated lane: the client may have received it.
    pub async fn serve_connection(&self, mut stream: tokio::net::TcpStream) -> io::Result<()> {
        let len = stream.read_u32_le().await? as usize;
        if len == 0 || len > MAX_BOOTSTRAP_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "namespace bootstrap frame size",
            ));
        }
        let mut frame = vec![0; len];
        stream.read_exact(&mut frame).await?;
        let response = match NamespaceBootstrapRequest::decode(&frame) {
            Ok(request) => self.register(request),
            Err(_) => NamespaceBootstrapResponse::Rejected(libc::EPROTO),
        }
        .encode()?;
        stream.write_u32_le(response.len() as u32).await?;
        stream.write_all(&response).await?;
        stream.shutdown().await
    }
}
