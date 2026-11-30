use super::*;
use legofs_client::{cxl_serving::CxlServingClient, namespace::NamespaceClient};
use legofs_common::{
    cred::Cred,
    fabric::FabricRegionId,
    namespace::NamespaceReply,
    observation::ObserverHandle,
    serving_transport::namespace_bootstrap::{
        NamespaceBootstrapRequest, NamespaceBootstrapResponse,
    },
};
use legofs_server::namespace_bootstrap::NamespaceRegistrar;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn exchange(address: &str, frame: Vec<u8>) -> NamespaceBootstrapResponse {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_u32_le(frame.len() as u32).await.unwrap();
    stream.write_all(&frame).await.unwrap();
    let len = stream.read_u32_le().await.unwrap();
    let mut body = vec![0; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    let mut eof = [0; 1];
    assert_eq!(stream.read(&mut eof).await.unwrap(), 0);
    NamespaceBootstrapResponse::decode(&body).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_and_four_authorities_bootstrap_manifest_then_serve_namespace_over_cxl() {
    for count in [2, 4] {
        let fixture = Fixture::new(count).await;
        fixture.services[0]
            .distribute_directory_view(fixture.manifest.root(), &fixture.meshes[0])
            .await
            .unwrap();
        let path = fixture.directory.join("region");
        let region = FabricRegionId::derive_from_local_path(&path).unwrap();
        let mut endpoints = Vec::new();
        for id in 0..count {
            let registrar = Arc::new(
                NamespaceRegistrar::new(
                    fixture._authorities[id as usize].clone(),
                    fixture.services[id as usize].clone(),
                    region,
                    ObserverHandle::off(),
                )
                .unwrap(),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                for _ in 0..5 {
                    let (stream, _) = listener.accept().await.unwrap();
                    registrar.serve_connection(stream).await.unwrap();
                }
            });
            let layout = ServingRegionLayout::new(
                id as u64 * PARTITION,
                PARTITION,
                LANES,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let request = NamespaceBootstrapRequest {
                manifest: fixture.manifest.fingerprint(),
                authority: id,
                format_generation: 3,
                region,
                layout_digest: layout.layout_digest(),
                lane_id: 0,
                process_id: std::process::id(),
                exec_incarnation: 91,
            };
            // Invalid identity must not consume lane zero; a correct handshake
            // subsequently succeeds on the exact same requested lane.
            let mut wrong = request.clone();
            wrong.manifest[0] ^= 1;
            assert_eq!(
                exchange(&address, wrong.encode().unwrap()).await,
                NamespaceBootstrapResponse::Rejected(libc::EINVAL)
            );
            let mut wrong = request.clone();
            wrong.authority = count;
            assert_eq!(
                exchange(&address, wrong.encode().unwrap()).await,
                NamespaceBootstrapResponse::Rejected(libc::EINVAL)
            );
            assert_eq!(
                exchange(&address, vec![0; 64]).await,
                NamespaceBootstrapResponse::Rejected(libc::EPROTO)
            );
            let client = Arc::new(
                CxlServingClient::bootstrap_namespace(
                    &address,
                    path.to_str().unwrap(),
                    &fixture.manifest,
                    request.clone(),
                    4096,
                )
                .await
                .unwrap(),
            );
            assert_eq!(
                exchange(&address, request.encode().unwrap()).await,
                NamespaceBootstrapResponse::Rejected(libc::EBUSY)
            );
            server.await.unwrap(); // Listener is gone before any namespace command.
            endpoints.push((id, client));
        }
        let client = NamespaceClient::new(fixture.manifest.clone(), endpoints.clone()).unwrap();
        let root = client.root_handle().await.unwrap();
        for id in 0..count {
            let name = (0..1000)
                .map(|n| format!("bootstrap-{n}").into_bytes())
                .find(|name| fixture.manifest.route(root.file(), name).unwrap().authority == id)
                .unwrap();
            let created = client
                .create_at(&root, &name, &Cred::root(), 0o640)
                .await
                .unwrap();
            let NamespaceReply::Entry { file, .. } = created else {
                panic!("create failed")
            };
            assert_eq!(file.home_authority, id);
            assert!(
                matches!(endpoints[id as usize].1.read_namespace_component(&fixture.manifest, root.file(), &name).unwrap(),
                legofs_common::serving_transport::direct_metadata::DirectNamespaceRead::Hit(found) if found == file)
            );
            assert!(
                matches!(client.lookup_at(&root, &name, &Cred::root()).await.unwrap(), NamespaceReply::Entry { file: found, .. } if found == file)
            );
        }
        assert_eq!(
            client
                .directory_stat(&root, &Cred::root())
                .await
                .unwrap()
                .entries,
            count as u64
        );
        for (id, endpoint) in &endpoints {
            let counters = endpoint.evidence(*id).unwrap();
            assert_eq!(counters.bootstrap_tcp_connections, 1);
            assert_eq!(counters.bootstrap_tcp_exchanges, 1);
            assert!(counters.bootstrap_tcp_bytes > 0);
            assert_eq!(counters.sqe_submitted, counters.cqe_consumed);
            assert!(counters.sqe_submitted >= 3);
        }
        drop((client, endpoints));
        fixture.close().await;
    }
}
