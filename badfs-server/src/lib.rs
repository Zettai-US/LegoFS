mod rpc;

use tarpc::server;
use tarpc::server::Channel;
use tokio_serde::formats::Bincode;

use badfs_common::rpc::BadfsService;

pub use rpc::{
    build_range_persist_provider, reject_retired_trusted_direct_final_from_env, snapshot_loop,
    stats_loop, BackendKind, BadfsServer, CxlPersistMode, ServerConfig,
};

pub async fn start_server(server_address: &str) {
    badfs_common::telemetry::init("badfs-server");
    let cfg = ServerConfig::from_env();
    let rpc_handler = BadfsServer::new(&cfg);
    log::info!("BADFS_SERVER_INIT_STAGE=rpc_handler_ready");

    // Periodic snapshot in the background; the loop exits when the server
    // task terminates the runtime.
    tokio::spawn(snapshot_loop(rpc_handler.clone()));
    tokio::spawn(stats_loop(rpc_handler.clone()));

    let listener = tokio::net::TcpListener::bind(server_address).await.unwrap();
    log::info!(
        "BADFS_SERVER_INIT_STAGE=listener_bound address={}",
        server_address
    );
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        if let Err(error) = stream.set_nodelay(true) {
            log::error!("failed to enable TCP_NODELAY: {}", error);
            continue;
        }
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let server = server::BaseChannel::with_defaults(transport);
        let connection = rpc_handler.for_connection();
        tokio::spawn(async move {
            server.execute(connection.clone().serve()).await;
            if let Err(error) = connection.finish_connection().await {
                log::error!("connection cleanup failed: {}", error);
            }
        });
    }
}
