pub mod authority_mesh;
pub mod authority_transaction;
pub mod cxl_serving;
pub mod direct_mutation;
pub mod dispatcher;
pub mod internal_dispatcher;
pub mod namespace_authority;
pub mod namespace_bootstrap;
pub mod namespace_data;
pub mod namespace_runtime;
pub mod recovery_dispatcher;
mod rpc;

use tarpc::server;
use tarpc::server::Channel;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_serde::formats::Bincode;

use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::observation::{
    ComponentId, ObservationKey, ObservationKind, ObservationResult, ObserverHandle,
    ProcessIdentity, ProcessRole, RootSyscallFamily, StageId,
};
use legofs_common::rpc::LegofsService;
use legofs_common::serving_transport::bootstrap::{
    decode_bootstrap_request, encode_bootstrap_response, ServingBootstrapResponse, ServingLaneRole,
    MAX_BOOTSTRAP_BYTES, SERVING_FORMAT_GENERATION,
};
use legofs_common::serving_transport::clean_restart::CxlCleanRestartStore;
use legofs_common::serving_transport::direct_metadata::CxlDirectMetadataStore;
use legofs_common::serving_transport::durable_journal::CxlDurableJournal;
use legofs_common::serving_transport::internal::{FileId, MarkerSegmentDescriptor};
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};
use legofs_common::serving_transport::recovery::RecoveryControlIdentity;

use crate::authority_mesh::{
    lane_generation, serving_incarnation, serving_session_generation, AuthorityMesh,
};
use crate::authority_transaction::AuthorityTransactionStore;
use crate::cxl_serving::CxlServingAuthority;
use crate::direct_mutation::{DirectMutationCoordinator, DirectMutationService};
use crate::internal_dispatcher::AuthorityInternalDispatcher;
use crate::recovery_dispatcher::{BackgroundSnapshotTask, RecoveryControlDispatcher};

pub use rpc::{
    build_range_persist_provider, reject_retired_trusted_direct_final_from_env, snapshot_loop,
    stats_loop, BackendKind, LegofsServer, CxlPersistMode, ServerConfig,
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum CxlServingProfile {
    SingleAuthorityMinimal,
    AdvancedAuthority,
}

impl CxlServingProfile {
    const fn select(authority_count: u32) -> Self {
        if authority_count == 1 {
            Self::SingleAuthorityMinimal
        } else {
            Self::AdvancedAuthority
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::SingleAuthorityMinimal => "single_authority_minimal",
            Self::AdvancedAuthority => "advanced_authority",
        }
    }

    const fn accepts_recovery_control(self) -> bool {
        matches!(self, Self::AdvancedAuthority)
    }
}

#[derive(Clone)]
struct AdvancedCxlRuntime {
    clean_restart_store: std::sync::Arc<CxlCleanRestartStore>,
    transaction_store: std::sync::Arc<AuthorityTransactionStore>,
    background_snapshot: BackgroundSnapshotTask,
    recovery_identity: RecoveryControlIdentity,
}

pub async fn start_server(server_address: &str) {
    legofs_common::telemetry::init("legofs-server");
    let transport = legofs_common::env_compat::var("LEGOFS_SERVING_TRANSPORT")
        .unwrap_or_else(|_| "legacy".to_owned())
        .trim()
        .to_ascii_lowercase();
    match transport.as_str() {
        "namespace-cxl-genesis" => {
            let config_path = legofs_common::env_compat::var("LEGOFS_NAMESPACE_CONFIG")
                .expect("namespace startup requires LEGOFS_NAMESPACE_CONFIG");
            let config: namespace_runtime::NamespaceGenesisConfig = serde_json::from_slice(
                &std::fs::read(config_path).expect("cannot read namespace configuration"),
            )
            .expect("invalid namespace configuration");
            let observer = ObserverHandle::initialize_from_env(ProcessIdentity {
                role: ProcessRole::Server,
                endpoint_id: config.authority,
                pid: std::process::id(),
                exec_incarnation: serving_incarnation(config.cluster_generation, config.authority),
                serving_generation: config.cluster_generation,
                mpi_rank: None,
            });
            let wait_mode = cxl_serving::AuthorityIdleWaitMode::parse(
                &legofs_common::env_compat::var("LEGOFS_SERVING_AUTHORITY_WAIT_MODE")
                    .unwrap_or_else(|_| "timer_sleep".into()),
            )
            .expect("invalid LEGOFS_SERVING_AUTHORITY_WAIT_MODE");
            let runtime = namespace_runtime::NamespaceRuntime::open_genesis_with_wait_mode(
                config, observer, wait_mode,
            )
            .await
            .expect("namespace genesis startup failed");
            runtime
                .serve(server_address)
                .await
                .expect("namespace bootstrap listener failed");
        }
        "legacy" => start_legacy_server(server_address, ServerConfig::from_env()).await,
        "cxl" => start_cxl_server(server_address, ServerConfig::from_env()).await,
        _ => panic!("LEGOFS_SERVING_TRANSPORT must be legacy, cxl or namespace-cxl-genesis"),
    }
}

async fn start_legacy_server(server_address: &str, cfg: ServerConfig) {
    let rpc_handler = LegofsServer::new(&cfg);
    log::info!("LEGOFS_SERVER_INIT_STAGE=rpc_handler_ready");

    // Periodic snapshot in the background; the loop exits when the server
    // task terminates the runtime.
    tokio::spawn(snapshot_loop(rpc_handler.clone()));
    tokio::spawn(stats_loop(rpc_handler.clone()));

    let listener = tokio::net::TcpListener::bind(server_address).await.unwrap();
    log::info!(
        "LEGOFS_SERVER_INIT_STAGE=listener_bound address={}",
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

async fn start_cxl_server(server_address: &str, mut cfg: ServerConfig) {
    let startup_started = std::time::Instant::now();
    let device = cfg
        .lifecycle_device
        .clone()
        .expect("CXL serving requires LEGOFS_LIFECYCLE_DEVICE");
    let max_clients = env_u32("LEGOFS_SERVING_MAX_CLIENTS", 64);
    let dispatch_workers = env_u32("LEGOFS_SERVING_DISPATCH_WORKERS", 4) as usize;
    let authority_count = env_u32("LEGOFS_SERVER_COUNT", 1);
    let authority_id = env_u32("LEGOFS_SERVER_INDEX", 0);
    let cluster_generation = env_u64("LEGOFS_CLUSTER_GENERATION", 1);
    let log_stream_generation = env_u64("LEGOFS_LOG_STREAM_GENERATION", 1);
    if cluster_generation == 0
        || cluster_generation > u64::from(u32::MAX)
        || log_stream_generation == 0
    {
        panic!("invalid non-wrapping cluster/log-stream generation");
    }
    let current_serving_incarnation = serving_incarnation(cluster_generation, authority_id);
    let observer = ObserverHandle::initialize_from_env(ProcessIdentity {
        role: ProcessRole::Server,
        endpoint_id: authority_id,
        pid: std::process::id(),
        exec_incarnation: current_serving_incarnation,
        serving_generation: cluster_generation,
        mpi_rank: None,
    });
    let mut startup_context = observer.begin_root(RootSyscallFamily::Other);
    // Startup is a bounded, once-per-process bank. Preserve exact durations
    // independently of the workload duration sampling profile.
    startup_context.duration_sampled = true;
    let startup_bootstrap = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupBootstrap),
    );
    let clean_restart = match legofs_common::env_compat::var("LEGOFS_START_MODE")
        .unwrap_or_else(|_| "genesis".to_owned())
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "genesis" => false,
        "clean_restart" => true,
        _ => panic!("LEGOFS_START_MODE must be genesis or clean_restart"),
    };
    let serving_profile = CxlServingProfile::select(authority_count);
    if serving_profile == CxlServingProfile::SingleAuthorityMinimal && clean_restart {
        panic!("single-authority minimal CXL serving does not construct recovery/takeover state");
    }
    let region_size = env_u64("LEGOFS_LIFECYCLE_REGION_SIZE", cfg.lifecycle_pool_size);
    if authority_id >= authority_count
        || authority_count > legofs_common::serving_transport::layout::MAX_AUTHORITY_LANES
    {
        panic!(
            "invalid CXL authority identity/count: authority_id={} authority_count={} max={}",
            authority_id,
            authority_count,
            legofs_common::serving_transport::layout::MAX_AUTHORITY_LANES,
        );
    }
    let format_generation = SERVING_FORMAT_GENERATION;
    let layout = ServingRegionLayout::new(
        cfg.lifecycle_pool_offset,
        cfg.lifecycle_pool_size,
        max_clients,
        DEFAULT_LANE_DEPTH,
        cfg.cxl_map_alignment as u64,
    )
    .expect("invalid CXL serving region geometry");
    startup_bootstrap.finish(ObservationResult::Success, 1, 0);
    let startup_mapping = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupMapping),
    );
    let mapping = std::sync::Arc::new(
        FabricRegionMapping::open_aligned(
            &device,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
            cfg.cxl_map_alignment as u64,
        )
        .expect("cannot map CXL serving region"),
    );
    startup_mapping.finish(ObservationResult::Success, 1, layout.region_length);
    cfg.lifecycle_pool_offset = layout.data_pool_offset;
    cfg.lifecycle_pool_size = layout.data_pool_length;
    let startup_authority = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupAuthorityOpen),
    );
    let authority = match serving_profile {
        CxlServingProfile::SingleAuthorityMinimal => {
            CxlServingAuthority::initialize_transport_only(
                std::sync::Arc::clone(&mapping),
                layout,
                format_generation,
                authority_id,
                current_serving_incarnation,
                cluster_generation,
                current_serving_incarnation,
                dispatch_workers,
            )
            .expect("cannot initialize single-authority CXL serving transport")
        }
        CxlServingProfile::AdvancedAuthority if clean_restart => {
            CxlServingAuthority::open_clean_successor(
                std::sync::Arc::clone(&mapping),
                layout,
                format_generation,
                authority_id,
                current_serving_incarnation,
                cluster_generation,
                current_serving_incarnation,
                dispatch_workers,
            )
            .expect("cannot open authorized clean CXL successor")
        }
        CxlServingProfile::AdvancedAuthority => CxlServingAuthority::initialize_genesis(
            std::sync::Arc::clone(&mapping),
            layout,
            format_generation,
            authority_id,
            current_serving_incarnation,
            cluster_generation,
            current_serving_incarnation,
            dispatch_workers,
        )
        .expect("cannot initialize Genesis CXL serving authority"),
    };
    startup_authority.finish(ObservationResult::Success, 1, 0);
    let authority_open_ns = startup_started.elapsed().as_nanos();
    // LegofsServer remains the sole namespace, metadata and lifecycle
    // implementation.  CXL is the serving transport, not a replacement
    // metadata engine.
    let startup_namespace = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupNamespaceRecovery),
    );
    let rpc_handler = LegofsServer::new_with_observer(&cfg, observer.clone());
    startup_namespace.finish(ObservationResult::Success, 1, 0);
    rpc_handler
        .install_range_persist_admission(authority.range_persist_admission())
        .expect("cannot bind CXL persistence to completion quiescence");
    if serving_profile == CxlServingProfile::SingleAuthorityMinimal {
        let direct_metadata = std::sync::Arc::new(
            CxlDirectMetadataStore::initialize(
                std::sync::Arc::clone(&mapping),
                layout,
                authority_id,
                format_generation,
                current_serving_incarnation,
                FileId {
                    home_authority: authority_id,
                    home_generation: format_generation,
                    local_ino: 1,
                },
            )
            .expect("cannot initialize direct CXL metadata publication"),
        );
        rpc_handler
            .install_direct_metadata_store(direct_metadata)
            .expect("cannot bind direct CXL metadata publication");
        let serving_gate = authority
            .publish_genesis_serving()
            .expect("cannot publish single-authority runtime Gate as SERVING");
        log::info!(
            "LEGOFS_CXL_SERVING_GATE authority={} state={:?} publication_generation={} serving_incarnation={} runtime_only=true",
            authority_id,
            serving_gate.state,
            serving_gate.publication_generation,
            serving_gate.serving_incarnation,
        );
        let direct_mutation_ready = cfg.wal_enabled
            && cfg.lifecycle_blob
            && cfg.lifecycle_direct_final
            && cfg.lifecycle_direct_read
            && cfg.lifecycle_coherent_read_cache
            && cfg.lifecycle_packed_small_segments;
        let direct_mutation_coordinator = DirectMutationCoordinator::open_with_reader_registry(
            std::sync::Arc::clone(&mapping),
            layout,
            authority_id,
            format_generation,
            authority.direct_reader_registry(),
        )
        .expect("cannot open direct CXL mutation coordinator");
        let direct_mutation = if direct_mutation_ready {
            DirectMutationService::new_command_free(
                direct_mutation_coordinator,
                rpc_handler.clone(),
            )
        } else {
            DirectMutationService::new_disabled(direct_mutation_coordinator, rpc_handler.clone())
        };
        log::info!(
            "LEGOFS_DIRECT_MUTATION_PROFILE={} wal={} lifecycle={} direct_final={} direct_read={} coherent={} packed={} apply_progress=explicit_boundaries",
            if direct_mutation_ready {
                "command_free"
            } else {
                "disabled"
            },
            cfg.wal_enabled,
            cfg.lifecycle_blob,
            cfg.lifecycle_direct_final,
            cfg.lifecycle_direct_read,
            cfg.lifecycle_coherent_read_cache,
            cfg.lifecycle_packed_small_segments,
        );
        authority
            .install_direct_mutation_service(std::sync::Arc::clone(&direct_mutation))
            .expect("cannot install direct CXL mutation service");
        let _direct_mutation_progress = direct_mutation.spawn_background();
    }
    let namespace_recovery_ns = startup_started.elapsed().as_nanos() - authority_open_ns;
    let advanced_control_started = startup_started.elapsed().as_nanos();
    let startup_control = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupControlOpen),
    );
    let advanced_runtime = if serving_profile == CxlServingProfile::AdvancedAuthority {
        let clean_restart_store = std::sync::Arc::new(
            CxlCleanRestartStore::open(
                std::sync::Arc::clone(&mapping),
                layout,
                authority_id,
                format_generation,
            )
            .expect("cannot open CXL clean-restart records"),
        );
        let authority_mesh = AuthorityMesh::map(
            &device,
            authority_id,
            authority_count,
            region_size,
            max_clients,
            cfg.cxl_map_alignment as u64,
            cluster_generation,
            format_generation,
            log_stream_generation,
        )
        .expect("cannot map outgoing authority lanes");
        let transaction_journal = CxlDurableJournal::open(
            std::sync::Arc::clone(&mapping),
            layout.txn_journal_offset,
            layout.txn_journal_length,
            authority_id,
            format_generation,
            log_stream_generation,
        )
        .expect("cannot recover CXL authority transaction journal");
        let mut participant_journals = authority_mesh
            .durable_journal_readers(format_generation, log_stream_generation)
            .expect("cannot map participant durable-prefix catalogs");
        participant_journals.insert(authority_id, transaction_journal.reader());
        let transaction_store = std::sync::Arc::new(
            AuthorityTransactionStore::open(
                authority_id,
                format_generation,
                log_stream_generation,
                current_serving_incarnation,
                MarkerSegmentDescriptor {
                    authority: authority_id,
                    format_generation,
                    segment_generation: log_stream_generation,
                    region_offset: layout.marker_segment_offset,
                    length: layout.marker_segment_length,
                },
                Some(std::sync::Arc::clone(&mapping)),
                transaction_journal,
                participant_journals,
            )
            .expect("cannot recover authority transaction stream"),
        );
        for source in 0..authority_count {
            if source == authority_id {
                continue;
            }
            let lane_id = layout
                .authority_internal_lane_id(source, authority_id)
                .expect("invalid incoming authority lane");
            authority
                .register_internal_lane(
                    lane_id,
                    cluster_generation,
                    lane_generation(cluster_generation, lane_id),
                    AuthorityInternalDispatcher::new(
                        std::sync::Arc::clone(&transaction_store),
                        rpc_handler.clone(),
                    ),
                )
                .expect("cannot initialize incoming authority lane");
        }
        let _mesh_connectors = authority_mesh.spawn_connectors();
        rpc_handler
            .install_authority_control(
                authority_id,
                Some(authority_mesh),
                std::sync::Arc::clone(&transaction_store),
            )
            .expect("cannot install authority control");
        let serving_gate = if clean_restart {
            authority
                .publish_recovered_successor()
                .expect("cannot publish recovered clean CXL successor as SERVING")
        } else {
            authority
                .publish_genesis_serving()
                .expect("cannot publish recovered Genesis CXL authority as SERVING")
        };
        log::info!(
            "LEGOFS_CXL_SERVING_GATE authority={} state={:?} publication_generation={} serving_incarnation={} controller_term={}",
            authority_id,
            serving_gate.state,
            serving_gate.publication_generation,
            serving_gate.serving_incarnation,
            serving_gate.controller_term,
        );
        let background_snapshot: BackgroundSnapshotTask = std::sync::Arc::new(
            tokio::sync::Mutex::new(Some(tokio::spawn(snapshot_loop(rpc_handler.clone())))),
        );
        Some(AdvancedCxlRuntime {
            clean_restart_store,
            transaction_store,
            background_snapshot,
            recovery_identity: RecoveryControlIdentity {
                authority: authority_id,
                serving_incarnation: current_serving_incarnation,
            },
        })
    } else {
        // Preserve the existing single-server background checkpoint behavior,
        // but do not retain it as recovery-control state.
        tokio::spawn(snapshot_loop(rpc_handler.clone()));
        log::info!(
            "LEGOFS_CXL_SINGLE_AUTHORITY_MINIMAL authority={} runtime_gate=true direct_metadata=true authority_control=false recovery_control=false",
            authority_id,
        );
        None
    };
    startup_control.finish(ObservationResult::Success, 1, 0);
    let advanced_control_ns = startup_started
        .elapsed()
        .as_nanos()
        .saturating_sub(advanced_control_started);
    log::info!(
        "LEGOFS_CXL_STARTUP_TIMING authority={} profile={} mode={} authority_open_ns={} namespace_recovery_ns={} advanced_control_ns={} total_to_serving_ns={}",
        authority_id,
        serving_profile.as_str(),
        if clean_restart { "clean_restart" } else { "genesis" },
        authority_open_ns,
        namespace_recovery_ns,
        advanced_control_ns,
        startup_started.elapsed().as_nanos(),
    );
    let idle_wait_mode = cxl_serving::AuthorityIdleWaitMode::parse(
        &legofs_common::env_compat::var("LEGOFS_SERVING_AUTHORITY_WAIT_MODE")
            .unwrap_or_else(|_| "timer_sleep".into()),
    )
    .expect("invalid LEGOFS_SERVING_AUTHORITY_WAIT_MODE");
    let _progress = authority.spawn_progress_with_wait_mode(idle_wait_mode);
    tokio::spawn(stats_loop(rpc_handler.clone()));

    let expected_region = match cfg.fabric_region_id {
        Some(region) => region,
        None => legofs_common::fabric::FabricRegionId::derive_from_local_path(&device)
            .expect("cannot derive CXL serving region identity"),
    };
    let startup_listener = observer.scope(
        startup_context,
        startup_observation_key(StageId::StartupListenerReady),
    );
    let listener = tokio::net::TcpListener::bind(server_address)
        .await
        .expect("cannot bind CXL bootstrap registrar");
    startup_listener.finish(ObservationResult::Success, 1, 0);
    log::info!(
        "LEGOFS_SERVER_INIT_STAGE=cxl_bootstrap_bound address={} authority={} region={} layout_digest={} data_pool_offset={} data_pool_length={}",
        server_address,
        authority_id,
        expected_region,
        layout.layout_digest(),
        layout.data_pool_offset,
        layout.data_pool_length,
    );
    loop {
        let (mut stream, _) = listener.accept().await.expect("bootstrap accept failed");
        let authority = std::sync::Arc::clone(&authority);
        let rpc_handler = rpc_handler.clone();
        let advanced_runtime = advanced_runtime.clone();
        let observer = observer.clone();
        tokio::spawn(async move {
            let Some(frame) = read_bootstrap_frame(&mut stream).await else {
                return;
            };
            let request = match decode_bootstrap_request(&frame) {
                Ok(request) => request,
                Err(_) => {
                    let _ = write_bootstrap_response(
                        &mut stream,
                        &ServingBootstrapResponse::rejected(libc::EPROTO),
                    )
                    .await;
                    return;
                }
            };
            if request.requested_authority != authority_id
                || (request.lane_role != ServingLaneRole::CLIENT_FS
                    && !(serving_profile.accepts_recovery_control()
                        && request.lane_role == ServingLaneRole::RECOVERY_CONTROL))
                || !layout.lane_accepts_role(request.endpoint_id, request.lane_role)
                || request.format_generation != format_generation
                || request.layout_digest != layout.layout_digest()
                || request.region_id != expected_region
                || !request
                    .endpoint
                    .supported_region_ids
                    .contains(&expected_region)
            {
                let _ = write_bootstrap_response(
                    &mut stream,
                    &ServingBootstrapResponse::rejected(libc::EINVAL),
                )
                .await;
                return;
            }
            let connection = rpc_handler.for_connection();
            let session = connection.connect_fabric_for_connection(request.endpoint);
            if session.selected_region != Some(expected_region)
                || session
                    .server_partition
                    .map(|partition| (partition.offset, partition.length))
                    != Some((layout.data_pool_offset, layout.data_pool_length))
            {
                let _ = write_bootstrap_response(
                    &mut stream,
                    &ServingBootstrapResponse::rejected(libc::ENOTSUP),
                )
                .await;
                return;
            }
            let session_generation =
                serving_session_generation(cluster_generation, session.session_id)
                    .expect("fabric session generation overflow");
            let lane_generation = request.exec_incarnation;
            let mut lane_context = observer.begin_root(RootSyscallFamily::Other);
            lane_context.duration_sampled = true;
            let lane_scope = observer.scope(
                lane_context,
                startup_observation_key(StageId::StartupLaneProvision),
            );
            let registered = if request.lane_role == ServingLaneRole::CLIENT_FS {
                authority.register_lane_with_peer(
                    request.endpoint_id,
                    request.lane_role,
                    session_generation,
                    lane_generation,
                    request.process_id,
                    request.exec_incarnation,
                    connection,
                )
            } else {
                let runtime = advanced_runtime
                    .as_ref()
                    .expect("validated recovery lane without advanced runtime");
                authority.register_recovery_lane(
                    request.endpoint_id,
                    session_generation,
                    lane_generation,
                    RecoveryControlDispatcher::new_with_clean_stop(
                        connection,
                        runtime.recovery_identity,
                        std::sync::Arc::downgrade(&authority),
                        std::sync::Arc::clone(&runtime.clean_restart_store),
                        std::sync::Arc::clone(&runtime.transaction_store),
                        std::sync::Arc::clone(&runtime.background_snapshot),
                    ),
                )
            };
            lane_scope.finish(
                if registered.is_ok() {
                    ObservationResult::Success
                } else {
                    ObservationResult::Error
                },
                1,
                0,
            );
            if let Err(error) = registered {
                log::warn!(
                    "LEGOFS_CXL_BOOTSTRAP_REJECTED authority={} lane={} role={} session_generation={} lane_generation={} error={}",
                    authority_id,
                    request.endpoint_id,
                    request.lane_role.as_str(),
                    session_generation,
                    lane_generation,
                    error,
                );
                let _ = write_bootstrap_response(
                    &mut stream,
                    &ServingBootstrapResponse::rejected(libc::EBUSY),
                )
                .await;
                return;
            }
            let response = ServingBootstrapResponse::accepted(
                session,
                layout,
                request.endpoint_id,
                request.lane_role,
                format_generation,
                session_generation,
                lane_generation,
            );
            let _ = write_bootstrap_response(&mut stream, &response).await;
            let _ = stream.shutdown().await;
            log::info!(
                "LEGOFS_CXL_BOOTSTRAP_ACCEPTED authority={} lane={} role={} session_generation={} lane_generation={}",
                authority_id,
                request.endpoint_id,
                request.lane_role.as_str(),
                session_generation,
                lane_generation,
            );
        });
    }
}

async fn read_bootstrap_frame(stream: &mut tokio::net::TcpStream) -> Option<Vec<u8>> {
    let length = match stream.read_u32_le().await {
        Ok(length) => length as usize,
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return None,
        Err(_) => return None,
    };
    if length == 0 || length > MAX_BOOTSTRAP_BYTES {
        return None;
    }
    let mut frame = vec![0; length];
    stream.read_exact(&mut frame).await.ok()?;
    Some(frame)
}

async fn write_bootstrap_response(
    stream: &mut tokio::net::TcpStream,
    response: &ServingBootstrapResponse,
) -> std::io::Result<()> {
    let frame = encode_bootstrap_response(response).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid bootstrap response",
        )
    })?;
    stream.write_u32_le(frame.len() as u32).await?;
    stream.write_all(&frame).await?;
    stream.flush().await
}

fn env_u32(name: &str, default: u32) -> u32 {
    legofs_common::env_compat::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value != 0)
        .unwrap_or(default)
}

fn startup_observation_key(stage: StageId) -> ObservationKey {
    ObservationKey {
        component: ComponentId::StartupRecovery,
        stage,
        kind: ObservationKind::ExclusiveWork,
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    legofs_common::env_compat::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value != 0)
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::CxlServingProfile;

    #[test]
    fn one_authority_selects_only_the_minimal_serving_profile() {
        assert_eq!(
            CxlServingProfile::select(1),
            CxlServingProfile::SingleAuthorityMinimal
        );
        assert!(!CxlServingProfile::select(1).accepts_recovery_control());
    }

    #[test]
    fn multiple_authorities_select_the_explicit_advanced_profile() {
        assert_eq!(
            CxlServingProfile::select(2),
            CxlServingProfile::AdvancedAuthority
        );
        assert!(CxlServingProfile::select(2).accepts_recovery_control());
    }
}
