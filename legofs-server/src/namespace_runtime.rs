//! Explicit genesis assembly for the identity namespace. Startup never creates
//! a manifest/WAL or treats a failed genesis as authorization to recover.
use crate::{
    authority_mesh::{lane_generation, serving_incarnation, AuthorityMesh},
    authority_transaction::AuthorityTransactionStore,
    cxl_serving::{AuthorityIdleWaitMode, CxlServingAuthority},
    internal_dispatcher::AuthorityInternalDispatcher,
    namespace_authority::NamespaceAuthority,
    namespace_bootstrap::NamespaceRegistrar,
};
use legofs_common::{
    fabric::FabricRegionId,
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    namespace::{NamespaceJournal, NamespaceManifest},
    observation::ObserverHandle,
    serving_transport::{
        durable_journal::CxlDurableJournal,
        internal::MarkerSegmentDescriptor,
        layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io, path::PathBuf, sync::Arc};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceGenesisConfig {
    pub manifest: PathBuf,
    pub journal: PathBuf,
    pub device: PathBuf,
    pub region: FabricRegionId,
    pub region_size: u64,
    pub authority: u32,
    pub authority_count: u32,
    pub cluster_generation: u64,
    pub log_stream_generation: u64,
    pub max_clients: u32,
    pub alignment: u64,
    pub dispatch_workers: usize,
    #[serde(default)]
    pub data: Option<crate::namespace_data::NamespaceDataConfig>,
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn startup(error: impl std::fmt::Debug) -> io::Error {
    io::Error::other(format!("namespace startup: {error:?}"))
}

impl NamespaceGenesisConfig {
    fn prepare(&self) -> io::Result<(NamespaceManifest, NamespaceJournal, ServingRegionLayout)> {
        let manifest = NamespaceManifest::open(&self.manifest)?;
        if ![1, 2, 4].contains(&self.authority_count)
            || self.authority >= self.authority_count
            || self.cluster_generation == 0
            || self.cluster_generation > u32::MAX as u64
            || self.log_stream_generation == 0
            || self.dispatch_workers == 0
            || self.region_size % self.authority_count as u64 != 0
        {
            return Err(invalid("invalid namespace authority configuration"));
        }
        manifest.verify_membership(&(0..self.authority_count).collect::<Vec<_>>())?;
        let partition = self.region_size / self.authority_count as u64;
        let layout = ServingRegionLayout::new(
            partition * self.authority as u64,
            partition,
            self.max_clients,
            DEFAULT_LANE_DEPTH,
            self.alignment,
        )?;
        // Header/manifest verification and exclusive WAL ownership precede the
        // first mutable mapping. Genesis admits only the preformatted root.
        let journal = NamespaceJournal::open(&self.journal, manifest.clone(), self.authority)?;
        let shard = journal.state()?;
        let root = self.authority == manifest.root().home_authority;
        if shard.sequence() != u64::from(root)
            || shard.dentry_count() != 0
            || shard.inode_count() != usize::from(root)
        {
            return Err(invalid("genesis requires a fresh namespace journal"));
        }
        if root {
            let inode = shard
                .inode(manifest.root())?
                .ok_or_else(|| invalid("genesis root missing"))?;
            if !inode.value.metadata.is_dir()
                || inode.value.parent != Some(manifest.root())
                || inode.value.control_epoch != 1
            {
                return Err(invalid("invalid genesis root"));
            }
        }
        if let Some(data) = &self.data {
            data.geometry(layout, self.alignment)?;
        }
        let device = std::fs::metadata(&self.device)?;
        if device.is_file() && device.len() < self.region_size {
            return Err(invalid(
                "namespace region file is shorter than configured membership geometry",
            ));
        }
        Ok((manifest, journal, layout))
    }
}

pub struct NamespaceRuntime {
    authority: Arc<CxlServingAuthority>,
    pub namespace: Arc<NamespaceAuthority>,
    pub registrar: Arc<NamespaceRegistrar>,
    pub mesh: Option<Arc<AuthorityMesh>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}
impl Drop for NamespaceRuntime {
    fn drop(&mut self) {
        let _ = self.authority.close_serving_admission();
        for task in &self.tasks {
            task.abort();
        }
    }
}
impl NamespaceRuntime {
    pub async fn open_genesis(
        config: NamespaceGenesisConfig,
        observer: ObserverHandle,
    ) -> io::Result<Self> {
        Self::open_genesis_with_wait_mode(config, observer, AuthorityIdleWaitMode::default()).await
    }

    pub async fn open_genesis_with_wait_mode(
        config: NamespaceGenesisConfig,
        observer: ObserverHandle,
        wait_mode: AuthorityIdleWaitMode,
    ) -> io::Result<Self> {
        let (manifest, journal, layout) = config.prepare()?;
        let format = manifest.format_generation();
        let id = config.authority;
        let incarnation = serving_incarnation(config.cluster_generation, id);
        // Hold read-only data identity validation/ownership across genesis gate
        // admission. Rejected genesis must never start lifecycle recovery.
        let data = config
            .data
            .as_ref()
            .map(|data| {
                data.prepare(
                    manifest.clone(),
                    id,
                    &config.device,
                    config.region,
                    config.region_size,
                    layout,
                    config.alignment,
                )
            })
            .transpose()?;
        let mapping = Arc::new(FabricRegionMapping::open_aligned(
            &config.device,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadWrite,
            config.alignment,
        )?);
        let authority = CxlServingAuthority::initialize_genesis(
            mapping.clone(),
            layout,
            format,
            id,
            incarnation,
            config.cluster_generation,
            incarnation,
            config.dispatch_workers,
        )
        .map_err(startup)?;
        // From this point all errors close admission, including errors before
        // asynchronous progress has started.
        let result = Self::assemble(
            &config,
            &manifest,
            journal,
            data,
            mapping,
            layout,
            authority.clone(),
            observer,
        );
        let mut runtime = match result {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = authority.close_serving_admission();
                return Err(error);
            }
        };
        runtime
            .authority
            .publish_genesis_serving()
            .map_err(startup)?;
        runtime
            .tasks
            .push(runtime.authority.spawn_progress_with_wait_mode(wait_mode));
        if let Some(mesh) = runtime.mesh.clone() {
            runtime.tasks.extend(mesh.spawn_connectors());
            if id == manifest.root().home_authority {
                runtime
                    .namespace
                    .distribute_directory_view(manifest.root(), &mesh)
                    .await
                    .map_err(startup)?;
            }
        } else {
            let view = runtime
                .namespace
                .directory_view(manifest.root())
                .map_err(startup)?;
            runtime
                .namespace
                .install_directory_from_home(id, view)
                .map_err(startup)?;
        }
        runtime
            .namespace
            .wait_directory_install(manifest.root())
            .await
            .map_err(startup)?;
        Ok(runtime)
    }

    fn assemble(
        config: &NamespaceGenesisConfig,
        manifest: &NamespaceManifest,
        journal: NamespaceJournal,
        data: Option<crate::namespace_data::NamespacePreparedData>,
        mapping: Arc<FabricRegionMapping>,
        layout: ServingRegionLayout,
        authority: Arc<CxlServingAuthority>,
        observer: ObserverHandle,
    ) -> io::Result<Self> {
        let id = config.authority;
        let format = manifest.format_generation();
        let incarnation = serving_incarnation(config.cluster_generation, id);
        let data = data.map(|data| data.open()).transpose()?;
        let namespace = Arc::new(
            NamespaceAuthority::from_journal_with_data(
                journal,
                mapping.clone(),
                layout,
                incarnation,
                data,
            )
            .map_err(startup)?,
        );
        let txn = CxlDurableJournal::open(
            mapping.clone(),
            layout.txn_journal_offset,
            layout.txn_journal_length,
            id,
            format,
            config.log_stream_generation,
        )
        .map_err(startup)?;
        let mesh = Some(
            AuthorityMesh::map(
                &config.device,
                id,
                config.authority_count,
                config.region_size,
                config.max_clients,
                config.alignment,
                config.cluster_generation,
                format,
                config.log_stream_generation,
            )
            .map_err(startup)?,
        );
        let mut readers = match &mesh {
            Some(mesh) => mesh
                .durable_journal_readers(format, config.log_stream_generation)
                .map_err(startup)?,
            None => BTreeMap::new(),
        };
        readers.insert(id, txn.reader());
        let store = Arc::new(
            AuthorityTransactionStore::open(
                id,
                format,
                config.log_stream_generation,
                incarnation,
                MarkerSegmentDescriptor {
                    authority: id,
                    format_generation: format,
                    segment_generation: config.log_stream_generation,
                    region_offset: layout.marker_segment_offset,
                    length: layout.marker_segment_length,
                },
                Some(mapping),
                txn,
                readers,
            )
            .map_err(startup)?,
        );
        namespace
            .attach_directory_transactions(store.clone())
            .map_err(startup)?;
        if let Some(mesh) = &mesh {
            namespace.attach_mesh(mesh.clone()).map_err(startup)?;
        }
        for source in 0..config.authority_count {
            if source == id {
                continue;
            }
            let lane = layout.authority_internal_lane_id(source, id)?;
            authority
                .register_internal_lane(
                    lane,
                    config.cluster_generation,
                    lane_generation(config.cluster_generation, lane),
                    AuthorityInternalDispatcher::new_namespace_for_peer(
                        store.clone(),
                        namespace.clone(),
                        source,
                    )
                    .map_err(startup)?,
                )
                .map_err(startup)?;
        }
        let registrar = Arc::new(NamespaceRegistrar::new(
            authority.clone(),
            namespace.clone(),
            config.region,
            observer,
        )?);
        Ok(Self {
            authority,
            namespace,
            registrar,
            mesh,
            tasks: Vec::new(),
        })
    }

    pub async fn shutdown(mut self) {
        let _ = self.authority.close_serving_admission();
        for task in &self.tasks {
            task.abort();
        }
        for task in std::mem::take(&mut self.tasks) {
            let _ = task.await;
        }
    }

    pub async fn serve(&self, address: &str) -> io::Result<()> {
        let listener = tokio::net::TcpListener::bind(address).await?;
        eprintln!(
            "LEGOFS_NAMESPACE_READY authority={} address={}",
            self.namespace.authority(),
            listener.local_addr()?
        );
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    let registrar = self.registrar.clone();
                    connections.spawn(async move { registrar.serve_connection(stream).await });
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
    }
}
