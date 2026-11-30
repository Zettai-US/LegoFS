//! Explicit creation of a new volatile native namespace experiment image.
//! This command never reformats existing files and is not recovery authority.
use legofs_common::{
    fabric::FabricRegionId,
    metadata::metadata::Metadata,
    namespace::{InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal, NamespaceManifest},
    serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
};
use legofs_server::{
    namespace_data::{NamespaceDataConfig, NamespacePublicationPolicy},
    namespace_runtime::NamespaceGenesisConfig,
};
use serde::Deserialize;
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    cluster_id: [u8; 16],
    format_generation: u32,
    provisioner_generation: u64,
    root: PathBuf,
    device: PathBuf,
    region_size: u64,
    authority_count: u32,
    max_clients: u32,
    alignment: u64,
    cluster_generation: u64,
    log_stream_generation: u64,
    dispatch_workers: usize,
    max_general_extents: usize,
    small_segments: Option<u32>,
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid fresh namespace image configuration",
    )
}
fn run(config: Config) -> io::Result<()> {
    if config.provisioner_generation == 0
        || config.version != 1
        || ![1, 2, 4].contains(&config.authority_count)
        || !config.root.is_absolute()
        || !config.device.is_absolute()
        || config.region_size == 0
        || config.region_size % u64::from(config.authority_count) != 0
        || config.cluster_generation == 0
        || config.cluster_generation > u64::from(u32::MAX)
        || config.log_stream_generation == 0
        || config.dispatch_workers == 0
    {
        return Err(invalid());
    }
    let manifest = NamespaceManifest::new(
        config.cluster_id,
        config.format_generation,
        &(0..config.authority_count).collect::<Vec<_>>(),
    )?;
    let partition = config.region_size / u64::from(config.authority_count);
    let mut prepared = Vec::new();
    for id in 0..config.authority_count {
        let layout = ServingRegionLayout::new(
            u64::from(id) * partition,
            partition,
            config.max_clients,
            DEFAULT_LANE_DEPTH,
            config.alignment,
        )?;
        let data = NamespaceDataConfig {
            storage: config.root.join(format!("data-{id}")),
            max_general_extents: config.max_general_extents,
            small_segments: config.small_segments,
            publication: NamespacePublicationPolicy::WriterReceipt,
        };
        data.geometry(layout, config.alignment)?;
        prepared.push((id, layout, data));
    }
    // Validation precedes any filesystem mutation. Partial failure is retained
    // for inspection; a subsequent call cannot reuse this directory or device.
    fs::create_dir(&config.root)?;
    let device = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&config.device)?;
    device.set_len(config.region_size)?;
    let region = FabricRegionId::derive_from_local_path(&config.device)?;
    let manifest_path = config.root.join("manifest");
    manifest.create_new(&manifest_path)?;
    for (id, layout, data) in prepared {
        let journal_path = config.root.join(format!("namespace-{id}.wal"));
        let mut journal = NamespaceJournal::create_new(&journal_path, manifest.clone(), id)?;
        if id == manifest.root().home_authority {
            let mut metadata = Metadata::new_dir(
                0o777,
                unsafe { libc::geteuid() },
                unsafe { libc::getegid() },
                1,
            );
            metadata.ino = manifest.root().local_ino;
            metadata.home_authority = Some(id);
            metadata.home_generation = manifest.format_generation();
            journal.append(&NamespaceBatch {
                inodes: vec![InodeUpdate {
                    file: manifest.root(),
                    expected_version: None,
                    after: Some(NamespaceInode {
                        symlink_target: None,
                        metadata,
                        parent: Some(manifest.root()),
                        control_epoch: 1,
                    }),
                }],
                ..Default::default()
            })?;
        }
        drop(journal);
        data.format_functional_model_new(
            &manifest,
            id,
            &config.device,
            region,
            config.region_size,
            layout,
            config.alignment,
            config.provisioner_generation,
        )?;
        let server = NamespaceGenesisConfig {
            manifest: manifest_path.clone(),
            journal: journal_path,
            device: config.device.clone(),
            region,
            region_size: config.region_size,
            authority: id,
            authority_count: config.authority_count,
            cluster_generation: config.cluster_generation,
            log_stream_generation: config.log_stream_generation,
            max_clients: config.max_clients,
            alignment: config.alignment,
            dispatch_workers: config.dispatch_workers,
            data: Some(data),
        };
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(config.root.join(format!("server-{id}.json")))?;
        output.write_all(&serde_json::to_vec_pretty(&server)?)?;
        output.sync_all()?;
    }
    println!(
        "namespace-format=created authorities={} backend=volatile-functional-model",
        config.authority_count
    );
    Ok(())
}
fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or_else(invalid)?;
    if args.next().is_some() {
        return Err(invalid());
    }
    run(serde_json::from_slice(&fs::read(path)?)?)
}
