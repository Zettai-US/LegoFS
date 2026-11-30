use legofs_common::backend::{CxlDaxBackend, CxlPoolGeometry, MmapFileBackend};
use legofs_common::error::Error;
use legofs_common::fabric::{fabric_checksum, FabricRegionId};
use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::lifecycle::{
    LifecycleFailpoint, LifecycleFailpointSpec, LifecycleOperationResult, LifecycleOperationStatus,
    LifecycleReadLeaseStatus, LifecycleReserveRequest, LifecycleStore, LifecycleWritePrecondition,
    LogicalRange,
};
use legofs_server::{build_range_persist_provider, ServerConfig};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const FILE_ID: u64 = 1;
const REUSE_FILE_ID: u64 = 2;
const RANGE: LogicalRange = LogicalRange {
    start: 0,
    length: 4,
};
const REUSE_RANGE: LogicalRange = LogicalRange {
    start: 4096,
    length: 4,
};
const OLD: &[u8] = b"old!";
const NEW: &[u8] = b"new!";
const DIRECT_MAX_EXTENTS: usize = 4;

struct DirectConfig {
    device: PathBuf,
    region_id: FabricRegionId,
    map_alignment: u64,
    pool_size: u64,
    max_extents: usize,
    external: Option<ServerConfig>,
}

fn direct_config(root: &Path) -> Result<DirectConfig, Error> {
    let configured_device = legofs_common::env_compat::var("LEGOFS_LIFECYCLE_DEVICE")
        .ok()
        .filter(|value| !value.trim().is_empty());
    if let Some(device) = configured_device {
        let config = ServerConfig::from_env();
        if !config.lifecycle_device_required
            || !config.lifecycle_direct_required
            || config.lifecycle_pool_size == 0
            || config.lifecycle_max_extents == 0
        {
            return Err(Error::Invalid);
        }
        let device = PathBuf::from(device);
        let region_id = FabricRegionId::derive_from_local_path(&device).map_err(|_| Error::Io)?;
        if config
            .fabric_region_id
            .is_some_and(|expected| expected != region_id)
        {
            return Err(Error::Invalid);
        }
        return Ok(DirectConfig {
            device,
            region_id,
            map_alignment: config.cxl_map_alignment as u64,
            pool_size: config.lifecycle_pool_size,
            max_extents: config.lifecycle_max_extents,
            external: Some(config),
        });
    }
    let device = root.join("direct-final.pool");
    let geometry = CxlPoolGeometry::new(1, DIRECT_MAX_EXTENTS).map_err(|_| Error::Io)?;
    let region_id = FabricRegionId::derive_from_local_path(&device)
        .unwrap_or_else(|_| FabricRegionId::from_u128(0x4c49_4645));
    Ok(DirectConfig {
        device,
        region_id,
        map_alignment: 4096,
        pool_size: geometry.required_bytes as u64,
        max_extents: DIRECT_MAX_EXTENTS,
        external: None,
    })
}

#[derive(Clone, Copy)]
enum DataPath {
    Blob,
    DirectFinal,
}

impl DataPath {
    fn name(self) -> &'static str {
        match self {
            Self::Blob => "blob",
            Self::DirectFinal => "direct-final",
        }
    }
}

fn point(name: &str) -> Result<LifecycleFailpoint, String> {
    match name {
        "layout_after_alloc" => Ok(LifecycleFailpoint::AfterAllocateBeforeReserveRecord),
        "after_reserve" => Ok(LifecycleFailpoint::AfterReserve),
        "after_prepare" => Ok(LifecycleFailpoint::AfterPrepare),
        "store_before_commit" => Ok(LifecycleFailpoint::AfterStoreBeforeCommit),
        "persist_eio" => Ok(LifecycleFailpoint::PersistEio),
        "persist_before_commit" => Ok(LifecycleFailpoint::AfterPersistBeforeCommit),
        "commit_before_publish" => Ok(LifecycleFailpoint::AfterCommitBeforePublish),
        "publish_before_reply" => Ok(LifecycleFailpoint::AfterPublishBeforeReply),
        "revoke_in_flight" => Ok(LifecycleFailpoint::RevokeInFlight),
        other => Err(format!("unknown failpoint {other}")),
    }
}

fn run_id(root: &Path) -> &str {
    root.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("lifecycle-harness")
}

fn open_store(
    root: &Path,
    allow_process_exit: bool,
    data_path: DataPath,
) -> Result<LifecycleStore, Error> {
    std::fs::create_dir_all(root).map_err(|_| Error::Io)?;
    match data_path {
        DataPath::Blob => {
            let backend =
                Arc::new(MmapFileBackend::new(root.join("blocks")).map_err(|_| Error::Io)?);
            LifecycleStore::open(
                backend,
                root.join("state.bin"),
                root.join("trace.jsonl"),
                run_id(root),
                allow_process_exit,
            )
        }
        DataPath::DirectFinal => {
            let direct = direct_config(root)?;
            let backend = match direct.external.as_ref() {
                Some(config) => CxlDaxBackend::open_aligned(
                    &direct.device.to_string_lossy(),
                    direct.pool_size,
                    1,
                    direct.max_extents,
                    direct.map_alignment as usize,
                    build_range_persist_provider(config).map_err(|_| Error::Io)?,
                ),
                None => CxlDaxBackend::open(
                    &direct.device.to_string_lossy(),
                    direct.pool_size,
                    1,
                    direct.max_extents,
                ),
            }
            .map_err(|_| Error::Io)?;
            LifecycleStore::open_bounded(
                Arc::new(backend),
                root.join("state.bin"),
                root.join("trace.jsonl"),
                run_id(root),
                allow_process_exit,
                direct.max_extents,
            )
        }
    }
}

fn request(
    store: &LifecycleStore,
    op_id: u64,
    owner: u64,
    failpoint: Option<LifecycleFailpointSpec>,
) -> LifecycleReserveRequest {
    LifecycleReserveRequest {
        op_id,
        owner,
        file_id: FILE_ID,
        range: RANGE,
        precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
        failpoint,
    }
}

fn ensure_baseline(store: &LifecycleStore) -> Result<(), Error> {
    store.ensure_file(FILE_ID, "/file")?;
    if store.status(1).is_err() {
        let result = store.write_blob(request(store, 1, 101, None), OLD)?;
        if result.status != LifecycleOperationStatus::Success {
            return Err(Error::Io);
        }
    }
    Ok(())
}

fn write_direct(
    store: &LifecycleStore,
    root: &Path,
    request: LifecycleReserveRequest,
    data: &[u8],
) -> Result<LifecycleOperationResult, Error> {
    if data.len() != request.range.length as usize {
        return Err(Error::Invalid);
    }
    let failpoint = request.failpoint.clone();
    let mut result = store.reserve(request)?;
    if result.status.is_terminal() {
        return Ok(result);
    }
    let lease = result.lease().ok_or(Error::Io)?;
    result = store.prepare(lease, failpoint.clone())?;
    if result.status.is_terminal() {
        return Ok(result);
    }
    let direct = direct_config(root)?;
    let grant = store.direct_grant(lease, direct.region_id)?;
    let mapping = FabricRegionMapping::open_aligned(
        &direct.device,
        grant.mapping_offset,
        grant.mapping_length,
        FabricMapAccess::ReadWrite,
        direct.map_alignment,
    )
    .map_err(|_| Error::Io)?;
    mapping
        .write(grant.mapping_offset, data)
        .map_err(|_| Error::Io)?;
    let full = mapping
        .read(grant.mapping_offset, grant.data_length as usize)
        .map_err(|_| Error::Io)?;
    let checksum = fabric_checksum(&full);
    drop(mapping);
    result = store.store_direct(lease, 0, grant.data_length, checksum, failpoint.clone())?;
    if result.status.is_terminal() {
        return Ok(result);
    }
    result = store.persist(lease, failpoint.clone())?;
    if result.status.is_terminal() {
        return Ok(result);
    }
    result = store.commit(lease, checksum, failpoint.clone())?;
    if result.status.is_terminal() {
        return Ok(result);
    }
    store.publish(lease, failpoint)
}

fn write_update(
    store: &LifecycleStore,
    root: &Path,
    request: LifecycleReserveRequest,
    data: &[u8],
    data_path: DataPath,
) -> Result<LifecycleOperationResult, Error> {
    match data_path {
        DataPath::Blob => store.write_blob(request, data),
        DataPath::DirectFinal => write_direct(store, root, request, data),
    }
}

fn crash(
    root: &Path,
    point: LifecycleFailpoint,
    seed: u64,
    data_path: DataPath,
) -> Result<(), Error> {
    let store = open_store(root, true, data_path)?;
    ensure_baseline(&store)?;
    let failpoint = LifecycleFailpointSpec::crash(point, seed);
    if point == LifecycleFailpoint::RevokeInFlight {
        // Inject at the durable publish boundary after the replaced extent is
        // retired but before the unmapped fast-recycle decision. This keeps
        // the crash cut meaningful even when normal small Blob generations
        // are recycled without a separate fence RPC.
        let _ = write_update(
            &store,
            root,
            request(&store, 2, 202, Some(failpoint)),
            NEW,
            data_path,
        )?;
    } else {
        let _ = write_update(
            &store,
            root,
            request(&store, 2, 202, Some(failpoint)),
            NEW,
            data_path,
        )?;
    }
    // Every crash scenario must terminate from the injected barrier.
    Err(Error::Io)
}

fn recover(root: &Path, failpoint: LifecycleFailpoint, data_path: DataPath) -> Result<(), Error> {
    let store = open_store(root, false, data_path)?;
    let mut status = store.status(2).ok();
    if status
        .as_ref()
        .map(|result| result.status == LifecycleOperationStatus::Pending)
        .unwrap_or(false)
    {
        let result = status.clone().ok_or(Error::Io)?;
        let lease = result.lease().ok_or(Error::Io)?;
        status = Some(store.publish(lease, None)?);
    }
    let read = store.read(FILE_ID, RANGE)?;
    let expected = match failpoint {
        LifecycleFailpoint::AfterCommitBeforePublish
        | LifecycleFailpoint::AfterPublishBeforeReply
        | LifecycleFailpoint::RevokeInFlight => NEW,
        _ => OLD,
    };
    let mut reuse_verified = true;
    if failpoint == LifecycleFailpoint::RevokeInFlight {
        let reclaimable = store.retired_or_quarantined_extents()?;
        let reclaimed_extent = *reclaimable.first().ok_or(Error::Io)?;
        store.fence(reclaimed_extent, None)?;
        store.reclaim(reclaimed_extent)?;
        store.ensure_file(REUSE_FILE_ID, "/reuse")?;
        let reused = store.write_blob(
            LifecycleReserveRequest {
                op_id: 3,
                owner: 303,
                file_id: REUSE_FILE_ID,
                range: REUSE_RANGE,
                precondition: LifecycleWritePrecondition::LayoutEpoch(store.layout_epoch()),
                failpoint: None,
            },
            b"safe",
        )?;
        reuse_verified = reused.status == LifecycleOperationStatus::Success
            && reused.extent_id == reclaimed_extent
            && reused.extent_generation >= 2
            && store.read(REUSE_FILE_ID, REUSE_RANGE)?.data == b"safe";
    }
    let audit = store.audit()?;
    let expected_published_ranges = if failpoint == LifecycleFailpoint::RevokeInFlight {
        2
    } else {
        1
    };
    let accepted = read.data == expected
        && audit.published_ranges == expected_published_ranges
        && reuse_verified;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": "legofs.lifecycle.recovery.v1",
            "data_path": data_path.name(),
            "failpoint": failpoint.as_str(),
            "accepted": accepted,
            "read": String::from_utf8_lossy(&read.data),
            "expected": String::from_utf8_lossy(expected),
            "operation_status": status.map(|result| result.status),
            "reuse_verified": reuse_verified,
            "audit": audit,
        }))
        .map_err(|_| Error::Io)?
    );
    if accepted {
        Ok(())
    } else {
        Err(Error::Io)
    }
}

fn direct_read_cow(root: &Path) -> Result<(), Error> {
    let store = open_store(root, false, DataPath::DirectFinal)?;
    store.ensure_file(FILE_ID, "/file")?;
    let first = write_direct(&store, root, request(&store, 1, 101, None), OLD)?;
    if first.status != LifecycleOperationStatus::Success {
        return Err(Error::Io);
    }

    let direct = direct_config(root)?;
    let old = store.acquire_read(1001, FILE_ID, RANGE, direct.region_id)?;
    let old_mapping = FabricRegionMapping::open_aligned(
        &direct.device,
        old.mapping_offset,
        old.mapping_length,
        FabricMapAccess::ReadOnly,
        direct.map_alignment,
    )
    .map_err(|_| Error::Io)?;
    let old_before = old_mapping
        .read(old.mapping_offset, old.data_length as usize)
        .map_err(|_| Error::Io)?;
    let read_only_write_rejected = old_mapping.write(old.mapping_offset, b"bad!").is_err();

    let second = write_direct(&store, root, request(&store, 2, 202, None), NEW)?;
    if second.status != LifecycleOperationStatus::Success || second.extent_id == first.extent_id {
        return Err(Error::Io);
    }
    let old_status = store.validate_read(old.lease)?.status;
    let old_after = old_mapping
        .read(old.mapping_offset, old.data_length as usize)
        .map_err(|_| Error::Io)?;

    let new = store.acquire_read(2002, FILE_ID, RANGE, direct.region_id)?;
    let new_status = store.validate_read(new.lease)?.status;
    let new_mapping = FabricRegionMapping::open_aligned(
        &direct.device,
        new.mapping_offset,
        new.mapping_length,
        FabricMapAccess::ReadOnly,
        direct.map_alignment,
    )
    .map_err(|_| Error::Io)?;
    let new_data = new_mapping
        .read(new.mapping_offset, new.data_length as usize)
        .map_err(|_| Error::Io)?;

    old_mapping.unmap().map_err(|_| Error::Io)?;
    let old_release = store.release_read(old.lease, true)?;
    new_mapping.unmap().map_err(|_| Error::Io)?;
    let new_release = store.release_read(new.lease, true)?;
    let reuse_rejected = matches!(store.fence(first.extent_id, None), Err(Error::NotSupported));
    let audit = store.audit()?;
    let accepted = old_before == OLD
        && old_after == OLD
        && new_data == NEW
        && read_only_write_rejected
        && old_status == LifecycleReadLeaseStatus::Retired
        && new_status == LifecycleReadLeaseStatus::Active
        && old_release.first_release
        && old_release.completed
        && new_release.first_release
        && new_release.completed
        && reuse_rejected
        && audit.active_read_leases == 0
        && audit.direct_mapped_extents >= 2;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": "legofs.lifecycle.direct-read-cow.v1",
            "accepted": accepted,
            "region_id": direct.region_id,
            "old_extent_id": first.extent_id,
            "old_extent_generation": first.extent_generation,
            "new_extent_id": second.extent_id,
            "new_extent_generation": second.extent_generation,
            "old_lease_id": old.lease.read_lease_id,
            "new_lease_id": new.lease.read_lease_id,
            "old_status_after_publish": old_status,
            "new_status": new_status,
            "old_data_before_publish": String::from_utf8_lossy(&old_before),
            "old_data_after_publish": String::from_utf8_lossy(&old_after),
            "new_data": String::from_utf8_lossy(&new_data),
            "read_only_write_rejected": read_only_write_rejected,
            "unmap_before_release": true,
            "software_reuse_rejected": reuse_rejected,
            "audit": audit,
        }))
        .map_err(|_| Error::Io)?
    );
    if accepted {
        Ok(())
    } else {
        Err(Error::Io)
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() == 3 && args[1] == "direct-read-cow" {
        if let Err(error) = direct_read_cow(Path::new(&args[2])) {
            eprintln!("{error}");
            std::process::exit(1);
        }
        return;
    }
    if args.len() < 4 {
        eprintln!(
            "usage: legofs-lifecycle-harness direct-read-cow ROOT | crash|recover|crash-direct|recover-direct ROOT FAILPOINT [SEED]"
        );
        std::process::exit(2);
    }
    let command = &args[1];
    let root = Path::new(&args[2]);
    let failpoint = match point(&args[3]) {
        Ok(point) => point,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let result = match command.as_str() {
        "crash" | "crash-direct" => {
            let seed = args
                .get(4)
                .and_then(|value| value.parse().ok())
                .unwrap_or(1);
            let data_path = if command == "crash-direct" {
                DataPath::DirectFinal
            } else {
                DataPath::Blob
            };
            crash(root, failpoint, seed, data_path)
        }
        "recover" => recover(root, failpoint, DataPath::Blob),
        "recover-direct" => recover(root, failpoint, DataPath::DirectFinal),
        _ => Err(Error::Invalid),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
