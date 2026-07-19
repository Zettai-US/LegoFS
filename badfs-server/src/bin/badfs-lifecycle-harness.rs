use badfs_common::backend::{CxlDaxBackend, CxlPoolGeometry, MmapFileBackend};
use badfs_common::error::Error;
use badfs_common::fabric::{fabric_checksum, FabricRegionId};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::lifecycle::{
    LifecycleFailpoint, LifecycleFailpointSpec, LifecycleOperationResult, LifecycleOperationStatus,
    LifecycleReserveRequest, LifecycleStore, LifecycleWritePrecondition, LogicalRange,
};
use serde_json::json;
use std::path::Path;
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

fn direct_region() -> FabricRegionId {
    FabricRegionId::from_u128(0x4c49_4645)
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
            let pool = root.join("direct-final.pool");
            let geometry = CxlPoolGeometry::new(1, DIRECT_MAX_EXTENTS).map_err(|_| Error::Io)?;
            let backend = Arc::new(
                CxlDaxBackend::open(
                    &pool.to_string_lossy(),
                    geometry.required_bytes as u64,
                    1,
                    DIRECT_MAX_EXTENTS,
                )
                .map_err(|_| Error::Io)?,
            );
            LifecycleStore::open_bounded(
                backend,
                root.join("state.bin"),
                root.join("trace.jsonl"),
                run_id(root),
                allow_process_exit,
                DIRECT_MAX_EXTENTS,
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
    let grant = store.direct_grant(lease, direct_region())?;
    let mapping = FabricRegionMapping::open(
        root.join("direct-final.pool"),
        grant.mapping_offset,
        grant.mapping_length,
        FabricMapAccess::ReadWrite,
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
        let update = write_update(&store, root, request(&store, 2, 202, None), NEW, data_path)?;
        if update.status != LifecycleOperationStatus::Success {
            return Err(Error::Io);
        }
        let retired = store.retired_or_quarantined_extents()?;
        let old_extent = *retired.first().ok_or(Error::Io)?;
        store.fence(old_extent, Some(failpoint))?;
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
            "schema_version": "badfs.lifecycle.recovery.v1",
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

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!(
            "usage: badfs-lifecycle-harness crash|recover|crash-direct|recover-direct ROOT FAILPOINT [SEED]"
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
