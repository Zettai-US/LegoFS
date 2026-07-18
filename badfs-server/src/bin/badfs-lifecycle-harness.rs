use badfs_common::backend::MmapFileBackend;
use badfs_common::error::Error;
use badfs_common::lifecycle::{
    LifecycleFailpoint, LifecycleFailpointSpec, LifecycleOperationStatus, LifecycleReserveRequest,
    LifecycleStore, LogicalRange,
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

fn open_store(root: &Path, allow_process_exit: bool) -> Result<LifecycleStore, Error> {
    std::fs::create_dir_all(root).map_err(|_| Error::Io)?;
    let backend = Arc::new(MmapFileBackend::new(root.join("blocks")).map_err(|_| Error::Io)?);
    LifecycleStore::open(
        backend,
        root.join("state.bin"),
        root.join("trace.jsonl"),
        root.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("phase-d"),
        allow_process_exit,
    )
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
        expected_layout_epoch: store.layout_epoch(),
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

fn crash(root: &Path, point: LifecycleFailpoint, seed: u64) -> Result<(), Error> {
    let store = open_store(root, true)?;
    ensure_baseline(&store)?;
    let failpoint = LifecycleFailpointSpec::crash(point, seed);
    if point == LifecycleFailpoint::RevokeInFlight {
        let update = store.write_blob(request(&store, 2, 202, None), NEW)?;
        if update.status != LifecycleOperationStatus::Success {
            return Err(Error::Io);
        }
        let retired = store.retired_or_quarantined_extents()?;
        let old_extent = *retired.first().ok_or(Error::Io)?;
        store.fence(old_extent, Some(failpoint))?;
    } else {
        let _ = store.write_blob(request(&store, 2, 202, Some(failpoint)), NEW)?;
    }
    // Every crash scenario must terminate from the injected barrier.
    Err(Error::Io)
}

fn recover(root: &Path, failpoint: LifecycleFailpoint) -> Result<(), Error> {
    let store = open_store(root, false)?;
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
                expected_layout_epoch: store.layout_epoch(),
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
        eprintln!("usage: badfs-lifecycle-harness crash|recover ROOT FAILPOINT [SEED]");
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
        "crash" => {
            let seed = args
                .get(4)
                .and_then(|value| value.parse().ok())
                .unwrap_or(1);
            crash(root, failpoint, seed)
        }
        "recover" => recover(root, failpoint),
        _ => Err(Error::Invalid),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
