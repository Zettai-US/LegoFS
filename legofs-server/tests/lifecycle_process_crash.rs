use serde_json::Value;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQUENCE: AtomicU64 = AtomicU64::new(1);

fn root(point: &str) -> PathBuf {
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "legofs-lifecycle-process-{point}-{}-{sequence}",
        std::process::id()
    ))
}

fn run_process_crash_matrix(crash_action: &str, recover_action: &str, data_path: &str) {
    let binary = env!("CARGO_BIN_EXE_legofs-lifecycle-harness");
    let points = [
        "layout_after_alloc",
        "after_reserve",
        "after_prepare",
        "store_before_commit",
        "persist_eio",
        "persist_before_commit",
        "commit_before_publish",
        "publish_before_reply",
        "revoke_in_flight",
    ];

    for (index, point) in points.iter().enumerate() {
        let root = root(point);
        std::fs::create_dir_all(&root).unwrap();
        let crash = Command::new(binary)
            .arg(crash_action)
            .arg(&root)
            .arg(point)
            .arg((90_000 + index as u64).to_string())
            .output()
            .unwrap();
        assert_eq!(
            crash.status.code(),
            Some(73),
            "{point} did not exit at its barrier: stdout={} stderr={}",
            String::from_utf8_lossy(&crash.stdout),
            String::from_utf8_lossy(&crash.stderr)
        );

        let recovery = Command::new(binary)
            .arg(recover_action)
            .arg(&root)
            .arg(point)
            .output()
            .unwrap();
        assert!(
            recovery.status.success(),
            "{point} recovery failed: stdout={} stderr={}",
            String::from_utf8_lossy(&recovery.stdout),
            String::from_utf8_lossy(&recovery.stderr)
        );
        let summary: Value = serde_json::from_slice(&recovery.stdout).unwrap();
        assert_eq!(summary["accepted"], Value::Bool(true), "{point}");
        assert_eq!(summary["failpoint"], Value::String((*point).to_owned()));
        assert_eq!(summary["data_path"], Value::String(data_path.to_owned()));

        let trace = File::open(root.join("trace.jsonl")).unwrap();
        let mut previous = 0;
        let mut saw_fault = false;
        let mut saw_restart = false;
        let mut saw_direct_grant = false;
        let mut saw_direct_store = false;
        for line in BufReader::new(trace).lines() {
            let event: Value = serde_json::from_str(&line.unwrap()).unwrap();
            assert_eq!(event["schema_version"], "legofs.lifecycle.v1");
            let seq = event["seq"].as_u64().unwrap();
            assert!(seq > previous, "non-monotonic trace for {point}");
            previous = seq;
            saw_fault |= event["event"] == "fault_trigger";
            saw_restart |= event["event"] == "server_restart";
            saw_direct_grant |= event["op_id"] == 2 && event["event"] == "grant_direct";
            saw_direct_store |= event["op_id"] == 2 && event["event"] == "store_direct";
        }
        assert!(saw_fault, "missing fault event for {point}");
        assert!(saw_restart, "missing restart event for {point}");
        if data_path == "direct-final"
            && matches!(
                *point,
                "store_before_commit"
                    | "persist_eio"
                    | "persist_before_commit"
                    | "commit_before_publish"
                    | "publish_before_reply"
                    | "revoke_in_flight"
            )
        {
            assert!(saw_direct_grant, "missing direct grant for {point}");
            assert!(saw_direct_store, "missing direct store for {point}");
        }
        let _ = std::fs::remove_dir_all(root);
    }
}

#[test]
fn named_process_crash_points_recover_to_model_permitted_cuts() {
    run_process_crash_matrix("crash", "recover", "blob");
}

#[cfg(target_os = "linux")]
#[test]
fn direct_final_process_crash_points_recover_to_model_permitted_cuts() {
    run_process_crash_matrix("crash-direct", "recover-direct", "direct-final");
}
