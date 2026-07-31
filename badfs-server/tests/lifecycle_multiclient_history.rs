#[cfg(target_os = "linux")]
fn assert_concurrency_witnesses(output: &std::path::Path, summary: &serde_json::Value) {
    use std::collections::{BTreeMap, BTreeSet};

    assert_eq!(
        summary["concurrency_schema_version"],
        "badfs.lifecycle.concurrency.v1"
    );
    assert_eq!(summary["concurrency_trace"], "concurrency-trace.jsonl");
    let witnesses = summary["concurrency_witnesses"].as_array().unwrap();
    assert_eq!(witnesses.len(), 2);
    let by_case: BTreeMap<_, _> = witnesses
        .iter()
        .map(|witness| (witness["case"].as_str().unwrap(), witness))
        .collect();
    assert_eq!(
        by_case.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from(["disjoint-direct", "overlap-conflict"])
    );
    for witness in witnesses {
        assert_eq!(witness["both_pending_before_completion"], true);
        assert_eq!(witness["both_operations_fresh"], true);
        assert_eq!(witness["scope"], "tokio_client_rpc_future");
        assert_eq!(witness["participants"].as_array().unwrap().len(), 2);
        assert_eq!(
            witness["participants"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["owner"].as_u64().unwrap())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([10_001, 20_002])
        );
    }
    assert!(by_case["disjoint-direct"]["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|outcome| outcome["status"] == "success"));
    let overlap = by_case["overlap-conflict"];
    assert_eq!(
        overlap["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|outcome| outcome["status"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["conflict", "pending"])
    );
    let winner_process = overlap["winner_process"].as_u64().unwrap();
    let loser_process = overlap["loser_process"].as_u64().unwrap();
    assert_eq!(
        BTreeSet::from([winner_process, loser_process]),
        BTreeSet::from([0, 1])
    );
    assert_eq!(overlap["loser_error"], "range_conflict");
    for outcome in overlap["outcomes"].as_array().unwrap() {
        if outcome["process"] == winner_process {
            assert_eq!(outcome["status"], "pending");
            assert_eq!(outcome["error"], "");
        } else {
            assert_eq!(outcome["process"], loser_process);
            assert_eq!(outcome["status"], "conflict");
            assert_eq!(outcome["error"], "range_conflict");
        }
    }

    let lifecycle_trace = std::fs::read_to_string(output.join("trace.jsonl")).unwrap();
    let lifecycle_events: Vec<serde_json::Value> = lifecycle_trace
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let disjoint_ids: BTreeSet<u64> = by_case["disjoint-direct"]["participants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["op_id"].as_u64().unwrap())
        .collect();
    assert!(lifecycle_events.iter().any(|event| {
        event["active_candidate_op_ids"]
            .as_array()
            .map(|snapshot| {
                snapshot
                    .iter()
                    .map(|op_id| op_id.as_u64().unwrap())
                    .collect::<BTreeSet<_>>()
            })
            .is_some_and(|snapshot| disjoint_ids.is_subset(&snapshot))
    }));
    let overlap_participants = overlap["participants"].as_array().unwrap();
    let winner_participant = overlap_participants
        .iter()
        .find(|entry| entry["process"] == winner_process)
        .unwrap();
    let loser_participant = overlap_participants
        .iter()
        .find(|entry| entry["process"] == loser_process)
        .unwrap();
    let winner_op_id = winner_participant["op_id"].as_u64().unwrap();
    let winner_owner = winner_participant["owner"].as_u64().unwrap();
    let loser_op_id = loser_participant["op_id"].as_u64().unwrap();
    let loser_owner = loser_participant["owner"].as_u64().unwrap();
    assert_eq!(
        lifecycle_events
            .iter()
            .filter(|event| {
                event["op_id"] == winner_op_id
                    && event["owner"] == winner_owner
                    && event["event"] == "reserve"
            })
            .count(),
        1
    );
    assert_eq!(
        lifecycle_events
            .iter()
            .filter(|event| {
                event["op_id"] == loser_op_id
                    && event["owner"] == loser_owner
                    && event["event"] == "reserve_rejected"
                    && event["result"] == "conflict"
                    && event["error"] == "range_conflict"
            })
            .count(),
        1
    );
    assert!(lifecycle_events.iter().all(|event| {
        !([winner_op_id, loser_op_id].contains(&event["op_id"].as_u64().unwrap_or(0))
            && event["event"] == "retry_status")
    }));

    let trace = std::fs::read_to_string(output.join("concurrency-trace.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = trace
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 12);
    assert_eq!(
        events
            .iter()
            .map(|event| event["seq"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        (1..=12).collect::<Vec<_>>()
    );
    for (case, phase) in [
        ("disjoint-direct", "begin_direct"),
        ("disjoint-direct", "finish_direct"),
        ("overlap-conflict", "reserve"),
    ] {
        let group: Vec<_> = events
            .iter()
            .filter(|event| event["case"] == case && event["phase"] == phase)
            .collect();
        assert_eq!(group.len(), 4, "case={case} phase={phase}");
        let started = group
            .iter()
            .find(|event| event["event"] == "pair_started")
            .unwrap();
        assert_eq!(started["scope"], "tokio_client_rpc_future");
        let started = started["seq"].as_u64().unwrap();
        let pending: Vec<_> = group
            .iter()
            .filter(|event| event["event"] == "rpc_pending")
            .collect();
        assert_eq!(pending.len(), 2);
        let completed = group
            .iter()
            .find(|event| event["event"] == "pair_completed")
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        assert!(pending.iter().all(|event| {
            let sequence = event["seq"].as_u64().unwrap();
            started < sequence && sequence < completed
        }));
        assert_eq!(
            pending
                .iter()
                .map(|event| event["owner"].as_u64().unwrap())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([10_001, 20_002])
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn production_multiclient_history_has_all_semantic_cases_and_direct_owners() {
    use serde_json::Value;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "badfs-lifecycle-multiclient-{}-{nonce}",
        std::process::id()
    ));
    let output = root.join("output");
    let result = Command::new(env!("CARGO_BIN_EXE_badfs-lifecycle-multiclient"))
        .arg("--output-dir")
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );

    let summary: Value =
        serde_json::from_slice(&std::fs::read(output.join("generator-summary.json")).unwrap())
            .unwrap();
    assert_eq!(summary["verdict"], "accepted");
    assert_eq!(summary["cases"].as_array().unwrap().len(), 7);
    assert_eq!(
        summary["direct_owners"],
        serde_json::json!([10_001, 20_002])
    );
    assert!(summary["direct_grants"].as_u64().unwrap() >= 2);
    assert_eq!(summary["direct_grants"], summary["direct_stores"]);
    assert_eq!(summary["final_audit"]["pending_operations"], 0);
    assert_eq!(summary["final_audit"]["reusable_extents"], 0);
    assert!(output.join("trace.jsonl").is_file());
    assert_concurrency_witnesses(&output, &summary);

    for case in summary["cases"].as_array().unwrap() {
        assert!(output
            .join(case["positive_history"].as_str().unwrap())
            .is_file());
        assert!(output
            .join(case["negative_history"].as_str().unwrap())
            .is_file());
    }

    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn multiclient_rejects_retired_direct_before_creating_output() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    for (index, value) in [
        OsString::from("1"),
        OsString::from("invalid"),
        OsString::from_vec(vec![0xff]),
    ]
    .into_iter()
    .enumerate()
    {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output = std::env::temp_dir().join(format!(
            "badfs-lifecycle-multiclient-retired-{}-{nonce}-{index}",
            std::process::id()
        ));
        let result = Command::new(env!("CARGO_BIN_EXE_badfs-lifecycle-multiclient"))
            .arg("--output-dir")
            .arg(&output)
            .env("BADFS_TRUSTED_DIRECT_FINAL", value)
            .output()
            .unwrap();

        assert!(!result.status.success());
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(
            stderr.contains("BADFS_TRUSTED_DIRECT_FINAL_RETIRED"),
            "stderr={stderr}"
        );
        assert!(
            !output.exists(),
            "retired configuration created output {}",
            output.display()
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn production_multiclient_direct_reads_are_mapped_read_only_without_blob() {
    use serde_json::Value;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "badfs-lifecycle-multiclient-direct-read-{}-{nonce}",
        std::process::id()
    ));
    let output = root.join("output");
    let result = Command::new(env!("CARGO_BIN_EXE_badfs-lifecycle-multiclient"))
        .arg("--output-dir")
        .arg(&output)
        .arg("--direct-read")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );

    let summary: Value =
        serde_json::from_slice(&std::fs::read(output.join("generator-summary.json")).unwrap())
            .unwrap();
    assert_eq!(
        summary["schema_version"],
        "badfs.lifecycle.multiclient-history.v2"
    );
    assert_eq!(summary["direct_read_mode"], true);
    assert_eq!(summary["direct_read_observations"], 7);
    assert_eq!(summary["direct_read_releases"], 7);
    assert_eq!(summary["path_stats"]["trusted_direct_read_ops"], 7);
    assert_eq!(summary["path_stats"]["trusted_direct_read_bytes"], 28);
    assert_eq!(summary["path_stats"]["blob_read_ops"], 0);
    assert_eq!(summary["path_stats"]["blob_read_bytes"], 0);
    assert_eq!(summary["final_audit"]["active_read_leases"], 0);
    assert_concurrency_witnesses(&output, &summary);

    let trace = std::fs::read_to_string(output.join("direct-read-trace.jsonl")).unwrap();
    let events: Vec<Value> = trace
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for event_name in [
        "acquire", "validate", "mmap", "checksum", "unmap", "release",
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event["event"] == event_name)
                .count(),
            7,
            "event={event_name}"
        );
    }
    assert!(events
        .iter()
        .filter(|event| event["event"] == "mmap")
        .all(
            |event| event["mapping_access"] == "read_only" && event["write_probe_rejected"] == true
        ));

    std::fs::remove_dir_all(root).unwrap();
}
