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
