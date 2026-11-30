use legofs_client::{LegofsClient, PosixPathStats};
use legofs_common::distributor::{ConsistentHashDistributor, Distributor};
use legofs_common::fs_ops::opcode;
use legofs_common::metadata::metadata::LinuxStatx;
use std::env;
use std::ffi::CString;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::{Duration, Instant};

const LINUX_STATX_BASIC_STATS: libc::c_long = 0x0000_07ff;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum BenchMode {
    Workload,
    Inspect,
    TwoClient,
    SyscallMatrix,
    CleanRestartControl,
    CleanRestartCohort,
}

impl BenchMode {
    fn parse(value: Option<&str>) -> Result<Self, String> {
        match value.unwrap_or("workload") {
            "workload" => Ok(Self::Workload),
            "inspect" => Ok(Self::Inspect),
            "2c1s" => Ok(Self::TwoClient),
            "syscall-matrix" => Ok(Self::SyscallMatrix),
            "clean-restart-control" => Ok(Self::CleanRestartControl),
            "clean-restart-cohort" => Ok(Self::CleanRestartCohort),
            value => Err(format!(
                "invalid LEGOFS_BENCH_MODE {value:?}; expected workload, inspect, 2c1s, syscall-matrix, clean-restart-control, or clean-restart-cohort"
            )),
        }
    }

    fn from_env() -> Result<Self, String> {
        Self::parse(legofs_common::env_compat::var("LEGOFS_BENCH_MODE").ok().as_deref())
    }
}

fn direct_ro_open_is_proven(stats: &PosixPathStats) -> bool {
    let elided = stats.direct_ro_open_commands_elided;
    elided > 0
        && stats.direct_ro_open_hits == elided
        && stats.direct_ro_layout_roots_loaded == elided
        && stats.direct_ro_epoch_acquires == elided
        && stats.direct_ro_close_commands_elided == elided
        && stats.direct_ro_epoch_releases == elided
}

fn multiserver_close_is_proven(
    authority_count: usize,
    stats: &PosixPathStats,
    close_path_commands: u64,
    snapshot_release_commands: u64,
) -> bool {
    // Fusing an OFD close with one cached snapshot currently requires a
    // single authority. Striped files close the home OFD and release each
    // participant snapshot separately; both operations need positive proof.
    authority_count > 1
        && close_path_commands > 0
        && snapshot_release_commands > 0
        && stats.direct_read_snapshot_release_rpcs == snapshot_release_commands
}

macro_rules! print_fabric_stats {
    ($prefix:expr, $server:expr, $stats:expr) => {{
        let stats = $stats;
        let server = $server
            .map(|index| format!(" server={index}"))
            .unwrap_or_default();
        println!(
            "{}{server} control_ops={} control_metadata_bytes={} staged_read_ops={} staged_read_bytes={} staged_write_ops={} staged_write_bytes={} trusted_direct_read_ops={} trusted_direct_read_bytes={} trusted_direct_write_ops={} trusted_direct_write_bytes={} blob_read_ops={} blob_read_bytes={} blob_write_ops={} blob_write_bytes={} stale_ref_rejections={} epoch_rejections={} checksum_failures={} lease_rejections={} quarantine_events={} owner_teardowns={} active_leases={} quarantined_slots={}",
            $prefix,
            stats.control_ops,
            stats.control_metadata_bytes,
            stats.staged_read_ops,
            stats.staged_read_bytes,
            stats.staged_write_ops,
            stats.staged_write_bytes,
            stats.trusted_direct_read_ops,
            stats.trusted_direct_read_bytes,
            stats.trusted_direct_write_ops,
            stats.trusted_direct_write_bytes,
            stats.blob_read_ops,
            stats.blob_read_bytes,
            stats.blob_write_ops,
            stats.blob_write_bytes,
            stats.stale_ref_rejections,
            stats.epoch_rejections,
            stats.checksum_failures,
            stats.lease_rejections,
            stats.quarantine_events,
            stats.owner_teardowns,
            stats.active_leases,
            stats.quarantined_slots,
        );
    }};
}

#[derive(Debug)]
struct Config {
    file_size: usize,
    block_size: usize,
    iterations: usize,
    path: String,
}

impl Config {
    fn from_env() -> Self {
        Self {
            file_size: parse_env("LEGOFS_BENCH_FILE_SIZE", 64 * 1024 * 1024),
            block_size: parse_env("LEGOFS_BENCH_BLOCK_SIZE", 1024 * 1024),
            iterations: parse_env("LEGOFS_BENCH_ITERATIONS", 3),
            path: legofs_common::env_compat::var("LEGOFS_BENCH_PATH").unwrap_or_else(|_| "/bench.dat".to_string()),
        }
    }
}

fn bool_env_checked(name: &str, default: bool) -> Result<bool, String> {
    match legofs_common::env_compat::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(format!("invalid {name} boolean value {value:?}")),
        },
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(format!("invalid non-Unicode {name}")),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mode = BenchMode::from_env().expect("invalid LegoFS benchmark mode");
    let config = Config::from_env();
    if mode == BenchMode::CleanRestartControl {
        for evidence in LegofsClient::prepare_clean_restart_from_env()
            .await
            .expect("failed to prepare clean restart over RECOVERY_CONTROL CXL lanes")
        {
            println!(
                "legofs_clean_restart_control {}",
                serde_json::to_string(&evidence)
                    .expect("failed to encode clean-restart control evidence")
            );
        }
        return;
    }
    let client = LegofsClient::new()
        .await
        .expect("failed to connect to LegoFS server");

    if mode == BenchMode::CleanRestartCohort {
        run_clean_restart_cohort(&client).await;
        client.shutdown().await;
        return;
    }

    if mode == BenchMode::Inspect {
        let server_stats = client
            .fabric_server_stats()
            .await
            .expect("failed to read LegoFS fabric counters");
        let audits = client
            .lifecycle_audits()
            .await
            .expect("failed to read LegoFS lifecycle audit");
        assert_eq!(
            server_stats.len(),
            audits.len(),
            "fabric and lifecycle server counts differ"
        );
        for (server, (fabric, audit)) in server_stats.into_iter().zip(audits).enumerate() {
            let summary = serde_json::json!({
                "schema_version": "legofs.lifecycle.inspection.v1",
                "server": server,
                "fabric": fabric,
                "audit": audit,
            });
            println!("legofs_lifecycle_inspection {summary}");
        }
        // Publish and consume the inspector's own clean RELEASE_OWNER before
        // returning.  The minimal single-authority serving profile deliberately
        // has no recovery controller; advanced profiles retain the existing
        // checkpoint/retirement proof below.
        client.shutdown().await;
        let single_authority_minimal = legofs_common::env_compat::var("LEGOFS_SERVING_TRANSPORT")
            .map(|value| value.trim().eq_ignore_ascii_case("cxl"))
            .unwrap_or(false)
            && legofs_common::env_compat::var("LEGOFS_SERVER_COUNT")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                == Some(1);
        if !single_authority_minimal {
            for checkpoint in LegofsClient::recovery_checkpoints_from_env()
                .await
                .expect("failed to checkpoint authorities over RECOVERY_CONTROL CXL lanes")
            {
                let summary = serde_json::to_string(&checkpoint)
                    .expect("failed to encode recovery-control checkpoint evidence");
                println!("legofs_recovery_control_checkpoint {summary}");
            }
        }
        return;
    }

    if mode == BenchMode::TwoClient {
        run_two_client_case(&client, &config).await;
        client.shutdown().await;
        return;
    }

    if mode == BenchMode::SyscallMatrix {
        let close_batching = bool_env_checked("LEGOFS_LIFECYCLE_CLOSE_BATCH", true)
            .expect("invalid lifecycle close-batch selector");
        eprintln!("LEGOFS_SYSCALL_MATRIX_PHASE state=begin phase=operations");
        run_syscall_matrix(&client).await;
        eprintln!("LEGOFS_SYSCALL_MATRIX_PHASE state=end phase=operations");
        let syscall_summary = client.syscall_disposition_summary();
        assert_eq!(
            syscall_summary.totals.forbidden_legofs_forward, 0,
            "LegoFS-owned syscall escaped toward the guest kernel: {:?}",
            syscall_summary.syscalls
        );
        assert_eq!(
            syscall_summary.totals.non_legofs_forward, 0,
            "syscall matrix unexpectedly exercised a non-LegoFS object"
        );
        eprintln!("LEGOFS_SYSCALL_MATRIX_PHASE state=begin phase=shutdown");
        client.shutdown().await;
        eprintln!("LEGOFS_SYSCALL_MATRIX_PHASE state=end phase=shutdown");
        let posix = client.posix_path_stats();
        let evidence = client
            .cxl_serving_evidence()
            .expect("failed to capture syscall-matrix CXL evidence");
        println!("LEGOFS_SYSCALL_MATRIX_EVIDENCE {}", serde_json::json!({
            "posix": posix, "cxl_serving_evidence": evidence,
        }));
        assert!(
            !evidence.is_empty(),
            "syscall matrix did not use CXL serving"
        );
        for record in &evidence {
            assert_eq!(record.filesystem_tcp_requests_after_cxl_ready, 0);
            assert_eq!(record.legacy_tarpc_calls_after_cxl_ready, 0);
            assert_eq!(record.blob_tcp_bytes_after_cxl_ready, 0);
            assert_eq!(record.transport_fallbacks_after_cxl_ready, 0);
            assert_eq!(record.unsupported_serving_calls_after_cxl_ready, 0);
        }
        assert!(
            evidence
                .iter()
                .all(|record| record.open_mode == "fused_pin"),
            "the retired split-open selector reappeared"
        );
        assert!(
            evidence
                .iter()
                .map(|record| record.fused_open_pins)
                .sum::<u64>()
                > 0,
            "fused open path pinned no existing regular file"
        );
        let fused_close_snapshot_releases = evidence
            .iter()
            .map(|record| record.fused_close_snapshot_releases)
            .sum::<u64>();
        let commands = |operation| evidence.iter().map(|record| {
            record.dispatches_by_opcode.get(&operation).copied().unwrap_or(0)
        }).sum::<u64>();
        let multiserver_close = multiserver_close_is_proven(
            evidence.len(),
            &posix,
            commands(opcode::CLOSE_PATH),
            commands(opcode::LIFECYCLE_RELEASE_READ_SNAPSHOT),
        );
        assert!(
            fused_close_snapshot_releases > 0 || posix.direct_ro_close_commands_elided > 0
                || multiserver_close,
            "neither single-authority fused/direct-RO close nor multi-authority OFD close and snapshot release was proven: {posix:?}; {evidence:?}"
        );
        let batched_close_commands = evidence
            .iter()
            .map(|record| record.batched_close_commands)
            .sum::<u64>();
        let batched_close_items = evidence
            .iter()
            .map(|record| record.batched_close_items)
            .sum::<u64>();
        if close_batching {
            if fused_close_snapshot_releases > 0 {
                assert!(
                    batched_close_commands > 0
                        && batched_close_commands <= batched_close_items
                        && batched_close_items <= fused_close_snapshot_releases,
                    "fused clean-read closes were not consumed by a bounded CXL batch"
                );
            } else {
                assert_eq!(
                    (batched_close_commands, batched_close_items),
                    (0, 0),
                    "direct-RO or explicit multi-authority closes unexpectedly emitted a fused close batch"
                );
                assert_eq!(
                    posix.direct_ro_epoch_acquires,
                    posix.direct_ro_epoch_releases
                );
            }
        } else {
            assert_eq!(
                (batched_close_commands, batched_close_items),
                (0, 0),
                "immediate-close control unexpectedly used the batch opcode"
            );
        }
        let lifecycle_close_opcode = if close_batching {
            opcode::CLOSE_LIFECYCLE_PATHS
        } else {
            opcode::CLOSE_LIFECYCLE_PATH
        };
        let read_metadata_dispatched = evidence.iter().any(|record| {
            record
                .dispatches_by_opcode
                .get(&opcode::READ_METADATA)
                .copied()
                .unwrap_or(0)
                > 0
        });
        let read_metadata_directly_proven = evidence.iter().any(|record| {
            let base_validated_attempts = record
                .direct_metadata_attempts
                .saturating_sub(record.direct_metadata_overlay_validated_hits);
            record.direct_metadata_capability
                && record.direct_metadata_attempts > 0
                && record.direct_metadata_attempts == record.direct_metadata_commands_elided
                && record.direct_metadata_fallback_commands == 0
                && record.direct_metadata_commands_elided
                    == record.direct_metadata_hits + record.direct_metadata_not_found_hits
                && record.direct_metadata_gate_loads >= base_validated_attempts.saturating_mul(2)
                && record.direct_metadata_root_loads >= base_validated_attempts.saturating_mul(2)
        });
        assert!(
            read_metadata_dispatched || read_metadata_directly_proven,
            "READ_METADATA was neither dispatched nor elided by a validated direct CXL read: {evidence:?}"
        );
        let lifecycle_open_dispatched = evidence.iter().any(|record| {
            record
                .dispatches_by_opcode
                .get(&opcode::OPEN_LIFECYCLE_PATH)
                .copied()
                .unwrap_or(0)
                > 0
        });
        assert!(
            lifecycle_open_dispatched || direct_ro_open_is_proven(&posix),
            "OPEN_LIFECYCLE_PATH was neither dispatched nor elided by a validated direct-RO open: {posix:?}"
        );
        let missing: Vec<_> = [
            opcode::CREATE_METADATA,
            opcode::REMOVE_METADATA,
            opcode::RENAME,
            // Descriptor operations are deliberately FileId/OFD-routed.  A
            // rename or final unlink must not send them back through the
            // cached path/name authority.
            opcode::TRUNCATE_BY_INODE,
            opcode::STATFS,
            // CXL directory walks use bounded snapshot pages, not the
            // retired unpaged directory response.
            opcode::READ_DIRENTS_PAGE,
            opcode::READLINK,
            opcode::CHMOD,
            opcode::CHOWN,
            opcode::CHMOD_BY_INODE,
            opcode::CHOWN_BY_INODE,
            opcode::UTIMENS,
            opcode::LINK,
            opcode::SYMLINK,
            opcode::LOCK_ACQUIRE_BY_INODE,
            opcode::LOCK_PROBE_BY_INODE,
            opcode::OPEN_PATH,
        ].into_iter().filter(|required| commands(*required) == 0).collect();
        assert!(missing.is_empty(), "required CXL opcodes were not dispatched: {missing:?}");
        let lifecycle_close_dispatched = evidence.iter().any(|record| {
            record
                .dispatches_by_opcode
                .get(&lifecycle_close_opcode)
                .copied()
                .unwrap_or(0)
                > 0
        });
        if fused_close_snapshot_releases > 0 {
            assert!(
                lifecycle_close_dispatched,
                "snapshot release was not carried by CXL opcode {lifecycle_close_opcode}"
            );
        } else {
            assert!(
                !lifecycle_close_dispatched,
                "direct-RO or explicit multi-authority close unexpectedly dispatched CXL opcode {lifecycle_close_opcode}"
            );
        }
        let calls: u64 = evidence.iter().map(|record| record.sqe_submitted).sum();
        println!(
            "LEGOFS_SYSCALL_MATRIX_CXL_PASS endpoint={} calls={} handled={} rejected={} forbidden=0",
            legofs_common::env_compat::var("LEGOFS_CLIENT_ENDPOINT_ID").unwrap_or_else(|_| "unset".into()),
            calls,
            syscall_summary.totals.handled,
            syscall_summary.totals.rejected,
        );
        return;
    }

    let base_path =
        legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
    let create_path = intercept_path(&base_path, &config.path);
    let path = CString::new(create_path).expect("benchmark path contains NUL");
    let fd = client
        .syscall(
            libc::SYS_openat as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            path.as_ptr() as libc::c_long,
            (libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC) as libc::c_long,
            0o644,
            0,
            0,
        )
        .await
        .expect("failed to create or truncate LegoFS benchmark file");
    client
        .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .expect("legofs benchmark create close failed");

    let mut write_buf = vec![0_u8; config.block_size];
    let mut read_buf = vec![0_u8; config.block_size];
    for (index, byte) in write_buf.iter_mut().enumerate() {
        *byte = (index % 251) as u8;
    }

    let mut written = 0_usize;
    let write_start = Instant::now();
    for _ in 0..config.iterations {
        let mut offset = 0;
        while offset < config.file_size {
            let len = config.block_size.min(config.file_size - offset);
            client
                .write_at(&config.path, offset, &mut write_buf[..len])
                .await
                .expect("legofs write_at failed");
            written += len;
            offset += len;
        }
    }
    let write_elapsed = write_start.elapsed();

    let mut read = 0_usize;
    let mut checksum = 0_u64;
    let read_start = Instant::now();
    for _ in 0..config.iterations {
        let mut offset = 0;
        while offset < config.file_size {
            let len = config.block_size.min(config.file_size - offset);
            let got = client
                .read_at(&config.path, offset, &mut read_buf[..len])
                .await
                .expect("legofs read_at failed") as usize;
            checksum =
                checksum.wrapping_add(read_buf[..got].iter().map(|byte| *byte as u64).sum::<u64>());
            read += got;
            offset += len;
        }
    }
    let read_elapsed = read_start.elapsed();

    println!(
        "legofs_bench file_size={} block_size={} iterations={} written_bytes={} read_bytes={} write_secs={:.6} read_secs={:.6} write_mib_s={:.3} read_mib_s={:.3} checksum={}",
        config.file_size,
        config.block_size,
        config.iterations,
        written,
        read,
        write_elapsed.as_secs_f64(),
        read_elapsed.as_secs_f64(),
        mib_per_sec(written, write_elapsed.as_secs_f64()),
        mib_per_sec(read, read_elapsed.as_secs_f64()),
        checksum
    );

    let client_stats = client.fabric_path_stats();
    let server_stats = client
        .fabric_server_stats()
        .await
        .expect("failed to read LegoFS fabric counters");
    client.shutdown().await;
    print_fabric_stats!("legofs_fabric_client_stats", None::<usize>, client_stats);
    for (server, stats) in server_stats.into_iter().enumerate() {
        print_fabric_stats!("legofs_fabric_server_stats", Some(server), stats);
    }
}

async fn checked_syscall(
    client: &LegofsClient,
    name: &str,
    num: libc::c_long,
    args: [libc::c_long; 6],
) -> libc::c_long {
    eprintln!("LEGOFS_SYSCALL_MATRIX_STEP state=begin name={name}");
    let result = client
        .syscall(num, args[0], args[1], args[2], args[3], args[4], args[5])
        .await
        .unwrap_or_else(|error| panic!("syscall matrix {name} failed: {error:?}"));
    eprintln!("LEGOFS_SYSCALL_MATRIX_STEP state=end name={name}");
    result
}

async fn rejected_syscall(
    client: &LegofsClient,
    name: &str,
    expected_errno: i32,
    num: libc::c_long,
    args: [libc::c_long; 6],
) {
    eprintln!("LEGOFS_SYSCALL_MATRIX_STEP state=begin name={name}");
    let error = client
        .syscall(num, args[0], args[1], args[2], args[3], args[4], args[5])
        .await
        .unwrap_err();
    assert_eq!(
        error.to_errno(),
        expected_errno,
        "syscall matrix {name} returned {error:?}"
    );
    eprintln!("LEGOFS_SYSCALL_MATRIX_STEP state=end name={name}");
}

async fn run_syscall_matrix(client: &LegofsClient) {
    let base_path =
        legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
    let endpoint = legofs_common::env_compat::var("LEGOFS_CLIENT_ENDPOINT_ID").unwrap_or_else(|_| "0".to_owned());
    let stem = format!("/syscall-matrix-{endpoint}");
    let file_path = format!("{stem}-file");
    let server_count = legofs_common::env_compat::var("LEGOFS_SERVERS")
        .map(|servers| {
            servers
                .split(',')
                .filter(|server| !server.trim().is_empty())
                .count()
        })
        .unwrap_or(1)
        .max(1);
    let distributor = ConsistentHashDistributor::with_default_replication(server_count);
    let file_authority = distributor.locate_data(&file_path);
    let hard_path = (0..4096)
        .map(|suffix| format!("{stem}-hard-{suffix}"))
        .find(|candidate| distributor.locate_data(candidate) == file_authority)
        .expect("failed to choose an authority-local hardlink name");
    let renamed_path = (0..4096)
        .map(|suffix| format!("{stem}-renamed-{suffix}"))
        .find(|candidate| {
            candidate != &hard_path && distributor.locate_data(candidate) == file_authority
        })
        .expect("failed to choose an authority-local rename name");
    let cross_source_path = format!("{stem}-cross-source");
    let cross_source_authority = distributor.locate_data(&cross_source_path);
    let cross_renamed_path = (0..4096)
        .map(|suffix| format!("{stem}-cross-renamed-{suffix}"))
        .find(|candidate| distributor.locate_data(candidate) != cross_source_authority);
    let cross_hard_path = cross_renamed_path.as_ref().and_then(|renamed| {
        let renamed_authority = distributor.locate_data(renamed);
        (0..4096)
            .map(|suffix| format!("{stem}-cross-hard-{suffix}"))
            .find(|candidate| distributor.locate_data(candidate) != renamed_authority)
    });
    let file = CString::new(intercept_path(&base_path, &file_path)).unwrap();
    let hard = CString::new(intercept_path(&base_path, &hard_path)).unwrap();
    let renamed = CString::new(intercept_path(&base_path, &renamed_path)).unwrap();
    let directory = CString::new(intercept_path(&base_path, &format!("{stem}-directory"))).unwrap();
    let device_node = CString::new(intercept_path(&base_path, &format!("{stem}-device"))).unwrap();
    let symlink = CString::new(intercept_path(&base_path, &format!("{stem}-symlink"))).unwrap();
    let target = CString::new(format!("syscall-matrix-{endpoint}-target")).unwrap();

    let fd = checked_syscall(
        client,
        "openat",
        libc::SYS_openat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            (libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC) as libc::c_long,
            0o600,
            0,
            0,
        ],
    )
    .await;

    let first = b"cxl-control";
    assert_eq!(
        checked_syscall(
            client,
            "pwrite64",
            libc::SYS_pwrite64 as libc::c_long,
            [
                fd,
                first.as_ptr() as libc::c_long,
                first.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        first.len()
    );
    let mut first_read = [0_u8; 11];
    assert_eq!(
        checked_syscall(
            client,
            "pread64",
            libc::SYS_pread64 as libc::c_long,
            [
                fd,
                first_read.as_mut_ptr() as libc::c_long,
                first_read.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        first_read.len()
    );
    assert_eq!(&first_read, first);

    checked_syscall(
        client,
        "lseek-start",
        libc::SYS_lseek as libc::c_long,
        [fd, 0, libc::SEEK_SET as libc::c_long, 0, 0, 0],
    )
    .await;
    let prefix = b"CX";
    assert_eq!(
        checked_syscall(
            client,
            "write",
            libc::SYS_write as libc::c_long,
            [
                fd,
                prefix.as_ptr() as libc::c_long,
                prefix.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        prefix.len()
    );
    checked_syscall(
        client,
        "lseek-start-read",
        libc::SYS_lseek as libc::c_long,
        [fd, 0, libc::SEEK_SET as libc::c_long, 0, 0, 0],
    )
    .await;
    let mut prefix_read = [0_u8; 2];
    assert_eq!(
        checked_syscall(
            client,
            "read",
            libc::SYS_read as libc::c_long,
            [
                fd,
                prefix_read.as_mut_ptr() as libc::c_long,
                prefix_read.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        prefix_read.len()
    );
    assert_eq!(&prefix_read, prefix);

    checked_syscall(
        client,
        "lseek-end",
        libc::SYS_lseek as libc::c_long,
        [fd, 0, libc::SEEK_END as libc::c_long, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "lseek-vector-write",
        libc::SYS_lseek as libc::c_long,
        [
            fd,
            first.len() as libc::c_long,
            libc::SEEK_SET as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let vector_a = b"-cxl";
    let vector_b = b"-abi";
    let write_iov = [
        libc::iovec {
            iov_base: vector_a.as_ptr() as *mut libc::c_void,
            iov_len: vector_a.len(),
        },
        libc::iovec {
            iov_base: vector_b.as_ptr() as *mut libc::c_void,
            iov_len: vector_b.len(),
        },
    ];
    assert_eq!(
        checked_syscall(
            client,
            "writev",
            libc::SYS_writev as libc::c_long,
            [
                fd,
                write_iov.as_ptr() as libc::c_long,
                write_iov.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        vector_a.len() + vector_b.len()
    );
    checked_syscall(
        client,
        "lseek-vector",
        libc::SYS_lseek as libc::c_long,
        [
            fd,
            first.len() as libc::c_long,
            libc::SEEK_SET as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut vector_read_a = [0_u8; 4];
    let mut vector_read_b = [0_u8; 4];
    let mut read_iov = [
        libc::iovec {
            iov_base: vector_read_a.as_mut_ptr() as *mut libc::c_void,
            iov_len: vector_read_a.len(),
        },
        libc::iovec {
            iov_base: vector_read_b.as_mut_ptr() as *mut libc::c_void,
            iov_len: vector_read_b.len(),
        },
    ];
    assert_eq!(
        checked_syscall(
            client,
            "readv",
            libc::SYS_readv as libc::c_long,
            [
                fd,
                read_iov.as_mut_ptr() as libc::c_long,
                read_iov.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await as usize,
        vector_read_a.len() + vector_read_b.len()
    );
    assert_eq!(&vector_read_a, vector_a);
    assert_eq!(&vector_read_b, vector_b);

    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    checked_syscall(
        client,
        "fstat",
        libc::SYS_fstat as libc::c_long,
        [
            fd,
            (&mut stat as *mut libc::stat) as libc::c_long,
            0,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "newfstatat",
        libc::SYS_newfstatat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            (&mut stat as *mut libc::stat) as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut statx: LinuxStatx = unsafe { std::mem::zeroed() };
    checked_syscall(
        client,
        "statx",
        libc::SYS_statx as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            0,
            LINUX_STATX_BASIC_STATS,
            (&mut statx as *mut LinuxStatx) as libc::c_long,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "faccessat",
        libc::SYS_faccessat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            libc::F_OK as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "ftruncate",
        libc::SYS_ftruncate as libc::c_long,
        [fd, first.len() as libc::c_long, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "fsync",
        libc::SYS_fsync as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "fdatasync",
        libc::SYS_fdatasync as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    let mut statfs: libc::statfs = unsafe { std::mem::zeroed() };
    checked_syscall(
        client,
        "fstatfs",
        libc::SYS_fstatfs as libc::c_long,
        [
            fd,
            (&mut statfs as *mut libc::statfs) as libc::c_long,
            0,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "statfs",
        libc::SYS_statfs as libc::c_long,
        [
            file.as_ptr() as libc::c_long,
            (&mut statfs as *mut libc::statfs) as libc::c_long,
            0,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "syncfs",
        libc::SYS_syncfs as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "sync",
        libc::SYS_sync as libc::c_long,
        [0, 0, 0, 0, 0, 0],
    )
    .await;

    let duplicate = checked_syscall(
        client,
        "dup",
        libc::SYS_dup as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "close-dup",
        libc::SYS_close as libc::c_long,
        [duplicate, 0, 0, 0, 0, 0],
    )
    .await;
    let duplicate_target = 900_000;
    assert_eq!(
        checked_syscall(
            client,
            "dup3",
            libc::SYS_dup3 as libc::c_long,
            [fd, duplicate_target, 0, 0, 0, 0],
        )
        .await,
        duplicate_target
    );
    checked_syscall(
        client,
        "close-dup3",
        libc::SYS_close as libc::c_long,
        [duplicate_target, 0, 0, 0, 0, 0],
    )
    .await;

    rejected_syscall(
        client,
        "ioctl",
        libc::ENOTTY,
        libc::SYS_ioctl as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    for (name, number, args) in [
        (
            "fallocate",
            libc::SYS_fallocate as libc::c_long,
            [fd, 0, 0, 1, 0, 0],
        ),
        (
            "fadvise64",
            libc::SYS_fadvise64 as libc::c_long,
            [fd, 0, 1, libc::POSIX_FADV_NORMAL as libc::c_long, 0, 0],
        ),
        (
            "readahead",
            libc::SYS_readahead as libc::c_long,
            [fd, 0, 1, 0, 0, 0],
        ),
        (
            "sendfile",
            libc::SYS_sendfile as libc::c_long,
            [fd, fd, 0, 1, 0, 0],
        ),
        (
            "splice",
            libc::SYS_splice as libc::c_long,
            [fd, 0, fd, 0, 1, 0],
        ),
        ("tee", libc::SYS_tee as libc::c_long, [fd, fd, 1, 0, 0, 0]),
        (
            "copy_file_range",
            libc::SYS_copy_file_range as libc::c_long,
            [fd, 0, fd, 0, 1, 0],
        ),
        (
            "mmap",
            libc::SYS_mmap as libc::c_long,
            [
                0,
                4096,
                libc::PROT_READ as libc::c_long,
                libc::MAP_PRIVATE as libc::c_long,
                fd,
                0,
            ],
        ),
    ] {
        rejected_syscall(client, name, libc::ENOTSUP, number, args).await;
    }
    rejected_syscall(
        client,
        "mknodat",
        libc::ENOTSUP,
        libc::SYS_mknodat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            device_node.as_ptr() as libc::c_long,
            0o600,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "fchmod",
        libc::SYS_fchmod as libc::c_long,
        [fd, 0o640, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "fchown",
        libc::SYS_fchown as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "fcntl-getfl",
        libc::SYS_fcntl as libc::c_long,
        [fd, libc::F_GETFL as libc::c_long, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "flock-exclusive",
        libc::SYS_flock as libc::c_long,
        [
            fd,
            (libc::LOCK_EX | libc::LOCK_NB) as libc::c_long,
            0,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut probe: libc::flock = unsafe { std::mem::zeroed() };
    probe.l_type = libc::F_WRLCK as libc::c_short;
    probe.l_whence = libc::SEEK_SET as libc::c_short;
    probe.l_start = 0;
    probe.l_len = 1;
    checked_syscall(
        client,
        "fcntl-getlk",
        libc::SYS_fcntl as libc::c_long,
        [
            fd,
            libc::F_GETLK as libc::c_long,
            (&mut probe as *mut libc::flock) as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "flock-unlock",
        libc::SYS_flock as libc::c_long,
        [fd, libc::LOCK_UN as libc::c_long, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "close",
        libc::SYS_close as libc::c_long,
        [fd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "fchmodat",
        libc::SYS_fchmodat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            0o640,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "fchownat",
        libc::SYS_fchownat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            0,
            0,
            0,
            0,
        ],
    )
    .await;
    // Exercise the existing-file read-only open contract separately from the
    // create path. In fused mode this one syscall must acquire both the OFD
    // pin and the optional immutable read snapshot before returning.
    let reopened = checked_syscall(
        client,
        "openat-existing-read-only",
        libc::SYS_openat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            libc::O_RDONLY as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut reopened_byte = [0_u8; 1];
    assert_eq!(
        checked_syscall(
            client,
            "pread64-existing-read-only",
            libc::SYS_pread64 as libc::c_long,
            [
                reopened,
                reopened_byte.as_mut_ptr() as libc::c_long,
                1,
                0,
                0,
                0,
            ],
        )
        .await,
        1
    );
    checked_syscall(
        client,
        "close-existing-read-only",
        libc::SYS_close as libc::c_long,
        [reopened, 0, 0, 0, 0, 0],
    )
    .await;
    let times = [
        libc::timespec {
            tv_sec: 17,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: 19,
            tv_nsec: 0,
        },
    ];
    checked_syscall(
        client,
        "utimensat",
        libc::SYS_utimensat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            times.as_ptr() as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "renameat2",
        libc::SYS_renameat2 as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            file.as_ptr() as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            renamed.as_ptr() as libc::c_long,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "linkat",
        libc::SYS_linkat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            renamed.as_ptr() as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            hard.as_ptr() as libc::c_long,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "symlinkat",
        libc::SYS_symlinkat as libc::c_long,
        [
            target.as_ptr() as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            symlink.as_ptr() as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut observed = [0_u8; 128];
    let read = checked_syscall(
        client,
        "readlinkat",
        libc::SYS_readlinkat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            symlink.as_ptr() as libc::c_long,
            observed.as_mut_ptr() as libc::c_long,
            observed.len() as libc::c_long,
            0,
            0,
        ],
    )
    .await;
    assert_eq!(&observed[..read as usize], target.as_bytes());

    checked_syscall(
        client,
        "mkdirat",
        libc::SYS_mkdirat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            directory.as_ptr() as libc::c_long,
            0o755,
            0,
            0,
            0,
        ],
    )
    .await;
    let dirfd = checked_syscall(
        client,
        "openat-directory",
        libc::SYS_openat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            directory.as_ptr() as libc::c_long,
            (libc::O_RDONLY | libc::O_DIRECTORY) as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    let mut dirents = [0_u8; 512];
    checked_syscall(
        client,
        "getdents64",
        libc::SYS_getdents64 as libc::c_long,
        [
            dirfd,
            dirents.as_mut_ptr() as libc::c_long,
            dirents.len() as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;
    checked_syscall(
        client,
        "close-directory",
        libc::SYS_close as libc::c_long,
        [dirfd, 0, 0, 0, 0, 0],
    )
    .await;
    checked_syscall(
        client,
        "unlinkat-directory",
        libc::SYS_unlinkat as libc::c_long,
        [
            libc::AT_FDCWD as libc::c_long,
            directory.as_ptr() as libc::c_long,
            libc::AT_REMOVEDIR as libc::c_long,
            0,
            0,
            0,
        ],
    )
    .await;

    for (name, path) in [
        ("symlink", &symlink),
        ("hardlink", &hard),
        ("file", &renamed),
    ] {
        checked_syscall(
            client,
            &format!("unlink-{name}"),
            libc::SYS_unlinkat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                path.as_ptr() as libc::c_long,
                0,
                0,
                0,
                0,
            ],
        )
        .await;
    }
    if let (Some(cross_renamed_path), Some(cross_hard_path)) = (cross_renamed_path, cross_hard_path)
    {
        let cross_source = CString::new(intercept_path(&base_path, &cross_source_path)).unwrap();
        let cross_renamed = CString::new(intercept_path(&base_path, &cross_renamed_path)).unwrap();
        let cross_hard = CString::new(intercept_path(&base_path, &cross_hard_path)).unwrap();
        let cross_fd = checked_syscall(
            client,
            "cross-openat",
            libc::SYS_openat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_source.as_ptr() as libc::c_long,
                (libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC) as libc::c_long,
                0o600,
                0,
                0,
            ],
        )
        .await;
        let payload = b"cross-authority-cxl";
        assert_eq!(
            checked_syscall(
                client,
                "cross-write",
                libc::SYS_write as libc::c_long,
                [
                    cross_fd,
                    payload.as_ptr() as libc::c_long,
                    payload.len() as libc::c_long,
                    0,
                    0,
                    0,
                ],
            )
            .await,
            payload.len() as libc::c_long
        );
        checked_syscall(
            client,
            "cross-close",
            libc::SYS_close as libc::c_long,
            [cross_fd, 0, 0, 0, 0, 0],
        )
        .await;
        checked_syscall(
            client,
            "cross-renameat2",
            libc::SYS_renameat2 as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_source.as_ptr() as libc::c_long,
                libc::AT_FDCWD as libc::c_long,
                cross_renamed.as_ptr() as libc::c_long,
                0,
                0,
            ],
        )
        .await;
        checked_syscall(
            client,
            "cross-linkat",
            libc::SYS_linkat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_renamed.as_ptr() as libc::c_long,
                libc::AT_FDCWD as libc::c_long,
                cross_hard.as_ptr() as libc::c_long,
                0,
                0,
            ],
        )
        .await;
        let mut linked_stat: libc::stat = unsafe { std::mem::zeroed() };
        checked_syscall(
            client,
            "cross-linked-stat",
            libc::SYS_newfstatat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_renamed.as_ptr() as libc::c_long,
                (&mut linked_stat as *mut libc::stat) as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(linked_stat.st_nlink, 2, "cross-authority nlink after link");
        let read_fd = checked_syscall(
            client,
            "cross-read-openat",
            libc::SYS_openat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_hard.as_ptr() as libc::c_long,
                libc::O_RDWR as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        let mut observed = [0_u8; 64];
        let bytes = checked_syscall(
            client,
            "cross-read",
            libc::SYS_read as libc::c_long,
            [
                read_fd,
                observed.as_mut_ptr() as libc::c_long,
                observed.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(&observed[..bytes as usize], payload);
        checked_syscall(
            client,
            "cross-unlink-hard",
            libc::SYS_unlinkat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_hard.as_ptr() as libc::c_long,
                0,
                0,
                0,
                0,
            ],
        )
        .await;
        let mut remaining_stat: libc::stat = unsafe { std::mem::zeroed() };
        checked_syscall(
            client,
            "cross-remaining-stat",
            libc::SYS_newfstatat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_renamed.as_ptr() as libc::c_long,
                (&mut remaining_stat as *mut libc::stat) as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(
            remaining_stat.st_nlink, 1,
            "cross-authority nlink after first unlink"
        );
        let read_alias = checked_syscall(
            client,
            "cross-open-dup",
            libc::SYS_dup as libc::c_long,
            [read_fd, 0, 0, 0, 0, 0],
        )
        .await;
        checked_syscall(
            client,
            "cross-unlink-final",
            libc::SYS_unlinkat as libc::c_long,
            [
                libc::AT_FDCWD as libc::c_long,
                cross_renamed.as_ptr() as libc::c_long,
                0,
                0,
                0,
                0,
            ],
        )
        .await;
        let empty = CString::new("").unwrap();
        let mut unlinked_stat: libc::stat = unsafe { std::mem::zeroed() };
        checked_syscall(
            client,
            "cross-open-unlinked-fstat",
            libc::SYS_newfstatat as libc::c_long,
            [
                read_alias,
                empty.as_ptr() as libc::c_long,
                (&mut unlinked_stat as *mut libc::stat) as libc::c_long,
                libc::AT_EMPTY_PATH as libc::c_long,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(unlinked_stat.st_nlink, 0, "open-unlinked nlink");
        assert_eq!(unlinked_stat.st_ino, remaining_stat.st_ino, "stable FileId");
        assert_eq!(unlinked_stat.st_size, payload.len() as i64, "stable EOF");
        checked_syscall(
            client,
            "cross-open-unlinked-fchmod",
            libc::SYS_fchmod as libc::c_long,
            [read_alias, 0o640, 0, 0, 0, 0],
        )
        .await;
        checked_syscall(
            client,
            "cross-open-unlinked-fchown",
            libc::SYS_fchown as libc::c_long,
            [read_alias, 0, 0, 0, 0, 0],
        )
        .await;
        let mut open_record_lock: libc::flock = unsafe { std::mem::zeroed() };
        open_record_lock.l_type = libc::F_WRLCK as libc::c_short;
        open_record_lock.l_whence = libc::SEEK_SET as libc::c_short;
        open_record_lock.l_start = 0;
        open_record_lock.l_len = 8;
        checked_syscall(
            client,
            "cross-open-unlinked-fcntl-lock",
            libc::SYS_fcntl as libc::c_long,
            [
                read_alias,
                libc::F_SETLK as libc::c_long,
                (&mut open_record_lock as *mut libc::flock) as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        open_record_lock.l_type = libc::F_UNLCK as libc::c_short;
        checked_syscall(
            client,
            "cross-open-unlinked-fcntl-unlock",
            libc::SYS_fcntl as libc::c_long,
            [
                read_alias,
                libc::F_SETLK as libc::c_long,
                (&mut open_record_lock as *mut libc::flock) as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        checked_syscall(
            client,
            "cross-open-unlinked-flock",
            libc::SYS_flock as libc::c_long,
            [
                read_alias,
                (libc::LOCK_EX | libc::LOCK_NB) as libc::c_long,
                0,
                0,
                0,
                0,
            ],
        )
        .await;
        checked_syscall(
            client,
            "cross-open-unlinked-flock-release",
            libc::SYS_flock as libc::c_long,
            [read_alias, libc::LOCK_UN as libc::c_long, 0, 0, 0, 0],
        )
        .await;
        checked_syscall(
            client,
            "cross-open-unlinked-ftruncate",
            libc::SYS_ftruncate as libc::c_long,
            [read_alias, 8, 0, 0, 0, 0],
        )
        .await;
        let mut changed_stat: libc::stat = unsafe { std::mem::zeroed() };
        checked_syscall(
            client,
            "cross-open-unlinked-changed-fstat",
            libc::SYS_newfstatat as libc::c_long,
            [
                read_alias,
                empty.as_ptr() as libc::c_long,
                (&mut changed_stat as *mut libc::stat) as libc::c_long,
                libc::AT_EMPTY_PATH as libc::c_long,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(changed_stat.st_nlink, 0, "changed open-unlinked nlink");
        assert_eq!(changed_stat.st_ino, remaining_stat.st_ino, "changed FileId");
        assert_eq!(changed_stat.st_size, 8, "fd truncate size");
        assert_eq!(changed_stat.st_mode & 0o7777, 0o640, "fd chmod mode");
        checked_syscall(
            client,
            "cross-read-original-close",
            libc::SYS_close as libc::c_long,
            [read_fd, 0, 0, 0, 0, 0],
        )
        .await;
        checked_syscall(
            client,
            "cross-open-unlinked-seek",
            libc::SYS_lseek as libc::c_long,
            [read_alias, 0, libc::SEEK_SET as libc::c_long, 0, 0, 0],
        )
        .await;
        observed.fill(0);
        let bytes = checked_syscall(
            client,
            "cross-open-unlinked-read",
            libc::SYS_read as libc::c_long,
            [
                read_alias,
                observed.as_mut_ptr() as libc::c_long,
                observed.len() as libc::c_long,
                0,
                0,
                0,
            ],
        )
        .await;
        assert_eq!(bytes, 8, "fd truncate read length");
        assert_eq!(&observed[..bytes as usize], &payload[..8]);
        checked_syscall(
            client,
            "cross-read-close",
            libc::SYS_close as libc::c_long,
            [read_alias, 0, 0, 0, 0, 0],
        )
        .await;
        println!(
            "LEGOFS_CROSS_AUTHORITY_SYSCALL_PASS endpoint={endpoint} source={} destination={}",
            cross_source_authority,
            distributor.locate_data(&cross_renamed_path),
        );
    }
    println!("LEGOFS_SYSCALL_MATRIX_PASS endpoint={endpoint}");
}

const TWO_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
const CRASH_EXIT_CODE: i32 = 86;

async fn create_file(client: &LegofsClient, base_path: &str, server_path: &str) {
    let path = CString::new(intercept_path(base_path, server_path)).unwrap();
    let fd = client
        .syscall(
            libc::SYS_openat as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            path.as_ptr() as libc::c_long,
            (libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC) as libc::c_long,
            0o644,
            0,
            0,
        )
        .await
        .unwrap_or_else(|error| panic!("create {server_path} failed: {error:?}"));
    client
        .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .unwrap_or_else(|error| panic!("close {server_path} failed: {error:?}"));
}

async fn sync_file(client: &LegofsClient, base_path: &str, server_path: &str) {
    let path = CString::new(intercept_path(base_path, server_path)).unwrap();
    let fd = client
        .syscall(
            libc::SYS_openat as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            path.as_ptr() as libc::c_long,
            libc::O_RDWR as libc::c_long,
            0,
            0,
            0,
        )
        .await
        .unwrap_or_else(|error| panic!("open-for-sync {server_path} failed: {error:?}"));
    client
        .syscall(libc::SYS_fsync as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .unwrap_or_else(|error| panic!("fsync {server_path} failed: {error:?}"));
    client
        .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .unwrap_or_else(|error| panic!("sync close {server_path} failed: {error:?}"));
}

async fn write_exact(client: &LegofsClient, path: &str, offset: usize, bytes: &mut [u8]) {
    let written = client
        .write_at(path, offset, bytes)
        .await
        .unwrap_or_else(|error| panic!("write {path}@{offset} failed: {error:?}"));
    assert_eq!(written as usize, bytes.len(), "short write for {path}");
}

async fn read_exact(client: &LegofsClient, path: &str, offset: usize, expected: &[u8]) {
    let mut observed = vec![0_u8; expected.len()];
    let read = client
        .read_at(path, offset, &mut observed)
        .await
        .unwrap_or_else(|error| panic!("read {path}@{offset} failed: {error:?}"));
    assert_eq!(read as usize, expected.len(), "short read for {path}");
    assert_eq!(
        observed, expected,
        "exact data mismatch for {path}@{offset}"
    );
}

fn pattern(length: usize, client_id: usize, salt: usize) -> Vec<u8> {
    (0..length)
        .map(|index| ((index + salt + client_id * 97) % 251) as u8)
        .collect()
}

const CLEAN_RESTART_PATH: &str = "/clean-restart-cohort.bin";
const CLEAN_RESTART_BYTES: usize = 64 * 1024;

async fn clean_restart_open(client: &LegofsClient, flags: i32) -> libc::c_long {
    let base_path =
        legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
    let path = CString::new(intercept_path(&base_path, CLEAN_RESTART_PATH)).unwrap();
    client
        .syscall(
            libc::SYS_openat as libc::c_long,
            libc::AT_FDCWD as libc::c_long,
            path.as_ptr() as libc::c_long,
            flags as libc::c_long,
            0o644,
            0,
            0,
        )
        .await
        .unwrap_or_else(|error| panic!("clean-restart open failed: {error:?}"))
}

async fn clean_restart_read_and_verify(client: &LegofsClient) {
    let fd = clean_restart_open(client, libc::O_RDONLY).await;
    let expected = pattern(CLEAN_RESTART_BYTES, 0, 109);
    let mut observed = vec![0_u8; expected.len()];
    let bytes = client
        .syscall(
            libc::SYS_read as libc::c_long,
            fd,
            observed.as_mut_ptr() as libc::c_long,
            observed.len() as libc::c_long,
            0,
            0,
            0,
        )
        .await
        .expect("clean-restart read failed");
    assert_eq!(bytes as usize, expected.len(), "clean-restart short read");
    assert_eq!(observed, expected, "clean-restart payload mismatch");
    client
        .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .expect("clean-restart close failed");
}

async fn run_clean_restart_cohort(client: &LegofsClient) {
    let action = legofs_common::env_compat::var("LEGOFS_CLEAN_RESTART_COHORT_ACTION")
        .expect("LEGOFS_CLEAN_RESTART_COHORT_ACTION is required");
    match action.as_str() {
        "produce" => {
            let fd = clean_restart_open(client, libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC).await;
            let payload = pattern(CLEAN_RESTART_BYTES, 0, 109);
            let bytes = client
                .syscall(
                    libc::SYS_write as libc::c_long,
                    fd,
                    payload.as_ptr() as libc::c_long,
                    payload.len() as libc::c_long,
                    0,
                    0,
                    0,
                )
                .await
                .expect("clean-restart write failed");
            assert_eq!(bytes as usize, payload.len(), "clean-restart short write");
            client
                .syscall(libc::SYS_fsync as libc::c_long, fd, 0, 0, 0, 0, 0)
                .await
                .expect("clean-restart fsync failed");
            client
                .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
                .await
                .expect("clean-restart producer close failed");
        }
        "observe" | "recover" => clean_restart_read_and_verify(client).await,
        "hold" => {
            let hold_ms = legofs_common::env_compat::var("LEGOFS_CLEAN_RESTART_HOLD_MS")
                .ok()
                .map(|value| value.parse::<u64>().expect("invalid hold duration"))
                .unwrap_or(30_000);
            assert!(
                (1..=120_000).contains(&hold_ms),
                "hold duration is out of range"
            );
            println!("legofs_clean_restart_hold_ready hold_ms={hold_ms}");
            tokio::time::sleep(Duration::from_millis(hold_ms)).await;
        }
        "delete" => {
            clean_restart_read_and_verify(client).await;
            let base_path =
                legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
            let path = CString::new(intercept_path(&base_path, CLEAN_RESTART_PATH)).unwrap();
            client
                .syscall(
                    libc::SYS_unlinkat as libc::c_long,
                    libc::AT_FDCWD as libc::c_long,
                    path.as_ptr() as libc::c_long,
                    0,
                    0,
                    0,
                    0,
                )
                .await
                .expect("clean-restart unlink failed");
        }
        value => panic!("unsupported clean-restart cohort action {value:?}"),
    }
    println!(
        "LEGOFS_CLEAN_RESTART_COHORT_PASS action={} bytes={} path={}",
        action, CLEAN_RESTART_BYTES, CLEAN_RESTART_PATH
    );
}

fn barrier(client_id: usize, name: &str) {
    let address = legofs_common::env_compat::var("LEGOFS_BENCH_BARRIER_ADDR")
        .expect("LEGOFS_BENCH_BARRIER_ADDR is required in 2c1s mode");
    let mut stream = TcpStream::connect(&address)
        .unwrap_or_else(|error| panic!("connect barrier {name} at {address} failed: {error}"));
    stream.set_read_timeout(Some(TWO_CLIENT_TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TWO_CLIENT_TIMEOUT)).unwrap();
    writeln!(stream, "{name} {client_id}")
        .unwrap_or_else(|error| panic!("publish barrier {name} failed: {error}"));
    stream.shutdown(Shutdown::Write).unwrap();
    let mut response = [0_u8; 3];
    stream
        .read_exact(&mut response)
        .unwrap_or_else(|error| panic!("wait barrier {name} failed: {error}"));
    assert_eq!(&response, b"GO\n", "invalid barrier response for {name}");
}

async fn run_two_client_case(client: &LegofsClient, config: &Config) {
    let client_id = parse_env("LEGOFS_BENCH_CLIENT_ID", usize::MAX);
    assert!(client_id < 2, "LEGOFS_BENCH_CLIENT_ID must be 0 or 1");
    let case = legofs_common::env_compat::var("LEGOFS_BENCH_CASE").expect("LEGOFS_BENCH_CASE is required");
    let base_path =
        legofs_common::env_compat::var("LEGOFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
    assert!(config.file_size >= 4096 && config.file_size % 2 == 0);

    match case.as_str() {
        "disjoint-write" => {
            let file = "/2c1s-disjoint.dat";
            if client_id == 0 {
                create_file(client, &base_path, file).await;
            }
            barrier(client_id, "disjoint-created");
            let half = config.file_size / 2;
            let mut own = pattern(half, client_id, 11);
            write_exact(client, file, client_id * half, &mut own).await;
            barrier(client_id, "disjoint-written");
            read_exact(client, file, 0, &pattern(half, 0, 11)).await;
            read_exact(client, file, half, &pattern(half, 1, 11)).await;
        }
        "same-range" => {
            let file = "/2c1s-same-range.dat";
            if client_id == 0 {
                create_file(client, &base_path, file).await;
            }
            barrier(client_id, "same-created");
            let mut own = pattern(config.file_size, client_id, 23);
            write_exact(client, file, 0, &mut own).await;
            barrier(client_id, "same-written");
            let mut observed = vec![0_u8; config.file_size];
            let read = client.read_at(file, 0, &mut observed).await.unwrap();
            assert_eq!(read as usize, observed.len());
            let first = pattern(config.file_size, 0, 23);
            let second = pattern(config.file_size, 1, 23);
            assert!(
                observed == first || observed == second,
                "same-range write produced a torn mixed result"
            );
        }
        "writer-reader-handoff" => {
            let file = "/2c1s-handoff.dat";
            let expected = pattern(config.file_size, 0, 37);
            if client_id == 0 {
                create_file(client, &base_path, file).await;
                let mut payload = expected.clone();
                write_exact(client, file, 0, &mut payload).await;
                sync_file(client, &base_path, file).await;
                barrier(client_id, "handoff-committed");
                barrier(client_id, "handoff-observed");
            } else {
                barrier(client_id, "handoff-committed");
                read_exact(client, file, 0, &expected).await;
                barrier(client_id, "handoff-observed");
            }
        }
        "shared-read" => {
            let file = "/2c1s-shared-read.dat";
            let expected = pattern(config.file_size, 0, 51);
            if client_id == 0 {
                create_file(client, &base_path, file).await;
                let mut payload = expected.clone();
                write_exact(client, file, 0, &mut payload).await;
                sync_file(client, &base_path, file).await;
            }
            barrier(client_id, "shared-read-ready");
            read_exact(client, file, 0, &expected).await;
            barrier(client_id, "shared-read-done");
        }
        "client-crash" => {
            let file = "/2c1s-crash.dat";
            if client_id == 0 {
                create_file(client, &base_path, file).await;
                let mut payload = pattern(config.file_size, 0, 71);
                write_exact(client, file, 0, &mut payload).await;
                sync_file(client, &base_path, file).await;
                barrier(client_id, "crash-armed");
                println!("LEGOFS_2C1S_CRASH_ARMED client=0");
                std::io::stdout().flush().unwrap();
                unsafe { libc::_exit(CRASH_EXIT_CODE) }
            }
            barrier(client_id, "crash-armed");
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut recovered = pattern(config.file_size, 1, 83);
            write_exact(client, file, 0, &mut recovered).await;
            sync_file(client, &base_path, file).await;
            read_exact(client, file, 0, &recovered).await;
        }
        value => panic!("unsupported LEGOFS_BENCH_CASE {value:?}"),
    }

    let summary = serde_json::json!({
        "schema_version": "legofs.2c1s.case.v1",
        "case": case,
        "client": client_id,
        "status": "passed",
        "bytes": config.file_size,
        "validation": "exact-byte-comparison",
    });
    println!("legofs_2c1s_result {summary}");
}

fn parse_env(name: &str, default: usize) -> usize {
    legofs_common::env_compat::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn intercept_path(base_path: &str, server_path: &str) -> String {
    format!(
        "{}/{}",
        base_path.trim_end_matches('/'),
        server_path.trim_start_matches('/')
    )
}

fn mib_per_sec(bytes: usize, secs: f64) -> f64 {
    if secs == 0.0 {
        return 0.0;
    }
    bytes as f64 / (1024.0 * 1024.0) / secs
}

#[cfg(test)]
mod tests {
    use super::{direct_ro_open_is_proven, intercept_path, multiserver_close_is_proven, BenchMode};
    use legofs_client::PosixPathStats;

    #[test]
    fn benchmark_mode_uses_semantic_values_and_rejects_unknown_input() {
        assert_eq!(BenchMode::parse(None), Ok(BenchMode::Workload));
        assert_eq!(BenchMode::parse(Some("workload")), Ok(BenchMode::Workload));
        assert_eq!(BenchMode::parse(Some("inspect")), Ok(BenchMode::Inspect));
        assert_eq!(BenchMode::parse(Some("2c1s")), Ok(BenchMode::TwoClient));
        assert_eq!(
            BenchMode::parse(Some("clean-restart-control")),
            Ok(BenchMode::CleanRestartControl)
        );
        assert_eq!(
            BenchMode::parse(Some("clean-restart-cohort")),
            Ok(BenchMode::CleanRestartCohort)
        );
        assert!(BenchMode::parse(Some("other")).is_err());
    }

    #[test]
    fn benchmark_create_uses_intercept_path_while_direct_io_uses_server_path() {
        assert_eq!(intercept_path("/legofs", "/bench.dat"), "/legofs/bench.dat");
        assert_eq!(intercept_path("/legofs/", "/bench.dat"), "/legofs/bench.dat");
    }

    #[test]
    fn direct_ro_open_proof_requires_a_closed_validated_epoch() {
        let mut stats = PosixPathStats {
            direct_ro_open_hits: 1,
            direct_ro_layout_roots_loaded: 1,
            direct_ro_open_commands_elided: 1,
            direct_ro_close_commands_elided: 1,
            direct_ro_epoch_acquires: 1,
            direct_ro_epoch_releases: 1,
            ..PosixPathStats::default()
        };
        assert!(direct_ro_open_is_proven(&stats));

        stats.direct_ro_epoch_releases = 0;
        assert!(!direct_ro_open_is_proven(&stats));
        stats.direct_ro_epoch_releases = 1;
        stats.direct_ro_layout_roots_loaded = 0;
        assert!(!direct_ro_open_is_proven(&stats));
    }

    #[test]
    fn multiserver_close_proof_requires_both_commands_and_matching_release_accounting() {
        let stats = PosixPathStats {
            direct_read_snapshot_release_rpcs: 4,
            ..PosixPathStats::default()
        };
        assert!(multiserver_close_is_proven(4, &stats, 1, 4));
        assert!(multiserver_close_is_proven(2, &stats, 2, 4));
        assert!(!multiserver_close_is_proven(1, &stats, 1, 4));
        assert!(!multiserver_close_is_proven(0, &stats, 1, 4));
        assert!(!multiserver_close_is_proven(4, &stats, 0, 4));
        assert!(!multiserver_close_is_proven(4, &stats, 1, 0));
        assert!(!multiserver_close_is_proven(4, &stats, 1, 3));
        assert!(!multiserver_close_is_proven(4, &PosixPathStats::default(), 1, 4));
    }
}
