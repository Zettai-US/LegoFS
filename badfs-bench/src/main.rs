use badfs_client::BadfsClient;
use std::env;
use std::ffi::CString;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum BenchMode {
    Workload,
    Inspect,
    TwoClient,
}

impl BenchMode {
    fn parse(value: Option<&str>) -> Result<Self, String> {
        match value.unwrap_or("workload") {
            "workload" => Ok(Self::Workload),
            "inspect" => Ok(Self::Inspect),
            "2c1s" => Ok(Self::TwoClient),
            value => Err(format!(
                "invalid BADFS_BENCH_MODE {value:?}; expected workload, inspect, or 2c1s"
            )),
        }
    }

    fn from_env() -> Result<Self, String> {
        Self::parse(env::var("BADFS_BENCH_MODE").ok().as_deref())
    }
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
            file_size: parse_env("BADFS_BENCH_FILE_SIZE", 64 * 1024 * 1024),
            block_size: parse_env("BADFS_BENCH_BLOCK_SIZE", 1024 * 1024),
            iterations: parse_env("BADFS_BENCH_ITERATIONS", 3),
            path: env::var("BADFS_BENCH_PATH").unwrap_or_else(|_| "/bench.dat".to_string()),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mode = BenchMode::from_env().expect("invalid BadFS benchmark mode");
    let config = Config::from_env();
    let client = BadfsClient::new()
        .await
        .expect("failed to connect to BadFS server");

    if mode == BenchMode::Inspect {
        let server_stats = client
            .fabric_server_stats()
            .await
            .expect("failed to read BadFS fabric counters");
        let audits = client
            .lifecycle_audits()
            .await
            .expect("failed to read BadFS lifecycle audit");
        assert_eq!(
            server_stats.len(),
            audits.len(),
            "fabric and lifecycle server counts differ"
        );
        for (server, (fabric, audit)) in server_stats.into_iter().zip(audits).enumerate() {
            let summary = serde_json::json!({
                "schema_version": "badfs.lifecycle.inspection.v1",
                "server": server,
                "fabric": fabric,
                "audit": audit,
            });
            println!("badfs_lifecycle_inspection {summary}");
        }
        client.shutdown().await;
        return;
    }

    if mode == BenchMode::TwoClient {
        run_two_client_case(&client, &config).await;
        client.shutdown().await;
        return;
    }

    let base_path =
        env::var("BADFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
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
        .expect("failed to create or truncate BadFS benchmark file");
    client
        .syscall(libc::SYS_close as libc::c_long, fd, 0, 0, 0, 0, 0)
        .await
        .expect("badfs benchmark create close failed");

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
                .expect("badfs write_at failed");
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
                .expect("badfs read_at failed") as usize;
            checksum =
                checksum.wrapping_add(read_buf[..got].iter().map(|byte| *byte as u64).sum::<u64>());
            read += got;
            offset += len;
        }
    }
    let read_elapsed = read_start.elapsed();

    println!(
        "badfs_bench file_size={} block_size={} iterations={} written_bytes={} read_bytes={} write_secs={:.6} read_secs={:.6} write_mib_s={:.3} read_mib_s={:.3} checksum={}",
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
        .expect("failed to read BadFS fabric counters");
    client.shutdown().await;
    print_fabric_stats!("badfs_fabric_client_stats", None::<usize>, client_stats);
    for (server, stats) in server_stats.into_iter().enumerate() {
        print_fabric_stats!("badfs_fabric_server_stats", Some(server), stats);
    }
}

const TWO_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
const CRASH_EXIT_CODE: i32 = 86;

async fn create_file(client: &BadfsClient, base_path: &str, server_path: &str) {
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

async fn sync_file(client: &BadfsClient, base_path: &str, server_path: &str) {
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

async fn write_exact(client: &BadfsClient, path: &str, offset: usize, bytes: &mut [u8]) {
    let written = client
        .write_at(path, offset, bytes)
        .await
        .unwrap_or_else(|error| panic!("write {path}@{offset} failed: {error:?}"));
    assert_eq!(written as usize, bytes.len(), "short write for {path}");
}

async fn read_exact(client: &BadfsClient, path: &str, offset: usize, expected: &[u8]) {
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

fn barrier(client_id: usize, name: &str) {
    let address = env::var("BADFS_BENCH_BARRIER_ADDR")
        .expect("BADFS_BENCH_BARRIER_ADDR is required in 2c1s mode");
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

async fn run_two_client_case(client: &BadfsClient, config: &Config) {
    let client_id = parse_env("BADFS_BENCH_CLIENT_ID", usize::MAX);
    assert!(client_id < 2, "BADFS_BENCH_CLIENT_ID must be 0 or 1");
    let case = env::var("BADFS_BENCH_CASE").expect("BADFS_BENCH_CASE is required");
    let base_path =
        env::var("BADFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_owned());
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
                println!("BADFS_2C1S_CRASH_ARMED client=0");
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
        value => panic!("unsupported BADFS_BENCH_CASE {value:?}"),
    }

    let summary = serde_json::json!({
        "schema_version": "badfs.2c1s.case.v1",
        "case": case,
        "client": client_id,
        "status": "passed",
        "bytes": config.file_size,
        "validation": "exact-byte-comparison",
    });
    println!("badfs_2c1s_result {summary}");
}

fn parse_env(name: &str, default: usize) -> usize {
    env::var(name)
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
    use super::{intercept_path, BenchMode};

    #[test]
    fn benchmark_mode_uses_semantic_values_and_rejects_unknown_input() {
        assert_eq!(BenchMode::parse(None), Ok(BenchMode::Workload));
        assert_eq!(BenchMode::parse(Some("workload")), Ok(BenchMode::Workload));
        assert_eq!(BenchMode::parse(Some("inspect")), Ok(BenchMode::Inspect));
        assert_eq!(BenchMode::parse(Some("2c1s")), Ok(BenchMode::TwoClient));
        assert!(BenchMode::parse(Some("other")).is_err());
    }

    #[test]
    fn benchmark_create_uses_intercept_path_while_direct_io_uses_server_path() {
        assert_eq!(intercept_path("/badfs", "/bench.dat"), "/badfs/bench.dat");
        assert_eq!(intercept_path("/badfs/", "/bench.dat"), "/badfs/bench.dat");
    }
}
