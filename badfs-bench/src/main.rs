use badfs_client::BadfsClient;
use std::env;
use std::time::Instant;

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
    let config = Config::from_env();
    let client = BadfsClient::new()
        .await
        .expect("failed to connect to BadFS server");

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
}

fn parse_env(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn mib_per_sec(bytes: usize, secs: f64) -> f64 {
    if secs == 0.0 {
        return 0.0;
    }
    bytes as f64 / (1024.0 * 1024.0) / secs
}
