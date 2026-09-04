const ADDR: &str = "0.0.0.0:3345";
const DEFAULT_RUNTIME_WORKERS: usize = 4;

fn runtime_workers() -> usize {
    std::env::var("BADFS_SERVER_RUNTIME_WORKERS")
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|workers| (1..=64).contains(workers))
                .expect("BADFS_SERVER_RUNTIME_WORKERS must be in 1..=64")
        })
        .unwrap_or(DEFAULT_RUNTIME_WORKERS)
}

fn main() {
    let addr = std::env::var("BADFS_SERVER_ADDR").unwrap_or_else(|_| ADDR.to_string());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(runtime_workers())
        .enable_all()
        .build()
        .expect("failed to build Badfs server runtime")
        .block_on(badfs_server::start_server(&addr));
}

#[cfg(test)]
mod tests {
    use super::{runtime_workers, DEFAULT_RUNTIME_WORKERS};

    #[test]
    fn runtime_worker_default_is_bounded() {
        // The process environment belongs to the test harness, so only test
        // the production default when it has not selected an override.
        if std::env::var_os("BADFS_SERVER_RUNTIME_WORKERS").is_none() {
            assert_eq!(runtime_workers(), DEFAULT_RUNTIME_WORKERS);
        }
    }
}
