const ADDR: &str = "0.0.0.0:3345";
const MAX_DEFAULT_RUNTIME_WORKERS: usize = 4;

fn default_runtime_workers(available_cpus: usize) -> usize {
    available_cpus.clamp(1, MAX_DEFAULT_RUNTIME_WORKERS)
}

fn runtime_workers() -> usize {
    legofs_common::env_compat::var("LEGOFS_SERVER_RUNTIME_WORKERS")
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|workers| (1..=64).contains(workers))
                .expect("LEGOFS_SERVER_RUNTIME_WORKERS must be in 1..=64")
        })
        .unwrap_or_else(|| {
            default_runtime_workers(
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(1),
            )
        })
}

fn main() {
    let addr = legofs_common::env_compat::var("LEGOFS_SERVER_ADDR").unwrap_or_else(|_| ADDR.to_string());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(runtime_workers())
        .enable_all()
        .build()
        .expect("failed to build Legofs server runtime")
        .block_on(legofs_server::start_server(&addr));
}

#[cfg(test)]
mod tests {
    use super::default_runtime_workers;

    #[test]
    fn default_respects_cpu_budget_without_growing_large_host_runtimes() {
        for (cpus, workers) in [(0, 1), (1, 1), (2, 2), (3, 3), (4, 4), (48, 4)] {
            assert_eq!(default_runtime_workers(cpus), workers);
        }
    }
}
