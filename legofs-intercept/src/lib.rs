#[macro_use]
extern crate log;

use std::cell::{Cell, RefCell};
use std::ffi::{CStr, OsStr};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use ctor::{ctor, dtor};
use once_cell::sync::{Lazy, OnceCell};

use libc::{c_char, c_int, c_long};

use legofs_client::{
    reject_retired_trusted_direct_final_from_env, strict_lifecycle_direct_requested_from_env,
    LegofsClient, PosixPathStats, SyscallDispositionSummary,
};
use legofs_common::error::Error;
use legofs_common::observation::{
    ComponentId, ObservationKey, ObservationKind, ObservationResult, StageId,
};

static NAMESPACE_MOUNT: OnceCell<legofs_client::namespace::NamespaceMount> = OnceCell::new();
static NAMESPACE_SUMMARY_WRITTEN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static LOGGER_INITED: OnceCell<()> = OnceCell::new();
static STRICT_LIFECYCLE_DIRECT: OnceCell<bool> = OnceCell::new();
static INTERCEPT_STARTED: OnceCell<Instant> = OnceCell::new();
static TASK_COUNT: AtomicUsize = AtomicUsize::new(0);
static FIRST_LEGOFS_ERROR: FirstLegofsErrorLatch = FirstLegofsErrorLatch::new();
static FIRST_LEGOFS_NON_NOT_FOUND_ERROR: FirstLegofsErrorLatch = FirstLegofsErrorLatch::new();
static FIRST_LEGOFS_MUTATION_ERROR: FirstLegofsErrorLatch = FirstLegofsErrorLatch::new();
const STRICT_LIFECYCLE_INIT_TOKEN: &str = "LEGOFS_STRICT_LIFECYCLE_DIRECT_INIT_FAILED";
const INTERCEPT_EXECUTABLE_ENV: &str = "LEGOFS_INTERCEPT_EXECUTABLE";
const INTERCEPT_SCOPE_INVALID_TOKEN: &str = "LEGOFS_INTERCEPT_EXECUTABLE_INVALID";
const INTERCEPT_SCOPE_SKIPPED_TOKEN: &str = "LEGOFS_INTERCEPT_EXECUTABLE_SKIPPED\n";
const SYSTEM_SYNC_BRIDGED_TOKEN: &str = "LEGOFS_SYSTEM_SYNC_BRIDGED\n";

struct FirstLegofsErrorLatch {
    claimed: AtomicBool,
}

impl FirstLegofsErrorLatch {
    const fn new() -> Self {
        Self {
            claimed: AtomicBool::new(false),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &self,
        syscall: c_long,
        errno: c_long,
        elapsed_ns: u64,
        pid: u32,
        tid: u64,
        mpi_rank: Option<u32>,
        stage: &str,
    ) -> Option<String> {
        self.record_detailed(
            "LEGOFS_FIRST_LEGOFS_SYSCALL_ERROR",
            syscall,
            errno,
            elapsed_ns,
            pid,
            tid,
            mpi_rank,
            stage,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_detailed(
        &self,
        token: &str,
        syscall: c_long,
        errno: c_long,
        elapsed_ns: u64,
        pid: u32,
        tid: u64,
        mpi_rank: Option<u32>,
        stage: &str,
        error: Option<Error>,
    ) -> Option<String> {
        self.claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .ok()?;
        let rank = mpi_rank
            .map(|rank| rank.to_string())
            .unwrap_or_else(|| "unset".to_owned());
        let stage = stage
            .bytes()
            .take(64)
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
                    char::from(byte)
                } else {
                    '_'
                }
            })
            .collect::<String>();
        let detail = error
            .map(|error| format!(" error={error:?}"))
            .unwrap_or_default();
        Some(format!(
            "{token} syscall={syscall} errno={errno} elapsed_ns={elapsed_ns} pid={pid} tid={tid} mpi_rank={rank} stage={stage}{detail}\n"
        ))
    }
}

fn write_stderr(message: &str) {
    let mut remaining = message.as_bytes();
    while !remaining.is_empty() {
        let written = unsafe {
            libc::write(
                libc::STDERR_FILENO,
                remaining.as_ptr().cast(),
                remaining.len(),
            )
        };
        if written <= 0 {
            break;
        }
        remaining = &remaining[written as usize..];
    }
}

fn report_first_legofs_error(syscall: c_long, errno: c_long) {
    let elapsed_ns = INTERCEPT_STARTED
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u64::MAX as u128) as u64;
    let stage = legofs_common::env_compat::var("IO500_STAGE").unwrap_or_else(|_| "unknown".to_owned());
    let Some(message) = FIRST_LEGOFS_ERROR.record(
        syscall,
        errno,
        elapsed_ns,
        std::process::id(),
        current_tid(),
        mpi_rank_from_env(),
        &stage,
    ) else {
        return;
    };
    write_stderr(&message);
}

fn is_mutating_syscall(syscall: c_long, a2: c_long) -> bool {
    syscall == libc::SYS_mkdirat
        || syscall == libc::SYS_unlinkat
        || syscall == libc::SYS_renameat2
        || syscall == libc::SYS_write
        || syscall == libc::SYS_writev
        || syscall == libc::SYS_pwrite64
        || syscall == libc::SYS_ftruncate
        || syscall == libc::SYS_fsync
        || syscall == libc::SYS_fdatasync
        || (syscall == libc::SYS_openat && a2 & c_long::from(libc::O_CREAT | libc::O_TRUNC) != 0)
}

fn is_expected_posix_result(syscall: c_long, a2: c_long, error: Error) -> bool {
    // md-workbench lets every rank remove its own data-set directories and
    // then lets rank zero remove the shared prefix without an intervening MPI
    // barrier.  A faster rank zero can therefore observe another rank's
    // directory and receive ENOTEMPTY; the benchmark explicitly ignores that
    // return and continues cleanup.  Preserve the POSIX result, but do not
    // classify it as an internal LegoFS failure.
    let removes_directory =
        syscall == libc::SYS_unlinkat && a2 & c_long::from(libc::AT_REMOVEDIR) != 0;
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    let removes_directory = removes_directory || syscall == libc::SYS_rmdir as c_long;
    removes_directory && matches!(error, Error::NotEmpty | Error::Errno(libc::ENOTEMPTY))
}

fn report_first_detailed_legofs_error(syscall: c_long, a2: c_long, error: Error) {
    let elapsed_ns = INTERCEPT_STARTED
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u64::MAX as u128) as u64;
    let stage = legofs_common::env_compat::var("IO500_STAGE").unwrap_or_else(|_| "unknown".to_owned());
    let errno = errno_for_error(error);
    let common = (
        syscall,
        errno,
        elapsed_ns,
        std::process::id(),
        current_tid(),
        mpi_rank_from_env(),
        stage.as_str(),
        Some(error),
    );
    if !matches!(error, Error::NotFound | Error::Errno(libc::ENOENT))
        && !is_expected_posix_result(syscall, a2, error)
    {
        if let Some(message) = FIRST_LEGOFS_NON_NOT_FOUND_ERROR.record_detailed(
            "LEGOFS_FIRST_LEGOFS_NON_NOT_FOUND_ERROR",
            common.0,
            common.1,
            common.2,
            common.3,
            common.4,
            common.5,
            common.6,
            common.7,
        ) {
            write_stderr(&message);
        }
    }
    if is_mutating_syscall(syscall, a2) {
        if let Some(message) = FIRST_LEGOFS_MUTATION_ERROR.record_detailed(
            "LEGOFS_FIRST_LEGOFS_MUTATION_ERROR",
            common.0,
            common.1,
            common.2,
            common.3,
            common.4,
            common.5,
            common.6,
            common.7,
        ) {
            write_stderr(&message);
        }
    }
}

struct NamespaceThreadLifetime;
impl Drop for NamespaceThreadLifetime {
    fn drop(&mut self) {
        let _ = ENABLE_INTERCEPT.try_with(|enabled| enabled.set(false));
        write_namespace_summary_at_exit();
    }
}

struct ThreadClient(Option<LegofsClient>);

impl Drop for ThreadClient {
    fn drop(&mut self) {
        if let Some(client) = self.0.as_ref() {
            let _ = ENABLE_INTERCEPT.try_with(|enable| enable.set(false));
            let _ = TOKIO_RUNTIME.try_with(|tokio| tokio.block_on(client.shutdown()));
            if let Err(error) = write_posix_path_summary(client) {
                warn!(
                    "legofs: failed to write POSIX path summary from TLS teardown: {}",
                    error
                );
            }
        }
    }
}

thread_local! {
    // Tarpc transports are runtime-bound, so each opted-in application thread
    // owns the client that it drives with its current-thread Tokio runtime.
    // The wrapper flushes evidence while the client still exists, even when
    // process TLS teardown runs before the shared-library destructor.
    static NAMESPACE_THREAD_LIFETIME: NamespaceThreadLifetime = NamespaceThreadLifetime;
    static THREAD_CLIENT: RefCell<ThreadClient> = const { RefCell::new(ThreadClient(None)) };
    // thread local tokio runtime, blocking when there is a async request
    static TOKIO_RUNTIME: Lazy<tokio::runtime::Runtime> = Lazy::new(||{
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    });
    // only intercept the initial thread, filter out threads spawned by ourselves
    static ENABLE_INTERCEPT: Cell<bool> = Cell::new(false);
    // forbid recursive interception
    static INTERCEPTED: Cell<bool> = Cell::new(false);
}

fn fail_closed_strict_lifecycle_init(error: &Error) -> ! {
    let message = format!(
        "{STRICT_LIFECYCLE_INIT_TOKEN}: strict lifecycle direct client initialization failed ({error:?}); refusing host-kernel fallback\n"
    );
    let mut remaining = message.as_bytes();
    while !remaining.is_empty() {
        let written = unsafe {
            libc::write(
                libc::STDERR_FILENO,
                remaining.as_ptr().cast(),
                remaining.len(),
            )
        };
        if written <= 0 {
            break;
        }
        remaining = &remaining[written as usize..];
    }
    unsafe { libc::_exit(78) }
}

fn fail_closed_intercept_scope(error: &str) -> ! {
    write_stderr(&format!("{INTERCEPT_SCOPE_INVALID_TOKEN}: {error}\n"));
    unsafe { libc::_exit(78) }
}

fn executable_scope_matches(configured: Option<&OsStr>, current: &Path) -> Result<bool, String> {
    let Some(configured) = configured else {
        return Ok(true);
    };
    if configured.is_empty() {
        return Err(format!("{INTERCEPT_EXECUTABLE_ENV} is empty"));
    }
    let expected = std::fs::canonicalize(Path::new(configured)).map_err(|error| {
        format!(
            "cannot resolve {INTERCEPT_EXECUTABLE_ENV}={}: {error}",
            Path::new(configured).display()
        )
    })?;
    let actual = std::fs::canonicalize(current)
        .map_err(|error| format!("cannot resolve current executable: {error}"))?;
    Ok(actual == expected)
}

fn intercept_scope_allows_current_executable() -> Result<bool, String> {
    let Some(configured) = legofs_common::env_compat::var_os(INTERCEPT_EXECUTABLE_ENV) else {
        return Ok(true);
    };
    let current = std::env::current_exe()
        .map_err(|error| format!("cannot identify current executable: {error}"))?;
    executable_scope_matches(Some(configured.as_os_str()), &current)
}

fn configured_strict_lifecycle_direct() -> bool {
    match strict_lifecycle_direct_requested_from_env() {
        Ok(strict) => strict,
        Err(error) => fail_closed_strict_lifecycle_init(&error),
    }
}

fn strict_lifecycle_direct_contract() -> bool {
    STRICT_LIFECYCLE_DIRECT.get().copied().unwrap_or(false) || configured_strict_lifecycle_direct()
}

#[ctor]
fn init() {
    match intercept_scope_allows_current_executable() {
        Ok(true) => {}
        Ok(false) => {
            write_stderr(INTERCEPT_SCOPE_SKIPPED_TOKEN);
            return;
        }
        Err(error) => fail_closed_intercept_scope(&error),
    }
    let _ = INTERCEPT_STARTED.set(Instant::now());
    // General client-init failures keep the historical safe behavior below:
    // disable interception and forward to the kernel. An explicitly retired
    // data-path request is different: forwarding could make an old benchmark
    // run against the host filesystem and be mistaken for direct I/O. Reject
    // it before telemetry, TLS, connections, or hook installation.
    if reject_retired_trusted_direct_final_from_env().is_err() {
        unsafe { libc::_exit(78) };
    }
    let strict_lifecycle_direct = configured_strict_lifecycle_direct();
    let _ = STRICT_LIFECYCLE_DIRECT.set(strict_lifecycle_direct);

    LOGGER_INITED.get_or_init(|| {
        legofs_common::telemetry::init("legofs-intercept");
        info!(
            "telemetry subscriber installed.(thread_id: {:?})",
            std::thread::current().id()
        );
    });

    // Register and enter the supporting runtime before the client. Merely
    // constructing Tokio's Runtime is insufficient: its context TLS is
    // initialized on first entry. Reverse-order teardown must drop the client
    // before both the Tokio context and Runtime so it can release DAX arenas.
    ENABLE_INTERCEPT.with(|_| {});
    TOKIO_RUNTIME.with(|tokio| tokio.block_on(async {}));
    legofs_common::telemetry::prime_current_thread();
    if let Some(config_path) = legofs_common::env_compat::var_os("LEGOFS_NAMESPACE_CLIENT_CONFIG") {
        use std::os::unix::ffi::OsStrExt;
        let connected = TOKIO_RUNTIME.with(|runtime| {
            runtime.block_on(async {
                let root = legofs_common::env_compat::var_os("LEGOFS_NAMESPACE_ROOT").ok_or(Error::Invalid)?;
                let config = legofs_client::namespace::NamespaceClientConfig::open(config_path)
                    .map_err(|_| Error::Invalid)?;
                let client = config.connect().await.map_err(|_| Error::Io)?;
                legofs_client::namespace::NamespaceMount::new(client, root.as_os_str().as_bytes())
                    .await
            })
        });
        match connected {
            Ok(mount) => {
                if NAMESPACE_MOUNT.set(mount).is_err() {
                    fail_closed_strict_lifecycle_init(&Error::Invalid);
                }
            }
            Err(error) => fail_closed_strict_lifecycle_init(&error),
        }
        NAMESPACE_THREAD_LIFETIME.with(|_| {});
        install_backend();
        ENABLE_INTERCEPT.with(|enabled| enabled.set(true));
        return;
    }
    let has_client = THREAD_CLIENT.with(|client| client.borrow().0.is_some());
    if !has_client {
        let connected = TOKIO_RUNTIME.with(|tokio| {
            tokio.block_on(async {
                match LegofsClient::new().await {
                    Ok(client) => {
                        info!(
                            "Legofs Client has initialized.(thread_id: {:?})",
                            std::thread::current().id()
                        );
                        Some(client)
                    }
                    Err(e) if strict_lifecycle_direct => {
                        fail_closed_strict_lifecycle_init(&e);
                    }
                    Err(e) => {
                        log::warn!(
                            "legofs: client init failed ({:?}); intercept disabled, syscalls forwarded to kernel",
                            e
                        );
                        None
                    }
                }
            })
        });
        if let Some(client) = connected {
            THREAD_CLIENT.with(|slot| slot.borrow_mut().0 = Some(client));
        } else {
            // No client → no intercept. Don't take down the host process.
            return;
        }
    }

    install_backend();
    ENABLE_INTERCEPT.with(|f| {
        info!(
            "enabled intercept hook for current thread.(thread_id: {:?})",
            std::thread::current().id()
        );
        f.set(true);
    });
}

fn shutdown_current_thread() {
    let _ = ENABLE_INTERCEPT.try_with(|enable| enable.set(false));
    write_namespace_summary_at_exit();
    uninstall_backend();
    let _ = TOKIO_RUNTIME.try_with(|tokio| {
        let _ = THREAD_CLIENT.try_with(|client| {
            if let Some(client) = client.borrow().0.as_ref() {
                tokio.block_on(client.shutdown());
                if let Err(error) = write_posix_path_summary(client) {
                    warn!("legofs: failed to write POSIX path summary: {}", error);
                }
            }
        });
    });
    let _ = THREAD_CLIENT.try_with(|client| client.borrow_mut().0 = None);
}

#[dtor]
fn destroy() {
    // Fallback for dlclose. Normal process exit consumes the client during
    // TLS teardown while its current-thread runtime is still alive.
    shutdown_current_thread();
}

fn write_namespace_summary_at_exit() {
    if current_tid() != u64::from(std::process::id()) {
        return;
    }
    let Some(mount) = NAMESPACE_MOUNT.get() else {
        return;
    };
    let Some(directory) = legofs_common::env_compat::var_os("LEGOFS_NAMESPACE_EVIDENCE_DIR").map(PathBuf::from)
    else {
        return;
    };
    if NAMESPACE_SUMMARY_WRITTEN.swap(true, Ordering::AcqRel) {
        return;
    }
    let result = (|| -> std::io::Result<()> {
        let authorities = mount
            .serving_evidence()
            .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
        if !std::fs::symlink_metadata(&directory)?.file_type().is_dir() {
            return Err(std::io::Error::other(
                "namespace evidence directory is not a real directory",
            ));
        }
        let path = directory.join(format!("namespace-serving-{}.json", std::process::id()));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        serde_json::to_writer(
            file,
            &serde_json::json!({
                "schema_version": "legofs.namespace-serving-snapshot.v1",
                "pid": std::process::id(), "mpi_rank": mpi_rank_from_env(),
                "authorities": authorities,
            }),
        )
        .map_err(std::io::Error::other)
    })();
    if let Err(error) = result {
        eprintln!("LEGOFS_NAMESPACE_EVIDENCE_ERROR {error}");
    }
}

fn write_posix_path_summary(client: &LegofsClient) -> std::io::Result<()> {
    let Some(directory) = legofs_common::env_compat::var_os("LEGOFS_POSIX_TRACE_DIR").map(PathBuf::from) else {
        return Ok(());
    };
    let cxl_serving_evidence = client
        .cxl_serving_evidence()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))?;
    write_posix_path_summary_record(
        &directory,
        std::process::id(),
        current_tid(),
        client.lifecycle_owner(),
        mpi_rank_from_env(),
        client.posix_path_stats(),
        client.syscall_disposition_summary(),
        serde_json::to_value(cxl_serving_evidence)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))?,
        serde_json::to_value(client.observation_status())
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))?,
        client.observation_status().arena_filename,
    )
}

fn current_tid() -> u64 {
    let tid = unsafe { libc::syscall(libc::SYS_gettid) };
    if tid > 0 {
        tid as u64
    } else {
        0
    }
}

fn mpi_rank_from_env() -> Option<u32> {
    ["OMPI_COMM_WORLD_RANK", "PMI_RANK", "PMIX_RANK"]
        .iter()
        .find_map(|name| legofs_common::env_compat::var(name).ok()?.parse().ok())
}

fn write_posix_path_summary_record(
    directory: &Path,
    pid: u32,
    tid: u64,
    owner: u64,
    mpi_rank: Option<u32>,
    stats: PosixPathStats,
    syscall_classification: SyscallDispositionSummary,
    cxl_serving_evidence: serde_json::Value,
    observation_status: serde_json::Value,
    observation_arena_filename: Option<String>,
) -> std::io::Result<()> {
    if !std::fs::symlink_metadata(&directory)?.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "LEGOFS_POSIX_TRACE_DIR is not a real directory",
        ));
    }
    let path = directory.join(format!("posix-path-{pid}-{tid}-{owner:016x}.json"));
    let summary = serde_json::json!({
        "schema_version": "legofs.posix.path-summary.v4",
        "pid": pid,
        "tid": tid,
        "owner": owner,
        "mpi_rank": mpi_rank,
        "intercept_enabled": true,
        "stats": stats,
        "syscall_classification": syscall_classification,
        "cxl_serving_evidence": cxl_serving_evidence,
        "observation_status": observation_status,
        "observation_arena_filename": observation_arena_filename,
        "observation_coverage": "legacy_adapter",
    });
    let mut output = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer(&mut output, &summary)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))?;
    output.write_all(b"\n")?;
    output.sync_all()
}

#[cfg(test)]
mod tests {
    use super::{
        legofs_enable_intercept_for_current_thread, executable_scope_matches, is_exact_sync_command,
        observation_result, write_posix_path_summary_record, FirstLegofsErrorLatch, PosixPathStats,
        SyscallDispositionSummary,
    };
    use legofs_common::{error::Error, observation::ObservationResult};
    use std::ffi::{CString, OsString};
    use std::os::unix::ffi::OsStringExt;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    const RETIRED_TOKEN: &str = "LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED";
    const STRICT_INIT_TOKEN: &str = "LEGOFS_STRICT_LIFECYCLE_DIRECT_INIT_FAILED";

    #[test]
    fn executable_scope_is_unrestricted_when_unconfigured_and_exact_when_configured() {
        let current = std::env::current_exe().unwrap();
        assert!(executable_scope_matches(None, &current).unwrap());
        assert!(executable_scope_matches(Some(current.as_os_str()), &current).unwrap());
        assert!(
            !executable_scope_matches(Some(OsString::from("/bin/sh").as_os_str()), &current)
                .unwrap()
        );
        assert!(executable_scope_matches(Some(OsString::new().as_os_str()), &current).is_err());
    }

    #[test]
    fn system_sync_bridge_matches_only_the_pinned_exact_command() {
        let sync = CString::new("sync").unwrap();
        let other = CString::new("sync -f").unwrap();
        assert!(is_exact_sync_command(sync.as_ptr()));
        assert!(!is_exact_sync_command(other.as_ptr()));
        assert!(!is_exact_sync_command(std::ptr::null()));
    }

    #[test]
    fn observation_keeps_kernel_forward_distinct_from_filesystem_errors() {
        assert_eq!(observation_result(&Ok(0)), ObservationResult::Success);
        assert_eq!(
            observation_result(&Err(Error::ForwardToKernel)),
            ObservationResult::Retry
        );
        assert_eq!(
            observation_result(&Err(Error::NotSupported)),
            ObservationResult::Error
        );
    }

    #[test]
    fn first_legofs_error_latch_formats_only_the_first_failure() {
        let latch = FirstLegofsErrorLatch::new();
        let first = latch
            .record(
                64,
                libc::EIO as libc::c_long,
                123,
                7,
                8,
                Some(3),
                "standard",
            )
            .expect("first failure must be recorded");
        assert_eq!(
            first,
            "LEGOFS_FIRST_LEGOFS_SYSCALL_ERROR syscall=64 errno=5 elapsed_ns=123 pid=7 tid=8 mpi_rank=3 stage=standard\n"
        );
        assert!(latch
            .record(
                57,
                libc::EBADF as libc::c_long,
                456,
                7,
                8,
                Some(3),
                "standard"
            )
            .is_none());
    }

    #[test]
    fn detailed_legofs_error_latch_preserves_internal_error_kind() {
        let latch = FirstLegofsErrorLatch::new();
        let first = latch
            .record_detailed(
                "LEGOFS_FIRST_LEGOFS_MUTATION_ERROR",
                libc::SYS_mkdirat,
                libc::EIO as libc::c_long,
                789,
                11,
                12,
                Some(1),
                "standard",
                Some(Error::Io),
            )
            .unwrap();
        assert_eq!(
            first,
            format!(
                "LEGOFS_FIRST_LEGOFS_MUTATION_ERROR syscall={} errno=5 elapsed_ns=789 pid=11 tid=12 mpi_rank=1 stage=standard error=Io\n",
                libc::SYS_mkdirat
            )
        );
    }

    #[test]
    fn nonempty_rmdir_is_an_expected_posix_result() {
        for error in [Error::NotEmpty, Error::Errno(libc::ENOTEMPTY)] {
            assert!(crate::is_expected_posix_result(
                libc::SYS_unlinkat,
                libc::AT_REMOVEDIR.into(),
                error
            ));
            assert!(!crate::is_expected_posix_result(
                libc::SYS_unlinkat,
                0,
                error
            ));
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            assert!(crate::is_expected_posix_result(libc::SYS_rmdir, 0, error));
        }
        assert!(!crate::is_expected_posix_result(
            libc::SYS_unlinkat,
            libc::AT_REMOVEDIR.into(),
            Error::Io
        ));
    }

    #[test]
    fn retired_config_child_body_must_not_run() {
        let Some(marker) = legofs_common::env_compat::var_os("LEGOFS_RETIRED_CONFIG_CHILD_MARKER") else {
            return;
        };
        std::fs::write(marker, b"child test body ran\n").unwrap();
        panic!("retired configuration reached the preloaded program body");
    }

    #[test]
    fn retired_config_exits_before_the_preloaded_program_body() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for (index, value) in IntoIterator::into_iter([
            OsString::from("1"),
            OsString::from("enabled"),
            OsString::from_vec(vec![0xff]),
        ])
        .enumerate()
        {
            let marker = std::env::temp_dir().join(format!(
                "legofs-retired-config-child-{}-{nonce}-{index}",
                std::process::id()
            ));
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::retired_config_child_body_must_not_run"])
                .env("LEGOFS_RETIRED_CONFIG_CHILD_MARKER", &marker)
                .env("LEGOFS_TRUSTED_DIRECT_FINAL", value)
                .output()
                .unwrap();

            assert_eq!(output.status.code(), Some(78));
            assert!(!marker.exists());
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(RETIRED_TOKEN), "stderr={}", stderr);
        }
    }

    #[test]
    fn strict_lifecycle_init_failure_child_body_must_not_run() {
        let Some(marker) = legofs_common::env_compat::var_os("LEGOFS_STRICT_INIT_CHILD_MARKER") else {
            return;
        };
        std::fs::write(marker, b"child test body ran\n").unwrap();
        panic!("strict lifecycle initialization failure reached the preloaded program body");
    }

    #[test]
    fn strict_lifecycle_init_failure_exits_instead_of_using_the_host_kernel() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for (index, (name, value)) in IntoIterator::into_iter([
            ("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", OsString::from("1")),
            ("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED", OsString::from("1")),
            ("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", OsString::from("invalid")),
            (
                "LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED",
                OsString::from_vec(vec![0xff]),
            ),
        ])
        .enumerate()
        {
            let marker = std::env::temp_dir().join(format!(
                "legofs-strict-init-child-{}-{nonce}-{index}",
                std::process::id()
            ));
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "tests::strict_lifecycle_init_failure_child_body_must_not_run",
                ])
                .env("LEGOFS_STRICT_INIT_CHILD_MARKER", &marker)
                .env("LEGOFS_POSIX_DATA_PATH", "lifecycle")
                .env_remove("LEGOFS_TRUSTED_DIRECT_FINAL")
                .env_remove("LEGOFS_LIFECYCLE_DEVICE")
                .env_remove("LEGOFS_LIFECYCLE_DIRECT_REQUIRED")
                .env_remove("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED")
                .env(name, value);
            let output = command.output().unwrap();

            assert_eq!(output.status.code(), Some(78));
            assert!(!marker.exists());
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(STRICT_INIT_TOKEN), "stderr={}", stderr);
            assert!(stderr.contains("refusing host-kernel fallback"));
        }
    }

    #[test]
    fn ordinary_init_failure_child_body_runs_with_kernel_fallback() {
        let Some(marker) = legofs_common::env_compat::var_os("LEGOFS_OPTIONAL_INIT_CHILD_MARKER") else {
            return;
        };
        std::fs::write(marker, b"optional fallback reached child body\n").unwrap();
    }

    #[test]
    fn ordinary_init_failure_preserves_kernel_fallback() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let marker = std::env::temp_dir().join(format!(
            "legofs-optional-init-child-{}-{nonce}",
            std::process::id()
        ));
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::ordinary_init_failure_child_body_runs_with_kernel_fallback",
            ])
            .env("LEGOFS_OPTIONAL_INIT_CHILD_MARKER", &marker)
            .env("LEGOFS_POSIX_DATA_PATH", "invalid")
            .env_remove("LEGOFS_TRUSTED_DIRECT_FINAL")
            .env_remove("LEGOFS_LIFECYCLE_DIRECT_REQUIRED")
            .env_remove("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED")
            .output()
            .unwrap();

        assert!(
            output.status.success(),
            "stdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read(&marker).unwrap(),
            b"optional fallback reached child body\n"
        );
        std::fs::remove_file(marker).unwrap();
    }

    #[test]
    fn strict_per_thread_init_failure_child_must_not_return() {
        let Some(marker) = legofs_common::env_compat::var_os("LEGOFS_STRICT_THREAD_CHILD_MARKER") else {
            return;
        };
        std::env::set_var("LEGOFS_POSIX_DATA_PATH", "lifecycle");
        std::env::set_var("LEGOFS_LIFECYCLE_DIRECT_REQUIRED", "1");
        std::env::remove_var("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED");
        std::env::remove_var("LEGOFS_LIFECYCLE_DEVICE");
        let result = legofs_enable_intercept_for_current_thread();
        std::fs::write(
            marker,
            format!("strict per-thread init returned {result}\n"),
        )
        .unwrap();
    }

    #[test]
    fn strict_per_thread_init_failure_exits_instead_of_leaving_kernel_forwarding() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let marker = std::env::temp_dir().join(format!(
            "legofs-strict-thread-child-{}-{nonce}",
            std::process::id()
        ));
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::strict_per_thread_init_failure_child_must_not_return",
            ])
            .env("LEGOFS_STRICT_THREAD_CHILD_MARKER", &marker)
            // Let the process constructor take its ordinary optional-fallback
            // route; the child body then opts this thread into strict mode.
            .env("LEGOFS_POSIX_DATA_PATH", "invalid")
            .env_remove("LEGOFS_TRUSTED_DIRECT_FINAL")
            .env_remove("LEGOFS_LIFECYCLE_DIRECT_REQUIRED")
            .env_remove("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED")
            .env_remove("LEGOFS_LIFECYCLE_DEVICE")
            .output()
            .unwrap();

        assert_eq!(output.status.code(), Some(78));
        assert!(!marker.exists());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(STRICT_INIT_TOKEN), "stderr={}", stderr);
        assert!(stderr.contains("refusing host-kernel fallback"));
    }

    #[test]
    fn posix_path_summary_is_durable_and_cannot_overwrite_an_identity() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "legofs-posix-path-summary-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let stats = PosixPathStats {
            open_ops: 1,
            realpath_ops: 1,
            write_ops: 2,
            write_bytes: 3,
            ..PosixPathStats::default()
        };
        let classification = SyscallDispositionSummary::default();
        write_posix_path_summary_record(
            &directory,
            17,
            19,
            29,
            None,
            stats,
            classification.clone(),
            serde_json::json!([{
                "authority_id": 0,
                "lane_id": 0,
                "format_generation": 1,
                "session_generation": 2,
                "lane_generation": 3,
                "bootstrap_tcp_connections": 1,
                "bootstrap_tcp_exchanges": 1,
                "bootstrap_tcp_bytes": 128,
                "sqe_submitted": 1,
                "cqe_consumed": 1,
                "shared_sequences": {
                    "sq_produced": 1,
                    "sq_consumed": 1,
                    "cq_produced": 1,
                    "cq_consumed": 1
                },
                "authority_timing": {
                    "sqe_consumed": 1,
                    "cqe_published": 1,
                    "authority_queue_wait_ns": 1,
                    "successful_request_poll_ns": 1,
                    "dispatcher_backend_ns": 1,
                    "completion_publication_wait_ns": 1,
                    "cqe_publish_ns": 1
                },
                "client_timing": {
                    "calls": 1,
                    "call_gate_wait_ns": 1,
                    "syscall_prepare_ns": 1,
                    "sq_credit_wait_ns": 0,
                    "sq_publish_ns": 1,
                    "cq_wait_ns": 1
                },
                "dispatches_by_opcode": {"35": 1},
                "unsupported_serving_calls_after_cxl_ready": 0,
                "filesystem_tcp_requests_after_cxl_ready": 0,
                "legacy_tarpc_calls_after_cxl_ready": 0,
                "blob_tcp_bytes_after_cxl_ready": 0,
                "transport_fallbacks_after_cxl_ready": 0
            }]),
            serde_json::json!({
                "requested_mode": "off",
                "effective_mode": "off",
                "event_count": 0,
                "valid": true
            }),
            None,
        )
        .unwrap();
        let path = directory.join("posix-path-17-19-000000000000001d.json");
        let record: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(record["schema_version"], "legofs.posix.path-summary.v4");
        assert_eq!(record["pid"], 17);
        assert_eq!(record["tid"], 19);
        assert_eq!(record["owner"], 29);
        assert!(record["mpi_rank"].is_null());
        assert_eq!(record["intercept_enabled"], true);
        assert_eq!(record["stats"]["write_bytes"], 3);
        assert_eq!(record["stats"]["realpath_ops"], 1);
        assert!(write_posix_path_summary_record(
            &directory,
            17,
            19,
            29,
            None,
            stats,
            classification,
            serde_json::json!([]),
            serde_json::json!({"effective_mode": "off", "event_count": 0}),
            None,
        )
        .is_err());
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }
}

/// Opt an application-created thread into interception after the preload
/// constructor has initialized the process-wide client and backend hook.
#[no_mangle]
pub extern "C" fn legofs_enable_intercept_for_current_thread() -> libc::c_int {
    // Preserve the same teardown order for application-created threads.
    ENABLE_INTERCEPT.with(|_| {});
    TOKIO_RUNTIME.with(|_| {});
    if NAMESPACE_MOUNT.get().is_some() {
        NAMESPACE_THREAD_LIFETIME.with(|_| {});
        ENABLE_INTERCEPT.with(|enabled| enabled.set(true));
        return 1;
    }
    let has_client = THREAD_CLIENT.with(|client| client.borrow().0.is_some());
    if !has_client {
        let strict_lifecycle_direct = strict_lifecycle_direct_contract();
        let client = match TOKIO_RUNTIME.try_with(|tokio| tokio.block_on(LegofsClient::new())) {
            Ok(Ok(client)) => client,
            Ok(Err(error)) if strict_lifecycle_direct => fail_closed_strict_lifecycle_init(&error),
            Err(_) if strict_lifecycle_direct => fail_closed_strict_lifecycle_init(&Error::Io),
            Ok(Err(_)) | Err(_) => return 0,
        };
        THREAD_CLIENT.with(|slot| slot.borrow_mut().0 = Some(client));
    }
    if !THREAD_CLIENT.with(|client| client.borrow().0.is_some()) {
        return 0;
    }
    ENABLE_INTERCEPT.with(|enabled| enabled.set(true));
    1
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
fn install_backend() {
    unsafe {
        intercept_hook_point = Some(intercept_hook);
        #[cfg(all(target_arch = "riscv64", feature = "syscall-intercept-backend"))]
        info!(
            "using alpha-unito syscall interception backend.(thread_id: {:?})",
            std::thread::current().id()
        );
        info!(
            "intercept_hook_point has been set to our hook.(thread_id: {:?})",
            std::thread::current().id()
        );
    }
}

#[cfg(all(target_arch = "riscv64", not(feature = "syscall-intercept-backend")))]
fn install_backend() {
    info!(
        "using RISC-V libc symbol interposition backend.(thread_id: {:?})",
        std::thread::current().id()
    );
}

#[cfg(not(any(target_arch = "x86", target_arch = "x86_64", target_arch = "riscv64")))]
fn install_backend() {
    warn!(
        "legofs-intercept has no syscall backend for this architecture.(thread_id: {:?})",
        std::thread::current().id()
    );
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
fn uninstall_backend() {
    // set intercept_hook_point to nullptr so that it will not access to the dropped variables
    unsafe {
        intercept_hook_point = None;
    }
}

#[cfg(not(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
)))]
fn uninstall_backend() {}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
#[repr(usize)]
enum InterceptResult {
    Hook = 0,
    Forward = 1,
}

enum DispatchResult {
    Handled(c_long),
    Forward,
    Errno(c_long),
}

struct InterceptGuard;

impl InterceptGuard {
    fn enter() -> Option<Self> {
        // Runtime/logging destructors can issue syscalls after hook TLS has
        // been destroyed. Teardown must not reenter or panic inside libc.
        if !ENABLE_INTERCEPT.try_with(|f| f.get()).unwrap_or(false)
            || INTERCEPTED.try_with(|f| f.get()).unwrap_or(true)
        {
            return None;
        }
        if INTERCEPTED.try_with(|f| f.set(true)).is_err() {
            return None;
        }
        TASK_COUNT.fetch_add(1, Ordering::SeqCst);
        Some(Self)
    }
}

impl Drop for InterceptGuard {
    fn drop(&mut self) {
        TASK_COUNT.fetch_sub(1, Ordering::SeqCst);
        let _ = INTERCEPTED.try_with(|f| f.set(false));
    }
}

fn errno_for_error(error: Error) -> c_long {
    if matches!(error, Error::ForwardToKernel) {
        0
    } else {
        error.to_errno() as c_long
    }
}

enum RealpathDispatch {
    Handled(Vec<u8>),
    Forward,
    Errno(c_long),
}

fn dispatch_realpath(pathname: *const c_char) -> RealpathDispatch {
    let Some(_guard) = InterceptGuard::enter() else {
        return RealpathDispatch::Forward;
    };
    if pathname.is_null() {
        return RealpathDispatch::Errno(libc::EINVAL as c_long);
    }
    if let Some(mount) = NAMESPACE_MOUNT.get() {
        let bytes = unsafe { CStr::from_ptr(pathname).to_bytes() };
        return match mount.owns_path(bytes) {
            Ok(false) => RealpathDispatch::Forward,
            Ok(true) => match TOKIO_RUNTIME
                .try_with(|runtime| runtime.block_on(mount.canonicalize(bytes)))
            {
                Ok(Ok(path)) => RealpathDispatch::Handled(path),
                Ok(Err(error)) => RealpathDispatch::Errno(errno_for_error(error)),
                Err(_) => RealpathDispatch::Errno(libc::EIO as c_long),
            },
            Err(error) => RealpathDispatch::Errno(errno_for_error(error)),
        };
    }
    let path = match unsafe { std::ffi::CStr::from_ptr(pathname).to_str() } {
        Ok(path) => path,
        Err(_) => return RealpathDispatch::Forward,
    };
    let result = TOKIO_RUNTIME.try_with(|tokio| {
        THREAD_CLIENT
            .try_with(|slot| {
                let client = slot.borrow();
                let Some(client) = client.0.as_ref() else {
                    return Err(Error::ForwardToKernel);
                };
                tokio.block_on(client.canonicalize_legofs_path(path))
            })
            .unwrap_or(Err(Error::ForwardToKernel))
    });
    match result {
        Ok(Ok(path)) => RealpathDispatch::Handled(path.into_bytes()),
        Ok(Err(Error::ForwardToKernel)) | Err(_) => RealpathDispatch::Forward,
        Ok(Err(error)) => RealpathDispatch::Errno(errno_for_error(error)),
    }
}

unsafe fn next_realpath(pathname: *const c_char, resolved_path: *mut c_char) -> *mut c_char {
    type Next = unsafe extern "C" fn(*const c_char, *mut c_char) -> *mut c_char;
    let symbol = libc::dlsym(libc::RTLD_NEXT, b"realpath\0".as_ptr().cast());
    if symbol.is_null() {
        *libc::__errno_location() = libc::ENOSYS;
        return std::ptr::null_mut();
    }
    let function: Next = std::mem::transmute(symbol);
    function(pathname, resolved_path)
}

fn is_exact_sync_command(command: *const c_char) -> bool {
    !command.is_null() && unsafe { CStr::from_ptr(command).to_bytes() == b"sync" }
}

unsafe fn next_system(command: *const c_char) -> c_int {
    type Next = unsafe extern "C" fn(*const c_char) -> c_int;
    let symbol = libc::dlsym(libc::RTLD_NEXT, b"system\0".as_ptr().cast());
    if symbol.is_null() {
        *libc::__errno_location() = libc::ENOSYS;
        return -1;
    }
    let function: Next = std::mem::transmute(symbol);
    function(command)
}

/// IOR implements its POSIX `sync` backend with `system("sync")`. Forking a
/// second strict LegoFS client would contend for the parent's CXL lane, while
/// scoping the child out entirely would omit LegoFS from the requested global
/// sync. Bridge the exact command through the live parent's syscall path
/// first, then retain libc's host-wide sync command for the benchmark's
/// original semantics. All other commands remain untouched.
#[no_mangle]
pub unsafe extern "C" fn system(command: *const c_char) -> c_int {
    let enabled = ENABLE_INTERCEPT
        .try_with(|intercept| intercept.get())
        .unwrap_or(false);
    if !enabled || !is_exact_sync_command(command) {
        return next_system(command);
    }
    match dispatch_syscall(libc::SYS_sync as c_long, 0, 0, 0, 0, 0, 0) {
        DispatchResult::Handled(0) => {
            write_stderr(SYSTEM_SYNC_BRIDGED_TOKEN);
            next_system(command)
        }
        DispatchResult::Handled(_) | DispatchResult::Forward => {
            *libc::__errno_location() = libc::EIO;
            -1
        }
        DispatchResult::Errno(errno) => {
            *libc::__errno_location() = errno as c_int;
            -1
        }
    }
}

unsafe fn next_realpath_chk(
    pathname: *const c_char,
    resolved_path: *mut c_char,
    resolved_length: libc::size_t,
) -> *mut c_char {
    type Next = unsafe extern "C" fn(*const c_char, *mut c_char, libc::size_t) -> *mut c_char;
    let symbol = libc::dlsym(libc::RTLD_NEXT, b"__realpath_chk\0".as_ptr().cast());
    if symbol.is_null() {
        *libc::__errno_location() = libc::ENOSYS;
        return std::ptr::null_mut();
    }
    let function: Next = std::mem::transmute(symbol);
    function(pathname, resolved_path, resolved_length)
}

unsafe fn copy_resolved_path(
    path: Vec<u8>,
    resolved_path: *mut c_char,
    resolved_capacity: Option<usize>,
) -> *mut c_char {
    let bytes = path.as_slice();
    if resolved_capacity
        .map(|capacity| bytes.len() + 1 > capacity)
        .unwrap_or(false)
    {
        *libc::__errno_location() = libc::ENAMETOOLONG;
        return std::ptr::null_mut();
    }
    let destination = if resolved_path.is_null() {
        libc::malloc(bytes.len() + 1).cast::<c_char>()
    } else {
        resolved_path
    };
    if destination.is_null() {
        *libc::__errno_location() = libc::ENOMEM;
        return std::ptr::null_mut();
    }
    std::ptr::copy_nonoverlapping(bytes.as_ptr().cast::<c_char>(), destination, bytes.len());
    *destination.add(bytes.len()) = 0;
    destination
}

/// glibc resolves `realpath(3)` internally and can bypass the syscall hook.
/// Interpose it for virtual paths and leave ordinary host paths unchanged.
#[no_mangle]
pub unsafe extern "C" fn realpath(
    pathname: *const c_char,
    resolved_path: *mut c_char,
) -> *mut c_char {
    match dispatch_realpath(pathname) {
        RealpathDispatch::Forward => next_realpath(pathname, resolved_path),
        RealpathDispatch::Errno(errno) => {
            *libc::__errno_location() = errno as libc::c_int;
            std::ptr::null_mut()
        }
        RealpathDispatch::Handled(path) => copy_resolved_path(path, resolved_path, None),
    }
}

/// Fortified C callers (including IO500 pfind) call this symbol instead of
/// `realpath` when the destination array size is known at compile time.
#[no_mangle]
pub unsafe extern "C" fn __realpath_chk(
    pathname: *const c_char,
    resolved_path: *mut c_char,
    resolved_length: libc::size_t,
) -> *mut c_char {
    match dispatch_realpath(pathname) {
        RealpathDispatch::Forward => next_realpath_chk(pathname, resolved_path, resolved_length),
        RealpathDispatch::Errno(errno) => {
            *libc::__errno_location() = errno as libc::c_int;
            std::ptr::null_mut()
        }
        RealpathDispatch::Handled(path) => {
            copy_resolved_path(path, resolved_path, Some(resolved_length))
        }
    }
}

fn dispatch_syscall(
    num: c_long,
    a0: c_long,
    a1: c_long,
    a2: c_long,
    a3: c_long,
    a4: c_long,
    a5: c_long,
) -> DispatchResult {
    let Some(_guard) = InterceptGuard::enter() else {
        return DispatchResult::Forward;
    };
    if let Some(mount) = NAMESPACE_MOUNT.get() {
        if !unsafe { mount.should_dispatch(num, [a0, a1, a2, a3, a4, a5]) } {
            return DispatchResult::Forward;
        }

        let result = TOKIO_RUNTIME.try_with(|runtime| {
            runtime.block_on(unsafe { mount.dispatch(num, [a0, a1, a2, a3, a4, a5]) })
        });
        return match result {
            Ok(Ok(value)) => DispatchResult::Handled(value),
            Ok(Err(Error::ForwardToKernel)) | Err(_) => DispatchResult::Forward,
            Ok(Err(error)) => DispatchResult::Errno(errno_for_error(error)),
        };
    }
    // A memory syscall can arrive with libc's allocator lock already held.
    // Host-only calls must bypass Tokio, observation, and ApplicationAdmission
    // (which allocates an Arc); the recursion guard cannot release that outer
    // libc lock. Like namespace admission above, this path has no allocations.
    // Host bypasses are not filesystem-observation/counter events.
    let admitted = THREAD_CLIENT
        .try_with(|slot| {
            slot.borrow().0.as_ref().map_or(false, |client| unsafe {
                client.should_dispatch_syscall(num, [a0, a1, a2, a3, a4, a5])
            })
        })
        .unwrap_or(false);
    if !admitted {
        return DispatchResult::Forward;
    }
    let syscall_result = TOKIO_RUNTIME.try_with(|tokio| {
        THREAD_CLIENT
            .try_with(|slot| {
                let client = slot.borrow();
                let Some(client) = client.0.as_ref() else {
                    return Err(Error::ForwardToKernel);
                };
                let context = client.begin_syscall_observation(num, a0, a1, a2, a3, a4, a5);
                let observer = client.observer_handle();
                let hook_scope = observer.scope(
                    context,
                    ObservationKey {
                        component: ComponentId::SyscallIntercept,
                        stage: StageId::HookToClient,
                        kind: ObservationKind::Parent,
                    },
                );
                let result = tokio
                    .block_on(client.syscall_with_context(context, num, a0, a1, a2, a3, a4, a5));
                hook_scope.finish(observation_result(&result), 1, 0);
                Ok((observer, context, result))
            })
            .unwrap_or(Err(Error::ForwardToKernel))
    });

    let dispatch = match syscall_result {
        Ok(Ok((observer, context, result))) => {
            let translate_scope = observer.scope(
                context,
                ObservationKey {
                    component: ComponentId::SyscallIntercept,
                    stage: StageId::ResultTranslate,
                    kind: ObservationKind::ExclusiveWork,
                },
            );
            let dispatch = match result {
                Ok(result) => DispatchResult::Handled(result),
                Err(Error::ForwardToKernel) => DispatchResult::Forward,
                Err(error) => {
                    report_first_detailed_legofs_error(num, a2, error);
                    DispatchResult::Errno(errno_for_error(error))
                }
            };
            let result = match dispatch {
                DispatchResult::Handled(_) => ObservationResult::Success,
                DispatchResult::Forward => ObservationResult::Retry,
                DispatchResult::Errno(_) => ObservationResult::Error,
            };
            translate_scope.finish(result, 1, 0);
            dispatch
        }
        Ok(Err(Error::ForwardToKernel)) | Err(_) => DispatchResult::Forward,
        Ok(Err(error)) => {
            report_first_detailed_legofs_error(num, a2, error);
            DispatchResult::Errno(errno_for_error(error))
        }
    };
    if let DispatchResult::Errno(errno) = &dispatch {
        report_first_legofs_error(num, *errno);
    }
    dispatch
}

fn observation_result(result: &Result<c_long, Error>) -> ObservationResult {
    match result {
        Ok(_) => ObservationResult::Success,
        Err(Error::ForwardToKernel) => ObservationResult::Retry,
        Err(_) => ObservationResult::Error,
    }
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
type InterceptHookPoint = Option<
    extern "C" fn(
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
        result: &mut c_long,
    ) -> InterceptResult,
>;

#[cfg(all(
    not(test),
    any(
        target_arch = "x86",
        target_arch = "x86_64",
        all(target_arch = "riscv64", feature = "syscall-intercept-backend")
    )
))]
#[link(name = "syscall_intercept")]
extern "C" {
    static mut intercept_hook_point: InterceptHookPoint;
}

#[cfg(all(
    test,
    any(
        target_arch = "x86",
        target_arch = "x86_64",
        all(target_arch = "riscv64", feature = "syscall-intercept-backend")
    )
))]
#[allow(non_upper_case_globals)]
static mut intercept_hook_point: InterceptHookPoint = None;

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
extern "C" fn intercept_hook(
    num: c_long,
    a0: c_long,
    a1: c_long,
    a2: c_long,
    a3: c_long,
    a4: c_long,
    a5: c_long,
    result: &mut c_long,
) -> InterceptResult {
    // Unwinding across the `extern "C"` boundary is undefined behavior and
    // will abort. Catch any panic from the dispatch path and turn it into
    // ENOSYS, so a bug in the LegoFS client doesn't take down the host.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_syscall(num, a0, a1, a2, a3, a4, a5)
    }));
    let outcome = match outcome {
        Ok(o) => o,
        Err(_) => {
            log::error!("legofs intercept: panic in dispatch_syscall #{}", num);
            DispatchResult::Errno(libc::ENOSYS as c_long)
        }
    };
    match outcome {
        DispatchResult::Handled(syscall_result) => {
            *result = syscall_result;
            InterceptResult::Hook
        }
        DispatchResult::Forward => InterceptResult::Forward,
        DispatchResult::Errno(errno) => {
            *result = -errno;
            InterceptResult::Hook
        }
    }
}

// Keep the libc symbol layer enabled when the RISC-V syscall backend is in use.
// The syscall hook covers direct ecall sites, while glibc directory helpers mix
// internal calls around synthetic LegoFS descriptors that must stay inside the
// explicit opendir/readdir/dirfd wrappers below.
#[cfg(target_arch = "riscv64")]
mod riscv64_preload {
    use super::{dispatch_syscall, DispatchResult};
    use libc::{c_char, c_int, c_long, c_uint, c_ulong, c_void, mode_t, off_t, size_t, ssize_t};
    use once_cell::sync::Lazy;
    use std::collections::HashSet;
    use std::sync::Mutex;

    const LEGOFS_DIR_MAGIC: u64 = 0x4c45_474f_4653_4452; // "LEGOFSDR"

    struct LegofsDir {
        magic: u64,
        fd: c_int,
        buf: Vec<u8>,
        pos: usize,
        len: usize,
        current: libc::dirent,
    }

    static LEGOFS_DIRS: Lazy<Mutex<HashSet<usize>>> = Lazy::new(|| Mutex::new(HashSet::new()));

    unsafe fn set_errno(errno: c_long) {
        *libc::__errno_location() = errno as c_int;
    }

    unsafe fn raw_syscall(
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> c_long {
        libc::syscall(num, a0, a1, a2, a3, a4, a5) as c_long
    }

    unsafe fn dispatch_or_errno(
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> Option<c_long> {
        match dispatch_syscall(num, a0, a1, a2, a3, a4, a5) {
            DispatchResult::Handled(result) => Some(result),
            DispatchResult::Forward => None,
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                Some(-1)
            }
        }
    }

    unsafe fn dispatch_or_raw(
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        a4: c_long,
        a5: c_long,
    ) -> c_long {
        dispatch_or_errno(num, a0, a1, a2, a3, a4, a5)
            .unwrap_or_else(|| raw_syscall(num, a0, a1, a2, a3, a4, a5))
    }

    unsafe fn next_opendir(pathname: *const c_char) -> *mut libc::DIR {
        type Next = unsafe extern "C" fn(*const c_char) -> *mut libc::DIR;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"opendir\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return std::ptr::null_mut();
        }
        let func: Next = std::mem::transmute(sym);
        func(pathname)
    }

    unsafe fn next_readdir(dirp: *mut libc::DIR) -> *mut libc::dirent {
        type Next = unsafe extern "C" fn(*mut libc::DIR) -> *mut libc::dirent;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"readdir\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return std::ptr::null_mut();
        }
        let func: Next = std::mem::transmute(sym);
        func(dirp)
    }

    unsafe fn next_closedir(dirp: *mut libc::DIR) -> c_int {
        type Next = unsafe extern "C" fn(*mut libc::DIR) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"closedir\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(dirp)
    }

    unsafe fn next_dirfd(dirp: *mut libc::DIR) -> c_int {
        type Next = unsafe extern "C" fn(*mut libc::DIR) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"dirfd\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(dirp)
    }

    unsafe fn next_statvfs(pathname: *const c_char, statbuf: *mut libc::statvfs) -> c_int {
        type Next = unsafe extern "C" fn(*const c_char, *mut libc::statvfs) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"statvfs\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(pathname, statbuf)
    }

    unsafe fn next_statvfs64(pathname: *const c_char, statbuf: *mut libc::statvfs64) -> c_int {
        type Next = unsafe extern "C" fn(*const c_char, *mut libc::statvfs64) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"statvfs64\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(pathname, statbuf)
    }

    unsafe fn next_fstatvfs(fd: c_int, statbuf: *mut libc::statvfs) -> c_int {
        type Next = unsafe extern "C" fn(c_int, *mut libc::statvfs) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"fstatvfs\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(fd, statbuf)
    }

    unsafe fn next_fstatvfs64(fd: c_int, statbuf: *mut libc::statvfs64) -> c_int {
        type Next = unsafe extern "C" fn(c_int, *mut libc::statvfs64) -> c_int;
        let sym = libc::dlsym(libc::RTLD_NEXT, b"fstatvfs64\0".as_ptr() as *const c_char);
        if sym.is_null() {
            set_errno(libc::ENOSYS as c_long);
            return -1;
        }
        let func: Next = std::mem::transmute(sym);
        func(fd, statbuf)
    }

    fn as_statfs64(source: &libc::statfs) -> libc::statfs64 {
        let mut target = unsafe { std::mem::zeroed::<libc::statfs64>() };
        target.f_type = source.f_type;
        target.f_bsize = source.f_bsize;
        target.f_blocks = source.f_blocks as _;
        target.f_bfree = source.f_bfree as _;
        target.f_bavail = source.f_bavail as _;
        target.f_files = source.f_files as _;
        target.f_ffree = source.f_ffree as _;
        target.f_fsid = source.f_fsid;
        target.f_namelen = source.f_namelen;
        target.f_frsize = source.f_frsize;
        target.f_flags = source.f_flags;
        target.f_spare = source.f_spare;
        target
    }

    fn as_statvfs(source: &libc::statfs) -> libc::statvfs {
        let mut target = unsafe { std::mem::zeroed::<libc::statvfs>() };
        target.f_bsize = source.f_bsize as c_ulong;
        target.f_frsize = if source.f_frsize > 0 {
            source.f_frsize as c_ulong
        } else {
            source.f_bsize as c_ulong
        };
        target.f_blocks = source.f_blocks as _;
        target.f_bfree = source.f_bfree as _;
        target.f_bavail = source.f_bavail as _;
        target.f_files = source.f_files as _;
        target.f_ffree = source.f_ffree as _;
        target.f_favail = source.f_ffree as _;
        target.f_flag = source.f_flags as c_ulong;
        target.f_namemax = source.f_namelen as c_ulong;
        target
    }

    fn as_statvfs64(source: &libc::statfs) -> libc::statvfs64 {
        let mut target = unsafe { std::mem::zeroed::<libc::statvfs64>() };
        target.f_bsize = source.f_bsize as c_ulong;
        target.f_frsize = if source.f_frsize > 0 {
            source.f_frsize as c_ulong
        } else {
            source.f_bsize as c_ulong
        };
        target.f_blocks = source.f_blocks as _;
        target.f_bfree = source.f_bfree as _;
        target.f_bavail = source.f_bavail as _;
        target.f_files = source.f_files as _;
        target.f_ffree = source.f_ffree as _;
        target.f_favail = source.f_ffree as _;
        target.f_flag = source.f_flags as c_ulong;
        target.f_namemax = source.f_namelen as c_ulong;
        target
    }

    fn is_legofs_dir(dirp: *mut libc::DIR) -> bool {
        !dirp.is_null()
            && LEGOFS_DIRS
                .lock()
                .map(|dirs| dirs.contains(&(dirp as usize)))
                .unwrap_or(false)
    }

    unsafe fn decode_linux_dirent64(dir: &mut LegofsDir) -> Option<*mut libc::dirent> {
        loop {
            if dir.pos >= dir.len {
                let n = dispatch_or_errno(
                    libc::SYS_getdents64,
                    dir.fd as c_long,
                    dir.buf.as_mut_ptr() as c_long,
                    dir.buf.len() as c_long,
                    0,
                    0,
                    0,
                )?;
                if n < 0 {
                    return None;
                }
                if n == 0 {
                    return None;
                }
                dir.pos = 0;
                dir.len = n as usize;
            }

            if dir.len.saturating_sub(dir.pos) < 19 {
                return None;
            }
            let base = dir.buf.as_ptr().add(dir.pos);
            let ino = std::ptr::read_unaligned(base as *const u64);
            let off = std::ptr::read_unaligned(base.add(8) as *const i64);
            let reclen = std::ptr::read_unaligned(base.add(16) as *const u16) as usize;
            if reclen < 19 || dir.pos + reclen > dir.len {
                return None;
            }
            let dtype = *base.add(18);
            let name_src = base.add(19);
            let name_room = reclen - 19;
            let name_len = (0..name_room)
                .find(|i| *name_src.add(*i) == 0)
                .unwrap_or(name_room)
                .min(dir.current.d_name.len().saturating_sub(1));

            dir.current = std::mem::zeroed();
            dir.current.d_ino = ino as _;
            dir.current.d_off = off as _;
            dir.current.d_reclen = reclen as _;
            dir.current.d_type = dtype as _;
            for i in 0..name_len {
                dir.current.d_name[i] = *name_src.add(i) as c_char;
            }

            dir.pos += reclen;
            return Some(&mut dir.current as *mut libc::dirent);
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn open(pathname: *const c_char, flags: c_int, mode: mode_t) -> c_int {
        dispatch_or_raw(
            libc::SYS_openat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            flags as c_long,
            mode as c_long,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn open64(pathname: *const c_char, flags: c_int, mode: mode_t) -> c_int {
        open(pathname, flags, mode)
    }

    #[no_mangle]
    pub unsafe extern "C" fn openat(
        dirfd: c_int,
        pathname: *const c_char,
        flags: c_int,
        mode: mode_t,
    ) -> c_int {
        dispatch_or_raw(
            libc::SYS_openat,
            dirfd as c_long,
            pathname as c_long,
            flags as c_long,
            mode as c_long,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn openat64(
        dirfd: c_int,
        pathname: *const c_char,
        flags: c_int,
        mode: mode_t,
    ) -> c_int {
        openat(dirfd, pathname, flags, mode)
    }

    #[no_mangle]
    pub unsafe extern "C" fn creat(pathname: *const c_char, mode: mode_t) -> c_int {
        open(
            pathname,
            libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
            mode,
        )
    }

    #[no_mangle]
    pub unsafe extern "C" fn creat64(pathname: *const c_char, mode: mode_t) -> c_int {
        creat(pathname, mode)
    }

    #[no_mangle]
    pub unsafe extern "C" fn close(fd: c_int) -> c_int {
        dispatch_or_raw(libc::SYS_close, fd as c_long, 0, 0, 0, 0, 0) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn dup(oldfd: c_int) -> c_int {
        dispatch_or_raw(libc::SYS_dup, oldfd as c_long, 0, 0, 0, 0, 0) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn dup2(oldfd: c_int, newfd: c_int) -> c_int {
        dispatch_or_raw(libc::SYS_dup3, oldfd as c_long, newfd as c_long, 0, 0, 0, 0) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn dup3(oldfd: c_int, newfd: c_int, flags: c_int) -> c_int {
        dispatch_or_raw(
            libc::SYS_dup3,
            oldfd as c_long,
            newfd as c_long,
            flags as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn read(fd: c_int, buf: *mut c_void, count: size_t) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_read,
            fd as c_long,
            buf as c_long,
            count as c_long,
            0,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn write(fd: c_int, buf: *const c_void, count: size_t) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_write,
            fd as c_long,
            buf as c_long,
            count as c_long,
            0,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn pread(
        fd: c_int,
        buf: *mut c_void,
        count: size_t,
        offset: off_t,
    ) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_pread64,
            fd as c_long,
            buf as c_long,
            count as c_long,
            offset as c_long,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn pread64(
        fd: c_int,
        buf: *mut c_void,
        count: size_t,
        offset: off_t,
    ) -> ssize_t {
        pread(fd, buf, count, offset)
    }

    #[no_mangle]
    pub unsafe extern "C" fn pwrite(
        fd: c_int,
        buf: *const c_void,
        count: size_t,
        offset: off_t,
    ) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_pwrite64,
            fd as c_long,
            buf as c_long,
            count as c_long,
            offset as c_long,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn pwrite64(
        fd: c_int,
        buf: *const c_void,
        count: size_t,
        offset: off_t,
    ) -> ssize_t {
        pwrite(fd, buf, count, offset)
    }

    #[no_mangle]
    pub unsafe extern "C" fn fsync(fd: c_int) -> c_int {
        dispatch_or_raw(libc::SYS_fsync, fd as c_long, 0, 0, 0, 0, 0) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn fdatasync(fd: c_int) -> c_int {
        dispatch_or_raw(libc::SYS_fdatasync, fd as c_long, 0, 0, 0, 0, 0) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn lseek(fd: c_int, offset: off_t, whence: c_int) -> off_t {
        dispatch_or_raw(
            libc::SYS_lseek,
            fd as c_long,
            offset as c_long,
            whence as c_long,
            0,
            0,
            0,
        ) as off_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn lseek64(fd: c_int, offset: off_t, whence: c_int) -> off_t {
        lseek(fd, offset, whence)
    }

    #[no_mangle]
    pub unsafe extern "C" fn statfs(pathname: *const c_char, statbuf: *mut libc::statfs) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        dispatch_or_raw(
            libc::SYS_statfs,
            pathname as c_long,
            statbuf as c_long,
            0,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn statfs64(
        pathname: *const c_char,
        statbuf: *mut libc::statfs64,
    ) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        let rc = statfs(pathname, &mut source);
        if rc == 0 {
            std::ptr::write(statbuf, as_statfs64(&source));
        }
        rc
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatfs(fd: c_int, statbuf: *mut libc::statfs) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        dispatch_or_raw(
            libc::SYS_fstatfs,
            fd as c_long,
            statbuf as c_long,
            0,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatfs64(fd: c_int, statbuf: *mut libc::statfs64) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        let rc = fstatfs(fd, &mut source);
        if rc == 0 {
            std::ptr::write(statbuf, as_statfs64(&source));
        }
        rc
    }

    #[no_mangle]
    pub unsafe extern "C" fn statvfs(
        pathname: *const c_char,
        statbuf: *mut libc::statvfs,
    ) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        match dispatch_syscall(
            libc::SYS_statfs,
            pathname as c_long,
            &mut source as *mut libc::statfs as c_long,
            0,
            0,
            0,
            0,
        ) {
            DispatchResult::Handled(result) => {
                if result == 0 {
                    std::ptr::write(statbuf, as_statvfs(&source));
                }
                result as c_int
            }
            DispatchResult::Forward => next_statvfs(pathname, statbuf),
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                -1
            }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn statvfs64(
        pathname: *const c_char,
        statbuf: *mut libc::statvfs64,
    ) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        match dispatch_syscall(
            libc::SYS_statfs,
            pathname as c_long,
            &mut source as *mut libc::statfs as c_long,
            0,
            0,
            0,
            0,
        ) {
            DispatchResult::Handled(result) => {
                if result == 0 {
                    std::ptr::write(statbuf, as_statvfs64(&source));
                }
                result as c_int
            }
            DispatchResult::Forward => next_statvfs64(pathname, statbuf),
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                -1
            }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatvfs(fd: c_int, statbuf: *mut libc::statvfs) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        match dispatch_syscall(
            libc::SYS_fstatfs,
            fd as c_long,
            &mut source as *mut libc::statfs as c_long,
            0,
            0,
            0,
            0,
        ) {
            DispatchResult::Handled(result) => {
                if result == 0 {
                    std::ptr::write(statbuf, as_statvfs(&source));
                }
                result as c_int
            }
            DispatchResult::Forward => next_fstatvfs(fd, statbuf),
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                -1
            }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatvfs64(fd: c_int, statbuf: *mut libc::statvfs64) -> c_int {
        if statbuf.is_null() {
            set_errno(libc::EFAULT as c_long);
            return -1;
        }
        let mut source = std::mem::zeroed::<libc::statfs>();
        match dispatch_syscall(
            libc::SYS_fstatfs,
            fd as c_long,
            &mut source as *mut libc::statfs as c_long,
            0,
            0,
            0,
            0,
        ) {
            DispatchResult::Handled(result) => {
                if result == 0 {
                    std::ptr::write(statbuf, as_statvfs64(&source));
                }
                result as c_int
            }
            DispatchResult::Forward => next_fstatvfs64(fd, statbuf),
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                -1
            }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn stat(pathname: *const c_char, statbuf: *mut libc::stat) -> c_int {
        dispatch_or_raw(
            libc::SYS_newfstatat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            statbuf as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn stat64(pathname: *const c_char, statbuf: *mut libc::stat) -> c_int {
        stat(pathname, statbuf)
    }

    #[no_mangle]
    pub unsafe extern "C" fn lstat(pathname: *const c_char, statbuf: *mut libc::stat) -> c_int {
        dispatch_or_raw(
            libc::SYS_newfstatat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            statbuf as c_long,
            libc::AT_SYMLINK_NOFOLLOW as c_long,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn lstat64(pathname: *const c_char, statbuf: *mut libc::stat) -> c_int {
        lstat(pathname, statbuf)
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatat(
        dirfd: c_int,
        pathname: *const c_char,
        statbuf: *mut libc::stat,
        flags: c_int,
    ) -> c_int {
        dispatch_or_raw(
            libc::SYS_newfstatat,
            dirfd as c_long,
            pathname as c_long,
            statbuf as c_long,
            flags as c_long,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn fstatat64(
        dirfd: c_int,
        pathname: *const c_char,
        statbuf: *mut libc::stat,
        flags: c_int,
    ) -> c_int {
        fstatat(dirfd, pathname, statbuf, flags)
    }

    #[no_mangle]
    pub unsafe extern "C" fn newfstatat(
        dirfd: c_int,
        pathname: *const c_char,
        statbuf: *mut libc::stat,
        flags: c_int,
    ) -> c_int {
        fstatat(dirfd, pathname, statbuf, flags)
    }

    #[no_mangle]
    pub unsafe extern "C" fn mkdir(pathname: *const c_char, mode: mode_t) -> c_int {
        dispatch_or_raw(
            libc::SYS_mkdirat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            mode as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn mkdirat(dirfd: c_int, pathname: *const c_char, mode: mode_t) -> c_int {
        dispatch_or_raw(
            libc::SYS_mkdirat,
            dirfd as c_long,
            pathname as c_long,
            mode as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn unlink(pathname: *const c_char) -> c_int {
        dispatch_or_raw(
            libc::SYS_unlinkat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            0,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn unlinkat(
        dirfd: c_int,
        pathname: *const c_char,
        flags: c_int,
    ) -> c_int {
        dispatch_or_raw(
            libc::SYS_unlinkat,
            dirfd as c_long,
            pathname as c_long,
            flags as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn rmdir(pathname: *const c_char) -> c_int {
        dispatch_or_raw(
            libc::SYS_unlinkat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            libc::AT_REMOVEDIR as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn access(pathname: *const c_char, mode: c_int) -> c_int {
        dispatch_or_raw(
            libc::SYS_faccessat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            mode as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn faccessat(
        dirfd: c_int,
        pathname: *const c_char,
        mode: c_int,
        flags: c_int,
    ) -> c_int {
        dispatch_or_raw(
            libc::SYS_faccessat,
            dirfd as c_long,
            pathname as c_long,
            mode as c_long,
            flags as c_long,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn readlink(
        pathname: *const c_char,
        buf: *mut c_char,
        bufsiz: size_t,
    ) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_readlinkat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            buf as c_long,
            bufsiz as c_long,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn readlinkat(
        dirfd: c_int,
        pathname: *const c_char,
        buf: *mut c_char,
        bufsiz: size_t,
    ) -> ssize_t {
        dispatch_or_raw(
            libc::SYS_readlinkat,
            dirfd as c_long,
            pathname as c_long,
            buf as c_long,
            bufsiz as c_long,
            0,
            0,
        ) as ssize_t
    }

    #[no_mangle]
    pub unsafe extern "C" fn getdents64(fd: c_int, dirp: *mut c_void, count: size_t) -> c_int {
        dispatch_or_raw(
            libc::SYS_getdents64,
            fd as c_long,
            dirp as c_long,
            count as c_long,
            0,
            0,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn statx(
        dirfd: c_int,
        pathname: *const c_char,
        flags: c_int,
        mask: c_uint,
        statxbuf: *mut legofs_common::metadata::metadata::LinuxStatx,
    ) -> c_int {
        dispatch_or_raw(
            libc::SYS_statx,
            dirfd as c_long,
            pathname as c_long,
            flags as c_long,
            mask as c_long,
            statxbuf as c_long,
            0,
        ) as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn opendir(pathname: *const c_char) -> *mut libc::DIR {
        match dispatch_syscall(
            libc::SYS_openat,
            libc::AT_FDCWD as c_long,
            pathname as c_long,
            (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) as c_long,
            0,
            0,
            0,
        ) {
            DispatchResult::Handled(fd) => {
                let dir = Box::new(LegofsDir {
                    magic: LEGOFS_DIR_MAGIC,
                    fd: fd as c_int,
                    buf: vec![0u8; 8192],
                    pos: 0,
                    len: 0,
                    current: std::mem::zeroed(),
                });
                let ptr = Box::into_raw(dir) as *mut libc::DIR;
                if let Ok(mut dirs) = LEGOFS_DIRS.lock() {
                    dirs.insert(ptr as usize);
                }
                ptr
            }
            DispatchResult::Forward => next_opendir(pathname),
            DispatchResult::Errno(errno) => {
                set_errno(errno);
                std::ptr::null_mut()
            }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn readdir(dirp: *mut libc::DIR) -> *mut libc::dirent {
        if !is_legofs_dir(dirp) {
            return next_readdir(dirp);
        }
        let dir = &mut *(dirp as *mut LegofsDir);
        if dir.magic != LEGOFS_DIR_MAGIC {
            set_errno(libc::EBADF as c_long);
            return std::ptr::null_mut();
        }
        decode_linux_dirent64(dir).unwrap_or(std::ptr::null_mut())
    }

    #[no_mangle]
    pub unsafe extern "C" fn readdir64(dirp: *mut libc::DIR) -> *mut libc::dirent64 {
        readdir(dirp) as *mut libc::dirent64
    }

    #[no_mangle]
    pub unsafe extern "C" fn closedir(dirp: *mut libc::DIR) -> c_int {
        if !is_legofs_dir(dirp) {
            return next_closedir(dirp);
        }
        if let Ok(mut dirs) = LEGOFS_DIRS.lock() {
            dirs.remove(&(dirp as usize));
        }
        let dir = Box::from_raw(dirp as *mut LegofsDir);
        let rc = dispatch_or_raw(libc::SYS_close, dir.fd as c_long, 0, 0, 0, 0, 0);
        drop(dir);
        rc as c_int
    }

    #[no_mangle]
    pub unsafe extern "C" fn dirfd(dirp: *mut libc::DIR) -> c_int {
        if !is_legofs_dir(dirp) {
            return next_dirfd(dirp);
        }
        let dir = &mut *(dirp as *mut LegofsDir);
        if dir.magic != LEGOFS_DIR_MAGIC {
            set_errno(libc::EBADF as c_long);
            return -1;
        }
        dir.fd
    }
}
