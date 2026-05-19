#[macro_use]
extern crate log;

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use ctor::{ctor, dtor};
use once_cell::sync::{Lazy, OnceCell};
use std::sync::RwLock;

use libc::c_long;

use badfs_client::BadfsClient;
use badfs_common::error::Error;

static CLIENT: Lazy<RwLock<Option<BadfsClient>>> = Lazy::new(|| RwLock::new(None));
static LOGGER_INITED: OnceCell<()> = OnceCell::new();
static TASK_COUNT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    // thread local tokio runtime, blocking when there is a async request
    static TOKIO_RUNTIME: Lazy<tokio::runtime::Runtime> = Lazy::new(||{
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    });
    // only intercept the initial thread, filter out threads spawned by ourselves
    static ENABLE_INTERCEPT: Cell<bool> = Cell::new(false);
    // forbid recursive interception
    static INTERCEPTED: Cell<bool> = Cell::new(false);
}

#[ctor]
fn init() {
    LOGGER_INITED.get_or_init(|| {
        badfs_common::telemetry::init("badfs-intercept");
        info!(
            "telemetry subscriber installed.(thread_id: {:?})",
            std::thread::current().id()
        );
    });

    //create a new client in a really thread-safe way
    let mut guard = CLIENT.write().unwrap();
    if let None = *guard {
        let connected = TOKIO_RUNTIME.with(|tokio| {
            tokio.block_on(async {
                match BadfsClient::new().await {
                    Ok(client) => {
                        info!(
                            "Badfs Client has initialized.(thread_id: {:?})",
                            std::thread::current().id()
                        );
                        Some(client)
                    }
                    Err(e) => {
                        log::warn!(
                            "badfs: client init failed ({:?}); intercept disabled, syscalls forwarded to kernel",
                            e
                        );
                        None
                    }
                }
            })
        });
        if let Some(client) = connected {
            *guard = Some(client);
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

#[dtor]
fn destroy() {
    let _ = ENABLE_INTERCEPT.try_with(|enable| enable.set(false));
    uninstall_backend();
    let mut guard = CLIENT.write().unwrap();
    *guard = None;
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
fn install_backend() {
    unsafe {
        intercept_hook_point = Some(intercept_hook);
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
        "badfs-intercept has no syscall backend for this architecture.(thread_id: {:?})",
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
        if !ENABLE_INTERCEPT.with(|f| f.get()) || INTERCEPTED.with(|f| f.get()) {
            return None;
        }
        INTERCEPTED.with(|f| f.set(true));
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

    // trace!("{},{},{},{},{},{},{}", num, a0, a1, a2, a3, a4, a5);
    let syscall_result = TOKIO_RUNTIME.try_with(|tokio| {
        tokio.block_on(async {
            let guard = CLIENT.read().unwrap();
            let Some(client) = guard.as_ref() else {
                return Err(Error::ForwardToKernel);
            };
            client.syscall(num, a0, a1, a2, a3, a4, a5).await
        })
    });

    match syscall_result {
        Ok(Ok(result)) => DispatchResult::Handled(result),
        Ok(Err(Error::ForwardToKernel)) | Err(_) => DispatchResult::Forward,
        Ok(Err(error)) => DispatchResult::Errno(errno_for_error(error)),
    }
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "riscv64", feature = "syscall-intercept-backend")
))]
#[link(name = "syscall_intercept")]
extern "C" {
    static mut intercept_hook_point: Option<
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
}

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
    // ENOSYS, so a bug in the BadFS client doesn't take down the host.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_syscall(num, a0, a1, a2, a3, a4, a5)
    }));
    let outcome = match outcome {
        Ok(o) => o,
        Err(_) => {
            log::error!("badfs intercept: panic in dispatch_syscall #{}", num);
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

#[cfg(all(target_arch = "riscv64", not(feature = "syscall-intercept-backend")))]
mod riscv64_preload {
    use super::{dispatch_syscall, DispatchResult};
    use libc::{c_char, c_int, c_long, c_void, mode_t, off_t, size_t, ssize_t};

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
}
