mod rpc;

use badfs_common::cred::Cred;
use badfs_common::fabric::{FabricBlockHandle, FabricEndpoint, FabricKind, FabricSession};
use badfs_common::locks::{LockKind, LockScope};
use badfs_common::rpc::*;
use badfs_common::txnlog::{TxnLog, TxnOp};
use libc::c_long;
use tarpc::tokio_serde::formats::Bincode;

use badfs_common::distributor::{ConsistentHashDistributor, Distributor, SimpleHashDistributor};

use badfs_common::data::data::BLOCK_SIZE;
use badfs_common::error::Error;
use badfs_common::error::Error::ForwardToKernel;
use badfs_common::fd_table::fd_table::HashmapFDTable;
use badfs_common::fd_table::fd_wrapper::{FileDescriptorManager, FileDescriptorWrapper};
use badfs_common::file::{FileType, OpenDir, OpenFile, SomethingOpen};
use badfs_common::metadata::metadata::Metadata;
use libc::{c_char, c_int, mode_t};
use std::ffi::CStr;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

type Result<U> = std::result::Result<U, badfs_common::error::Error>;

/// Optional client-side mapping of a fabric device. When the server is backed
/// by a real CXL/DAX device, the client maps the same device once and serves
/// fabric block I/O locally instead of round-tripping through RPC.
struct FabricMapping {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for FabricMapping {}
unsafe impl Sync for FabricMapping {}

impl FabricMapping {
    fn try_open(path: &str, len: u64) -> Option<Self> {
        if len == 0 {
            return None;
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .ok()?;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len as usize,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return None;
        }
        // Mapping outlives the File handle.
        drop(file);
        Some(Self {
            ptr: ptr as *mut u8,
            len: len as usize,
        })
    }

    unsafe fn read(&self, offset: u64, length: usize) -> Option<Vec<u8>> {
        let off = offset as usize;
        if off + length > self.len {
            return None;
        }
        let mut out = vec![0u8; length];
        std::ptr::copy_nonoverlapping(self.ptr.add(off), out.as_mut_ptr(), length);
        Some(out)
    }

    unsafe fn write(&self, offset: u64, data: &[u8]) -> Option<()> {
        let off = offset as usize;
        if off + data.len() > self.len {
            return None;
        }
        std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(off), data.len());
        Some(())
    }
}

impl Drop for FabricMapping {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
        }
    }
}

pub struct BadfsConfig {
    pub server_address: Vec<String>,
    pub base_path: String,
}

impl BadfsConfig {
    fn new() -> Self {
        let server_address = std::env::var("BADFS_SERVERS")
            .ok()
            .map(|servers| {
                servers
                    .split(',')
                    .filter_map(|server| {
                        let server = server.trim();
                        if server.is_empty() {
                            None
                        } else {
                            Some(server.to_owned())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|servers| !servers.is_empty())
            .unwrap_or_else(|| vec!["127.0.0.1:3345".into()]);
        let base_path =
            std::env::var("BADFS_BASE_PATH").unwrap_or_else(|_| "/storage/io500-test".to_string());
        BadfsConfig {
            server_address,
            base_path,
        }
    }
}

pub struct BadfsClient {
    clients: Vec<BadfsServiceClient>,
    #[allow(dead_code)]
    fabric_sessions: Vec<FabricSession>,
    fabric_mappings: Vec<Option<Arc<FabricMapping>>>,
    base_path: String,
    fd_table: HashmapFDTable,
    distributor: Box<dyn Distributor>,
    cred: Cred,
    owner: u64,
    txnlog: Option<Arc<TxnLog>>,
}

/// Client identity used by the server's lock manager and open-set. Combines
/// the host pid with a random per-process nonce so two badfs clients on the
/// same machine don't share lock state.
fn make_owner_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering as O};
    static NONCE: AtomicU64 = AtomicU64::new(0);
    let nonce = NONCE.fetch_add(1, O::Relaxed);
    let pid = std::process::id() as u64;
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    (pid << 32) ^ (t.rotate_left(7)) ^ nonce
}

impl BadfsClient {
    pub async fn new() -> Result<Self> {
        let config = BadfsConfig::new();
        // Connect to every configured server, surfacing the first failure as a
        // typed error rather than panicking. The intercept crate's library
        // ctor relies on this: a misconfigured BADFS_SERVERS environment must
        // not crash the host process.
        let mut result = Vec::new();
        for server_address in &config.server_address {
            let stream = match tokio::net::TcpStream::connect(server_address).await {
                Ok(s) => s,
                Err(e) => {
                    log::warn!(
                        "badfs: cannot reach server {}: {}; declining intercept",
                        server_address,
                        e
                    );
                    return Err(Error::Errno(libc::ENETUNREACH));
                }
            };
            let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
            result
                .push(BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn());
        }

        let fabric_sessions: Vec<FabricSession> = futures::future::join_all(
            result
                .iter()
                .map(|client| client.connect_fabric(Self::new_context(), FabricEndpoint::cxl())),
        )
        .await
        .into_iter()
        .map(|session| session.unwrap())
        .collect();

        let fabric_mappings: Vec<Option<Arc<FabricMapping>>> = fabric_sessions
            .iter()
            .map(|s| match (&s.device_path, s.device_size) {
                (Some(path), size) if size > 0 => FabricMapping::try_open(path, size).map(Arc::new),
                _ => None,
            })
            .collect();

        let distributor: Box<dyn Distributor> = match std::env::var("BADFS_DISTRIBUTOR")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "consistent" | "ring" => Box::new(ConsistentHashDistributor::with_default_replication(
                config.server_address.len(),
            )),
            _ => Box::new(SimpleHashDistributor::new(config.server_address.len())),
        };

        let owner = make_owner_id();
        let txnlog =
            std::env::var("BADFS_TXN_LOG")
                .ok()
                .and_then(|path| match TxnLog::open(path.into()) {
                    Ok((log, pending)) => {
                        let log = Arc::new(log);
                        if !pending.is_empty() {
                            Self::replay_pending(
                                &result,
                                &distributor,
                                &Cred::from_current_process(),
                                &log,
                                pending,
                            );
                        }
                        Some(log)
                    }
                    Err(e) => {
                        log::warn!("could not open transaction log: {}", e);
                        None
                    }
                });

        Ok(BadfsClient {
            clients: result,
            fabric_sessions,
            fabric_mappings,
            base_path: config.base_path.to_owned(),
            fd_table: HashmapFDTable::new(),
            distributor,
            cred: Cred::from_current_process(),
            owner,
            txnlog,
        })
    }

    /// Best-effort: drive every uncommitted transaction to completion. We
    /// reuse the live client connections; if the call fails the next replay
    /// will retry. Idempotency: `remove_metadata` and `rename` both succeed
    /// silently if the source already moved.
    fn replay_pending(
        clients: &Vec<BadfsServiceClient>,
        distributor: &Box<dyn Distributor>,
        cred: &Cred,
        log: &Arc<TxnLog>,
        pending: Vec<(u64, TxnOp)>,
    ) {
        let rt = match tokio::runtime::Handle::try_current() {
            Ok(h) => h,
            Err(_) => return,
        };
        for (txn_id, op) in pending {
            let log = log.clone();
            let clients = clients.clone();
            let host = match &op {
                TxnOp::UnlinkAll { path } => distributor.locate_data(path),
                TxnOp::Rename { from, .. } => distributor.locate_data(from),
            };
            let cred = cred.clone();
            rt.spawn(async move {
                let mut cx = tarpc::context::current();
                cx.deadline = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
                let ok = match op {
                    TxnOp::UnlinkAll { path } => {
                        let _ = futures::future::join_all(clients.iter().map(|client| {
                            client.remove_file_block(cx, cred.clone(), path.clone())
                        }))
                        .await;
                        clients[host]
                            .remove_metadata(cx, cred.clone(), path.clone())
                            .await
                            .is_ok()
                    }
                    TxnOp::Rename { from, to } => clients[host]
                        .rename(cx, cred.clone(), from.clone(), to.clone())
                        .await
                        .is_ok(),
                };
                if ok {
                    let _ = log.commit(txn_id);
                }
            });
        }
    }

    fn cred(&self) -> Cred {
        self.cred.clone()
    }

    fn fabric_mapping_for(
        &self,
        client_id: usize,
        handle: &FabricBlockHandle,
    ) -> Option<Arc<FabricMapping>> {
        if handle.kind != FabricKind::Cxl {
            return None;
        }
        self.fabric_mappings.get(client_id).and_then(|m| m.clone())
    }

    fn new_context() -> tarpc::context::Context {
        let mut cx = tarpc::context::current();
        cx.deadline = SystemTime::now() + Duration::from_secs(3600);
        cx
    }

    fn context(&self) -> tarpc::context::Context {
        Self::new_context()
    }

    fn get_inner_path<'a>(&self, path: &'a str) -> Option<&'a str> {
        if path.len() >= self.base_path.len() {
            if path
                .chars()
                .take(self.base_path.len())
                .zip(self.base_path.chars())
                .fold(true, |b, (c1, c2)| b && c1 == c2)
            {
                let mut inner = path.split_at(self.base_path.len()).1;
                // Strip a trailing slash so the path used as a server-side key
                // and the path passed through get_parent_path agrees regardless
                // of whether the caller wrote "/dir" or "/dir/".
                while inner.len() > 1 && inner.ends_with('/') {
                    inner = &inner[..inner.len() - 1];
                }
                // Map empty (caller path == base path exactly) to "/" so the
                // server's root metadata is referenced.
                if inner.is_empty() {
                    inner = "/";
                }
                return Some(inner);
            }
        }
        None
    }

    fn is_syscall(num: c_long, syscall: Option<c_long>) -> bool {
        syscall.map(|syscall| syscall == num).unwrap_or(false)
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_open() -> Option<c_long> {
        Some(libc::SYS_open as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_open() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_creat() -> Option<c_long> {
        Some(libc::SYS_creat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_creat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_unlink() -> Option<c_long> {
        Some(libc::SYS_unlink as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_unlink() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_rmdir() -> Option<c_long> {
        Some(libc::SYS_rmdir as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_rmdir() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_mkdir() -> Option<c_long> {
        Some(libc::SYS_mkdir as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_mkdir() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_stat() -> Option<c_long> {
        Some(libc::SYS_stat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_stat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_lstat() -> Option<c_long> {
        Some(libc::SYS_lstat as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_lstat() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_access() -> Option<c_long> {
        Some(libc::SYS_access as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_access() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_readlink() -> Option<c_long> {
        Some(libc::SYS_readlink as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_readlink() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_getdents() -> Option<c_long> {
        Some(libc::SYS_getdents as c_long)
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_getdents() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_rename() -> Option<c_long> {
        Some(libc::SYS_rename as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_rename() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_truncate() -> Option<c_long> {
        Some(libc::SYS_truncate as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_truncate() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_chmod() -> Option<c_long> {
        Some(libc::SYS_chmod as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_chmod() -> Option<c_long> {
        None
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    fn legacy_sys_chown() -> Option<c_long> {
        Some(libc::SYS_chown as c_long)
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    fn legacy_sys_chown() -> Option<c_long> {
        None
    }

    pub async fn syscall(
        &self,
        num: c_long,
        a0: c_long,
        a1: c_long,
        a2: c_long,
        a3: c_long,
        _a4: c_long,
        _a5: c_long,
    ) -> Result<c_long> {
        if Self::is_syscall(num, Self::legacy_sys_open()) {
            return self
                .open_at(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_openat as c_long {
            return self
                .open_at(self.convert_cstr_to_path(a1 as _)?, a2 as _, a3 as _)
                .await;
        }
        if num == libc::SYS_close as c_long {
            return self.close(a0 as _).await;
        }
        if num == libc::SYS_read as c_long {
            return self.read_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_write as c_long {
            return self.write_by_fd(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_dup as c_long {
            return self.dup(a0 as _);
        }
        if num == libc::SYS_dup3 as c_long {
            return self.dup3(a0 as _, a1 as _);
        }
        if Self::is_syscall(num, Self::legacy_sys_creat()) {
            return self
                .open_at(
                    self.convert_cstr_to_path(a0 as _)?,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
                    a1 as _,
                )
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_unlink()) {
            return self.unlink_at(self.convert_cstr_to_path(a0 as _)?).await;
        }
        if num == libc::SYS_unlinkat as c_long {
            return self.unlink_at(self.convert_cstr_to_path(a1 as _)?).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_rmdir()) {
            return self.unlink_at(self.convert_cstr_to_path(a0 as _)?).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_mkdir()) {
            return self
                .mkdir(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_mkdirat as c_long {
            return self
                .mkdir(self.convert_cstr_to_path(a1 as _)?, a2 as _)
                .await;
        }
        if num == libc::SYS_lseek as c_long {
            return self.lseek(a0 as _, a1 as _, a2 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_stat()) {
            return self
                .stat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_lstat()) {
            return self
                .fstatat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_newfstatat as c_long {
            return self
                .fstatat(self.convert_cstr_to_path(a1 as _)?, a2 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_access()) {
            return self
                .faccessat(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_faccessat as c_long {
            return self
                .faccessat(self.convert_cstr_to_path(a1 as _)?, a2 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_getdents())
            || num == libc::SYS_getdents64 as c_long
        {
            return self.getdents64(a0 as _, a1 as _, a2 as _);
        }
        if Self::is_syscall(num, Self::legacy_sys_readlink()) {
            return self
                .readlinkat(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_readlinkat as c_long {
            return self
                .readlinkat(self.convert_cstr_to_path(a1 as _)?, a2 as _, a3 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_rename()) {
            return self
                .rename(
                    self.convert_cstr_to_path(a0 as _)?,
                    self.convert_cstr_to_path(a1 as _)?,
                )
                .await;
        }
        if num == libc::SYS_renameat as c_long {
            return self
                .rename(
                    self.convert_cstr_to_path(a1 as _)?,
                    self.convert_cstr_to_path(a3 as _)?,
                )
                .await;
        }
        if num == libc::SYS_renameat2 as c_long {
            return self
                .rename(
                    self.convert_cstr_to_path(a1 as _)?,
                    self.convert_cstr_to_path(a3 as _)?,
                )
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_truncate()) {
            return self
                .truncate(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_ftruncate as c_long {
            return self.ftruncate(a0 as _, a1 as _).await;
        }
        if Self::is_syscall(num, Self::legacy_sys_chmod()) {
            return self
                .chmod(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_fchmod as c_long {
            return self.fchmod(a0 as _, a1 as _).await;
        }
        if num == libc::SYS_fchmodat as c_long {
            return self
                .chmod(self.convert_cstr_to_path(a1 as _)?, a2 as _)
                .await;
        }
        if Self::is_syscall(num, Self::legacy_sys_chown()) {
            return self
                .chown(self.convert_cstr_to_path(a0 as _)?, a1 as _, a2 as _)
                .await;
        }
        if num == libc::SYS_fchown as c_long {
            return self.fchown(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_fchownat as c_long {
            return self
                .chown(self.convert_cstr_to_path(a1 as _)?, a2 as _, a3 as _)
                .await;
        }
        if num == libc::SYS_utimensat as c_long {
            return self
                .utimensat(self.convert_cstr_to_path(a1 as _)?, a2 as _)
                .await;
        }
        if num == libc::SYS_fsync as c_long || num == libc::SYS_fdatasync as c_long {
            return self.fsync(a0 as _).await;
        }
        if num == libc::SYS_flock as c_long {
            return self.flock(a0 as _, a1 as _).await;
        }
        if num == libc::SYS_fcntl as c_long {
            return self.fcntl(a0 as _, a1 as _, a2 as _).await;
        }
        if num == libc::SYS_statfs as c_long {
            return self
                .statfs(self.convert_cstr_to_path(a0 as _)?, a1 as _)
                .await;
        }
        if num == libc::SYS_fstatfs as c_long {
            return self.fstatfs(a0 as _, a1 as _).await;
        }
        Err(Error::ForwardToKernel)
    }

    async fn statfs(&self, _path: &str, buf: *mut libc::statfs) -> Result<c_long> {
        let s = self.clients[0]
            .statfs(self.context())
            .await
            .map_err(|_| Error::Io)?;
        unsafe {
            let mut tgt = std::mem::zeroed::<libc::statfs>();
            tgt.f_bsize = s.block_size as _;
            tgt.f_blocks = s.blocks;
            tgt.f_bfree = s.bfree;
            tgt.f_bavail = s.bavail;
            tgt.f_files = s.files;
            tgt.f_ffree = s.ffree;
            tgt.f_namelen = s.max_name_len as _;
            std::ptr::write(buf, tgt);
        }
        Ok(0)
    }

    async fn fstatfs(&self, fd: c_long, buf: *mut libc::statfs) -> Result<c_long> {
        let _ = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        self.statfs("/", buf).await
    }

    async fn flock(&self, fd: c_long, op: c_int) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        let host = self.distributor.locate_data(&path);
        let nonblock = (op & libc::LOCK_NB) != 0;
        let kind = match op & !libc::LOCK_NB {
            libc::LOCK_SH => LockKind::Shared,
            libc::LOCK_EX => LockKind::Exclusive,
            libc::LOCK_UN => LockKind::Unlock,
            _ => return Err(Error::Invalid),
        };
        self.clients[host]
            .lock_acquire(
                self.context(),
                self.cred(),
                self.owner,
                path,
                kind,
                LockScope::Whole,
                nonblock,
            )
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fcntl(&self, fd: c_long, cmd: c_int, arg: c_long) -> Result<c_long> {
        match cmd {
            libc::F_SETLK | libc::F_SETLKW | libc::F_GETLK => {}
            _ => return Err(Error::ForwardToKernel),
        }
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        let host = self.distributor.locate_data(&path);
        let lock_ptr = arg as *mut libc::flock;
        let mut lock = unsafe { std::ptr::read_unaligned(lock_ptr) };
        let kind = match lock.l_type as i32 {
            x if x == libc::F_RDLCK as i32 => LockKind::Shared,
            x if x == libc::F_WRLCK as i32 => LockKind::Exclusive,
            x if x == libc::F_UNLCK as i32 => LockKind::Unlock,
            _ => return Err(Error::Invalid),
        };
        let start = lock.l_start as u64;
        let end = if lock.l_len == 0 {
            u64::MAX
        } else {
            start.saturating_add(lock.l_len as u64)
        };
        let scope = LockScope::Range { start, end };
        match cmd {
            libc::F_SETLK | libc::F_SETLKW => {
                let nonblock = cmd == libc::F_SETLK;
                self.clients[host]
                    .lock_acquire(
                        self.context(),
                        self.cred(),
                        self.owner,
                        path,
                        kind,
                        scope,
                        nonblock,
                    )
                    .await
                    .unwrap()?;
                Ok(0)
            }
            libc::F_GETLK => {
                let conflict = self.clients[host]
                    .lock_probe(self.context(), self.cred(), self.owner, path, kind, scope)
                    .await
                    .unwrap()?;
                match conflict {
                    None => {
                        lock.l_type = libc::F_UNLCK as _;
                    }
                    Some((k, s, _owner)) => {
                        lock.l_type = match k {
                            LockKind::Shared => libc::F_RDLCK as _,
                            LockKind::Exclusive => libc::F_WRLCK as _,
                            LockKind::Unlock => libc::F_UNLCK as _,
                        };
                        match s {
                            LockScope::Whole => {
                                lock.l_start = 0;
                                lock.l_len = 0;
                            }
                            LockScope::Range { start, end } => {
                                lock.l_start = start as _;
                                lock.l_len = if end == u64::MAX {
                                    0
                                } else {
                                    (end - start) as _
                                };
                            }
                        }
                    }
                }
                unsafe {
                    std::ptr::write_unaligned(lock_ptr, lock);
                }
                Ok(0)
            }
            _ => unreachable!(),
        }
    }

    async fn rename(&self, from: &str, to: &str) -> Result<c_long> {
        let host = self.distributor.locate_data(from);
        let txn_id = self.txnlog.as_ref().and_then(|log| {
            log.begin(TxnOp::Rename {
                from: from.into(),
                to: to.into(),
            })
            .ok()
        });
        self.clients[host]
            .rename(self.context(), self.cred(), from.into(), to.into())
            .await
            .unwrap()?;
        if let (Some(log), Some(id)) = (&self.txnlog, txn_id) {
            let _ = log.commit(id);
        }
        Ok(0)
    }

    async fn truncate(&self, path: &str, new_size: i64) -> Result<c_long> {
        if new_size < 0 {
            return Err(Error::Invalid);
        }
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .truncate(self.context(), self.cred(), path.into(), new_size as usize)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn ftruncate(&self, fd: c_long, new_size: i64) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.truncate(&path, new_size).await
    }

    async fn chmod(&self, path: &str, mode: mode_t) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .chmod(self.context(), self.cred(), path.into(), mode as u32)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fchmod(&self, fd: c_long, mode: mode_t) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.chmod(&path, mode).await
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<c_long> {
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .chown(self.context(), self.cred(), path.into(), uid, gid)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fchown(&self, fd: c_long, uid: u32, gid: u32) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        self.chown(&path, uid, gid).await
    }

    async fn utimensat(&self, path: &str, times_ptr: *const libc::timespec) -> Result<c_long> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let (atime, mtime) = if times_ptr.is_null() {
            (now, now)
        } else {
            unsafe {
                let times = std::slice::from_raw_parts(times_ptr, 2);
                (times[0].tv_sec as i64, times[1].tv_sec as i64)
            }
        };
        let host = self.distributor.locate_data(path);
        self.clients[host]
            .utimens(self.context(), self.cred(), path.into(), atime, mtime)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn fsync(&self, fd: c_long) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let path = file.access_ref(|f| f.path().to_owned());
        let host = self.distributor.locate_data(&path);
        self.clients[host]
            .fsync(self.context(), self.cred(), path)
            .await
            .unwrap()?;
        Ok(0)
    }

    async fn mkdir(&self, path: &str, mode: mode_t) -> Result<c_long> {
        self.mknod(path, mode | libc::S_IFDIR).await?;
        Ok(0)
    }
    async fn lseek(&self, fd: c_long, offset: i64, whence: u64) -> Result<c_long> {
        let fd = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        let (metadata_host_id, file_path) = fd.access_ref(|file| {
            (
                self.distributor.locate_data(file.path()),
                file.path().to_owned(),
            )
        });
        // SEEK_END needs the current file size; if metadata isn't available
        // (raced unlink, server unreachable) we fall back to size 0 rather
        // than panicking and crashing the calling process.
        let end_size = match self.clients[metadata_host_id]
            .read_metadata(self.context(), file_path)
            .await
        {
            Ok(Some(m)) => m.size,
            _ => 0,
        };
        let new_offset = fd.access_mut(|file| -> Result<usize> {
            match whence as _ {
                libc::SEEK_SET => {
                    if offset < 0 {
                        return Err(Error::Invalid);
                    }
                    file.set_offset(offset as usize);
                }
                libc::SEEK_CUR => file.add_offset(offset as isize),
                libc::SEEK_END => {
                    let new = (end_size as i64 + offset).max(0) as usize;
                    file.set_offset(new);
                }
                _ => return Err(Error::Invalid),
            }
            Ok(file.offset())
        })?;
        Ok(new_offset as c_long)
    }

    async fn stat(&self, path: &str, buf: *mut libc::stat) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn close(&self, fd: c_long) -> Result<c_long> {
        let fd_wrapper = self.fd_table.get(fd).ok_or(ForwardToKernel)?;
        let (is_file, file_size, metadata_host_id, file_path) = fd_wrapper.access_ref(|file| {
            (
                {
                    match file {
                        SomethingOpen::OpenFile(_) => true,
                        SomethingOpen::OpenDir(_) => false,
                    }
                },
                file.offset(),
                self.distributor.locate_data(file.path()),
                file.path().to_owned(),
            )
        });
        if is_file {
            let _ = self.clients[metadata_host_id]
                .update_file_metadata_size(
                    self.context(),
                    self.cred(),
                    file_path.clone(),
                    file_size,
                )
                .await;
            // Best-effort fsync so close() durably commits.
            let _ = self.clients[metadata_host_id]
                .fsync(self.context(), self.cred(), file_path.clone())
                .await;
            // Notify every server we are no longer holding the fd open so the
            // open-set / lock manager can free unlink-deferred state.
            let cred = self.cred();
            let owner = self.owner;
            let _ =
                futures::future::join_all(self.clients.iter().map(|c| {
                    c.close_path(self.context(), cred.clone(), owner, fd, file_path.clone())
                }))
                .await;
        }
        self.fd_table.remove(fd);
        Ok(0)
    }

    async fn open_at(&self, path: &str, flags: c_int, mode: mode_t) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let result: Option<Metadata> = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .unwrap();
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        return match result {
            None => {
                let _metadata = Metadata::new_file(mode, self.cred.uid, self.cred.gid, time);
                if flags & libc::O_CREAT == 0 {
                    return Err(Error::NotFound);
                }
                let _ = self.mknod(path, mode | libc::S_IFREG).await;
                let fd = self
                    .fd_table
                    .add(SomethingOpen::OpenFile(OpenFile::new(path, flags)));
                let cred = self.cred();
                let owner = self.owner;
                let _ = futures::future::join_all(self.clients.iter().map(|c| {
                    c.open_path(self.context(), cred.clone(), owner, fd, path.to_owned())
                }))
                .await;
                Ok(fd)
            }
            Some(metadata) => {
                let open = match metadata.get_file_type() {
                    FileType::Regular => SomethingOpen::OpenFile(OpenFile::new(path, flags)),
                    FileType::Directory => {
                        let dirents: Blob = client
                            .read_dirents(self.context(), path.to_owned())
                            .await
                            .unwrap();
                        let tmp: Vec<u8> = dirents.into();
                        SomethingOpen::OpenDir(OpenDir::new(path, flags, tmp.into()))
                    }
                };
                let fd = self.fd_table.add(open);
                // Record open on every server so unlink-while-open works
                // regardless of which server stripes the data.
                let cred = self.cred();
                let owner = self.owner;
                let _ = futures::future::join_all(self.clients.iter().map(|c| {
                    c.open_path(self.context(), cred.clone(), owner, fd, path.to_owned())
                }))
                .await;
                Ok(fd)
            }
        };
    }

    async fn mknod(&self, path: &str, mode: mode_t) -> Result<()> {
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("failed to get time")
            .as_secs() as i64;
        let is_dir = mode & libc::S_IFDIR != 0;
        let metadata = if is_dir {
            Metadata::new_dir(mode & 0o7777, self.cred.uid, self.cred.gid, time)
        } else {
            let mut m = Metadata::new_file(mode & 0o7777, self.cred.uid, self.cred.gid, time);
            m.mode = mode;
            m
        };
        if is_dir {
            // Directories must live on every server so that file creates
            // hashed onto any server can find their parent directory locally.
            // EEXIST from a peer that already heard the create is fine.
            let cred = self.cred();
            let results = futures::future::join_all(self.clients.iter().map(|client| {
                client.create_metadata(
                    self.context(),
                    cred.clone(),
                    path.into(),
                    metadata.clone(),
                )
            }))
            .await;
            for r in results {
                match r {
                    Ok(Ok(())) => {}
                    Ok(Err(Error::Exists)) => {}
                    Ok(Err(e)) => return Err(e),
                    Err(_) => return Err(Error::Io),
                }
            }
        } else {
            let host = self.distributor.locate_data(path);
            self.clients[host]
                .create_metadata(self.context(), self.cred(), path.into(), metadata)
                .await
                .map_err(|_| Error::Io)?
                .or_else(|e| if matches!(e, Error::Exists) { Ok(()) } else { Err(e) })?;
        }
        Ok(())
    }

    async fn fstatat(&self, path: &str, buf: *mut libc::stat) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        metadata.set_stat(unsafe { &mut *buf });
        Ok(0)
    }

    async fn faccessat(&self, path: &str, mode: libc::mode_t) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let meta = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        let want = mode as u32 & (libc::R_OK | libc::W_OK | libc::X_OK) as u32;
        if want == libc::F_OK as u32 {
            return Ok(0);
        }
        if !self.cred.check_access(meta.mode, meta.uid, meta.gid, want) {
            return Err(Error::PermissionDenied);
        }
        Ok(0)
    }

    pub fn dup3(&self, oldfd: i32, newfd: i32) -> Result<c_long> {
        if !self.fd_table.contains(oldfd.into()) {
            return Err(Error::ForwardToKernel);
        }
        self.fd_table.dup2(oldfd.into(), newfd.into());
        Ok(newfd as i64)
    }

    pub fn dup(&self, oldfd: i32) -> Result<c_long> {
        if !self.fd_table.contains(oldfd.into()) {
            return Err(Error::ForwardToKernel);
        }
        Ok(self.fd_table.dup(oldfd.into()))
    }

    pub fn getdents64(&self, fd: i32, dirp: *mut u8, count: u32) -> Result<c_long> {
        use std::hash::Hasher;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        let file = self.fd_table.get(fd.into()).ok_or(Error::ForwardToKernel)?;
        file.access_mut(|file| {
            let dir = file.as_dir();
            let mut written_len = 0;
            while let Some((type_, name)) = dir.peek_entry() {
                let len = (8 + 8 + 2 + 1 + name.len() + 1 + 7) / 8 * 8;
                if written_len + len > count as usize {
                    break;
                }

                hasher.write(name.as_bytes());
                unsafe {
                    let entry = dirp.add(written_len);
                    std::ptr::write_unaligned(entry as *mut u64, hasher.finish());
                    std::ptr::write_unaligned(entry.add(8) as *mut i64, 0);
                    std::ptr::write_unaligned(entry.add(16) as *mut u16, len as u16);
                    std::ptr::write_unaligned(entry.add(18), type_ as u8);
                    std::ptr::copy_nonoverlapping(name.as_ptr(), entry.add(19), name.len());
                    std::ptr::write(entry.add(19 + name.len()), 0);
                    std::ptr::write_bytes(
                        entry.add(19 + name.len() + 1),
                        0,
                        len - 19 - name.len() - 1,
                    );
                }

                written_len += len;
                dir.move_next();
                unsafe {
                    std::ptr::write_unaligned(
                        dirp.add(written_len - len + 8) as *mut i64,
                        dir.offset() as i64,
                    );
                }
            }
            Ok(written_len as i64)
        })
    }
    async fn readlinkat(&self, path: &str, _buf: *mut u8, _bufsize: usize) -> Result<c_long> {
        let client = &self.clients[self.distributor.locate_data(path)];
        let _metadata = client
            .read_metadata(self.context(), path.to_owned())
            .await
            .map_err(|_| Error::Io)?
            .ok_or(Error::NotFound)?;
        // BadFS does not store symlink targets; report EINVAL like a regular
        // file would, matching readlink(2) on non-symlinks.
        Err(Error::Errno(libc::EINVAL))
    }

    async fn read_by_fd(&self, fd: c_long, buf: *mut u8, count: usize) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, offset) = file.access_ref(|file| (file.path().to_owned(), file.offset()));
        let buf = unsafe { std::slice::from_raw_parts_mut(buf, count) };
        let len = self.read_at(&path, offset, buf).await?;
        file.access_mut(|file| file.add_offset(len as isize));
        Ok(len)
    }

    async fn write_by_fd(&self, fd: c_long, buf: *const u8, count: usize) -> Result<c_long> {
        let file = self.fd_table.get(fd).ok_or(Error::ForwardToKernel)?;
        let (path, offset) = file.access_ref(|file| (file.path().to_owned(), file.offset()));
        let buf = unsafe {
            // this is safe because we do not change buf
            let buf = buf as *mut u8;
            std::slice::from_raw_parts_mut(buf, count)
        };
        let len = self.write_at(&path, offset, buf).await?;
        file.access_mut(|file| file.add_offset(len as isize));
        Ok(len)
    }

    pub async fn read_at(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let buf_len = buf.len();
        let client_count = self.clients.len();
        let client_start = self.distributor.locate_data(path);
        let client_index_iter: Vec<_> = (0..client_count)
            .cycle()
            .skip(client_start + offset / BLOCK_SIZE)
            .take(client_count)
            .collect();
        let result = self.prepare_access_at(buf_len, offset);
        log::warn!("Here is schedule for\nbuffer length: {}\noffset: {}\nclient count: {}\nblock size: {}\n{:?}",buf_len,offset,client_count,BLOCK_SIZE,result);
        let schedule: Vec<_> = result
            .into_iter()
            .zip(client_index_iter.into_iter())
            .filter(|(param, _)| param.length > 0)
            .collect();
        let promises: Vec<(usize, Vec<FabricBlockHandle>)> =
            futures::future::join_all(schedule.iter().map(|(param, client_id)| {
                self.clients[*client_id].read_file_block(
                    self.context(),
                    path.into(),
                    param.server_offset,
                    param.length,
                )
            }))
            .await
            .into_iter()
            .map(|x| x.unwrap())
            .collect();

        let mut bytes_read = 0;
        let mut first_block_local_end = 0;
        for ((bytes_able_to_read_length, requests), mut param, client_id) in promises
            .into_iter()
            .zip(schedule.into_iter())
            .map(|(promise, (param, client_id))| (promise, param, client_id))
        {
            bytes_read += bytes_able_to_read_length;
            param.length = bytes_able_to_read_length;
            let first_block_local_start = if first_block_local_end == 0 {
                first_block_local_end = BLOCK_SIZE - param.server_offset % BLOCK_SIZE;
                0
            } else {
                first_block_local_end += BLOCK_SIZE;
                first_block_local_end - BLOCK_SIZE
            };
            let mut current_block_local_start = first_block_local_start;
            let mut current_block_local_end = first_block_local_end;

            for handle in requests {
                if param.length == 0 {
                    break;
                }
                let server_offset = param.server_offset % BLOCK_SIZE;
                param.server_offset = 0;
                let read_length = if param.length + server_offset > BLOCK_SIZE {
                    BLOCK_SIZE - server_offset
                } else {
                    param.length
                };
                param.length -= read_length;
                if current_block_local_end - current_block_local_start != read_length {
                    current_block_local_end = current_block_local_start + read_length;
                }
                log::warn!("Reading...\nclient id: {}\nlength: {}\nserver read start: {}\nmemory offset: {}\nlocal read length: {}\nremaining param length: {}\ncurrent block local start: {}\ncurrent block local end: {}",client_id,read_length,client_start,server_offset,read_length,param.length,current_block_local_start,current_block_local_end);

                let data: Vec<u8> =
                    if let Some(mapping) = self.fabric_mapping_for(client_id, &handle) {
                        let abs_off = handle.device_offset + server_offset as u64;
                        unsafe { mapping.read(abs_off, read_length).unwrap_or_default() }
                    } else {
                        self.clients[client_id]
                            .read_fabric_block(self.context(), handle, server_offset, read_length)
                            .await
                            .unwrap()
                            .into()
                    };
                let local_end = current_block_local_end.min(buf.len());
                let copy_len = data
                    .len()
                    .min(local_end.saturating_sub(current_block_local_start));
                if copy_len > 0 {
                    buf[current_block_local_start..current_block_local_start + copy_len]
                        .copy_from_slice(&data[..copy_len]);
                }

                current_block_local_start =
                    current_block_local_end + (client_count - 1) * BLOCK_SIZE;
                current_block_local_end = current_block_local_start + BLOCK_SIZE;
            }
        }

        return Ok(bytes_read as _);
    }

    pub async fn write_at(&self, path: &str, offset: usize, buf: &mut [u8]) -> Result<c_long> {
        if buf.is_empty() {
            return Ok(0);
        }
        let buf_len = buf.len();
        let client_count = self.clients.len();
        let client_start = self.distributor.locate_data(path);
        let client_index_iter: Vec<_> = (0..client_count)
            .cycle()
            .skip(client_start + offset / BLOCK_SIZE)
            .take(client_count)
            .collect();
        let result = self.prepare_access_at(buf_len, offset);
        log::warn!("Here is schedule for\nbuffer length: {}\noffset: {}\nclient count: {}\nblock size: {}\n{:?}",buf_len,offset,client_count,BLOCK_SIZE,result);
        let schedule: Vec<_> = result
            .into_iter()
            .zip(client_index_iter.into_iter())
            .filter(|(param, _)| param.length > 0)
            .collect();
        let promises: Vec<Vec<FabricBlockHandle>> =
            futures::future::join_all(schedule.iter().map(|(param, client_id)| {
                self.clients[*client_id].write_file_block(
                    self.context(),
                    self.cred(),
                    path.into(),
                    param.server_offset,
                    param.length,
                )
            }))
            .await
            .into_iter()
            .map(|x| x.unwrap().unwrap_or_default())
            .collect();

        let mut first_block_local_end = 0;
        for (requests, mut param, client_id) in promises
            .into_iter()
            .zip(schedule.into_iter())
            .map(|(promise, (param, client_id))| (promise, param, client_id))
        {
            let first_block_local_start = if first_block_local_end == 0 {
                first_block_local_end = BLOCK_SIZE - param.server_offset % BLOCK_SIZE;
                0
            } else {
                first_block_local_end += BLOCK_SIZE;
                first_block_local_end - BLOCK_SIZE
            };
            let mut current_block_local_start = first_block_local_start;
            let mut current_block_local_end = first_block_local_end;
            for handle in requests {
                if param.length == 0 {
                    break;
                }
                let server_offset = param.server_offset % BLOCK_SIZE;
                param.server_offset = 0;
                let write_length = if param.length + server_offset > BLOCK_SIZE {
                    BLOCK_SIZE - server_offset
                } else {
                    param.length
                };
                debug_assert_ne!(write_length, 0);
                param.length -= write_length;
                if current_block_local_end - current_block_local_start != write_length {
                    current_block_local_end = current_block_local_start + write_length;
                }
                log::warn!("Writing...\nclient id: {}\nlength: {}\nserver write start: {}\nmemory offset: {}\nlocal write length: {}\nremaining param length: {}\ncurrent block local start: {}\ncurrent block local end: {}",client_id,write_length,client_start,server_offset,write_length,param.length,current_block_local_start,current_block_local_end);

                let local_end = current_block_local_end.min(buf.len());
                if current_block_local_start < local_end {
                    let slice = &buf[current_block_local_start..local_end];
                    if let Some(mapping) = self.fabric_mapping_for(client_id, &handle) {
                        let abs_off = handle.device_offset + server_offset as u64;
                        unsafe {
                            let _ = mapping.write(abs_off, slice);
                        }
                    } else {
                        let data = Blob::new(slice.to_vec());
                        self.clients[client_id]
                            .write_fabric_block(self.context(), handle, server_offset, data)
                            .await
                            .unwrap();
                    }
                }

                current_block_local_start =
                    current_block_local_end + (client_count - 1) * BLOCK_SIZE;
                current_block_local_end = current_block_local_start + BLOCK_SIZE;
            }
        }

        return Ok(buf_len as _);
    }

    fn prepare_access_at(&self, data_length: usize, offset: usize) -> Vec<ReadWriteParam> {
        prepare_access_at_for(self.clients.len(), data_length, offset)
    }
}

fn prepare_access_at_for(
    client_count: usize,
    data_length: usize,
    mut offset: usize,
) -> Vec<ReadWriteParam> {
    {
        let block_size = BLOCK_SIZE;
        let base_block_offset_count = (offset / (client_count * block_size)) * block_size;
        offset = offset % block_size;
        let length_padding_start = offset % block_size + data_length;
        let length_padding_start_end =
            (length_padding_start + block_size - 1) / block_size * block_size;

        let result = (0..client_count)
            .map(|client_id| {
                let mut length_at_least =
                    length_padding_start_end / (client_count * block_size) * block_size;
                if (length_at_least + block_size) * client_id
                    + length_at_least * (client_count - client_id)
                    < length_padding_start_end
                {
                    length_at_least += block_size;
                }
                let mut length_without_header = length_at_least;
                if client_id == 0 {
                    length_without_header -= offset;
                    log::warn!(
                        "offset: {} length_without_header: {}",
                        offset,
                        length_without_header
                    );
                }
                let mut length_without_tail = length_without_header;
                if client_id == (length_padding_start_end / block_size - 1) % client_count {
                    length_without_tail -=
                        (BLOCK_SIZE - length_padding_start % BLOCK_SIZE) % BLOCK_SIZE;
                }
                let length = length_without_tail;
                let server_offset = if offset != 0 {
                    let server_offset = base_block_offset_count + offset;
                    offset = 0;
                    log::warn!("offset: {}", offset);
                    server_offset
                } else {
                    log::warn!(
                        "base_block_offset_count: {}",
                        base_block_offset_count + block_size
                    );
                    base_block_offset_count
                };
                ReadWriteParam {
                    server_offset,
                    length,
                }
            })
            .collect();
        log::warn!("{:?}", result);

        result
    }
}

impl BadfsClient {
    pub async fn unlink_at(&self, path: &str) -> Result<c_long> {
        let cred = self.cred();
        let txn_id = self
            .txnlog
            .as_ref()
            .and_then(|log| log.begin(TxnOp::UnlinkAll { path: path.into() }).ok());
        let _ = futures::join!(
            futures::future::join_all(self.clients.iter().map(|client| {
                client.remove_file_block(self.context(), cred.clone(), path.into())
            })),
            self.clients[self.distributor.locate_data(path)].remove_metadata(
                self.context(),
                cred.clone(),
                path.into()
            )
        );
        if let (Some(log), Some(id)) = (&self.txnlog, txn_id) {
            let _ = log.commit(id);
        }
        Ok(0)
    }

    fn convert_cstr_to_path(&self, path: *const c_char) -> Result<&str> {
        let path = unsafe { CStr::from_ptr(path).to_str().map_err(|_| ForwardToKernel)? };
        let inner_path = self.get_inner_path(path);
        if let None = inner_path {
            return Err(Error::ForwardToKernel);
        }
        Ok(inner_path.unwrap())
    }
}

#[derive(Copy, Clone, Debug)]
struct ReadWriteParam {
    pub server_offset: usize,
    pub length: usize,
}

#[cfg(test)]
mod test {
    use super::*;

    async fn read(client: &BadfsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = Vec::with_capacity(length);
        client.read_at(filename, offset, &mut *vec).await.unwrap();
    }

    async fn write(client: &BadfsClient, filename: &str, length: usize, offset: usize) {
        let mut vec: Vec<u8> = (0..1).cycle().take(length).collect();
        client.write_at(filename, offset, &mut *vec).await.unwrap();
    }

    /// Integration test: needs a running BadFS server at BADFS_SERVERS.
    /// Run with `cargo test -p badfs-client -- --ignored test_read`.
    #[tokio::test]
    #[ignore]
    async fn test_read() {
        let client = BadfsClient::new().await.unwrap();
        write(&client, "/filename", 1000, 0).await;
        write(&client, "/", 5, 36237).await;
        read(&client, "/", 10000, 36237).await;
        write(&client, "/", 5, 36237).await;
        read(&client, "/", 10000, 36237).await;
        write(&client, "/", 11, 0).await;
        read(&client, "/", 10000, 0).await;
        write(&client, "/", 11, 0).await;
        read(&client, "/", 10000, 0).await;
        write(&client, "/", 6, 5155).await;
        read(&client, "/", 10000, 5155).await;
        write(&client, "/", 6, 5155).await;
        read(&client, "/", 10000, 5155).await;
        read(&client, "/", 10000, 13107).await;
    }

    /// Integration test: needs a running BadFS server at BADFS_SERVERS.
    /// Run with `cargo test -p badfs-client -- --ignored test_write`.
    #[tokio::test]
    #[ignore]
    async fn test_write() {
        let client = BadfsClient::new().await.unwrap();
        const LEN: usize = 47008;
        let mut vector: Vec<u8> = (0..233).cycle().take(LEN * 5).collect();
        client
            .write_at("/QFR", 0, &mut vector[0..LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN, &mut vector[LEN..2 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 2, &mut vector[2 * LEN..3 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 3, &mut vector[3 * LEN..4 * LEN])
            .await
            .unwrap();
        client
            .write_at("/QFR", LEN * 4, &mut vector[4 * LEN..5 * LEN])
            .await
            .unwrap();
        let mut buf = [0; 20];
        client.read_at("/QFR", 0, &mut buf).await.unwrap();
        // assert_eq!(&vector, &buf);
    }

    /// Synthetic test for the address arithmetic in `prepare_access_at`. Does
    /// not hit the network — calls the standalone helper directly.
    #[tokio::test]
    async fn test_access() {
        let client_count = 3;
        let del = 47008;
        let mut last = None;
        for i in 0..1000 {
            let ac = prepare_access_at_for(client_count, 47008, i * del);
            assert_eq!(ac.len(), client_count);
            last = Some(ac);
        }
        // Smoke check: at least one slot has length > 0 in the final round.
        assert!(last.unwrap().iter().any(|p| p.length > 0));
    }
}
