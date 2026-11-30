# LegoFS Completeness — Design

Date: 2026-05-18

## Goals

The README's "Known Limitations" lists four open items:

1. The CXL data path is an RPC fallback, not a hardware-backed mapping.
2. Persistence is absent (everything lives in `DashMap`/`Vec`).
3. Crash recovery is therefore absent too.
4. Permissions and full POSIX semantics are incomplete.

This spec closes those gaps with the smallest disruption to the existing
client/server protocol that the rest of the code already builds on.

## Architecture

### 1. Hardware CXL backend (`legofs-server`)

Introduce a `BlockBackend` trait that owns the contents of `FabricBlockHandle`s.

```
trait BlockBackend: Send + Sync {
    fn read_block(&self, window_id, block_index, offset, len) -> Vec<u8>;
    fn write_block(&self, window_id, block_index, offset, data) -> usize;
    fn allocate(&self, window_id, block_count);   // create / resize a file's window
    fn resize(&self, window_id, new_len);
    fn release(&self, window_id);
    fn window_device_offset(&self, window_id, block_index) -> Option<u64>;
    fn device_path(&self) -> Option<&str>;        // None for in-memory
    fn flush(&self, window_id);                   // fsync / msync
}
```

Implementations:

- `InMemoryBackend` — wraps the current `Vec<Block>` model.
- `MmapFileBackend` — backs each window with a sparse memory-mapped file in
  `LEGOFS_DATA_DIR`. Reads/writes go through the mapping; `flush` calls `msync`.
- `CxlDaxBackend` — opens a DAX device or pre-allocated file (e.g.
  `/dev/dax0.0`, `/sys/bus/cxl/...`, or any user-supplied path), `mmap`s it
  once, and partitions it into fixed-size windows. The device path is surfaced
  through `FabricSession.device_path` so an enlightened client can mmap the same
  device and bypass RPC for the data plane.

The choice is driven by env vars:

```
LEGOFS_BACKEND=memory|mmap|cxl     # default: memory
LEGOFS_DATA_DIR=/var/lib/legofs     # mmap backend
LEGOFS_CXL_DEVICE=/dev/dax0.0      # cxl backend
LEGOFS_CXL_POOL_SIZE=4G            # cxl backend
LEGOFS_CXL_WINDOW_SIZE=64M         # cxl backend
```

Clients receive the device path in `FabricSession`; if they can `mmap` it
themselves (and the kernel allows it) they fast-path
`read_fabric_block`/`write_fabric_block` against the local mapping. Otherwise
they fall back to the existing RPC, so nothing regresses on hosts without CXL.

### 2. Persistence

Two persistent stores, both rooted at `LEGOFS_DATA_DIR`:

- **Metadata WAL + snapshot.** Per-server `metadata.wal` is an append-only
  bincode-framed log of `MetaOp` records (`CreateFile`, `CreateDir`,
  `UpdateSize`, `Chmod`, `Chown`, `Rename`, `Unlink`, `Link`, `Touch`). A
  background task rotates the WAL into `metadata.snap` after N records or T
  seconds. `update_file_metadata_size`, `create_metadata`, `remove_metadata`,
  `rename`, `truncate`, etc., append a record before returning success.
- **Data.** The `MmapFileBackend` already gives durability; `CxlDaxBackend`
  gets it from CXL persistent memory semantics (the user is responsible for
  guaranteeing the underlying device is persistent). Both backends expose
  `flush(window_id)` so `close(2)` / `fsync(2)` can durably commit.

### 3. Crash recovery

On startup, before the tarpc listener binds:

1. Load `metadata.snap` if present.
2. Replay `metadata.wal`. Each record is idempotent.
3. For `MmapFileBackend`, scan `LEGOFS_DATA_DIR/blocks/` and re-attach each
   `window_id -> path` pair from the metadata snapshot.
4. For `CxlDaxBackend`, the persistent window directory lives in a small
   header at the start of the CXL pool: `[magic][version][window_count]` then
   `[window_id, path_len, path, byte_len]` entries. Rebuild the in-memory
   `path_windows`/`window_paths` map from it.

A partially-written final WAL record is detected via a length-prefix +
checksum and discarded.

### 4. Permissions

Extend `Metadata`:

```
pub struct Metadata {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: usize,
    pub atime: i64,
    pub mtime: i64,
    pub ctime: i64,
}
```

`set_stat` writes real uid/gid/nlink and the three time fields.

Carry caller credentials over RPC:

```
pub struct Cred { pub uid: u32, pub gid: u32, pub groups: Vec<u32> }
```

`Cred` is the first argument to every mutating RPC. The client builds it from
`geteuid`/`getegid`/`getgroups` on entry; the server uses it to enforce mode
bits in `open_at`/`unlink`/`mkdir`/`rmdir`/`rename`/`chmod`/`chown`. Root
(uid 0) bypasses checks, matching Linux.

### 5. POSIX gaps

New RPCs:

```
rename(cred, from, to)
truncate(cred, path, new_size)
chmod(cred, path, mode)
chown(cred, path, uid, gid)
utimens(cred, path, atime, mtime)
link(cred, from, to)
symlink(cred, target, link_path)
fsync(cred, path)
statfs(path) -> StatFs
```

Client syscall dispatch grows: `SYS_rename`, `SYS_renameat`, `SYS_renameat2`,
`SYS_truncate`, `SYS_ftruncate`, `SYS_chmod`, `SYS_fchmod`, `SYS_chown`,
`SYS_fchown`, `SYS_utimensat`, `SYS_fsync`, `SYS_fdatasync`, `SYS_link`,
`SYS_linkat`, `SYS_symlink`, `SYS_symlinkat`.

The `Error` enum gains an `Errno(i32)` variant so callers can return a
specific errno (`EACCES`, `EEXIST`, `EISDIR`, `ENOTDIR`, `ENOTEMPTY`, …)
instead of a generic forward-to-kernel.

`nlink` starts at 1 on file create and at 2 on dir create. `link` bumps it;
`unlink` decrements and frees data when it hits zero (and the file is not
otherwise open — for this prototype we ignore the "still open" case and
accept eager deletion, matching most distributed FS prototypes).

## Components

- `legofs-common/src/backend.rs` — new `BlockBackend` trait and three impls.
- `legofs-common/src/persistence.rs` — new WAL + snapshot.
- `legofs-common/src/cred.rs` — `Cred` type.
- `legofs-common/src/metadata/metadata.rs` — extended `Metadata`.
- `legofs-common/src/rpc.rs` — new RPC surface (rename, truncate, chmod, …)
  with `Cred`.
- `legofs-common/src/fabric.rs` — `FabricSession.device_path: Option<String>`
  and `block_byte_offset: u64` on `FabricBlockHandle`.
- `legofs-server/src/rpc.rs` — switch storage to backend + persistence.
- `legofs-server/src/main.rs` — backend selection from env vars; recovery on
  startup.
- `legofs-client/src/lib.rs` — pass `Cred`, handle new syscalls, optional
  client-side CXL mmap.

## Data flow

```
syscall -> legofs-intercept -> legofs-client::syscall
  -> build Cred + locate server
  -> rpc(..., cred, args)
  -> server: enforce perms, append WAL, mutate metadata
  -> data: handle returned to client
  -> client: if CXL device_path mapped locally, do mapped read/write
              else fall back to read_fabric_block/write_fabric_block RPC
```

## Error handling

- `Errno(i32)` propagates exact POSIX errno through the client back to the
  syscall return value (`-errno`).
- The WAL is fsync'd before any mutating RPC returns success.
- mmap writes that exceed the current window size grow the underlying file
  (or the CXL window header's `byte_len`) under a write lock.
- A crashed server replays a torn final WAL record by length+CRC32 check.

## Testing

- Unit tests for `Metadata` time fields, `Cred` permission decisions, WAL
  round-trip, and `MmapFileBackend` durability across reopen.
- Integration: existing benchmark continues to pass against the
  `mmap` backend in `LEGOFS_DATA_DIR=$(mktemp -d)`.
- CXL backend is exercised by pointing `LEGOFS_CXL_DEVICE` at a
  file-backed pool (`fallocate -l 1G /tmp/cxl.pool`); the same code path
  is what runs against a real `/dev/dax*`.

## Out of scope (deferred)

- Real distributed crash consistency across multiple servers (we recover
  each server independently; the client does not write a cross-server
  transaction log).
- Hard-link refcount survival of the open-but-unlinked case.
- Full xattr / ACL support.
- Locking (`flock`, `fcntl(F_SETLK)`).
