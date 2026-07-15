# BadFS

BadFS is an experimental distributed file system implemented in Rust. It
intercepts selected Linux file-system syscalls in a client process, forwards
metadata operations over RPC, and moves file data through a one-sided data
path.

The original implementation used RDMA verbs for the data path. The current tree
uses a fabric-neutral CXL-oriented block handle API instead, so the core client,
server, and common crates no longer depend on RDMA queue pairs, completion
queues, remote keys, or local absolute-path RDMA crates.

## Status

This repository is a research prototype, not a production file system.

Current tree:

- Metadata/control path uses `tarpc` over TCP and carries caller credentials
  (`Cred { uid, gid, groups }`) on every mutating RPC.
- Data is striped across configured servers in 1 MiB blocks via either a
  simple-hash distributor (default) or a consistent-hash ring
  (`BADFS_DISTRIBUTOR=consistent`).
- The server keeps an in-memory metadata index and routes block I/O through a
  pluggable `BlockBackend`: in-memory, sparse-`mmap` files, or a real CXL/DAX
  device pool.
- Metadata mutations are written to a CRC-32-framed append-only WAL with
  periodic snapshots; the server replays the WAL on startup so persisted state
  survives a crash.
- The client asks servers for `FabricBlockHandle`s and performs reads/writes
  through fabric RPC calls. When the server is backed by CXL/DAX and exports a
  device path through `FabricSession`, the client can `mmap` the same device
  locally and bypass RPC for the data plane.
- The code builds on the host without vendored RDMA or Corundum dependencies.

## Workspace Layout

- `badfs-common`: shared metadata, file descriptor, RPC, and data storage types.
- `badfs-server`: server binary and RPC service implementation.
- `badfs-client`: syscall-level client logic and distributed read/write path.
- `badfs-intercept`: preload library that redirects supported file-system calls
  to `badfs-client` through `libsyscall_intercept` on x86 and libc symbol
  interposition on RISC-V.
- `badfs-fuzz`: fuzzing harness for client operation sequences.
- `badfs-bench`: small client-side read/write benchmark used by the RISC-V QEMU
  smoke test.

## Architecture

BadFS has two planes:

- Control plane: client and servers communicate with `tarpc` over TCP. This
  path handles metadata, directory entries, file size updates, and allocation
  requests.
- Data plane: the client reads and writes file data through fabric-neutral block
  handles. The checked-in backend exposes those handles over RPC; the hardware
  CXL backend should map the same handles to CXL memory windows.

File data is divided into `BLOCK_SIZE` chunks. The default block size is
`1 * 1024 * 1024` bytes. Blocks are distributed across servers with
`SimpleHashDistributor`, and reads/writes are scheduled against the relevant
server-local block offsets.

## CXL Fabric Path

The CXL path keeps the high-level BadFS protocol and replaces transport-specific
RDMA types with shared fabric types in `badfs-common/src/fabric.rs`.

Important types:

- `FabricEndpoint`: identifies the requested fabric kind.
- `FabricSession`: returned by the server when a client connects to the fabric.
- `FabricBlockHandle`: describes a CXL-style window id, block index, and block
  length.

Current RPCs:

- `connect_fabric`
- `read_file_block`
- `write_file_block`
- `read_fabric_block`
- `write_fabric_block`

To attach a real CXL backend, keep `read_file_block` and `write_file_block` as
the allocation/discovery step, then replace the implementations of
`read_fabric_block` and `write_fabric_block` with direct mapped-window access.

## Build Requirements

The default workspace no longer requires the old local RDMA and Corundum paths.
You need:

- Rust stable toolchain.
- `libsyscall_intercept` for the x86 `badfs-intercept` backend.
- Linux userspace.

The core crates check without RDMA hardware or CXL hardware. Real CXL hardware
support still needs a backend that maps `FabricBlockHandle` values to fabric
memory windows.

## RISC-V Notes

The client syscall dispatcher now avoids x86-only legacy syscall constants on
non-x86 targets and supports the modern `*at` syscall family used by RISC-V
Linux, including `openat`, `mkdirat`, `unlinkat`, `newfstatat`, `faccessat`,
`readlinkat`, and `getdents64`.

Directory entries are packed with the Linux `getdents64` record layout instead
of relying on an x86-only `libc::dirent64` field hack.

For a RISC-V cross-check, install the Rust target and use a RISC-V Linux
linker:

```bash
rustup target add riscv64gc-unknown-linux-gnu
CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER=riscv64-linux-gnu-gcc \
  cargo check -p badfs-client --target riscv64gc-unknown-linux-gnu
```

On `riscv64gc-unknown-linux-gnu`, `badfs-intercept` does not link
`libsyscall_intercept`; it builds a `LD_PRELOAD` library that interposes common
libc entry points such as `openat`, `read`, `write`, `close`, `mkdirat`,
`unlinkat`, `newfstatat`, and `getdents64`, then falls back to raw Linux
syscalls for non-BadFS paths and fds.

Build the RISC-V preload library with:

```bash
CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER=riscv64-linux-gnu-gcc \
  cargo build -p badfs-intercept --target riscv64gc-unknown-linux-gnu
```

For user-mode QEMU smoke testing, run a RISC-V dynamically linked application
with the guest environment set through `qemu-riscv64`:

```bash
qemu-riscv64 -L /usr/riscv64-linux-gnu \
  -E LD_PRELOAD=$PWD/target/riscv64gc-unknown-linux-gnu/debug/libbadfs_intercept.so \
  -E BADFS_SERVERS=127.0.0.1:3345 \
  -E BADFS_BASE_PATH=/storage/io500-test \
  ./your-riscv64-program
```

## Running The Prototype

Runtime configuration is intentionally simple and environment-based:

```bash
BADFS_SERVER_ADDR=0.0.0.0:3345        # server bind address
BADFS_SERVERS=127.0.0.1:3345          # comma-separated client server list
BADFS_BASE_PATH=/storage/io500-test   # intercepted path prefix
```

To run the current prototype:

1. Start one `badfs-server` process per configured server address.
2. Build the client and intercept library.
3. Run a target application with the BadFS intercept library preloaded.
4. Access files under the configured `base_path`.

Example shape:

```bash
cargo build --release
cargo run -p badfs-server --release
LD_PRELOAD=target/release/libbadfs_intercept.so <application>
```

The exact command may need adjustment for the local toolchain and hardware
setup.

## Bounded POSIX Microbenchmarks

`scripts/run_legofs_microbench.sh` owns one BadFS server and one file-backed
CXL v2 pool for a short diagnostic run. It compiles a POSIX C client, runs it
through `LD_PRELOAD`, validates the pool header and counters, stops only its
recorded server process, and removes its pool and run directory.

Run one workload:

```bash
CARGO_TARGET_DIR=/path/to/legofs-target \
BADFS_MICROBENCH_RUN_ROOT=/approved/scratch/legofs-microbench \
scripts/run_legofs_microbench.sh --scenario seq-write --workers 1
```

Available scenarios are `seq-write`, `seq-read`, `rand-write`, `rand-read`,
`md-private`, `small-shared`, and `walk`. `--suite` runs those scenarios with
1, 2, 4, and 8 workers. The runner has non-overridable limits of 128 MiB pool
data, 32 MiB live data, 4,096 files, 8 workers, 65,536 latency samples, and 10
seconds per scenario. It does not invoke IO500, MPI, IOR, mdtest, or pfind.

Stdout is JSONL: one manifest record states the architecture, interception
backend, file-backed storage scope, pool geometry, setup privilege, and
artifact hashes; each workload then emits one schema-version-1 result. A
successful run also requires zero failures, a valid CXL v2 header, zero live
pages and extents after cleanup, and no fatal server-log text.

Application pthreads do not automatically inherit the preload's
thread-local client. The microbenchmark therefore requires the exported
`badfs_enable_intercept_for_current_thread` API; each worker creates its own
runtime-bound client and opens its own descriptors. The RISC-V libc backend
also interposes `pread`, `pread64`, `pwrite`, and `pwrite64` for these data
workloads.

The runner sets `BADFS_SNAPSHOT_INTERVAL_SECS=0` and uses a very large
`BADFS_SNAPSHOT_EVERY` value. In the current server, setting
`BADFS_SNAPSHOT_EVERY=0` triggers a snapshot on every counted operation; it
does not disable operation-count snapshots.

## Benchmarking In qemu-system-riscv64

`scripts/qemu-riscv64-bench.sh` builds `badfs-server` and `badfs-bench` as
static `riscv64gc-unknown-linux-gnu` binaries, creates a minimal initramfs, boots
it with `qemu-system-riscv64`, starts a local BadFS server inside the guest, and
prints a single benchmark line.

Requirements:

- `qemu-system-riscv64`
- `riscv64-linux-gnu-gcc`
- Rust target `riscv64gc-unknown-linux-gnu`
- A RISC-V Linux kernel `Image`

Example:

```bash
rustup target add riscv64gc-unknown-linux-gnu

QEMU_KERNEL=/path/to/riscv64/boot/Image \
BADFS_BENCH_FILE_SIZE=$((8 * 1024 * 1024)) \
BADFS_BENCH_ITERATIONS=1 \
scripts/qemu-riscv64-bench.sh
```

Benchmark knobs:

```bash
BADFS_BENCH_FILE_SIZE=67108864
BADFS_BENCH_BLOCK_SIZE=1048576
BADFS_BENCH_ITERATIONS=3
BADFS_BENCH_PATH=/bench.dat
QEMU_CPUS=2
QEMU_MEMORY=2G
```

The output line has this shape:

```text
badfs_bench file_size=8388608 block_size=1048576 iterations=1 written_bytes=8388608 read_bytes=8388608 write_secs=0.164573 read_secs=0.091254 write_mib_s=48.611 read_mib_s=87.668 checksum=1048515208
```

## Supported Operations

The client currently intercepts a subset of common file-system syscalls:

- `open`, `openat`, `creat`, `close`
- `read`, `write`, `pread`, `pwrite`, `lseek`
- `stat`, `lstat`, `access`
- `mkdir`, `unlink`, `rmdir`
- `getdents`
- `readlink`

Unsupported operations are forwarded back to the kernel when possible.

## Backends

The server picks its data backend from `BADFS_BACKEND`:

- `memory` (default): the original in-memory model. Not durable.
- `mmap`: each window is a sparse memory-mapped file under
  `BADFS_DATA_DIR/blocks/`. `close(2)` triggers `msync`; metadata WAL +
  snapshot recovery happens on startup.
- `cxl`: opens a CXL/DAX device (`BADFS_CXL_DEVICE`, e.g. `/dev/dax0.0` or any
  pre-allocated file) and partitions it into fixed-size windows. The window
  directory is stored in the pool header so windows survive restarts.
  `connect_fabric` returns the device path; clients that can map it gain a
  one-sided data plane.

```bash
BADFS_BACKEND=cxl
BADFS_CXL_DEVICE=/dev/dax0.0
BADFS_CXL_POOL_SIZE=4G
BADFS_CXL_WINDOW_BLOCKS=64
BADFS_CXL_MAX_WINDOWS=1024
BADFS_DATA_DIR=/var/lib/badfs       # holds metadata WAL + snapshot
BADFS_DISTRIBUTOR=consistent        # ring placement, or "simple" (default)
```

## File locking, unlink-while-open, and cross-server transactions

- `flock(2)` (`LOCK_SH`/`LOCK_EX`/`LOCK_UN`, with `LOCK_NB`) and `fcntl(F_SETLK
  | F_SETLKW | F_GETLK)` byte-range advisory locks are forwarded to a
  server-side lock manager. Conflicting blocking requests currently surface
  `EWOULDBLOCK` to the client (no server-side queue); the client can retry.
- Open fds are tracked per `(owner, fd, path)` on every server. `unlink(2)`
  detaches the path from the namespace immediately but defers data eviction
  until the last `close(2)`, matching POSIX unlink-while-open semantics.
- The client opens `BADFS_TXN_LOG` (if set) and writes a `Begin`/`Commit`
  intent record around each multi-server operation (`unlink`, `rename`),
  fsync'd. On the next client startup, any `Begin` without a matching
  `Commit` is retried — the server-side ops are idempotent. Compact the log
  periodically when it grows.

```bash
BADFS_TXN_LOG=/var/lib/badfs-client/txn.log
```

## Benchmark

Local single-server runs over loopback (64 MiB, 3 iterations, 1 MiB block):

| Backend | Write (MiB/s) | Read (MiB/s) |
|---------|---------------|--------------|
| memory  | ~455          | ~670         |
| mmap    | ~456          | ~545         |
| cxl     | ~1700         | ~1580        |

The cxl backend is faster because the client `mmap`s the same pool the server
exports through `FabricSession.device_path` and bypasses RPC on the data
plane. Numbers vary with hardware; the table above is from a development
machine running `BADFS_BENCH_FILE_SIZE=$((64*1024*1024))`.

## Known Limitations

- Configuration is environment-only; no config file format yet.
- The implementation is Linux-specific (POSIX syscalls and `mmap`).
- xattrs and ACLs are not implemented.
- Blocking lock requests surface `EWOULDBLOCK` and require client retry.
- Application-created threads must explicitly opt into interception and own a
  runtime-local BadFS client; arbitrary pthread interception is not automatic.
- The transaction log gives durable retry-on-restart, not full two-phase
  commit across the cluster.

## Development Notes

Useful places to start:

- `badfs-common/src/rpc.rs`: shared RPC interface.
- `badfs-common/src/fabric.rs`: CXL-oriented fabric session and block handle
  types.
- `badfs-common/src/data/data_storage.rs`: server-side data allocation and
  exported block locations.
- `badfs-client/src/lib.rs`: client syscall handling and read/write scheduling.
- `badfs-server/src/rpc.rs`: server RPC implementation.

For the hardware CXL port, start at `badfs-common/src/fabric.rs` and
`badfs-server/src/rpc.rs`. The client scheduler already consumes
`FabricBlockHandle`s.
