# BadFS

BadFS is an experimental distributed file system implemented in Rust. It
intercepts selected Linux file-system syscalls in a client process, forwards
metadata and lifecycle operations over RPC, and moves file data through either
server-authoritative lifecycle mappings or explicit RPC/staging fallbacks.

The original implementation used RDMA verbs for the data path. The current tree
uses a fabric-neutral CXL-oriented block handle API instead, so the core client,
server, and common crates no longer depend on RDMA queue pairs, completion
queues, remote keys, or local absolute-path RDMA crates.

## Status

This repository is a research prototype, not a production file system.

Current tree:

- Metadata/control path uses `tarpc` over TCP and carries caller credentials
  (`Cred { uid, gid, groups }`) on every mutating RPC.
- Legacy block data can be striped across configured servers in 1 MiB blocks.
  The lifecycle/DAX POSIX path currently assigns each pathname/inode to one
  server; multi-server routing works, but range striping of one hot file is a
  measured open optimization.
- The server keeps an in-memory metadata index and routes block I/O through a
  pluggable `BlockBackend`: in-memory, sparse-`mmap` files, or a real CXL/DAX
  device pool.
- Metadata mutations are written to a CRC-32-framed append-only WAL with
  periodic snapshots; the server replays the WAL on startup so persisted state
  survives a crash.
- Legacy block I/O uses `FabricBlockHandle`s with fabric RPC or an explicitly
  negotiated staging region. The old compatible mode that mapped an entire
  final pool is retired and cannot be enabled.
- Lifecycle direct write maps only a server-authorized unpublished candidate;
  lifecycle direct read maps only a published generation and uses a read-only
  mapping. Each endpoint resolves its own local device path; no server pathname
  is sent as storage identity.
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
- Data plane: legacy payload uses fabric-neutral block handles over Blob RPC or
  staging. The formal direct path uses lifecycle grants for one exact range and
  generation; direct access bypasses payload copying, not server allocation,
  persistence, publication, or lease authority.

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
- `FabricBlockHandle`: describes a legacy block for Blob/staging-compatible
  RPCs. Its historical device-offset field is not permission to map a final
  pool.
- `LifecycleDirectGrant` and `LifecycleReadGrant`: describe exact lifecycle
  write and read mappings, including range, generation and region identity.

Current RPCs:

- `connect_fabric`
- `read_file_block`
- `write_file_block`
- `read_fabric_block`
- `write_fabric_block`

The direct lifecycle route keeps allocation and publication on the server. A
client may map only the exact range returned by a lifecycle grant, using its
own local device configuration. `read_fabric_block` and `write_fabric_block`
remain the explicit legacy Blob path rather than an implicit direct fallback.

## Build Requirements

The default workspace no longer requires the old local RDMA and Corundum paths.
You need:

- Rust stable toolchain.
- `libsyscall_intercept` for the x86 `badfs-intercept` backend.
- Linux userspace.

The core crates check without RDMA hardware or CXL hardware. Physical CXL use
still requires both endpoints to identify the same region and a backend/provider
whose visibility and persistence contracts match the selected lifecycle mode.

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
  `BADFS_DATA_DIR/blocks/`. `BADFS_FSYNC_ON_CLOSE=1` makes `close(2)` request
  the legacy fsync path, but that path does not yet propagate backend flush
  failures and is not a complete durability contract. Metadata WAL + snapshot
  recovery happens on startup.
- `cxl`: opens a CXL/DAX device (`BADFS_CXL_DEVICE`, e.g. `/dev/dax0.0` or any
  pre-allocated file) and manages a persistent pool. In the legacy data domain
  this remains a server-owned backend reached by Blob RPC or staging; it is not
  exported as a whole-pool client mapping.

Lifecycle direct uses a server-authoritative pool and one client-local device
mapping per server. `BADFS_LIFECYCLE_DEVICE` configures the one-server case;
`BADFS_LIFECYCLE_DEVICES` is a comma-separated list aligned one-to-one with
`BADFS_SERVERS`. A strict write/read setup uses, as applicable:

```bash
BADFS_POSIX_DATA_PATH=lifecycle
BADFS_LIFECYCLE_DEVICE=/dev/dax0.0
BADFS_LIFECYCLE_DIRECT_REQUIRED=1
BADFS_LIFECYCLE_DIRECT_READ_REQUIRED=1
```

When either `REQUIRED` setting is enabled, preload client initialization is
fail-closed: a missing server, device, or negotiated capability terminates the
process with `BADFS_STRICT_LIFECYCLE_DIRECT_INIT_FAILED` instead of disabling
interception and running the workload against the host filesystem. The same
contract applies when an application-created thread calls
`badfs_enable_intercept_for_current_thread`.

`BADFS_TRUSTED_DIRECT_FINAL` is retired. Only unset or an explicit false value
is accepted; true, invalid text, and non-UTF-8 values fail at startup instead
of silently falling back to another payload route or the host filesystem.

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

Benchmark output must be interpreted together with the selected data-path
counters. A completed workload or a `cxl` backend name does not prove that
lifecycle direct was used. For strict direct measurements, require the matching
direct read/write counters to be non-zero and Blob/staging/legacy payload
counters to be zero. File-backed and simulator results are not physical-CXL
performance evidence.

### Current multi-QEMU IO500 measurements

The current measured topology is 10 client QEMUs and 2 LegoFS server QEMUs,
with 5 vCPUs and 2 GiB guest DRAM per VM, 10 MPI ranks, one shared 64 GiB CXL
Type-3 region, CXLMemSim `ssd-stream`, 64 KiB coherence ranges, 4 KiB residency
pages, a 512 MiB device-DRAM cache, and a 32 MiB residency budget per endpoint.
These are full-system emulation measurements, not physical-CXL results.

The newest permission/residency-split binary was measured three times in the
30-second, official-shaped random-4K diagnostic. Medians compare I83--I85 with
the otherwise identical I78--I80 runs:

| phase or counter | I78--I80 median | I83--I85 median | change |
|---|---:|---:|---:|
| IOR easy write, GiB/s | 0.278366 | 0.305509 | +9.75% |
| IOR random-4K read, GiB/s | 0.086815 | 0.092365 | +6.39% |
| random-4K read, approximate 4 KiB IOPS | 22,758 | 24,213 | +6.39% |
| GETS | 674,762 | 376,428 | -44.21% |
| PUTS | 669,414 | 294,291 | -56.04% |

All three candidate runs completed MPI with rc=0, passed the IO500 integrity
verifier, produced all 10 intercept summaries, and had no timeout, protocol,
delivery, server-copy, cache-pressure, or residual-process failures. The other
phases were deliberately disabled, so the overall IO500 `INVALID` marker is
expected for this diagnostic.

The most recent accepted 10-client/2-server phase baselines for easy, hard, and
metadata use the preceding binary and therefore still need to be rerun after
the permission/residency split. Easy and hard are fixed-work smoke tests;
metadata creates exactly 128 easy and 128 hard objects per rank:

| phase | median throughput | median time |
|---|---:|---:|
| IOR easy write | 0.318040 GiB/s | 2.1187 s |
| IOR easy read | 0.895517 GiB/s | 0.8749 s |
| IOR hard write | 0.014225 GiB/s | 0.6445 s |
| IOR hard read | 0.038910 GiB/s | 0.3703 s |
| MDTest easy create | 0.715854 kIOPS | 3.0879 s |
| MDTest hard create | 0.174762 kIOPS | 8.5808 s |
| Find | 12.934911 kIOPS | 0.3030 s |
| MDTest easy stat | 2.581290 kIOPS | 1.7840 s |
| MDTest hard stat | 3.122370 kIOPS | 1.6129 s |
| MDTest easy delete | 0.468251 kIOPS | 3.9942 s |
| MDTest hard read | 0.680751 kIOPS | 3.0738 s |
| MDTest hard delete | 0.429740 kIOPS | 4.1286 s |

There is not yet an accepted full 300-second IO500 run for the current binary,
so this repository does not claim a valid aggregate or leaderboard score. The
complete measurements, run IDs, correctness evidence, and component-level
attribution are in
[`docs/perf/qemu-permission-residency-split.md`](docs/perf/qemu-permission-residency-split.md)
and
[`docs/perf/qemu-bi-nodelay-two-phase-revoke.md`](docs/perf/qemu-bi-nodelay-two-phase-revoke.md).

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

### CXL BI iterative optimization

The repository pins the back-invalidation integration platform at
`platform/CXLMemSim-riscv`. Initialize its two explicit submodule levels with:

```bash
git submodule update --init platform/CXLMemSim-riscv
git -C platform/CXLMemSim-riscv submodule update --init
platform/CXLMemSim-riscv/scripts/check-deps.sh
```

Do not use a recursive update from this repository root: the platform already
owns its required component gitlinks, while candidate LegoFS commits may
themselves contain the platform gitlink.

Use distribution packages for generic host dependencies. The one known
version exception on Ubuntu 24.04 is Meson: the pinned QEMU requires Meson
1.5 or newer, so this checkout keeps Meson 1.8.1 and `pycotap` in
`.cxl-bi-tools/uv`; build/run output goes under `.cxl-bi-runs`. The wrapper
automatically prepends that environment and does not require a repository-local
APT sysroot. Rust is managed by rustup, with Cargo available from
`$HOME/.cargo/bin` in zsh.

The frozen baseline analysis is in
[`docs/cxl-bi/current-problems-and-directions.md`](docs/cxl-bi/current-problems-and-directions.md).
The interface-derived design, including the local 3FS/IO500 audit, checksum
decision, per-operation protocol derivation, and coherence/persistency state
machines, is in
[`docs/cxl-bi/interface-derived-design-analysis.md`](docs/cxl-bi/interface-derived-design-analysis.md).
The IO500-specific proposal assessment, existing-COW comparison, measured
I09 baseline, I10--I12 optimizations, and next-iteration order are in
[`docs/cxl-bi/io500-design-assessment.md`](docs/cxl-bi/io500-design-assessment.md).
I11's coherent publication descriptor, read-mapping cache, correctness proof,
and cache-off/on IO500 comparison are recorded in
[`docs/cxl-bi/iterations/I11-coherent-publication-read-cache.md`](docs/cxl-bi/iterations/I11-coherent-publication-read-cache.md).
I12's 22-phase extended coverage, actual syscall census, pfind `realpath`
support, trace-barrier removal, and complete before/after table are recorded in
[`docs/cxl-bi/iterations/I12-io500-extended-coverage-and-trace.md`](docs/cxl-bi/iterations/I12-io500-extended-coverage-and-trace.md).
I13's small-Blob experiment is retained as history; I14 supersedes that data
path with unified DAX, owner-private write arenas, trusted-unmap reclaim,
linear state deltas, and 1C1S/2C1S/2C2S measurements:
[`docs/cxl-bi/iterations/I14-unified-dax-arena-reclaim-multiserver.md`](docs/cxl-bi/iterations/I14-unified-dax-arena-reclaim-multiserver.md).
The required inspect/change/coherence-and-persistency/measure/compare loop,
including 1-client/1-server, 2-client/1-server, and 2-client/2-server gates, is in
[`docs/cxl-bi/optimization-loop.md`](docs/cxl-bi/optimization-loop.md).

The platform intentionally has no nested LegoFS submodule. Its Type-3 workflow
always builds this parent repository. Committed and uncommitted trees are both
allowed so the edit/build/run loop stays fast; use a fresh build/run directory
when switching between baseline and candidate.

## Source Map

Useful places to start:

- `badfs-common/src/rpc.rs`: shared RPC interface.
- `badfs-common/src/fabric.rs`: CXL-oriented fabric session and block handle
  types.
- `badfs-common/src/data/data_storage.rs`: server-side data allocation and
  exported block locations.
- `badfs-client/src/lib.rs`: client syscall handling and read/write scheduling.
- `badfs-server/src/rpc.rs`: server RPC implementation.

For a physical CXL port, start at the lifecycle grant, local region identity,
exact-range mapping and range-persistence contracts in `badfs-common` and
`badfs-server`. Do not reintroduce whole-pool mapping through
`FabricBlockHandle`.
