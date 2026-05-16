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

- Metadata/control path uses `tarpc` over TCP.
- Data is striped across configured servers in 1 MiB blocks.
- The server stores metadata in `DashMap` structures and file data in
  fabric-addressable block windows.
- The client asks servers for `FabricBlockHandle`s and performs reads/writes
  through fabric RPC calls.
- The current CXL path is a portable RPC fallback for CXL-style handles. A real
  CXL memory mapping backend can replace those RPC block operations without
  changing the file striping scheduler.
- The code builds on the host without vendored RDMA or Corundum dependencies.

## Workspace Layout

- `badfs-common`: shared metadata, file descriptor, RPC, and data storage types.
- `badfs-server`: server binary and RPC service implementation.
- `badfs-client`: syscall-level client logic and distributed read/write path.
- `badfs-intercept`: `libsyscall_intercept` hook that redirects supported
  syscalls to `badfs-client`.
- `badfs-fuzz`: fuzzing harness for client operation sequences.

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
- `libsyscall_intercept` for `badfs-intercept`.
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

The installed toolchain in this workspace only has `x86_64-unknown-linux-gnu`
and `wasm32-unknown-emscripten`, so a real RISC-V cross-check still requires:

```bash
rustup target add riscv64gc-unknown-linux-gnu
cargo check -p badfs-client --target riscv64gc-unknown-linux-gnu
```

`badfs-intercept` may still depend on whether `libsyscall_intercept` is
available for the selected RISC-V userspace.

## Running The Prototype

Server addresses and the intercepted base path are currently hard-coded in
`BadfsConfig`:

```rust
server_address: vec!["192.168.10.4:3344".into(), "0.0.0.0:3345".into()],
base_path: "/storage/io500-test".to_string(),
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

## Supported Operations

The client currently intercepts a subset of common file-system syscalls:

- `open`, `openat`, `creat`, `close`
- `read`, `write`, `lseek`
- `stat`, `lstat`, `access`
- `mkdir`, `unlink`, `rmdir`
- `getdents`
- `readlink`

Unsupported operations are forwarded back to the kernel when possible.

## Known Limitations

- The checked-in CXL path is an RPC-backed fabric fallback, not a hardware CXL
  mapping backend yet.
- Configuration is hard-coded instead of loaded from a file or environment.
- The implementation is Linux-specific.
- Persistence, crash recovery, permissions, and full POSIX semantics are not
  complete.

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
