# BadFS

BadFS is an experimental distributed file system implemented in Rust. It
intercepts selected Linux file-system syscalls in a client process, forwards
metadata operations over RPC, and moves file data through a one-sided data
path.

The original implementation uses RDMA verbs for the data path. The current
development direction is to port that data path to a CXL fabric backend, so
BadFS can use fabric-attached memory instead of RDMA queue pairs, completion
queues, remote keys, and RISC-V-specific deployment assumptions.

## Status

This repository is a research prototype, not a production file system.

Current tree:

- Metadata/control path uses `tarpc` over TCP.
- Data is striped across configured servers in 1 MiB blocks.
- The server stores metadata in `DashMap` structures and file data in registered
  memory blocks.
- The client currently still contains RDMA-specific code in
  `badfs-client/src/rdma.rs`, `badfs-server/src/rdma.rs`, and shared RPC/data
  types.
- The intended CXL port should replace RDMA memory registration and remote
  key/address exchange with CXL fabric memory handles.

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
- Data plane: the client reads and writes file data directly against memory
  owned by the target server. In the original implementation this is RDMA
  read/write. In the CXL fabric port this should become access to mapped CXL
  fabric memory.

File data is divided into `BLOCK_SIZE` chunks. The default block size is
`1 * 1024 * 1024` bytes. Blocks are distributed across servers with
`SimpleHashDistributor`, and reads/writes are scheduled against the relevant
server-local block offsets.

## CXL Fabric Port Plan

The CXL port should keep the high-level BadFS protocol but replace the transport
types used by the data path.

The main changes are:

- Replace RDMA endpoint handshakes with CXL fabric session discovery or mapped
  memory setup.
- Replace `(RemoteKey, RemoteMemoryBlockAddress)` with a fabric-neutral block
  handle, for example a server id, fabric window id, base offset, and length.
- Replace `ibverbs::MemoryRegion` server blocks with memory that can be exposed
  through the selected CXL fabric mechanism.
- Replace client `post_send_read` and `post_send_write` calls with CXL backend
  reads/writes or direct mapped-memory copies.
- Remove completion queue accounting once writes are synchronous or once the CXL
  backend exposes its own completion mechanism.
- Keep the existing RPC methods for metadata and allocation unless the CXL
  fabric manager already provides equivalent discovery.

Suggested target abstraction:

```rust
pub struct FabricBlockHandle {
    pub server_id: usize,
    pub window_id: u64,
    pub offset: usize,
    pub length: usize,
}

pub trait FabricDataPath {
    fn read(&self, handle: &FabricBlockHandle, remote_offset: usize, dst: &mut [u8]);
    fn write(&self, handle: &FabricBlockHandle, remote_offset: usize, src: &[u8]);
}
```

After that abstraction exists, the RDMA backend can be deleted or kept behind a
feature flag while the CXL backend is brought up.

## Build Requirements

The existing RDMA-oriented tree expects local dependencies that are not vendored
in this repository:

- Rust toolchain compatible with the crate editions and feature usage.
- `libsyscall_intercept` for `badfs-intercept`.
- `rust-librpma` or compatible `ibverbs` crate at `/root/tmp/rust-librpma`.
- `CorundumAllocator` and `corundum` at `/root/CorundumAllocator`.
- A persistent memory pool path matching `badfs-server/src/main.rs`, currently
  `/mnt/pmem0p1/test.pool`.

For the CXL port, the `ibverbs` dependency should eventually be removed from
`badfs-common`, `badfs-client`, and `badfs-server`.

## Running The Prototype

Server addresses and the intercepted base path are currently hard-coded in
`BadfsConfig`:

```rust
server_address: vec!["192.168.10.4:3344".into(), "0.0.0.0:3345".into()],
base_path: "/storage/io500-test".to_string(),
```

To run the current prototype:

1. Start one `badfs-server` process per configured server address.
2. Ensure the server persistent memory pool exists.
3. Build the client and intercept library.
4. Run a target application with the BadFS intercept library preloaded.
5. Access files under the configured `base_path`.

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

- The data path is still RDMA-specific until the CXL backend is implemented.
- Configuration is hard-coded instead of loaded from a file or environment.
- The implementation is Linux-specific.
- Directory entry packing currently has architecture-specific code paths.
- Persistence, crash recovery, permissions, and full POSIX semantics are not
  complete.
- The root `Cargo.toml` references `badfs-playground`, which is not present in
  this checkout.

## Development Notes

Useful places to start:

- `badfs-common/src/rpc.rs`: shared RPC interface.
- `badfs-common/src/data/data_storage.rs`: server-side data allocation and
  exported block locations.
- `badfs-client/src/lib.rs`: client syscall handling and read/write scheduling.
- `badfs-client/src/rdma.rs`: current RDMA client connection setup.
- `badfs-server/src/rdma.rs`: current RDMA server connection setup.
- `badfs-server/src/rpc.rs`: server RPC implementation.

For the CXL port, start by changing shared RPC/data types in `badfs-common`.
Once the shared handle type no longer depends on `ibverbs`, update the server
allocation path, then replace the client read/write backend.
