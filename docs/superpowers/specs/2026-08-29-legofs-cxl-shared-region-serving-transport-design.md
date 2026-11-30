# LegoFS CXL Shared-Region Serving Transport Design

Date: 2026-08-29

Status: reviewed design

## 1. Purpose

LegoFS currently moves file data through CXL/DAX in selected paths, but its
namespace, metadata, lifecycle, persistence and other filesystem commands still
depend on `tarpc` over TCP. This splits one filesystem operation across two
transports and leaves TCP on the timed IO500 path.

The first objective is deliberately narrow: retain the existing syscall entry,
filesystem semantics and authoritative backend, while replacing the serving
transport with direct CPU load/store access to a mapped CXL shared region. The
work starts at the real `LD_PRELOAD` syscall entry and reaches IO500 after every
small group of operations. It does not build a second filesystem engine before
the benchmark can exercise it.

## 2. Meaning of “CXL shared-region transport”

In this document, CXL shared-region transport is an application-layer term:

- a LegoFS client and authority map assigned ranges of a CXL region;
- they exchange queue entries, command arguments, responses and registered data
  references with CPU loads and stores;
- the shared structures are a LegoFS software ABI, not a CXL hardware command
  format and not a POSIX `shm_open` object.

The following layers must not be conflated:

| Layer | Requirement |
|---|---|
| LegoFS serving path | Filesystem and internal serving operations use the CXL shared-region ABI and never TCP. |
| LegoFS bootstrap | TCP may provision a new session and may be reopened for a later rebind. It carries no filesystem operation. |
| Guest MPI | Outside this design. It may use its existing transport. |
| QEMU to CXLMemSim | Emulator-internal implementation detail. It may use TCP, a Unix socket or host shared memory while preserving the configured CXL 3.0/BI semantics. |
| Physical platform | CPU access to appropriately mapped, coherent CXL shared memory according to the platform's documented CXL capabilities. |

Consequently, “zero serving TCP” is measured at the LegoFS application boundary.
It does not incorrectly count an emulator's private transport as a filesystem
RPC.

## 3. Goals and non-goals

### 3.1 Goals

1. Every filesystem syscall handled by LegoFS uses the CXL shared-region
   transport after session readiness.
2. Cross-authority transaction messages, persistence completion, recovery,
   retire/grace, checkpoint and migration state also use that transport.
3. The candidate constructs one authoritative filesystem implementation. TCP
   and CXL adapters must not contain separate filesystem semantics.
4. Transport congestion causes internal backpressure, not a changed POSIX
   result or a TCP fallback.
5. The first implementation reaches real QEMU+CXL IO500 phases immediately and
   produces explicit path and timing evidence.
6. The implementation uses only documented coherent shared-memory behavior;
   timeout recovery, Forced Release and private simulator commands are not
   treated as hardware safety guarantees.

### 3.2 Non-goals of the first milestone

- Direct metadata reads, zero-command open, application-visible direct CXL
  `mmap`, GC reuse and other advanced fast paths.
- A replacement namespace, inode authority or persistence engine.
- Automatic fenced takeover. The existing `PhysicalIsolationCertificate`
  design remains the prerequisite for that feature.
- Replacing MPI communication.
- Constraining the host transport used internally by QEMU or CXLMemSim.
- Establishing physical-hardware performance or persistence evidence from the
  functional model.

## 4. Minimal architecture

The candidate adds only three production components.

### 4.1 `BootstrapRegistrar`

The registrar accepts a low-frequency TCP connection and returns a bounded
session descriptor containing:

- region UUID and layout/ABI digest;
- filesystem and serving generation;
- session and lane generation;
- authority and lane role;
- exact SQ, CQ, request-cell, response-cell and optional bulk-window ranges;
- queue geometry and page-role permissions;
- the trusted-client credential/session binding.

The client and authority then exchange `CLIENT_READY` and `SERVER_READY` through
assigned CXL cells. Only after both sides validate the same descriptor does the
session enter `CXL_READY`. The bootstrap socket is then closed. A new client, or
a client whose session has been formally invalidated, may open a new bootstrap
connection; it may not send a filesystem request on it.

Read-only monitoring may use a separate network endpoint. Its loss must not
change a ServingGate, authorize recovery, carry missing state or affect any
filesystem result.

### 4.2 `CxlServingTransport`

Each `ProcessClient` initially receives one SPSC lane and one local progress
worker. A lane contains a fixed-depth SQ, a fixed-depth CQ and request/response
cells addressed by the same absolute sequence number. More lanes may be added
only lazily and under a process-wide bound after measurement demonstrates that
one lane is saturated.

The authority uses a fixed, small number of progress workers over an
explicitly active lane set. No CXL-specific interrupt or private simulator
operation is required: authority workers poll CXL queue state with bounded
adaptive backoff, while the client progress worker wakes local syscall threads
with a host-local futex.

One implementation serves three lane roles:

- `CLIENT_FS` for syscall-facing filesystem operations;
- `AUTHORITY_INTERNAL` for PREPARE, COMMIT, participant receipts and related
  authority-to-authority work;
- `RECOVERY_CONTROL` for recovery, persistence completion, retire/grace,
  checkpoint and migration work.

The roles use separate lane descriptors and writer permissions, not separate
transport stacks.

### 4.3 `FsOpsDispatcher`

Filesystem semantics are extracted from the current `LegofsServer` transport
adapter into one transport-neutral dispatcher. `FsOp` is the sole serving
operation vocabulary and is matched exhaustively. The CXL adapter decodes a
frame and invokes this dispatcher. A legacy tarpc adapter may remain for legacy
tests and historical A/B runs, but the `cxl_only` candidate never constructs a
tarpc filesystem listener.

The resulting path is:

```text
LD_PRELOAD syscall
  -> existing ProcessClient and FD semantics
  -> CxlServingTransport
  -> CXL SQ / request cell
  -> FsOpsDispatcher
  -> existing metadata, lifecycle, data and persistence implementation
  -> CXL response cell / CQ
```

There is no second authority, namespace or metadata backend.

## 5. Software ABI and queue geometry

The initial ABI is fixed-width little-endian at its framing boundary. A 64-byte
request header contains, at minimum:

```text
magic                 u32
abi_version           u16
opcode                u16
flags                 u32
payload_length        u32
session_generation    u64
lane_generation       u64
sequence              u64
request_id            u64
op_id_high             u64
op_id_low              u64
```

The response header binds the same session, lane, sequence, request and logical
operation identities, plus status and encoded response length. Region identity
and layout digest are bound by the immutable session descriptor and are not
repeated in every hot entry.

The operation body uses the already shared request/response types with one
pinned, fixed-integer, little-endian codec configuration. The exact type set,
codec version and configuration are part of the ABI digest. An ABI digest
mismatch prevents `CXL_READY`; it is never handled by best-effort decoding.

Initial queue geometry is intentionally static:

- depth: 64 entries;
- request cell: 8 KiB;
- response cell: 64 KiB;
- slot: `absolute_sequence % depth`.

These are initial measured defaults rather than permanent performance claims.
Changing them changes the layout digest and requires a new session. There is no
runtime variable-size response allocator in the first implementation.

Request cells, response cells and producer/consumer state occupy ranges with a
single writer role. Client-owned SQ/request pages, authority-owned CQ/response
pages and their producer/consumer pages are separated at page granularity.
The first candidate uses the already accepted trusted-client model; it does not
claim that software page permissions are physical fencing evidence.

## 6. Request and response protocol

For sequence `s`:

1. The client waits until SQ slot `s` and the corresponding response credit are
   free.
2. It encodes the command into request cell `s`, including the matching
   generation, sequence and length.
3. It publishes the SQ entry and producer index with release ordering.
4. The authority acquires the entry, validates the descriptor generations,
   sequence, opcode, lengths and every referenced range.
5. The authority copies the full command into authority-owned DRAM and validates
   the cell identity again before executing it.
6. It invokes `FsOpsDispatcher` exactly once for that accepted attempt.
7. It writes the response body and header into response cell `s`, then publishes
   the CQ entry with release ordering.
8. The client progress worker acquires the CQ entry, copies and validates the
   response, advances CQ consumption and wakes the local waiter.
9. Only confirmed CQ consumption makes request/response slot `s` reusable.

SQ depth never exceeds response capacity. Therefore an authority never accepts
a mutation unless its terminal response location has already been reserved.
When a ring is full, callers wait; internal congestion does not manufacture
`EAGAIN` for an otherwise blocking POSIX operation.

`request_id` identifies one transport attempt. The 128-bit `op_id` identifies a
logical mutation and remains separate. Reads may use a zero logical operation
ID. Existing trusted-client credentials travel in the versioned operation body
or are bound by the session as appropriate; this transport does not introduce a
new authentication service.

Transport framing does not add an unconditional whole-payload checksum to every
coherent-memory message. Publication ordering, immutable ownership until CQ
consumption, sequence/generation validation and platform poison/error reporting
protect the transient exchange. Existing semantic and persistent-data checksums
remain unchanged.

## 7. Variable-size data

Paths, metadata and small results use fixed request/response cells. The existing
CXL/DAX extent or registered-window path continues to carry large file payloads;
its reference is placed in the command body. A legacy Blob must either fit a
cell or use a session's preassigned CXL bulk window. It may never fall back to a
TCP Blob RPC.

`getdents64` may legally return fewer bytes than the caller supplied. The server
therefore caps one response at the response-cell limit and returns a stable
directory cookie for the next call. Cookies use the filesystem's stable logical
directory identity, not a raw physical segment offset. This avoids a separate
transport continuation allocator.

Release/acquire ordering establishes visibility of transport messages. It is
not a persistence proof and does not change existing payload flush, drain,
receipt or durable-record rules.

## 8. Failure behavior

- An ABI, generation, sequence, opcode or range mismatch is rejected before
  dispatch and invalidates the session. It never selects another transport.
- A bootstrap TCP failure before `CXL_READY` fails session creation. TCP loss
  after `CXL_READY` has no effect on existing filesystem operations.
- A request timeout does not free its request cell, response cell, operation
  identity or lane, and does not authorize replay.
- If a response is lost or the serving generation changes, the caller receives
  an unknown/EIO outcome unless the same `op_id` has a deterministic status
  proof. It may not blindly create a new mutation.
- The first milestone supports clean restart. Old lanes are quarantined and a
  new serving generation receives fresh lanes; the first milestone deliberately
  does not reuse uncertain lanes.
- Timeout, network loss, process disappearance and mapping loss are not physical
  isolation evidence. Fenced takeover remains disabled until the separately
  specified `PhysicalIsolationCertificate` path is satisfied.
- Recovery and future fenced takeover exchange their software state through
  `RECOVERY_CONTROL` CXL lanes. They may not reconstruct missing state over TCP.

### 8.1 Runtime ServingGate and cooperative clean restart

The current shared-region transport implements clean restart by extracting the
minimum type-safe subset of the reviewed provider-v2 Gate design. It does not
restore the old experimental stack wholesale and does not collapse clean stop
into physical isolation.

The serving layout reserves disjoint protection-granularity ranges for:

- the runtime `ServingGate`, which is visibility/admission state and never a
  recovery authority;
- the durable `CleanStopCertificate` and one-use
  `CleanRestartAuthorization` chain;
- lane descriptors and their role-separated writer ranges.

The layout/format generation changes when these ranges are introduced. The
Gate and clean records are fixed-width little-endian, reserved-zero,
non-wrapping-generation and domain-separated. They bind the exact authority,
region/layout generation, old and target serving incarnations, predecessor
Gate token, durable checkpoint cut and full record digest. A clean record is
not decodable as a `PhysicalIsolationCertificate`, and neither type can be
substituted for the other by matching a digest or generation.

The only legal cooperative transition is:

```text
SERVING
  -> ADMISSION_CLOSED
  -> CLEAN_STOPPED
  -> RECOVERING(new serving incarnation)
  -> SERVING(new serving incarnation)
```

`ADMISSION_CLOSED` is fail-closed runtime state, not stop proof. Before sealing
the clean certificate, the old authority must prove that every `CLIENT_FS`
lane completed `RELEASE_OWNER`, the release CQE was consumed, all four lane
sequences are equal, no client lane remains in the active polling set, no
dispatcher task is busy, background snapshot mutation is stopped, and the
metadata/lifecycle/transaction durable cut has completed. The clean
authorization binds one exact successor and is durable-consumed once. Timeout,
heartbeat expiry, PID disappearance, mapping loss, a bare Gate state or an
ordinary process signal can close admission but can never create or consume
the certificate.

The new authority opens the existing serving prefix instead of initializing or
zeroing it. It validates and consumes the exact clean authorization before
retiring old descriptors or changing the serving incarnation. It then enters
`RECOVERING`, reconstructs runtime visibility from each authority's continuous
durable prefix with dependency-closed cross-authority commits, establishes
`V=D`, and publishes `SERVING`. Bootstrap and normal filesystem dispatch remain
closed until that publication. No old lane is reused in the new serving
generation; new sessions receive freshly initialized descriptors.

For the current command path, an authority-local atomic admission cache mirrors
the CXL Gate and adds O(1) DRAM work at dispatch. Management transitions publish
the shared Gate before updating the local state. Any future client direct
metadata/root read must independently use the already specified
read-admission/QSBR, Gate-before-and-after validation protocol; the local cache
does not weaken that rule. Clean-stop work is O(active lanes), and recovery is
O(the accepted durable log prefix); neither runs in the timed syscall hot path.

The first executable gate uses a cohort boundary so that the restart proof is
not confounded with unimplemented OFD/session migration: a client cohort writes
and cleanly releases, the authority performs the CXL clean transition and is
actually restarted, and a fresh cohort verifies the recovered namespace and
payload before an ordinary `2C1S tiny` run. The next increment adds lazy client
rebind at a syscall boundary and an in-run fault point. A cohort-bound result is
reported as such and never presented as live transparent restart evidence.

## 9. Operation coverage

The implementation first connects the exact real-syscall chain needed for a
minimal filesystem lifecycle:

```text
mkdir -> open/create -> write -> fsync -> read/fstat -> unlink
```

It then expands `FsOp` in IO500 phase order:

1. IOR easy write/read;
2. mdtest easy write/stat/delete;
3. IOR hard write/read;
4. mdtest hard write/read/stat/delete;
5. find;
6. random 4 KiB read.

After the IO500 surface is complete, every remaining serving method in the
current `LegofsService` is either represented by `FsOp` or explicitly declared
unsupported by the product capability matrix. A LegoFS-owned unsupported syscall
fails closed. It is never forwarded to the host filesystem or tarpc.

## 10. Incremental implementation gates

Implementation begins from the known-correct 2026-08-18 LegoFS source
`0dd8149fc2c8fd9810eae41048d89489ac1f9945`. Saved later ring/ABI modules may be
imported individually after review; the later experimental stack is not restored
wholesale.

### Gate 1: real CXL serving loop

- Build the descriptor, one SPSC lane, cells, client progress worker, authority
  poller and transport-neutral dispatcher.
- Route the minimal lifecycle above from `LD_PRELOAD` through the CXL lane.
- Run a 1C1S QEMU+CXL semantic smoke on the remote test server.
- After `CXL_READY`, reject traffic to the LegoFS filesystem TCP port and prove
  the smoke still passes. MPI and the emulator's host-side transport remain
  untouched.

### Gate 2: IO500 syscall surface

- Add operations in the phase order in section 9.
- After each group, run a short IO500 workload through the real syscall entry.
- Expand functional topology through 1, 2, 4, 6 and 10 clients.
- Do not defer IO500 until every legacy service method is ported.

### Gate 3: all serving control and failures

- Remove construction of the candidate filesystem tarpc listener.
- Complete the remaining serving methods.
- Route authority-internal and recovery-control frames through the same ring
  implementation.
- Validate two-authority PREPARE/COMMIT, generation mismatch, clean restart,
  unknown results and lane quarantine.

### Gate 4: complete official workload

- Run the official 300-second 10C1S standard configuration.
- Require every phase, `invalid=false`, verifier `rc=0` and `[OK]`.
- Report all bandwidth in GiB/s, metadata rates in kIOPS, elapsed times and the
  MD/BW/total score.

All compilation and execution occur on
`vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`. Algorithm changes
incrementally rebuild LegoFS, syscall intercept and the guest payload. QEMU,
kernel and CXLMemSim are not rebuilt when unchanged.

## 11. Evidence and observability

Every timed result must contain positive CXL evidence:

```text
cxl_sqe_submitted
cxl_sqe_consumed
cxl_cqe_published
cxl_cqe_consumed
fsop_dispatches_by_opcode
```

All four queue totals must be equal and nonzero for exercised operations. The
following must be present and zero rather than absent:

```text
filesystem_tcp_requests
legacy_tarpc_calls
blob_tcp_bytes
transport_fallbacks
host_filesystem_fallbacks
forbidden_syscall_forwards
generation_or_identity_acceptance_errors
```

Bootstrap connections and bytes are counted separately and must precede
`CXL_READY`. A decisive integration test rejects only the guest's LegoFS service
port after readiness and leaves MPI and emulator-internal connections intact.

From the first vertical slice, counters accumulate time in:

- syscall interception and argument preparation;
- SQ credit/enqueue wait;
- CQ completion wait;
- authority queue wait;
- dispatcher/backend execution;
- persistence wait.

Remote host `perf` profiles QEMU and CXLMemSim when a phase regresses. This makes
queueing, filesystem work, emulation and persistence costs distinguishable.

## 12. Performance decisions

Correctness and path gates precede performance claims. Short A/B workloads use
paired runs and the already accepted rule:

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(5%, 2 * rMAD)
protected median regression <= 3%
```

The first complete standard run is not delayed merely to accumulate statistical
repeats. A formal performance claim subsequently uses five interleaved paired
runs and reports inconclusive noise rather than deleting samples.

The historical 2026-08-18 10C1S run remains the semantic and performance
reference. The 2026-08-29 rollback rerun produced an initial
`ior-easy-write=0.000119 GiB/s` in `1312.217 s`, while the historical result was
`0.000904 GiB/s` in `367.418 s`. Its repeated stalls in
`msync -> dax_fsync -> arch_wb_cache_pmem` make that rerun an unhealthy platform
sample, not a valid transport A/B baseline. Implementation may proceed, but a
performance comparison requires a stable paired baseline on the same platform.

## 13. Completion criteria

This design is complete only when:

1. the official 10C1S IO500 run passes through the actual syscall entry;
2. all exercised filesystem commands and internal serving messages use CXL
   shared-region queues;
3. cutting the LegoFS guest TCP service port after bootstrap does not affect the
   run;
4. all positive and zero-path counters satisfy section 11;
5. no unsupported syscall, timeout or generation failure can fall back to TCP or
   the host filesystem;
6. the result bundle records the source, guest payload, QEMU, CXLMemSim, kernel,
   topology, ABI and workload identities;
7. functional-model results are labeled as such and are not presented as
   physical-hardware CXL evidence.
