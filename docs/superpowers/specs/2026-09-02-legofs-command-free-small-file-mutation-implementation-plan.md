# LegoFS Command-free Small-file Mutation Implementation Plan

> **For agentic workers:** Execute this plan task-by-task in the current workspace; each checkbox is a reviewable gate. Do not use performance replicates until the single-run changed-path gate is positive.

**Goal:** Remove the two per-file synchronous CXL commands from eligible small-file create/write/close while preserving direct visibility, dependency-closed durability, recovery and POSIX fallback semantics.

**Architecture:** An authority grants each producer an SPSC runtime publication range and admits multiple producer lanes into one directory membership. Per-shard single-writer bakery words arbitrate duplicate names with coherent aligned load/store only; clients publish immutable metadata, layout, payload references and directly resolvable markers in lane-local overlay roots. A background authority drainer converts each lane's continuous visible prefix into the authority's continuous durable prefix. Conflicting or ineligible operations retain the existing CXL SQ/CQ path.

**Tech Stack:** Rust 2018, fixed-width little-endian CXL ABI, device-DAX shared mappings, Tokio authority workers, existing metadata/lifecycle WAL and packed-small-cell implementation, Python IO500 runner.

**Spec:** `components/legofs/docs/superpowers/specs/2026-09-02-legofs-command-free-small-file-mutation-design.md`

## Current execution status (2026-09-04)

The production syscall slice for Tasks 1-5 is wired and has repeatedly passed
the 2C1S all-phase tiny QEMU+CXL-BI gate.  v104 elided 240/249 eligible create
commands and 245/247 unlink commands, with 296/296 direct metadata commands
elided and zero post-ready TCP fallback.  Product scale gates in Task 6 remain
open; the unchecked historical task lists below are retained as review
criteria rather than claims that the source is absent.

v99, v104 and v105 exposed 6, 2 and 7 `shard_bakery` long-spin reports.  The
winner/loser count covaried with run time because the old loser performed a
coherent CXL load on every spin.  The next bounded slice preserves the Lamport
algorithm but changes the observation cadence to local spin, scheduler yield,
then a 50-us local sleep, and emits exact observations/wait-ns on resolution.
It must pass the existing two-mapping mutual-exclusion/progress test before one
2C1S tiny v106 run.  No timeout may clear a ticket.

## Global Constraints

- Do not modify QEMU, CXLMemSim, Linux, OpenSBI, U-Boot or CXL hardware semantics.
- The local workspace is the only backup; remote builds/tests run under `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`.
- Serving fallback is CXL SQ/CQ only; post-ready TCP/tarpc/Blob/staging fallback remains zero.
- `DentryKey` includes the complete parent `FileId`; inode home never changes on rename/hardlink.
- Enter read/mutation admission before the first Gate/MetaRef load; roots, markers and Gate are jointly revalidated.
- Runtime roots/markers/cursors are not recovery authority. Recovery accepts continuous dependency-closed durable prefixes and rebuilds `V=D`.
- Timeout is never durability, fencing, grace, writer revocation, request/lane reclamation or safe reuse evidence.
- Every code increment uses unit/recovery tests first, then at most one 2C1S directional IO500 run. A negative signal stops expansion.
- A lease conflict is detected and claimed before any durable inode/arena allocation; rejected claims produce zero WAL records and zero persistence barriers.
- A create-only implementation is not a performance candidate. QEMU remains gated until create, packed write and last-close are command-free as one syscall-visible slice.
- Documentation remains uncommitted; do not commit or push without the user's instruction.

---

### Task 1: Fixed direct-mutation ABI and executable state model

**Files:**
- Create: `components/legofs/legofs-common/src/serving_transport/direct_mutation.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/mod.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/layout.rs`
- Test: `components/legofs/legofs-common/tests/serving_transport.rs`

**Interfaces:**
- Consumes: `FileId`, `DentryKey`, `TxnRef`, `ServingGateSnapshot`, `LifecyclePhysicalRef`, `LifecycleMappingPlacement`, `FabricRegionMapping`.
- Produces: `DirectMutationGeometry::new`, `DirectMutationLease::encode_le/decode_le`, `DirectMutationRecord::encode_le/decode_le`, `DirectMutationWriterState`, derived `DirectMutationState`, `DirectMutationModel::step`, and disjoint metadata-layout ranges.

- [ ] Add failing layout tests that construct maximum client-lane geometry and prove catalog, lane rings, txn journal, marker table, direct metadata, direct layout, direct mutation arena/cursors and data pool are aligned, in bounds and pairwise disjoint.
- [ ] Define fixed constants and records. `DirectMutationLease` must bind authority/format/gate generation, lane/session/lane generation, complete parent `FileId`, directory incarnation, lease generation, shard mask, exact record/marker/metadata/layout ranges and pre-granted inode interval. Reject reserved nonzero bytes, trailing bytes, zero generations, arithmetic overflow and out-of-range references.
- [ ] Define `DirectMutationRecord` with client-owned header `{sequence, writer_state, kind, txid, lease_generation, body_len, body_digest}` and bounded bodies for create, file-version publication and writer release. Use explicit little-endian offsets; do not use bincode/serde as the CXL memory ABI. Authority never rewrites this record to mark D/R.
- [ ] Add an executable small-state model with derived transitions `FREE -> WRITING -> SEALED -> VISIBLE -> DURABLE -> RETIRED`; model client-owned record/visible cursor and authority-owned durable/retired cursors separately, enumerate crash after every transition and assert recovery exposes exactly the continuous durable prefix. Assert timeout cannot authorize any transition.
- [ ] Add codec mutation tests that flip every identity/generation/bounds field and require fail-closed decode/validation. Add tests proving a `TxnRef` directly locates its marker without a path or command.
- [ ] Run locally: `cargo test --manifest-path components/legofs/Cargo.toml -p legofs-common serving_transport --no-fail-fast` only if it does not trigger a large fresh build; otherwise run it remotely with `--jobs 64`.

### Task 2: Lane-owned mutation arena, shared-parent membership and joint reader validation

**Files:**
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_mutation.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_metadata.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/lane.rs`
- Test: `components/legofs/legofs-common/tests/serving_transport.rs`

**Interfaces:**
- Consumes: Task 1 geometry/records and existing `ClientLane::enter_direct_metadata_read`.
- Produces: `DirectMutationWriter::open`, `prepare_create`, `prepare_file_version`, `seal`, `publish_visible`; `DirectDirectoryReader::lookup`; `AuthorityMutationReader::next_visible`.

- [ ] Write failing two-mapping tests: one client mapping publishes a create record and one reader mapping resolves its complete `DentryKey`, inode and TxnMarker; a stale/odd root, wrong marker digest or changed Gate must return retry/fail-closed without a command hidden inside the reader.
- [ ] Implement one SPSC producer/consumer cursor pair per client lane. Client writes only its record range and visible producer cursor; authority writes only durable/retired cursors. Cursor wrap or reuse before retirement is rejected.
- [ ] Implement one authority-owned membership sequence per directory plus one lane-local overlay root vector per active producer. Multiple lanes may share the same parent/directory incarnation; a lane remains the sole writer of its intent log, ticket words and overlay roots.
- [ ] Implement per-shard Lamport bakery admission with client-owned choosing/ticket words and `SeqCst` aligned load/store. Prove mutual exclusion by an executable interleaving model and a two-mapping concurrency test; no compare-exchange, private hardware opcode or timeout-based ticket stealing is permitted.
- [ ] Extend direct lookup to: enter QSBR, load Gate and even membership, load the authority base root plus every active overlay root, resolve `TxnRef`, validate marker and after-images, then re-read all markers/roots/membership/Gate. Directory stat/readdir must capture all roots/markers before reading and jointly revalidate after sum/max.
- [ ] Add concurrent tests for reader at every publication boundary, two lanes on one shared parent, duplicate `O_EXCL` race with exactly one winner, legacy-base collision, membership add/revoke, old lease generation, restart Gate change and directory cookie stability across arena relocation.

### Task 3: Authority lease manager and dependency-closed background drain

**Files:**
- Create: `components/legofs/legofs-server/src/direct_mutation.rs`
- Modify: `components/legofs/legofs-server/src/lib.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `components/legofs/legofs-server/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-common/src/rpc.rs`
- Test: `components/legofs/legofs-server/tests/cxl_authority_progress.rs`
- Test: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`

**Interfaces:**
- Consumes: `AuthorityMutationReader::next_visible`, metadata create/batch APIs, lifecycle deferred persistence and authority V/D coordinator.
- Produces: `DirectMutationCoordinator::grant_directory`, `drain_lane`, `drain_conflicts`, `wait_durable`; a bounded `DirectMutationLease` response attached to eligible existing open/create commands.

- [ ] Add failing tests proving a lease is granted only for local parent/name authority and local inode home; multiple SPSC lanes may join one parent, while one lane cannot hold two leases. A failed/conflicting claim must leave allocator next-inode, WAL record count and persistence barriers unchanged. rename/hardlink and cross-home inputs must not receive a lease.
- [ ] Split grant into read-only parent resolution, atomic coordinator claim, durable block allocation, and membership publication. Cancellation before publication removes the pending claim; cancellation/rejection never performs durable allocation.
- [ ] Implement preallocation of inode IDs, marker/record cells and direct metadata/layout cells as one lease grant. Allocation records are included in the authority durability dependency; no per-file allocator barrier is allowed.
- [ ] Add one fixed authority drainer task. It validates lease/Gate/record/marker/root/payload dependencies, applies the visible prefix to authoritative in-memory metadata/lifecycle, then batches metadata WAL, lifecycle and allocator persistence before release-storing the lane D cursor.
- [ ] Make fallback namespace reads/mutations close the relevant membership admission, wait for captured shard tickets, then call `drain_conflicts(parent/shard)` before using authoritative state. This is authority-local work and may not send a socket request. Delete the unconditional dispatcher-entry drain.
- [ ] On checkpoint, close direct publication admission, capture lane visible cursors under the publication write gate, wait until every captured record is dependency-closed D, snapshot/trim, then reopen. Injected persistence failure leaves D unchanged and Gate fail-closed.
- [ ] Add restart tests for visible volatile suffix discard, hole stop, durable orphan, stale lease, writer loss quarantine, clean lease revoke/grace and recovery rebuild with `V=D`.

### Task 4: Syscall-first direct-create correctness slice (unit/model gate only)

**Files:**
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-intercept/src/lib.rs`
- Modify: `components/legofs/legofs-common/src/fs_ops.rs`
- Modify: `components/legofs/legofs-server/src/dispatcher.rs`
- Modify: `scripts/legofs_io500.py`
- Test: existing client/intercept/server tests and `tests/test_legofs_io500_runtime.py`

**Interfaces:**
- Consumes: Tasks 2-3 writer/lease/coordinator.
- Produces: `CxlServingClient::try_direct_create`, process-local provisional writer OFD token, direct-create counters and IO500 changed-path validation.

- [ ] Add syscall tests for `openat(O_CREAT)`, `O_EXCL`, existing-file fallback, mode/uid/gid/timestamps, immediate cross-process stat, duplicate create race, unlink while open, dup/last-close and fork lazy rebind.
- [ ] On the first eligible command response cache the directory lease in `ProcessClient`. On later create, validate root/Gate, consume one FileId/OFD token, publish empty inode+dentry+marker, install fd/OFD locally and return without allocating request_id or SQE.
- [ ] Extend the existing close/commit command to accept a validated direct-created OFD token during this intermediate slice. It atomically drains the create record before applying the existing packed-cell commit; an invalid/replayed token is rejected.
- [ ] Add counters: attempts/hits/fallback reasons, directory lease grants/misses/revokes, files/markers/roots published, `OPEN_OR_CREATE` commands elided and direct-created OFD tokens consumed.
- [ ] Add a production capability gate that rejects lease publication until command-free packed write and last-close are available. Unit/model tests may construct the slice explicitly; a partially wired create path must never reach an IO500 run.
- [ ] Static/unit exit: both lanes can join one shared parent; 64 modeled eligible creates have exactly one namespace winner per key, complete FileId/marker/root accounting, no legacy-base duplicates, and rejected claims perform zero durable work.

### Task 5: Command-free packed write publication and last close

**Files:**
- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-client/src/fabric_mapping.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_mutation.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-server/src/direct_mutation.rs`
- Modify: `scripts/legofs_io500.py`
- Test: lifecycle, client, intercept and runner tests

**Interfaces:**
- Consumes: direct-created OFD token, existing packed `LifecycleMappingPlacement`, provider profile and FileVersion publication.
- Produces: `DirectMutationWriter::publish_small_file_version`, exact target-D wait token, local last-close completion without SQE.

- [ ] Add failing tests for full and partial 1..=4096 B writes, overwrite COW, concurrent reader before/after marker, fstat size/blocks/mtime/ctime, fsync target D, O_SYNC, dup/last-close and failed coherence seal.
- [ ] Reserve packed cells in the directory/process lease refill so steady-state write obtains a private cell locally. A refill remains one CXL command and may not persist per cell.
- [ ] At write/close, revoke RW, perform the provider-specific coherence seal, construct immutable layout and `FileVersionRecord`, publish marker/root and writer-token release, then return after joint V revalidation. Do not wait persistence drain on the ordinary path.
- [ ] Make fsync/fdatasync/O_SYNC wait on the direct record's exact authority durable sequence. A worker failure returns EIO and leaves D unchanged; it never converts timeout to success.
- [ ] Runner gate: eligible `COMMIT_AND_CLOSE` opcode count=0, direct file-version publications=64, exact bytes=249664 per rank, final V=D, zero foreground ordinary-write D waits, and no fallback.
- [ ] Enable the production direct-mutation capability only after all preceding syscall tests pass. Sync the complete changed LegoFS source set (not selected files), verify format generation consistency, and rebuild only the guest payload with `--jobs 64`.
- [ ] Run exactly one 2C1S metadata-smoke. Require both ranks to install membership, eligible `OPEN_OR_CREATE` and `COMMIT_AND_CLOSE` opcodes to equal only measured lease/refill misses, and hard-write to improve >20% over r16 while hard-stat/hard-read do not regress >3%. Stop on the first negative/correctness signal; only then run one confirmation and one 2C1S tiny all-phase gate.

### Task 6: Product correctness, lease/grace and scale gates

**Files:**
- Modify: direct mutation modules from Tasks 1-5 only as required by failing product tests
- Modify: `scripts/legofs_io500.py`
- Test: common/server/client/intercept recovery and IO500 gates

**Interfaces:**
- Consumes: complete direct mutation fast path.
- Produces: product eligibility evidence and bounded scale results.

- [ ] Test rename/hardlink separation: direct create remains a locality fast path, inode home stays stable, and any operation whose name authority/home participants differ falls back to existing CXL transaction handling.
- [ ] Test lease revoke ordering, captured membership, per-authority grace, lost-client quarantine, clean restart, functional-model fenced takeover labeling, no ABA during overlapping readers and no raw-offset readdir cookies.
- [ ] Run fresh 2C1S tiny, requiring all 13 phases, expected tiny verifier verdict, balanced roots/markers/V/D/SQE/CQE and zero TCP/tarpc/Blob/staging fallback.
- [ ] If 2C1S passes, run one 4C1S tiny; stop on functional failure or adverse scale. Then run one 6C1S tiny under the same rule. Report every phase in GiB/s or kIOPS plus elapsed.
- [ ] Only after those gates run 10C1S official IO500. Require `invalid=false`, verifier rc=0 `[OK]`, exact official workload configuration, unchanged platform hashes and complete BW/IOPS/elapsed/score reporting.
- [ ] For final A/B acceptance use paired runs and `rMAD=1.4826*MAD/median`; primary improvement must exceed `max(5%,2*rMAD)` and protected medians may regress at most 3%. Mark noisy evidence inconclusive rather than adding blind replicates.
