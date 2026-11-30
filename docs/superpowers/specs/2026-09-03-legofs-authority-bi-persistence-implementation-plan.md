# LegoFS Payload Persistence-Owner Implementation Plan

> **For agentic workers:** execute this plan task-by-task with a correctness
> review between tasks. Do not stage, commit, or push; the user controls source
> history. QEMU, CXLMemSim, Linux, BI behavior, and the hardware ABI are frozen.

**Goal:** Retain exact V/D and `fsync` semantics while selecting the fastest
strategy whose provider contract and measured 2C1S gate both pass.

**Architecture:** Persistence ownership is selected behind one LegoFS strategy
interface. FileAuthority acquisition, writer receipt, placement routing, and
D-before-V share the same dependency state machine. The exact authority
implementation is retained for explicit validation, but its current-provider
performance gate failed. Full writer ownership also failed the packed-cell
cross-host handoff gate, so placement routing is the automatic coherent
V-before-D strategy.

**Tech Stack:** Rust (`legofs-common`, `legofs-client`, `legofs-server`), existing
CXL SQ/CQ software ABI, Python IO500 evidence runner, unchanged QEMU +
CXLMemSim BI platform.

**Spec:**
`components/legofs/docs/superpowers/specs/2026-09-03-legofs-authority-bi-persistence-design.md`

## Global constraints

- No QEMU, CXLMemSim, Linux, BI, or guest-visible hardware ABI changes.
- No TCP/socket serving or fallback after CXL serving is ready.
- No benchmark-name, client-count, phase, or payload-size special cases.
- Timeout and process loss are neither persistence nor fencing proof.
- Tests and builds run remotely under
  `/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`; heavy work does not run
  locally.
- Rebuild only the LegoFS guest payload, with the repository toolchain script
  establishing `PATH`.
- Stop after the first negative performance signal; do not run repetitions
  until a candidate clears the initial gate.

---

### Task 1: Make persistence ownership explicit

**Files:**

- Modify: `legofs-common/src/lifecycle.rs`
- Modify: `legofs-client/src/lib.rs`
- Modify: `legofs-server/src/rpc.rs`
- Test: the `#[cfg(test)]` modules in those files

**Interfaces:**

- Produce `PayloadPersistenceOwner::{AuthorityBiAcquire, WriterReceipt,
  WriterBeforeVisibility}`.
- Produce a fail-closed parser from environment/configuration to that enum.
- Preserve `LifecycleDurabilityProfile` as visibility/durability ordering;
  do not overload it with the persistence host.

- [x] Add tests requiring every durability profile/owner combination to be
  either explicitly supported or rejected.
- [x] Run the focused tests and verify they fail before the enum and parser
  exist.
- [x] Implement the enum, parser, and validation matrix. For the current
  platform, `CoherentSealNoWriteback + AuthorityBiAcquire` is valid;
  `CoherentSealNoWriteback + WriterReceipt` remains valid; unsupported
  combinations return configuration errors.
- [x] Run `cargo test -p legofs-common payload_persistence_owner -- --nocapture`
  and the corresponding client/server configuration tests remotely.

### Task 2: Restore exact authority acquisition behind the strategy

**Files:**

- Modify: `legofs-common/src/lifecycle.rs`
- Modify: `legofs-common/src/backend.rs`
- Modify: `legofs-server/src/rpc.rs`
- Test: lifecycle/backend unit tests

**Interfaces:**

- Consume `PayloadPersistenceOwner::AuthorityBiAcquire`.
- Consume `RangePersistProvider::acquire_coherent_ranges` and
  `RangePersistProvider::persist_ranges`.
- Produce one pending dependency containing normalized
  `BackendCoherentRange` values and exact identity.

- [x] Add a test in which a visible non-writer-persisted extent creates one
  authority-owned payload dependency with exact ranges.
- [x] Add tests proving wrong generation/range identity fails closed and a
  hole stops D.
- [x] Run those tests and verify the authority strategy fails before routing
  is implemented.
- [x] Route authority-owned dependencies through the existing coherent
  acquisition and exact provider persist functions. Keep writer-owned
  dependencies receipt-closed and never process them on the authority.
- [x] Persist the authority-local dependency record before advancing the
  continuous D prefix.
- [x] Run lifecycle/backend tests remotely and assert acquisition/persist
  calls are each exactly one for the test range set.

### Task 3: Bind syscall completion to the exact strategy result

**Files:**

- Modify: `legofs-client/src/lib.rs`
- Modify: `legofs-server/src/rpc.rs`
- Test: client and server lifecycle tests

**Interfaces:**

- Consume the persistence owner negotiated for the serving session.
- Produce exact `wait_file_version_durable(FileId, version)` behavior for
  `fsync`.

- [x] Add a test proving ordinary V completion does not wait for authority
  acquisition.
- [x] Add a test proving `fsync` cannot return while its authority-owned
  dependency is pending, cannot be released by another file/version, and
  returns only after D contains its version.
- [x] Add a test proving an acquire/persist error never generates a receipt or
  D transition.
- [x] Implement client routing so authority-owned jobs do not start or wait on
  `WriterHostPersistence`; writer-receipt jobs retain the existing worker.
- [x] Run focused client/server tests remotely.

### Task 4: Remove the neutral Zicbom specialization

**Files:**

- Modify: `legofs-common/src/fabric_mapping.rs`
- Modify: `legofs-client/src/lib.rs`
- Modify: `scripts/build_legofs_io500.sh`
- Modify: `scripts/rebuild_legofs_io500_payload.sh`

**Interfaces:**

- Remove `persist_local_ranges_with_zicbom` and its Zicbom-only counters.
- Retain generic local-persist, queue-wait, receipt-submit, and exact range
  counters for the writer fallback.

- [x] Remove the raw user-space `cbo.clean` path and runtime hwprobe helper.
- [x] Remove the temporary `+zicbom` disassembly allowance while preserving
  the rv64imafdc ISA gate.
- [x] Run `cargo fmt --check`, `cargo check -p legofs-common -p legofs-client`,
  and the build-script tests remotely.

### Task 5: Close the observability and evidence contract

**Files:**

- Modify: `legofs-common/src/lifecycle.rs`
- Modify: `scripts/legofs_io500.py`
- Modify: `scripts/legofs_observe.py`
- Modify: `tests/test_legofs_evidence.py`
- Modify: `tests/test_legofs_io500_runtime.py`

**Interfaces:**

- Produce `authority_coherent_acquire_{jobs,ranges,bytes,ns}` and
  `authority_payload_persist_{jobs,ranges,bytes,ns}`.
- Produce a result classification that requires the counters appropriate to
  the selected owner and rejects mixed/forbidden execution.

- [x] Add failing validator tests for zero authority acquisition in an
  authority-profile write run, nonzero writer receipts in that profile,
  authority payload work in the writer profile, TCP serving work, unresolved
  dependencies, and foreground checkpoint wait.
- [x] Add the counters at the actual acquire/persist boundaries, not around an
  inclusive lifecycle worker interval.
- [x] Update result validation and summaries to report the selected owner and
  its exclusive time buckets.
- [x] Run focused Rust and Python tests remotely.

### Task 6: Run the single-shot 2C1S QEMU+BI gate

**Files:**

- Modify only when a runner correctness defect is proven:
  `scripts/legofs_io500.py`
- Result artifact:
  `target/results/legofs-io500/authority-bi-acquire-2c1s-easy-r1/result.json`

**Interfaces:**

- Consume the authority owner and unchanged CXL-BI platform.
- Produce a correctness bundle and GiB/s measurements for easy write/read.

- [x] Sync only changed LegoFS/runner files to `vlm-server`.
- [x] Source `scripts/legofs_toolchain_path.sh` and run the incremental payload
  rebuild with at most 64 jobs.
- [x] Run one 2C1S easy-smoke experiment with `--timeout 600`, CXL serving,
  owned cursors, timer-sleep CQ wait, no TCP fallback, and the authority
  persistence owner.
- [x] Stop and diagnose if any correctness or evidence gate fails.
- [x] Evaluate the initial performance signal against write at least
  0.000110 GiB/s, read is at least 0.000158 GiB/s, PUTM is below 5% of GETM,
  all exact dependencies close, and all serving TCP counters are zero.
- [x] Reject expansion: correctness passed, but write was 0.000031 GiB/s and
  exact dependency closure consumed 209.225559 s. Retain the artifact, keep
  authority mode explicit-only, and return to the measured failing boundary.

### Task 7: Make the measured provider choice the default

**Files:**

- Modify: `legofs-common/src/lifecycle.rs`
- Modify: `scripts/legofs_io500.py`
- Modify: `tests/test_legofs_io500_runtime.py`

- [x] Keep all three owner implementations and the fail-closed matrix.
- [x] Change `CoherentSealNoWriteback` automatic selection to
  `PlacementRouted`: authority owns packed cells and writers own legacy
  windows. Never infer full authority ownership from BI enumeration alone,
  and do not enable full writer ownership for packed cells without a formal
  cross-host persistence handoff.
- [x] Keep `AuthorityBiAcquire` available only by explicit configuration so
  future providers can validate it without changing lifecycle semantics.
- [x] Run focused Rust/Python tests and the incremental remote payload rebuild.

### Task 8: Select the next transaction-reducing writer path

- [x] Attribute writer persistence by cacheline transactions, endpoint lock
  occupancy, range bytes, worker queue time, local-persist time, receipt time,
  and exact `fsync` wait time.
- [x] Reject candidates that only move time between inclusive buckets or add
  workers behind the same serialized endpoint.
- [x] Require a design to remove a full traversal, reduce transactions, or
  overlap work on a demonstrably independent resource before implementation.
- [ ] Implement the selected formal writer-endpoint handoff in
  `2026-09-04-legofs-cxl-persistence-handoff-implementation-plan.md`; this
  candidate removes the authority coherent-acquire traversal and does not
  treat timeout or clean stop as persistence authorization.
- [ ] Run one focused native/protocol test, then exactly one 2C1S easy-smoke
  QEMU+CXL-BI gate with a 600-second timeout.
- [ ] Expand to 4C1S, 6C1S, and 10C1S only after correctness passes and the
  first signal improves by more than `max(5%, 2*rMAD)` with protected read
  median regression no worse than 3%.
