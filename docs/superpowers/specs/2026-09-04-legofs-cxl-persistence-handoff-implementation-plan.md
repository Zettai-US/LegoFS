# LegoFS CXL Persistence Handoff Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: use the confirmed inline execution workflow task-by-task, with a correctness review at every gate. Do not stage, commit, or push; the user controls source history.

**Goal:** Remove the FileAuthority coherent-acquire traversal for writer-owned immutable payloads by granting the writer one generation-bound, CXL-shm endpoint persistence handoff.

**Architecture:** Three single-writer generation words in each CLIENT_FS lane form a request/grant/release handshake. Process-local syscall admission and authority lane drain establish the software quiescent cut; writer persistence then runs once, releases the lane, and submits the existing exact receipt through CXL SQ/CQ. The protocol is distinct from clean restart and physical isolation.

**Tech Stack:** Rust 2018, fixed-width little-endian CXL serving ABI, Tokio, existing `RangePersistProvider` and host receipt path, Python IO500 evidence runner, unchanged QEMU + CXLMemSim BI platform.

**Spec:** `components/legofs/docs/superpowers/specs/2026-09-04-legofs-cxl-persistence-handoff-design.md`

## Current execution status (2026-09-04)

Tasks 1-4 and the Task 5 correctness/evidence plumbing are implemented.  The
full-writer `writer-ready-prefix-v103-2c1s-tiny-r1` run completed all 13 tiny
phases on the unchanged QEMU+CXL-BI platform, closed `V=D=716`, and reduced
background lifecycle persistence from v102's 32.542945 s to 0.469246 s.  It is
not a performance candidate: writer-local persistence varied to 63.240640 s
and total host wall time was 172.944057 s.

The production `PLACEMENT_ROUTED` follow-up
`placement-ready-prefix-v104-2c1s-tiny-r1` also completed all 13 phases with
`V=D=740`, pending records zero, no post-ready TCP fallback, and exact handoff
counts.  Relative to the same-profile v99 run, host wall time changed from
160.677704 s to 162.727297 s (+1.28%, inconclusive), while the retained-cut
protocol reduced background dependency-close time from 32.815873 s to
9.990405 s.  Therefore `auto` remains `PLACEMENT_ROUTED`; full writer
ownership remains a correctness-tested fallback and receives no scale run.

## Global Constraints

- Modify only LegoFS and root runner/evidence files; never modify QEMU, CXLMemSim, Linux, firmware, BI, or hardware ABI.
- Heavy build/test runs only at `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`.
- TCP is bootstrap-only; every serving command, receipt and handoff uses application-view CXL shared memory.
- Timeout is never handoff, durability, grace, fencing, request reclamation or reuse proof.
- `auto` remains `PLACEMENT_ROUTED` until the complete QEMU gate passes.
- Use only one directional 2C1S run after focused tests; stop on the first negative signal.

---

### Task 1: Add the fixed lane handoff ABI and executable transition checks

**Files:**
- Modify: `legofs-common/src/serving_transport/layout.rs`
- Modify: `legofs-common/src/serving_transport/lane.rs`
- Test: `legofs-common/tests/serving_transport.rs`

**Interfaces:**
- Produce `LaneLayout::{persist_request_generation_offset,persist_release_generation_offset,persist_grant_generation_offset}`.
- Produce `ClientLane::{request_persistence_handoff,observe_persistence_grant,release_persistence_handoff}`.
- Produce `AuthorityLane::{observe_persistence_handoff,grant_persistence_handoff}` and `PersistenceHandoffSnapshot`.

- [x] Add a layout test asserting the three offsets are cacheline-disjoint, inside the correct writer pages, and included in `layout_digest`.
- [x] Add a two-mapping test starting from `{request:0,release:0,grant:0}`, executing request 1, grant 1 and release 1, and asserting only the owning side can call each transition.
- [x] Add rejection cases for skip, replay, wrap, `grant > request`, `release > grant`, stale session/lane generation and non-CLIENT_FS roles.
- [x] Initialize all three words to zero in `ServingRegionOwner::initialize_lane`; clean successor accepts them only at a stable idle cut.
- [x] Run remotely:
  `cargo test --manifest-path components/legofs/Cargo.toml -p legofs-common persistence_handoff -- --nocapture`.

### Task 2: Pause and drain one authority lane before grant

**Files:**
- Modify: `legofs-server/src/cxl_serving.rs`
- Test: `legofs-server/tests/cxl_authority_progress.rs`

**Interfaces:**
- Consume `AuthorityLane::observe_persistence_handoff`.
- Produce per-lane state `Idle | DrainRequested(g) | Granted(g)` and counters `handoff_requests`, `handoff_grants`, `handoff_releases`, `handoff_drain_wait_ns`.

- [x] Add a test with one in-flight request: request generation 1 must not be granted while `ActiveLane.busy=true` or SQ/CQ are unbalanced.
- [x] Add a test proving another lane continues to progress while the requested lane is draining/granted.
- [x] Before ordinary `poll_request`, observe the three handoff words. On a new request, stop new dispatch for that lane, wait existing busy work and exact SQ/CQ balance, then publish the matching grant.
- [x] While granted, read only its release word; resume normal polling only after exact matching release. Malformed generations reject the lane without reclaiming it.
- [x] Run remotely:
  `cargo test --manifest-path components/legofs/Cargo.toml -p legofs-server --test cxl_authority_progress persistence_handoff -- --nocapture`.

### Task 3: Close process-local application admission at persistence boundaries

**Files:**
- Modify: `legofs-client/src/lib.rs`
- Test: `legofs-client/src/lib.rs`

**Interfaces:**
- Produce `ApplicationAdmission::{enter,close_excluding_current}` and RAII guards.
- Consume the exclusive guard in `quiesce_writer_host_persistence` and cohort-full, fsync, sync, fallback-mutation and shutdown boundaries.

- [x] Add a Tokio test with two synthetic syscalls: an exclusive handoff waits for the peer active guard but excludes its calling syscall, and no later syscall enters until release.
- [x] Register every `syscall_with_context` invocation before `syscall_inner`; a failed/forwarded syscall releases admission normally.
- [x] Replace direct `worker.wait_all()` calls in cohort-full, fsync and sync paths with one helper that closes admission exactly once and never upgrades a Tokio read lock.
- [x] Shutdown uses an exclude count of zero; a syscall-owned boundary uses one. Overflow, underflow and nested exclusive requests fail closed.
- [x] Run remotely:
  `cargo test --manifest-path components/legofs/Cargo.toml -p legofs-client application_admission -- --nocapture`.

### Task 4: Wrap each writer persistence cohort in the CXL handoff

**Files:**
- Modify: `legofs-client/src/cxl_serving.rs`
- Modify: `legofs-client/src/lib.rs`
- Test: `legofs-client/src/lib.rs`

**Interfaces:**
- Produce `CxlServingClient::{begin_persistence_handoff,end_persistence_handoff}`.
- Consume them in `WriterHostPersistJob::run_batch` around `persist_local_ranges_with` / `persist_writer_sealed_ranges`.

- [x] Add a focused client/server lane test proving sequence order `request -> grant -> persist -> release -> receipt SQE`; receipt submission before release must be rejected by the test harness.
- [x] Acquire the existing CXL call gate, verify owned SQ/CQ balanced, publish the next request generation, and wait only for an exact grant. No timeout path may clear request or return success.
- [x] Persist the complete compatible batch once. Release the exact generation on both success and provider error; only success proceeds to receipt submission.
- [x] Export client and authority handoff counts/generations/wait time. Mixed ownership or unmatched terminal generations fails evidence validation.
- [x] Run focused client, common and server tests remotely, followed by `cargo fmt --all -- --check` and `cargo check -p legofs-client -p legofs-server`.

### Task 5: Gate full writer ownership and run one 2C1S tiny experiment

**Files:**
- Modify: `scripts/legofs_io500.py`
- Modify: `tests/test_legofs_io500_runtime.py`
- Modify only if evidence fields require it: `scripts/legofs_observe.py`
- Result: `target/results/legofs-io500/writer-handoff-2c1s-tiny-20260904-r1/result.json`

**Interfaces:**
- Consume explicit `--payload-persistence-owner writer-receipt`.
- Produce handoff evidence and a paired v99 comparison in GiB/s, kIOPS and elapsed seconds.

- [x] Add validator tests requiring equal nonzero request/grant/release counts, equal final generations, zero authority payload acquire/persist, positive writer-persisted packed items, balanced SQE/CQE and zero post-ready fallback.
- [x] Sync the complete changed LegoFS source set, source `scripts/legofs_toolchain_path.sh`, and run only `./scripts/rebuild_legofs_io500_payload.sh --jobs 64`.
- [x] Run exactly one 2C1S QEMU+CXL-BI tiny with a 600-second timeout and explicit writer receipt ownership.
- [x] Require all 13 phases, expected tiny verifier result, V=D, pending=0, zero provider timeout/protocol error and unchanged platform source hashes.
- [x] Compare against v99. The signal was non-positive, so stop expansion and keep `auto=placement-routed`; do not spend paired or scale runs on full writer ownership.
