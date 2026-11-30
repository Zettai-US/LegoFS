# LegoFS Batched OFD Pin Inspection Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the per-inode, all-lane direct-OFD pin scan from final unlink and deferred reclaim while preserving the provisional-pin/open-unlink safety proof.

**Architecture:** After namespace tombstones become visible, the authority takes one stable snapshot of every active `CLIENT_FS` pin table and builds a process-DRAM `HashSet<u64>` of pinned local inode IDs. Every inode in the same remove group or reaper batch is classified by membership in that set; a torn or unreadable lane makes the complete batch fail closed, and the snapshot is never cached across batches.

**Tech Stack:** Rust, `legofs-server`, existing CXL serving mappings, Cargo unit tests, QEMU RISC-V/CXLMemSim functional model, IO500 ISC26 tiny workload.

**Spec:** `docs/superpowers/specs/2026-09-02-legofs-command-free-ro-open-implementation-plan.md`

## Global Constraints

- Preserve `publish namespace tombstone -> inspect pins -> reclaim` ordering.
- A timeout, unreadable mapping, odd sequence, stale generation, or torn table is never proof that a pin is absent.
- Do not cache pin snapshots across remove groups or reaper invocations.
- Do not modify QEMU, CXLMemSim, Linux, firmware, CXL hardware semantics, durable formats, or the serving transport ABI.
- Serving traffic remains CXL SQ/CQ or direct coherent mapping; no TCP/tarpc fallback is introduced.
- Build and QEMU tests run only on `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`.
- Documentation and source are committed only after explicit user approval.

---

### Task 1: Make pin inspection a batch snapshot

**Files:**
- Modify: `legofs-server/src/rpc.rs`
- Modify: `legofs-server/src/cxl_serving.rs`
- Test: `legofs-server/src/rpc.rs`

**Interfaces:**
- Consumes: `AuthorityLane::direct_ofd_pin_snapshot() -> Result<DirectOfdPinSnapshot, ServingTransportError>`.
- Produces: `DirectOfdPinInspector::active_local_pins() -> Result<HashSet<u64>, Error>`.

- [x] **Step 1: Write the failing batch-count test**

Extend `TestDirectOfdPinInspector` with `scans: AtomicU64`. Create three independent regular files with lifecycle records, install the inspector with no active pins, call `commit_lifecycle_remove_group()` once with all three paths, and assert:

```rust
assert!(outcomes.iter().all(Result::is_ok));
assert_eq!(pins.scans.load(Ordering::Acquire), 1);
```

- [x] **Step 2: Run the focused test and verify that the old per-file interface cannot satisfy it**

Run:

```bash
cargo test -p legofs-server grouped_final_unlinks_snapshot_direct_ofd_pins_once -- --nocapture
```

Expected before implementation: compile failure because `active_local_pins` is absent, or a scan count greater than one under the old `has_active_local_pin(file_id)` contract.

- [x] **Step 3: Replace the scalar trait method**

Use this object-safe contract in `rpc.rs`:

```rust
pub(crate) trait DirectOfdPinInspector: Send + Sync {
    fn active_local_pins(&self) -> Result<HashSet<u64>, Error>;
    // validate_live_pin remains unchanged.
}
```

Implement it in `cxl_serving.rs` by holding the lane-set read lock once, calling `direct_ofd_pin_snapshot()` once for each `CLIENT_FS` lane, validating authority and format generation, and inserting each `PROVISIONAL` or `LIVE` pin's `local_ino` into one `HashSet<u64>`. Return `Err(Error::Io)` on any snapshot failure so the caller can fail the whole batch closed.

- [x] **Step 4: Batch the final-unlink classification**

In `commit_lifecycle_remove_group`, retain the existing tombstone publication. Immediately afterward, call `active_local_pins()` once. On an inspector error or poisoned inspector lock, construct a set containing every `retained_final_paths` key. If no inspector is installed, use an empty set. Replace every scalar inspection with:

```rust
let direct_pin = active_direct_pins.contains(file_id);
```

- [x] **Step 5: Batch the deferred reaper classification**

In `reap_released_direct_ofd_pins`, call `active_local_pins()` once after acquiring the existing namespace lock. On error, treat every candidate as pinned. Preserve the authority `OpenSet` check and all lifecycle/metadata removal ordering.

- [x] **Step 6: Run the focused and existing open-unlink tests**

Run:

```bash
cargo test -p legofs-server grouped_final_unlinks_snapshot_direct_ofd_pins_once -- --nocapture
cargo test -p legofs-server cxl_ofd_pin_retains_final_unlink_until_release_progress -- --nocapture
```

Expected: both tests pass; a live pin retains the inode and releasing it permits deferred reclamation.

### Task 2: Prove fail-closed behavior and regression safety

**Files:**
- Modify: `legofs-server/src/rpc.rs`
- Test: `legofs-server/src/rpc.rs`

**Interfaces:**
- Consumes: `DirectOfdPinInspector::active_local_pins()` from Task 1.
- Produces: deterministic tests for active, inactive, and snapshot-error batches.

- [x] **Step 1: Add an injectable snapshot failure to the test inspector**

Add `fail: AtomicBool`; when set, `active_local_pins()` increments `scans` and returns `Err(Error::Io)`.

- [x] **Step 2: Add a fail-closed test**

Remove a final link while `fail=true` and assert that the name is gone but the inode/lifecycle object remains in `pending_direct_ofd_reclaims`. Clear `fail`, invoke the reaper, and assert that the inode and lifecycle object are reclaimed.

- [x] **Step 3: Run all direct-OFD and grouped-remove tests**

Run:

```bash
cargo test -p legofs-server direct_ofd -- --nocapture
cargo test -p legofs-server grouped_final -- --nocapture
```

Expected: all selected tests pass with no timeout and no leaked pending reclaim after pin release.

- [x] **Step 4: Run package tests and formatting checks**

Run:

```bash
cargo fmt --all -- --check
cargo test -p legofs-server
```

Expected: both commands exit zero.

### Task 3: Measure the algorithm through the real syscall and CXL path

**Files:**
- Modify: none
- Test artifact: `target/results/legofs-io500/batched-ofd-pin-v119-10c1s-tiny-r1/`

**Interfaces:**
- Consumes: the tested LegoFS payload from Tasks 1-2.
- Produces: complete IO500 phase metrics plus CXL coherence evidence.

- [x] **Step 1: Synchronize only LegoFS source and incrementally rebuild the guest payload**

Run on `vlm-server`:

```bash
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
```

Expected: the payload rebuild succeeds while recorded QEMU, CXLMemSim, Linux, OpenSBI, and U-Boot hashes remain unchanged.

- [x] **Step 2: Run one 2c1s tiny changed-path gate**

Use the same CXL, owned-cursor, timer-sleep, coherent-seal-no-writeback, placement-routed, Zicbom-DAX, packed-small-segment configuration as the 10c run. Require all 13 IO500 phases/MPI to complete, zero post-ready TCP/tarpc fallback, and no pin/lifecycle leak. A post-run evidence-gate defect must be reported separately from workload execution.

- [x] **Step 3: Stop early if the 2c correctness gate fails**

Do not start 10c when syscall, verifier, lifecycle, lane, pin, or persistence invariants fail. Diagnose that concrete failure first.

- [x] **Step 4: Run one full 10c1s tiny test with a 600-second bound**

Run on `vlm-server`:

```bash
./run-legofs-io500.sh --run-only --stage tiny --server-count 1 --client-count 10 \
  --result-label batched-ofd-pin-v119-10c1s-tiny-r1 --timeout 600 \
  --serving-transport cxl --cursor-mode owned --cq-wait-mode timer_sleep \
  --durability-profile coherent-seal-no-writeback \
  --payload-persistence-owner auto --writer-persist-provider riscv-zicbom-dax \
  --packed-small-segments on
```

Result: all 13 phases and MPI completed. `mdtest-easy-delete` pin-table requests fell from 305,086 to 15,698 when the still-active preflight lane is included, and phase elapsed time fell from 212.582 to 21.912 seconds. The earlier 278,743 baseline count omitted that eleventh scanned `CLIENT_FS` lane.

- [x] **Step 5: Report absolute and causal results**

Report every IOR phase in GiB/s and every metadata phase in kIOPS, elapsed seconds, full-stage status, verifier/evidence status, pin-table GETS/PUTS, scan count/lower-bound time, and comparison against both `placement-route-restore-v118-10c1s-tiny-r2` and the 2026-08-18 README baseline. Do not label the FunctionalModelOnly run as physical-hardware evidence.

Outcome: `docs/cxl-bi/iterations/I41-batched-ofd-pin-inspection.md` and the README contain the complete table and causal comparison. The 2026-08-18 result is retained only as a cross-host official-profile reference, not as a direct A/B. The v119 bundle is explicitly marked `FunctionalModelOnly`; its post-run placement-evidence defect prevented verifier invocation and remains a qualification blocker.
