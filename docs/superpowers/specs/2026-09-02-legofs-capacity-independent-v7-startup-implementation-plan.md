# LegoFS Capacity-Independent Layout-v7 Startup Implementation Plan

> **For agentic workers:** Execute this plan inline and review each gate before continuing. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove every configured-capacity-scaled operation from fresh layout-v7 startup and arena refill while preserving fail-closed provisioning and recovery semantics.

**Architecture:** A typed fresh-pool authorization permits a provisioner-proven zero range to be formatted from a bounded superblock read without scanning unused descriptors. Recovery invalidates only publication slots reachable from recovered durable state and live backend descriptors. `SmallSegmentPool` stores only claimed segments and lazily materializes their cell state, so startup and clone cost scale with durable/reachable work rather than configured cell capacity.

**Tech Stack:** Rust, `legofs-common`, `legofs-server`, shell/Python guest and IO500 runners, QEMU RISC-V CXL Type-3, existing CXLMemSim BI functional platform.

**Spec:** `components/legofs/docs/superpowers/specs/2026-09-01-legofs-packed-small-segment-design.md`

## Global Constraints

- Modify LegoFS and its guest/runner integration only; do not modify QEMU, CXLMemSim, Linux, firmware, or the CXL hardware protocol.
- A zero magic/version pair is not freshness evidence. Fresh format requires an explicit provisioning authorization bound to the exact pool range and layout-v7 geometry.
- The QEMU runner may issue only `FunctionalModelOnly` fresh-zero evidence because it owns newly created sparse backing files; this never sets `physical_hardware_evidence=true`.
- Clean restart and open-existing paths never consume fresh authorization and never silently reformat an unrecognized, torn, or missing header.
- Runtime publication records remain visibility state, not recovery authority. Invalidation must cover every slot that could have become visible before a crash.
- Fresh startup work is `O(1)` in configured cell capacity; recovery work is `O(durable reachable state)`; arena refill work is proportional to requested/claimed state.
- Use the remote `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv` checkout for builds and QEMU tests. Do not build or launch QEMU locally.
- Use an experiment funnel: one short run first; stop immediately on a clear negative result. Only a correct candidate with a clear positive signal advances to paired runs and rMAD analysis.
- Formal acceptance requires primary improvement `> max(20%, 2*rMAD)` with `rMAD=1.4826*MAD/median`, and protected-phase median regression `<=3%`.
- Make one final code/test commit only after acceptance. Do not commit documentation and do not push.

---

### Task 1: Typed layout-v7 fresh-format authorization

**Files:**
- Modify: `components/legofs/legofs-common/src/backend.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `guest/legofs_io500_init.sh`
- Modify: `components/legofs/scripts/run_lifecycle_io500.py`
- Test: `components/legofs/legofs-common/src/backend.rs`
- Test: `components/legofs/scripts/tests/test_lifecycle_io500_runner.py`
- Test: `tests/test_legofs_io500_runtime.py`

**Interfaces:**
- Produces: `CxlPoolOpenIntent::{OpenExisting, FormatProvisionedFresh(CxlFreshPoolAuthorization)}`.
- Produces: a v7 opener that receives the intent explicitly; legacy v2-v6 APIs retain their current contract.
- Consumes: exact region size, pool offset/length, and `CxlPoolGeometry::format_checksum()`.

- [ ] Add failing backend tests proving that a zero v7 header with `OpenExisting` is rejected and that an exact fresh authorization formats without reading the publication table.
- [ ] Add a failing test proving wrong range, wrong geometry digest, zero generation, or a nonzero/torn header is rejected rather than overwritten.
- [ ] Implement the fixed-width authorization and validate it before writing any header byte.
- [ ] Replace the v7 `metadata.iter().any(...)` path with the authorization check; retain bounded header/geometry validation and the existing header persistence cut.
- [ ] Parse a strict server-side functional-model provisioning flag, allow it only for explicit `LEGOFS_START_MODE=genesis`, and pass `OpenExisting` for clean restart.
- [ ] Make the QEMU guest PID 1 explicitly export genesis plus functional fresh provisioning only for the first process; clear the flag before every clean-restart successor.
- [ ] Make the file-backed lifecycle runner set the same functional evidence only because it creates a fresh, run-owned pool file.
- [ ] Run focused Rust and Python tests and verify the new negative cases fail closed.

### Task 2: Reachability-bounded publication invalidation

**Files:**
- Modify: `components/legofs/legofs-common/src/backend.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Test: `components/legofs/legofs-common/src/backend.rs`
- Test: `components/legofs/legofs-common/src/lifecycle.rs`

**Interfaces:**
- Produces: backend invalidation of currently live general descriptor slots only.
- Produces: explicit invalidation of a deduplicated slice of durable `SmallCellRef` values.
- Consumes: recovered `LifecycleDurableState.extents` and backend live descriptor state.

- [ ] Add a failing fresh-v7 test with 2,048 configured segments proving publication invalidation touches zero slots.
- [ ] Add a failing recovery test where a visible small-cell publication survives a simulated crash and is invalidated from the recovered durable physical reference.
- [ ] Add a crash-order test proving a publication armed without a persisted `direct_mapped` bit is still discoverable through its already durable extent record.
- [ ] Change general reset to enumerate backend live descriptor slots rather than `0..publication_descriptor_count`.
- [ ] Add a targeted small-cell reset primitive and call it with deduplicated physical refs from recovered lifecycle extents.
- [ ] Preserve the invariant that durable state precedes publication and retired state precedes slot clearing/rebinding; reject any recovered physical ref that does not validate against v7 geometry.
- [ ] Run the focused recovery/publication tests, including existing old-generation and odd-sequence tests.

### Task 3: Sparse, lazily materialized `SmallSegmentPool`

**Files:**
- Modify: `components/legofs/legofs-common/src/small_segment.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Test: `components/legofs/legofs-common/src/small_segment.rs`
- Test: `components/legofs/legofs-common/src/lifecycle.rs`

**Interfaces:**
- Produces: a sparse map of claimed segments plus a monotonic unclaimed cursor/reusable set.
- Produces: `runtime_segment_count()` and `runtime_cell_count()` audit accessors.
- Preserves: `allocate`, `restore_segment`, state transitions, generation validation, owner sealing, quarantine, and forward-only sanitize semantics.

- [ ] Add failing tests comparing 32 and 32,767 configured segments and asserting an empty pool materializes zero segments/cells.
- [ ] Add a failing clone/refill test asserting one claimed segment materializes exactly `cells_per_segment` cells regardless of configured capacity.
- [ ] Replace eager `Vec<SegmentRuntime>` construction with sparse claimed-segment storage and a bounded free-ID allocator.
- [ ] Update lookup, allocation, restore, seal, sanitize, and quarantine methods so an absent in-range segment is logically `CleanFree`, while generation-bearing reused segments remain explicit until their durable transition permits removal.
- [ ] Ensure lifecycle staged clones copy only claimed runtime state; do not add a whole-capacity scan to allocation.
- [ ] Run all `small_segment` and packed lifecycle tests.

### Task 4: Startup work accounting and capacity-scaling regression gates

**Files:**
- Modify: `components/legofs/legofs-common/src/backend.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `scripts/legofs_io500.py`
- Test: `components/legofs/legofs-common/src/backend.rs`
- Test: `components/legofs/legofs-common/src/lifecycle.rs`
- Test: `tests/test_legofs_io500_runtime.py`

**Interfaces:**
- Produces counters: `fresh_format_scan_bytes`, `startup_publication_slots_reset`, `small_runtime_segments`, and `small_runtime_cells`.
- Produces a runner gate that rejects fresh v7 evidence unless scan bytes and reset slots are zero.

- [ ] Add failing unit and runner tests for the exact counter names and fresh-v7 zero-work invariants.
- [ ] Record actual work at the implementation points; do not infer counters from configured geometry.
- [ ] Include the counters in existing lifecycle inspection/evidence without introducing per-operation trace I/O.
- [ ] Add a fresh-start comparison test at 32 and 2,048 segments; require equal bounded metadata-scan/reset work rather than comparing noisy wall time.
- [ ] Run all focused Rust and Python suites and inspect the diff for accidental hardware/platform changes.

### Task 5: Funnel validation on the existing QEMU+BI platform

**Files:**
- Modify only if a gate exposes a LegoFS bug: files listed in Tasks 1-4.
- Evidence: remote result bundles under `target/results/legofs-io500/`.

**Interfaces:**
- Consumes: the incremental payload rebuild script and unchanged platform manifest.
- Produces: correctness, startup, performance, and acceptance evidence.

- [ ] Sync only LegoFS/guest/runner changes to `vlm-server` and run the incremental payload rebuild with up to 64 jobs; verify platform binaries and hashes remain unchanged.
- [ ] Run one syscall/interceptor focused gate. Stop on any semantic or coverage failure.
- [ ] Run one QEMU+BI 2C1S fresh-v7 tiny or metadata-smoke at 2,048 segments. Require `SERVER_READY`, verifier success, zero forbidden TCP fallback, `fresh_format_scan_bytes=0`, and `startup_publication_slots_reset=0`.
- [ ] Compare startup host time and CXL GETS/GETM against the stopped 1,486-second run. If no clear order-of-magnitude startup improvement exists, stop and profile rather than repeating.
- [ ] Run one 2C1S primary IO500 stage and inspect all protected phases. Stop immediately on a clear negative signal.
- [ ] Only after a correct positive signal, run paired baseline/candidate samples sufficient to compute medians and rMAD. Accept only when primary improvement is `> max(20%, 2*rMAD)` and every protected median regression is `<=3%`; otherwise reject or mark inconclusive and investigate.
- [ ] After acceptance, run the complete 10C1S standard IO500 workload through all 13 phases and report GiB/s and kIOPS with the previous complete result beside it.

### Task 6: Final code-only commit

**Files:**
- Commit: accepted source, guest integration, runner logic, and tests.
- Exclude: every file under `components/legofs/docs/` and other documentation.

**Interfaces:**
- Consumes: Task 5 acceptance evidence.
- Produces: one local commit; no push.

- [ ] Audit `git diff`, submodule status, and test evidence requirement by requirement.
- [ ] Stage only accepted code and tests; explicitly inspect `git diff --cached --name-only` for documentation or platform files.
- [ ] Create one local commit describing capacity-independent v7 startup and sparse runtime state.
- [ ] Do not push.
