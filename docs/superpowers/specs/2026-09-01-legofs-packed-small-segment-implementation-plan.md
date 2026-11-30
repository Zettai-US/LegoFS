# LegoFS Packed Small-Segment Write Path Implementation Plan

> **For agentic workers:** execute tasks in order. The user selected inline execution. Write tests before each behavior change, keep this document uncommitted, and do not make intermediate commits; only code that passes all acceptance gates may be committed.

**Goal:** Route every lifecycle write of `1..=4096 B` through reusable 4 KiB cells packed into mapping-aligned CXL segments, eliminating per-object backend allocation persistence and dynamic mmap while preserving immutable publication, D-before-V recovery correctness, and the existing syscall/CXL SQ/CQ path.

**Architecture:** Pool layout v7 reserves deterministic small segments beside the existing v6-style general extent area. `SmallSegmentPool` owns physical segment/cell state; `LifecycleStore` owns logical file versions and durable references; a process-wide client cache maps each active segment once and changes page protection per granted cell. The first segment claim is durable, but subsequent cells require no allocator barrier. Existing `>4096 B` writes remain on the legacy variable-extent path.

**Tech Stack:** Rust, fixed-width little-endian CXL serving ABI, device-DAX `mmap`/`mprotect`, lifecycle snapshot/log recovery, LD_PRELOAD syscall interception, Python IO500 runner, unchanged QEMU+CXLMemSim functional BI platform.

**Spec:** `components/legofs/docs/superpowers/specs/2026-09-01-legofs-packed-small-segment-design.md`

## Global Constraints

- Modify only LegoFS. Do not modify QEMU, CXLMemSim, Linux, firmware, CXL wire behavior, persistence-provider semantics, or hardware capabilities.
- Local source is authoritative. Run Rust builds, QEMU, and IO500 only on `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`; use `scripts/rebuild_legofs_io500_payload.sh --jobs 64` for payload-only rebuilds.
- Preserve v6 as the baseline selector and use explicit v7 negotiation for the candidate. Never reinterpret an existing v6 pool.
- Payload uses CXL load/store and serving commands use CXL SQ/CQ. After ready, TCP/tarpc, Blob, staging, and unsupported-operation fallback must remain zero.
- Keep `D_BEFORE_V` for this slice. Do not combine V-before-D, dependency batching, CQ polling changes, benchmark-specific prewarming, or workload changes with the candidate.
- A published cell is immutable. Timeout, mapping loss, or ordinary `STOPPED` is not evidence for writer death or safe reuse.
- Any arithmetic involving offsets, lengths, counts, or generations is checked and fail-closed.
- Candidate code is not committed until correctness, changed-path, performance, and unchanged-platform gates all pass. Documentation remains uncommitted and nothing is pushed.

---

### Task 0: Freeze the causal and measurement contract

**Evidence baseline:** the accepted direct-metadata payload at LegoFS commit `04a30c6` and the latest focused 2C1S product metadata-smoke evidence named in the design spec.

- [ ] Record baseline artifact hashes and extract phase wall, `mdtest-hard-write`, `mdtest-hard-stat`, `mdtest-hard-read`, arena acquire/backend reserve, provider persistence, foreground D wait, SQE/CQE, and post-ready transport counts into one machine-readable comparison record.
- [ ] Assert the existing changed path: 64 4 KiB grants cause two arena refills, `arena_acquire_backend_reserve_ns` dominates, and small writes currently use the legacy backend.
- [ ] Add an analyzer invariant that nested provider/state timings are never summed with their enclosing arena/commit interval; all percentages use the same phase-wall denominator or are explicitly labeled aggregate-rank.

### Task 1: Add the pure v7 geometry and cell-state model

**Files:**

- Create: `components/legofs/legofs-common/src/small_segment.rs`
- Modify: `components/legofs/legofs-common/src/lib.rs`
- Test: `components/legofs/legofs-common/src/small_segment.rs`

**Interfaces:**

```rust
pub const SMALL_CELL_BYTES: u64 = 4096;

pub struct SmallSegmentGeometry { /* validated immutable v7 geometry */ }
pub struct SmallCellRef {
    pub segment_id: u64,
    pub segment_generation: u64,
    pub cell_index: u32,
    pub cell_generation: u64,
}
pub enum SmallSegmentState { CleanFree, ActiveAppend, SealedLive, Retired, Sanitizing, Quarantined }
pub enum SmallCellState { Free, Granted, Written, Durable, PublishedImmutable, Retired }
pub struct SmallSegmentPool { /* bounded runtime allocator over deterministic cells */ }
```

- [ ] Write failing unit/property tests for v7 header-first geometry, 2 MiB/4 KiB = 512 cells, default half-pool partition, explicit segment-count override, insufficient general area, overflow, exact cell/publication offsets, owner isolation, rollover, stale generation, non-ABA reuse, and quarantine.
- [ ] Implement `SmallSegmentGeometry::new(pool_partition_length, max_general_extents, requested_small_segments, map_alignment)` so it first computes descriptor/publication counts and aligned header, then small/general areas. Require at least one aligned general extent.
- [ ] Implement deterministic `segment_offset`, `cell_offset`, `publication_offset`, and checked `SmallCellRef` validation. No physical descriptor is created per cell.
- [ ] Implement the in-memory segment/cell transition engine. Only `CleanFree -> ActiveAppend` emits `SegmentClaimRequired`; grants within an already active owner segment emit no durable allocator action.
- [ ] Remotely run `cargo test -p legofs-common small_segment -- --nocapture` and the full `legofs-common` suite.

### Task 2: Format and access pool layout v7

**Files:**

- Modify: `components/legofs/legofs-common/src/backend.rs`
- Modify: `components/legofs/legofs-common/src/small_segment.rs`
- Test: `components/legofs/legofs-common/src/backend.rs`

**Interfaces:**

```rust
impl CxlDaxBackend {
    pub fn open_packed_coherent_publication_at(/* v7 inputs */) -> Result<Self, Error>;
    pub fn small_segment_geometry(&self) -> Option<&SmallSegmentGeometry>;
    pub fn claim_small_segment(&self, segment_id: u64, generation: u64) -> Result<DirectMapping, Error>;
    pub fn persist_small_ranges(&self, ranges: &[SmallPersistRange]) -> Result<(), Error>;
    pub fn sanitize_small_segment(&self, segment_id: u64) -> Result<(), Error>;
}
```

- [ ] Add failing format/open tests that create a fresh v7 pool, reopen it, reject v6-as-v7, reject altered layout inputs/checksum, and prove small/general areas and publication slots never overlap.
- [ ] Add explicit v7 superblock fields and checksum domain. Persist the complete fresh geometry in the existing single format cut; do not persist a per-segment or per-cell descriptor table.
- [ ] Keep all existing v2-v6 open paths byte-for-byte compatible. Expose v7 only through `open_packed_coherent_publication_at`.
- [ ] Implement exact small-segment mapping and persistence helpers using the existing range-persist provider. A segment claim persists only the durable claim record supplied by Task 3, not allocator metadata per cell.
- [ ] Remotely run focused backend reopen/corruption/provider-accounting tests and `cargo test -p legofs-common -j64`.

### Task 3: Version durable physical references and recovery

**Files:**

- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Test: `components/legofs/legofs-common/src/lifecycle.rs`

**Interfaces:**

```rust
pub enum LifecyclePhysicalRef {
    LegacyWindow { window_id: u64, block_index: u32 },
    SmallCell(SmallCellRef),
}

pub struct LifecycleMappingPlacement {
    pub mapping_offset: u64,
    pub mapping_length: u64,
    pub data_offset: u32,
    pub data_length: u32,
    pub physical: LifecyclePhysicalRef,
}
```

- [ ] Write failing snapshot/log migration tests proving every pre-v7 live extent becomes `LegacyWindow { window_id: extent_id, block_index: 0 }`, and no serde default can manufacture a physical identity.
- [ ] Add new explicit snapshot and log envelope versions containing physical refs, segment claims, generations, and forward-only reuse state. Preserve readers for every existing envelope version.
- [ ] Make layout validation dispatch through `LifecyclePhysicalRef`; remove recovery assumptions that every physical identity equals `extent_id`.
- [ ] Add crash-cut tests at claim-before/after durable, cell-write-before-commit, payload-D-before-state, state-before-publication, active-segment restart, and sanitize interruption. Runtime publications rebuild from the continuous dependency-closed durable prefix with `V=D`.
- [ ] Assert old active segments remain quarantined without clean authorization or `PhysicalIsolationCertificate`; timeout never advances reuse.
- [ ] Remotely run lifecycle migration, replay, crash, and full common tests.

### Task 4: Upgrade the CXL serving ABI and select v7 explicitly

**Files:**

- Modify: `components/legofs/legofs-common/src/fabric.rs`
- Modify: `components/legofs/legofs-common/src/fs_ops.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/bootstrap.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/layout.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `components/legofs/scripts/run_lifecycle_io500.py`
- Test: `components/legofs/legofs-common/tests/serving_transport.rs`
- Test: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`
- Test: `components/legofs/scripts/tests/test_lifecycle_io500_runner.py`

- [ ] Add `PACKED_SMALL_SEGMENTS` as a new negotiated capability bit and increment the serving format generation/layout digest domain. Add fixed-width placement encoding with reserved-zero and trailing-byte rejection.
- [ ] Replace grant/read fields with `LifecycleMappingPlacement`; legacy paths encode `data_offset=0` and a `LegacyWindow` ref.
- [ ] Add strict server settings `LEGOFS_LIFECYCLE_PACKED_SMALL_SEGMENTS` and `LEGOFS_LIFECYCLE_SMALL_SEGMENT_COUNT`. Candidate requires coherent device layout, v7, the new capability, and a nonzero count; any mismatch fails before SERVING.
- [ ] Extend runner geometry and manifest with v7 inputs, selected capability, pool checksum, and an A/B selector. Baseline stays v6 and candidate uses v7 from the same payload and unchanged platform artifacts.
- [ ] Test CXL dispatch equivalence for acquire/commit/read and rejection of old session, wrong generation, out-of-range cell, overlapping placement, and TCP-only codec use.
- [ ] Remotely run common/server/runner focused tests.

### Task 5: Route lifecycle small writes through packed cells

**Files:**

- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Test: `components/legofs/legofs-common/src/lifecycle.rs`
- Test: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`

- [ ] Write a failing end-to-end lifecycle test in which 513 writes of lengths spanning `1..=4096` use two segment claims, 513 cell grants, zero legacy reserve calls, and zero cell allocator-persist barriers; a 4097-byte write remains legacy.
- [ ] In `acquire_direct_write_arena`, select packed cells solely from canonical semantic length. Claim a segment durably before the first grant, then allocate subsequent owner cells without backend reserve or lifecycle durable append.
- [ ] During grouped commit: validate owner/gate/composite generation and dirty spans; acquire/persist only exact cell dirty ranges; persist one dependency-closed lifecycle delta; publish immutable cell descriptors; then return completion. Keep final per-file publication ordering without whole-file serialization of unrelated payload preparation.
- [ ] Route read grants and publication validation through physical placement so small cells remain direct CXL reads with no read command beyond existing snapshot acquisition.
- [ ] Implement retire/grace/sanitize/reuse and fail-closed segment quarantine. Ordinary unlink may return after namespace visibility, but physical reuse waits for durable reclaim dependency and reader grace.
- [ ] Add audit counters from the spec, and split legacy reserve calls/ns by semantic class so candidate changed-path assertions cannot be satisfied by unrelated large writes.
- [ ] Remotely run lifecycle, dispatch-equivalence, namespace-recovery, and server package tests.

### Task 6: Map each segment once in the syscall client

**Files:**

- Modify: `components/legofs/legofs-client/src/fabric_mapping.rs`
- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-intercept/src/lib.rs`
- Test: `components/legofs/legofs-client/src/fabric_mapping.rs`
- Test: `components/legofs/legofs-client/src/lib.rs`
- Test: existing intercept syscall tests

- [ ] Add failing tests for a bounded process-wide `SegmentMappingCache` keyed by `(region_id, segment_id, segment_generation, access_mode)`, one mmap for many cells, deterministic eviction, stale-generation rejection, and no eviction with pending cells.
- [ ] Add checked subrange access and `mprotect` helpers to `FabricRegionMapping`. Unassigned pages are `PROT_NONE`, granted pages RW, and committed pages RO or `PROT_NONE`; protection failure fails the operation and quarantines the segment.
- [ ] Change staging, flush, abort, and read-copy code to apply `placement.data_offset` before dirty offsets. Pass mapping-relative ranges to the existing provider API exactly once; never confuse region-absolute, segment-relative, and cell-relative offsets.
- [ ] Reuse one segment mapping across arena slots and close it only after clean handoff/eviction. Do not retain a launcher/provisioning channel in steady state.
- [ ] Extend syscall tests for create/open/write/pwrite/fsync/close/read/stat/unlink, cross-process visibility, open-unlink lifetime, zero initialization, partial overwrite, segment rollover, and stale-data absence after reuse.
- [ ] Remotely run client/intercept tests and a real syscall probe through LD_PRELOAD and CXL SQ/CQ.

### Task 7: Prove the changed path before spending benchmark time

**Files:**

- Modify: `components/legofs/scripts/run_lifecycle_io500.py`
- Modify: `scripts/legofs_io500.py` only if root-runner evidence cannot already express the counters
- Modify/Test: the corresponding Python runner tests

- [ ] Make the runner fail candidate runs unless `small_cell_grants > 0`, `small_cell_commits > 0`, `small_cell_allocator_persist_barriers = 0`, small-class `legacy_arena_backend_reserve_calls = 0`, `dynamic_mmap_calls <= mapped_owner_segments`, SQE=CQE, post-ready fallback=0, and foreground checkpoint wait/stall=0.
- [ ] Synchronize only LegoFS source to the remote authoritative path and run remote unit/package tests. Then run `scripts/rebuild_legofs_io500_payload.sh --jobs 64`; verify QEMU, CXLMemSim, kernel, firmware, IO500, and workload hashes are unchanged.
- [ ] Run one 2C1S metadata-smoke candidate pilot. Stop immediately on zero changed counters, correctness failure, or no clear positive primary signal; diagnose that path before replicates.
- [ ] If positive, run alternating same-payload paired metadata-smoke. Compute `rMAD = 1.4826*MAD/median`; require `mdtest-hard-write` improvement `> max(20%, 2*max(rMAD_baseline,rMAD_candidate))` and protected `mdtest-hard-stat`/`mdtest-hard-read` median regression `<=3%`.

### Task 8: Correctness, scale, and commit gate

- [ ] Run a fresh candidate 2C1S tiny all 13 phases. Require `invalid=false`, RISC-V verifier `[OK]`, every syscall/path gate, balanced SQE/CQE, and zero post-ready transport fallback.
- [ ] If 2C1S passes, run 4C1S then 6C1S bounded tiny with the same gates. Record BW in GiB/s and IOPS in kIOPS for every IO500 phase; never report bytes/s without normalized units.
- [ ] Compare platform hashes against Task 0 and inspect `git diff` to prove only LegoFS code/tests/runner changed. Preserve unrelated user changes and all untracked specs.
- [ ] If any acceptance condition fails, do not commit the candidate. Preserve evidence, revert only candidate code, and choose the next largest measured exclusive bucket.
- [ ] If all gates pass, remove temporary experiment-only selectors that are not part of the explicit v6/v7 product compatibility contract. Commit LegoFS code/tests/runner in the submodule, then commit only the submodule pointer and required root scripts in the superproject. Do not add docs and do not push.
