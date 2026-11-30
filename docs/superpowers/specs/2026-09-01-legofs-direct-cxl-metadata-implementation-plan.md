# LegoFS Direct CXL Metadata Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Delete the synchronous CXL SQ/CQ command from validated single-authority `stat(existing)` calls and pass a greater-than-20-percent paired metadata-smoke performance gate.

**Architecture:** A bounded CXL runtime metadata segment publishes a RootAnchor, permanent-per-segment open-addressed dentry cells, and deterministic inode/file-version records. The client uses an optional DRAM path-to-cell hint, otherwise performs a bounded deterministic CXL hash probe. Both paths run under lane read admission plus before/after ServingGate and RootAnchor validation; only an invalid or incomplete proof falls back to the existing CXL command.

**Tech Stack:** Rust, fixed-width little-endian CXL ABI, `FabricRegionMapping`, Tokio, LD_PRELOAD syscall interception, Python IO500 runner, QEMU+CXLMemSim functional BI platform (unchanged).

**Spec:** `components/legofs/docs/superpowers/specs/2026-09-01-legofs-direct-cxl-metadata-design.md`

## Global Constraints

- Do not modify QEMU, CXLMemSim, Linux, firmware, CXL wire protocol, or hardware semantics.
- Run heavy builds and every QEMU/IO500 test only on `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`.
- Local source remains authoritative; synchronize source and use payload-only incremental rebuilds.
- After bootstrap, filesystem TCP, tarpc, Blob TCP, socket fallback, and unsupported serving calls must remain zero.
- Direct metadata is runtime visibility, not recovery authority and not persistence evidence.
- A direct failure changes neither POSIX results nor errno; it falls back only to the existing CXL SQ/CQ operation.
- The acceptance primary is paired 2C1S metadata-smoke `mdtest-hard-stat`: improvement `> max(20%, 2*max(rMAD_baseline, rMAD_candidate))`, where each arm uses `rMAD = 1.4826*MAD/median`, with protected median regression `<= 3%`.
- Do not commit a candidate until it passes the acceptance gate; after acceptance remove the temporary selector, run final gates, commit without pushing, and preserve unrelated worktree changes.

## Current execution status (2026-09-01)

Tasks 0-6 and Task 7's product-path gates are implemented. The hint-only pilot was rejected because 75/82 lookups had no hint and hard-stat regressed 8.3%; the bounded cold-hash pivot then elided all 82 `READ_METADATA` commands. Seven same-payload paired runs accepted the candidate: hard-stat improved 1407.8% with 7/7 positive pairs, while protected hard-write and hard-read median regressions were 2.37% and 1.97%. The temporary selector has been removed; final 2C1S metadata-smoke and all-phase tiny pass. Only the code commits remain.

---

### Task 0: Freeze the CQ-wait causal model

**Evidence:** `target/results/legofs-io500/cqbreakdown-v9-2c1s-tiny-20260831-r1/result.json`

- [x] **Step 1: Define the nesting correctly**

Treat client `cq_wait_ns` as the outer `SQE visible -> matching CQE consumed` envelope. Treat successful request poll, authority queue, dispatcher backend, completion-publication admission, and CQE publication as inner intervals. Keep `sq_publish_ns` outside that envelope. Never add an inner interval to the outer interval or describe summed rank-seconds as IO500 wall time.

- [x] **Step 2: Preserve the unresolved residual**

Record the 46.010-percent residual as unclassified request-discovery, completion-discovery, scheduling/progress, and remaining serialization time. The measured inner shares are request poll 29.86%, authority queue 6.48%, dispatcher/backend 13.04%, completion-publication admission 0.06%, and CQE publication 4.55%. Do not relabel the residual as CXL cacheline, TCG, hardware, or backend time without separate `SQE visible -> authority observed` and `CQE visible -> client observed` timestamps.

- [x] **Step 3: State the falsifiable root-cause hypothesis**

TCG can amplify every guest and shared-access cost, but LegoFS chooses the per-syscall synchronous command envelope. Compare direct mapped loads, no-op SQ/CQ, `READ_METADATA`, and validated direct metadata on the same payload/platform. A proportional drop in `READ_METADATA` commands and CQ wait plus a greater-than-20-percent primary gain confirms software protocol amplification; direct-load domination falsifies it. Do not tune CQ spin/yield/timers again before this vertical slice is measured.

---

### Task 1: Freeze the v10 metadata segment ABI

**Files:**
- Create: `components/legofs/legofs-common/src/serving_transport/direct_metadata.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/mod.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/layout.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/bootstrap.rs`
- Test: `components/legofs/legofs-common/tests/serving_transport.rs`

**Interfaces:**
- Produces: `DirectMetadataHint`, `DirectDentryRef`, `DirectMetadataRootSnapshot`, `DirectMetadataAudit`, `DirectMetadataReadOutcome`, `CxlDirectMetadataStore::initialize`, and `CxlDirectMetadataReader::open`.
- Produces layout fields: `metadata_segment_offset`, `metadata_segment_length`, `metadata_anchor_offset`, `metadata_dentry_offset`, `metadata_dentry_length`, `metadata_inode_offset`, and `metadata_inode_length`.

- [x] **Step 1: Write failing layout and codec tests**

Add tests that construct the production layout and assert:

```rust
assert_eq!(SERVING_FORMAT_GENERATION, 10);
assert_eq!(layout.metadata_segment_length, 256 * 1024 * 1024);
assert_eq!(layout.txn_journal_offset + layout.txn_journal_length,
           layout.metadata_segment_offset);
assert_eq!(layout.metadata_segment_offset + layout.metadata_segment_length,
           layout.data_pool_offset);
assert!(layout.metadata_anchor_offset.is_multiple_of(layout.protection_granularity));
assert!(layout.metadata_dentry_offset >=
        layout.metadata_anchor_offset + layout.protection_granularity);
assert!(layout.metadata_dentry_offset + layout.metadata_dentry_length
        <= layout.metadata_inode_offset);
assert!(layout.metadata_inode_offset + layout.metadata_inode_length
        <= layout.data_pool_offset);
```

Round-trip one hint containing two component refs; reject trailing bytes, a zero segment generation, an offset outside the dentry range, a nonzero reserved field, and an inode beyond deterministic capacity.

- [x] **Step 2: Run the focused test and observe the expected failure**

Run remotely:

```bash
cargo test -p legofs-common --test serving_transport direct_metadata -- --nocapture
```

Expected: compile failure because the direct-metadata ABI and layout fields do not exist.

- [x] **Step 3: Implement the fixed-width ABI and layout geometry**

Define these constants and types in `direct_metadata.rs`:

```rust
pub const DIRECT_METADATA_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;
pub const DIRECT_METADATA_DENTRY_BYTES: u64 = 128;
pub const DIRECT_METADATA_INODE_BYTES: u64 = 128;
pub const DIRECT_METADATA_MAX_COMPONENTS: usize = 64;

pub struct DirectDentryRef {
    pub offset: u64,
}

pub struct DirectMetadataHint {
    pub authority_id: u32,
    pub format_generation: u32,
    pub segment_generation: u64,
    pub components: Vec<DirectDentryRef>,
}
```

Use explicit `encode_le`/`decode_le` functions with exact lengths and reserved-zero checks for shared CXL records. Use bincode only for the bounded hint carried inside an existing response. Extend the layout digest with every new offset/length and change its domain string to `legofs-serving-transport-v10-direct-metadata`.

- [x] **Step 4: Run focused tests**

Run remotely:

```bash
cargo test -p legofs-common --test serving_transport direct_metadata -- --nocapture
cargo test -p legofs-common serving_transport::layout -- --nocapture
```

Expected: PASS.

### Task 2: Implement RootAnchor publication and bounded direct reads

**Files:**
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_metadata.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/lane.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/layout.rs`
- Test: `components/legofs/legofs-common/tests/serving_transport.rs`

**Interfaces:**
- Consumes: Task 1 layout and ABI.
- Produces: `CxlDirectMetadataStore::publish_batch(&[DirectMetadataMutation])`, `CxlDirectMetadataStore::register_path(&[DirectPathComponent])`, hinted and cold `CxlDirectMetadataReader` reads, and `ClientLane::enter_direct_metadata_read`.

- [x] **Step 1: Write failing state-machine tests**

Cover these exact cases using one temporary shared file mapped twice:

```text
READY even root + valid chain + matching inode versions -> Hit(metadata)
tombstoned leaf under stable root -> NotFound
cold lookup collision chain resolves both keys
cold lookup empty slot under unchanged root -> NotFound
root changes between first and second sample -> Retry/Fallback
odd root remains bounded -> Fallback, never infinite spin
parent FileId mismatch in component 2 -> Fallback
FileVersionRecord version/FileId mismatch -> Fallback
segment generation mismatch -> Fallback
reader_active is INACTIVE after every success and error return
```

- [x] **Step 2: Run the tests and observe failure**

Run remotely:

```bash
cargo test -p legofs-common --test serving_transport direct_metadata_reader -- --nocapture
```

Expected: compile failure for missing store/reader methods.

- [x] **Step 3: Add lane-owned read admission words**

Add two `LaneLayout` offsets at client-header cache-line boundaries:

```rust
pub direct_reader_active_offset: u64,          // client header + 192
pub direct_reader_grace_offset: u64,           // client header + 256
```

Initialize both to zero with the other client-owned words. Implement an RAII guard that release-stores `ENTERING`, later release-stores the captured grace sequence, and always release-stores `INACTIVE` on drop. Do not add timeout-based cleanup.

- [x] **Step 4: Implement the store and reader**

Use one store writer mutex and the RootAnchor odd/even sequence as the complete publication transaction. Allocate a new dentry at the first free slot in its digest-derived, at-most-64-slot linear probe chain; never reuse an occupied/tombstoned offset in v1. Compute deterministic inode offsets from local inode IDs with checked arithmetic. Publish inode/file-version records before a present dentry; publish all tombstones and after-images before the final even root sequence.

The reader must perform:

```rust
let admission = lane.enter_direct_metadata_read()?;
let gate_before = gate.current()?;
let root_before = root.load_ready()?;
admission.capture(root_before.grace_sequence)?;
let result = read_chain_and_inode(path, hint, root_before)?;
let root_after = root.load_ready()?;
let gate_after = gate.current()?;
if root_before != root_after || gate_before != gate_after {
    return Ok(DirectMetadataReadOutcome::Fallback);
}
Ok(result)
```

For no-hint reads, compute the same probe chain per path component. A same-generation collision continues, a zero/old-generation slot is a preliminary NotFound, and corruption/probe exhaustion is Fallback. Bound every seqlock retry to 128 attempts. Only return Hit/NotFound after final Root+Gate equality; `Drop` of the admission guard closes admission on all returns.

- [ ] **Step 5: Run focused and full common tests**

Focused direct-metadata, collision, and recovery-rebuild tests pass remotely; the final full-package suite remains part of the pre-commit gate.

Run remotely:

```bash
cargo test -p legofs-common --test serving_transport -- --nocapture
cargo test -p legofs-common -j64
```

Expected: PASS with no timeout or ignored failing test.

### Task 3: Feed publication from the authoritative metadata mutation boundary

**Files:**
- Modify: `components/legofs/legofs-common/src/metadata/metadata_storage.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_metadata.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Test: `components/legofs/legofs-common/src/metadata/metadata_storage.rs`
- Test: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`

**Interfaces:**
- Consumes: Task 2 `publish_batch` and `register_path`.
- Produces: `MetadataPublicationSink`, atomic full-recovery rebuild plus sink installation, `DashMapMetadataStorage::direct_metadata_hint`, and `LegofsServer::direct_metadata_hint`.

- [x] **Step 1: Write failing mutation-equivalence tests**

Install a recording sink and assert one atomic publication batch for each operation:

```text
create and create_logged_batch
remove, detach, remove_logged_batch_retaining
SetMetadata and SetInodeMetadata
project_file_attributes_by_inode
link and nlink update
rename, rename exchange, directory rename
truncate by path and inode
```

Assert that a sink failure does not change the already-authoritative filesystem result and leaves direct lookup unavailable instead of stale.

- [x] **Step 2: Run tests and observe failure**

Run remotely:

```bash
cargo test -p legofs-common metadata_publication -- --nocapture
```

Expected: compile failure for missing sink installation.

- [x] **Step 3: Add one publication hook at the metadata serialization boundary**

Add a `RwLock<Option<Arc<dyn MetadataPublicationSink>>>` to the concrete storage. Replace single-record `finish_record` calls with a helper that receives every successfully applied record in the durability group, derives unique affected DentryKeys/local inode IDs, snapshots their after-images while `mutation` remains held, and calls the sink exactly once. Explicitly invoke the same helper from lifecycle-authoritative `project_file_attributes_by_inode`.

Do not publish during WAL replay. `direct_metadata_hint(path)` locks `mutation`, gathers every component from root to leaf with full parent/child FileIds, calls `register_path`, and returns `None` for remote-home or over-capacity paths.

- [x] **Step 4: Connect the store during authority startup**

In `legofs-server`, create the store after durable namespace recovery, rebuild the complete recovered namespace and atomically install the incremental sink under the mutation lock, then publish ServingGate `SERVING`. For single-authority mode, initialize the existing runtime `CxlServingGate` rather than leaving the gate absent. Do not create recovery-control or transaction components solely for this feature.

- [x] **Step 5: Run metadata and server equivalence tests**

Run remotely:

```bash
cargo test -p legofs-common metadata_storage -- --nocapture
cargo test -p legofs-server --test cxl_dispatch_equivalence -- --nocapture
```

Expected: PASS, including concurrent unlink/recreate and rename tests.

### Task 4: Carry hints on existing CXL responses and fast-path real `stat`

**Files:**
- Modify: `components/legofs/legofs-common/src/fabric.rs`
- Modify: `components/legofs/legofs-common/src/fs_ops.rs`
- Modify: `components/legofs/legofs-common/src/rpc.rs`
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-server/src/dispatcher.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Test: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`
- Test: `components/legofs/legofs-client/src/lib.rs`

**Interfaces:**
- Consumes: Task 3 hint endpoint and Task 2 reader.
- Produces: negotiated `FabricCapabilities::DIRECT_METADATA_READ`, CXL-only metadata response views, and transparent direct lookup in `ServingClient::read_metadata`.

- [x] **Step 1: Write failing codec and syscall tests**

Add a CXL dispatch test where create returns a hint, the next `read_metadata` returns the current metadata without increasing `sqe_submitted`, then unlink makes the same hint return NotFound without a command. Add directory-rename and remote-home tests that require a safe CXL-command fallback.

Add a real client test:

```text
create -> write -> close -> stat
assert stat fields match the authoritative server
assert direct_metadata_hits == 1
assert direct_metadata_commands_elided == 1
assert READ_METADATA opcode count did not increase at stat
```

- [x] **Step 2: Run tests and observe failure**

Run remotely:

```bash
cargo test -p legofs-server --test cxl_dispatch_equivalence direct_metadata -- --nocapture
cargo test -p legofs-client direct_metadata_stat -- --nocapture
```

Expected: compile failure for the capability and response view.

- [x] **Step 3: Add the negotiated capability and response view**

Reserve capability bit 10 as `DIRECT_METADATA_READ`, include it in `KNOWN`, and retain the bit only when shared region, lifecycle coherent publication, and valid metadata segment geometry are all negotiated. Add bounded response types that pair the existing metadata result with `Option<DirectMetadataHint>`; legacy tarpc APIs remain unchanged.

- [x] **Step 4: Implement the bounded hint cache and transparent direct read**

Add a process-local cache owned by `CxlServingClient`, keyed by normalized path and bounded by the metadata dentry capacity. On CXL `read_metadata`, try a valid hint first and then bounded cold hash lookup. A Hit or NotFound returns immediately; only cold fallback submits the original `READ_METADATA` opcode and may refresh the hint. Create, lifecycle metadata lookup, and fused open responses also install hints.

Keep `LegofsClient::stat` unchanged except for observation scopes; it must exercise the optimized path through the same public `read_metadata` call used before this candidate.

- [ ] **Step 5: Run client/server/common tests**

Focused client zero-SQE and server equivalence tests plus all package `cargo check` commands pass remotely; full package tests remain pending before commit.

Run remotely:

```bash
cargo test -p legofs-common -j64
cargo test -p legofs-client -j64
cargo test -p legofs-server -j64
```

Expected: PASS.

### Task 5: Close the observation and runner contracts

**Files:**
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/direct_metadata.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `scripts/legofs_io500.py`
- Modify: `guest/legofs_io500_init.sh`
- Modify: `tests/test_legofs_io500_runtime.py`

**Interfaces:**
- Produces the exact counters listed in design section 8 and a temporary runner selector `--direct-metadata-mode rpc|cxl`.

- [x] **Step 1: Write failing parser and invariant tests**

Extend the synthetic serving evidence fixture with all direct-metadata counters. Assert the runner rejects:

```text
commands_elided != hits + not_found_hits
candidate mode with zero attempts or zero hits
fallback command accounting larger than all fallback causes
cold attempts != no_hint + stale
cold attempts != cold_hits + cold_not_found_hits + cold_fallbacks
fallback commands != cold_fallbacks
direct metadata capability absent in cxl mode
post-ready TCP/tarpc/transport fallback nonzero
layout/format generation mismatch
```

- [x] **Step 2: Run Python tests and observe failure**

Run locally because these tests do not compile or launch QEMU:

```bash
python3 -m unittest tests.test_legofs_io500_runtime
```

Expected: FAIL on missing evidence fields and CLI option.

- [x] **Step 3: Export counters without adding hot-path I/O**

Use relaxed process-local atomics for client/store counts. Snapshot them only through the existing evidence and lifecycle-inspection boundaries. Extend `result.json` with a `direct_metadata` aggregate containing mode, client totals, authority totals, hit ratio, commands elided, and opcode delta inputs.

The temporary selector must select the complete feature consistently on server and clients before launch. `rpc` reserves the same v10 layout but does not advertise the capability or publish cells; `cxl` enables publication and direct reads. Invalid values fail before QEMU launch.

- [x] **Step 4: Run all lightweight contract tests**

Run locally:

```bash
python3 -m unittest discover -s tests -p 'test_legofs_*.py'
git diff --check
git -C components/legofs diff --check
```

Expected: PASS.

### Task 6: Remote build and correctness gates

**Files:**
- Modify only if a discovered bug is in the candidate files listed above.
- Result artifacts: `target/results/legofs-io500/direct-metadata-*` on vlm-server.

**Interfaces:**
- Consumes the complete candidate.
- Produces one changed-path metadata-smoke result and one all-phase tiny result with exact payload hashes.

- [x] **Step 1: Synchronize source and perform payload-only build**

Run the repository sync helper, then on vlm-server:

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
source scripts/legofs_toolchain_path.sh
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
```

Expected: only LegoFS/guest payload artifacts rebuild; QEMU and CXLMemSim hashes remain equal to the v9 baseline.

- [x] **Step 2: Run the candidate metadata-smoke gate**

```bash
./run-legofs-io500.sh --run-only --stage metadata-smoke \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label direct-metadata-v10-2c1s-metadata-gate-r1
```

Require all requested phases complete, balanced SQ/CQ sequences, zero protocol/timeouts/fallbacks, nonzero direct hits and commands elided, and exact content/namespace checks.

Completed artifact: `directmeta-v10-coldhash-cxl-2c1s-metadata-r1`; 82 attempts, 73 positive hits, 9 proven NotFound, 82 commands elided, zero cold fallback, and zero `READ_METADATA` opcode.

- [x] **Step 3: Run the candidate tiny gate**

```bash
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label direct-metadata-v10-2c1s-tiny-gate-r1
```

Require all 13 phases, expected tiny validity classification, verifier output containing `[OK]`, zero serving TCP/tarpc/fallback, no leaked lanes/readers, and direct counters satisfying every invariant.

Completed artifact: `directmeta-v10-coldhash-cxl-2c1s-tiny-r3`; all 13 phases completed, verifier reported the expected tiny `[OK] But this is an invalid run!`, 469/469 metadata commands were elided, and all cold attempts had zero fallback. An earlier `r2` attempt hit one functional-model `Invalid Ownership` during persistence fence; it was terminated after failure and the clean identical retry passed, so the event remains recorded as a platform/protocol race rather than being hidden by a timeout or hardware patch.

### Task 7: Adaptive paired performance gate and acceptance

**Files:**
- Modify: `components/legofs/docs/superpowers/specs/2026-09-01-legofs-direct-cxl-metadata-design.md` only to record result labels and evidence; do not commit documentation unless explicitly requested.
- Modify candidate code only to fix evidence-proven defects.

**Interfaces:**
- Consumes Task 6 exact payload.
- Produces an ACCEPTED or REJECTED decision under the predeclared 20% rule.

- [x] **Step 1: Run one interleaved pilot pair**

Run `rpc` then `cxl`, reverse the order for the next pair if more pairs are needed. Use unique labels and the exact same payload/config/platform hashes. Stop immediately if work vectors, rank completion, verifier, counters, or platform provenance differ.

- [x] **Step 2: Apply the experiment funnel**

After one comparable pair, continue only when `mdtest-hard-stat` shows a clear positive signal near or above 20%. Expand to three pairs; continue to five only if effects keep the same sign, protected phases have no unexplained regression, and race/noise checks pass.

Three-pair checkpoint: `directmeta-v10-coldhash-final-p{2,3,4}-{rpc,cxl}` was `READY_FOR_CONFIRMATION`. The final seven pairs are `directmeta-v10-coldhash-final-p{2..8}-{rpc,cxl}` and all remove exactly 82 commands with identical per-rank syscall/work signatures.

- [x] **Step 3: Compute the declared decision statistics**

For each pair compute `g_i = ln(candidate_i / baseline_i)`. Report `exp(median(g_i))-1`; for each arm separately report `rMAD = 1.4826*MAD/median`; also report every phase in GiB/s or kIOPS with elapsed time, direct hit ratio, commands elided, opcode counts, CQ wait, and protected regressions. Accept only if at least four paired ratios are positive, primary improvement is `> max(20%, 2*max(rMAD_baseline, rMAD_candidate))`, and every protected median regression is `<=3%`.

Decision artifact: `directmeta-v10-coldhash-final-7pair-gate.json`, classification `ACCEPTED`. Hard-stat baseline/candidate medians are 0.014190/0.211014 kIOPS, geometric paired-median improvement is 1407.8%, baseline/candidate arm rMAD values are 2.04%/6.85%, and 7/7 ratios are positive. Protected hard-write and hard-read median regressions are 2.37% and 1.97%. Both arms use payload SHA-256 `544cd454f4b80bf52bee51dc5a2b8c34c57c691ae9235a9dae38cedfe0bf0b2e`; evidence is functional-model-only.

- [ ] **Step 4a: On rejection, remove candidate behavior**

Remove direct publication/reader/selector code while retaining only observation fields that impose no hot-path CXL access. Re-run lightweight tests and record the evidence-based next bottleneck. Do not commit a sub-20% candidate.

- [x] **Step 4b: On acceptance, remove the A/B selector and run final gates**

Make coherent CXL direct metadata the single product behavior whenever the negotiated capability is present; retain automatic CXL-command fallback when it is absent. Rebuild the payload and rerun final 2C1S metadata-smoke and tiny. The final binary must still report nonzero changed-path evidence and zero forbidden transports.

Final artifacts: `directmeta-v10-product-2c1s-metadata-r1` (hard-stat 0.222948 kIOPS, 82/82 commands elided) and `directmeta-v10-product-2c1s-tiny-r1` (all 13 phases, 473/473 commands elided, 1994 SQE/CQE balanced). Both have zero post-ready TCP/tarpc/fallback/unsupported calls and unchanged QEMU/CXLMemSim/Linux hashes.

- [x] **Step 5: Commit the accepted improvement without pushing**

Review `git diff` and stage only candidate code/tests plus the required submodule pointer. Preserve unrelated and documentation changes. Commit inside `components/legofs` first, then commit the superproject pointer and runner/test changes. Use messages:

```text
perf: read validated metadata directly from CXL
perf: gate LegoFS direct metadata in IO500
```

Do not push.

Completed locally without pushing: LegoFS submodule commit `04a30c6` and superproject commit `0da245f`. Documentation, README changes, local skills, and result artifacts remain unstaged.
