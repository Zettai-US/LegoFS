# LegoFS Writer-Host Persistence Receipt Implementation Plan

> **2026-09-03 scope update:** the measured writer-host path remains a correct
> fallback, but is no longer the primary IO500 strategy. The 2C1S Zicbom run
> spent approximately 72.3% of write-phase wall time in writer-host local
> persistence and issued one PUTM for nearly every dirty cacheline. Primary
> authority-owned persistence work now follows
> `2026-09-03-legofs-authority-bi-persistence-design.md` and its implementation
> plan. This file remains authoritative for the `WRITER_RECEIPT` fallback.

> **2026-09-04 durability-prefix update:** `persist_ready_deferred_state`
> retains the exact first requested state cut, returns nonblocking `None` when
> a receipt is missing, and resumes only that cut after receipt arrival.  A
> newer volatile suffix cannot be absorbed into the retained D transition.
> v103 and v104 completed the 2C1S all-phase tiny gate with zero unresolved
> records. Task 3 Step 3 is now implemented: each materialized direct record
> retains its exact FileId publication sequence, background cursor progress
> only observes `D >= target`, and each explicit file/authority boundary is
> forced once rather than once per record. Focused server tests and client/
> server compile checks pass; the v105 QEMU gate remains pending.

> **Execution note:** implement this plan incrementally from the current worktree. Do not stage, commit, or push changes unless the user explicitly asks. QEMU, CXLMemSim, Linux, the BI protocol, and guest-visible hardware ABI are frozen.

**Goal:** Preserve V-before-D write latency while moving payload persistence back to the host that owns the dirty cachelines, then let the FileAuthority advance D only from validated CXL software receipts.

**Architecture:** A writer seals an immutable extent and publishes V without a persistence drain on the `COHERENT_SEAL_NO_WRITEBACK` profile. A bounded, process-wide writer-host worker retains the sealed mapping, persists its exact dirty ranges locally, and submits a fixed-width receipt over the existing CXL SQ/CQ serving transport. The authority never reads or persists writer-owned payload; it persists metadata and advances only a receipt-closed durable prefix. `fsync` waits for the exact file/version dependency closure.

**Tech stack:** Rust (`legofs-common`, `legofs-client`, `legofs-server`), the existing CXL SQ/CQ software ABI, Python IO500 orchestration/evidence, QEMU + CXLMemSim BI only as an unchanged measurement platform.

**Authoritative design:** This plan fills the missing Task 7B glue in `2026-08-29-legofs-cxl-shared-region-serving-transport-implementation-plan.md`. It does not introduce a new hardware primitive. A persistence receipt is a LegoFS software object proving completion of the provider's already-defined local persistence operation.

---

## 1. Evidence and required correction

Two fresh 2C1S QEMU+BI runs used identical QEMU, CXLMemSim, and Linux hashes and differed only in LegoFS's persistence profile:

| profile | easy write | easy read | foreground D wait | dirty-line snoop downgrades |
|---|---:|---:|---:|---:|
| `COHERENT_SEAL_NO_WRITEBACK` | 0.000110 GiB/s | 0.000085 GiB/s | 33.803947 s | 98,792 |
| `D_BEFORE_V` | 0.000053 GiB/s | 0.000163 GiB/s | synchronous writer path | 494 |

The no-writeback path currently drops the writer mapping and records
`writer_persisted=false`. `LifecycleStore::persist_deferred_state()` later
calls `persist_payload_dependencies()` from the authority host. That operation
pulls writer-owned dirty cachelines across initiators before persisting them.
In the no-writeback run, aggregate read-call time consumed 98.63% of read
rank-wall time and lifecycle persistence dominated the CQ wait interval.

The required correction is therefore:

```text
writer stores payload
  -> seal and publish V
  -> writer-host local persistence worker
  -> CXL HostPersistReceipt
  -> authority validates receipt
  -> authority persists dependency-closed state and advances D
```

The forbidden path is:

```text
authority maps/pulls/persists writer-owned payload
```

## 2. Global invariants

1. All steady-state commands and receipts use the existing CXL SQ/CQ software
   ABI. TCP remains bootstrap-only and must be closed before serving.
2. Published extents are immutable. Seal closes writer admission, waits prior
   writers out, and orders their stores before V.
3. `COHERENT_SEAL_NO_WRITEBACK` never performs a foreground persistence
   writeback or drain. `D_BEFORE_V` remains the conservative fallback.
4. A receipt is valid only for one exact payload dependency. It binds region
   identity/generation, authority, writer persistence domain/session,
   `FileId`, file version or visible sequence, operation identity, and the
   exact physical range-set digest. It must not rescan payload bytes merely to
   compute a content digest. A repeated identical receipt is idempotent;
   a conflicting repeat is rejected.
5. Authority D may advance only across a continuous prefix whose payload,
   metadata, allocator, and transaction dependencies are all durable. A
   cross-authority transaction additionally requires dependency-closed commit.
6. Timeout, mapping loss, process disappearance, or receipt submission failure
   is not persistence proof. Recovery discards the unreceipted volatile suffix.
7. `request_id` identifies one transport request; `op_id` identifies the
   idempotent semantic operation. They remain distinct.
8. The client has a lazy, process-wide bounded persistence queue and a fixed
   small number of workers. There is no thread/task per write and no
   process-by-authority lane preallocation.
9. Queue saturation applies backpressure; it does not turn ordinary POSIX I/O
   into `EAGAIN` unless the POSIX object itself is nonblocking and that result
   is semantically valid.
10. No task in this plan may modify QEMU, CXLMemSim, Linux, BI behavior, or a
    hardware-standard capability claim.

## 3. Task 1 — Define the receipt model and CXL ABI

**Files:**

- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-common/src/fs_ops.rs`
- Modify: `components/legofs/legofs-common/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-server/src/cxl_serving.rs`
- Test: the corresponding `#[cfg(test)]` modules in those files

### Step 1: Add failing identity and codec tests

Add tests that require a fixed-width little-endian
`PayloadPersistTicket`/`HostPersistReceipt` pair. Test round trips and rejection
of wrong authority, region generation, writer session, file/version, range-set
digest, and `op_id`. Test that an identical duplicate is accepted and a
same-identity/different-digest duplicate is rejected.

Run remotely:

```bash
ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv/components/legofs && cargo test -p legofs-common host_persist_receipt -- --nocapture'
```

Expected: FAIL because the receipt types and opcode do not exist.

### Step 2: Implement the durable dependency identity

Define a receipt identity that is sufficient without path lookup or TCP:

```text
PayloadPersistTicket {
    authority_id,
    region_uuid,
    allocation_generation,
    writer_domain_id,
    writer_session_generation,
    file_id,
    file_version_or_visible_seq,
    op_id,
    range_set_digest,
}

HostPersistReceipt {
    ticket,
    provider_generation,
    completed_range_count,
    completed_bytes,
    completion_sequence,
    evidence_digest,
}
```

Keep variable range lists in registered CXL control storage and carry their
bounded reference plus digest in the SQE. Do not put a path or a raw transient
pointer in the receipt. Name the opcode `LifecyclePayloadPersistReceipt` and
route it through only a serving lane.

### Step 3: Implement server-side validation without changing durability

Decode and validate the receipt, but initially record it only in an in-memory
test ledger. Invalid and stale receipts fail closed. No code in this step may
mark an extent durable.

### Step 4: Pass focused ABI tests

Run the Task 1 test command plus existing CXL serving codec tests. Expected:
PASS, with no legacy/TCP receipt variant.

## 4. Task 2 — Add the bounded writer-host persistence worker

**Files:**

- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Test: `components/legofs/legofs-client/src/lib.rs`

### Step 1: Add failing worker-lifetime tests

Cover these transitions:

```text
WRITABLE -> SEALED -> VISIBLE -> locally persisted -> RECEIPTED -> releasable
```

Tests must prove that the sealed mapping and exact dirty ranges remain alive
until local persistence completes; further writes are rejected after seal;
ordinary write completion does not wait for persistence; queue saturation
waits safely; and `fsync(file, version)` waits for its exact receipt.

### Step 2: Add one lazy process-wide queue

Create the queue as part of the existing per-process `LegofsClient`/serving
client state. Use a fixed small worker count and a bounded queue. The job owns:

- the sealed `FabricRegionMapping` or an equivalent lifetime-safe mapping;
- normalized dirty ranges;
- the receipt ticket;
- a clone of the CXL serving client/session needed to submit the receipt;
- completion state used by precise `fsync` waiting and observability.

Do not create a Tokio task per write. Do not keep a writable mapping published
to application code after seal.

### Step 3: Rewire the no-writeback seal path

In `flush_lifecycle_write_window_inner()`:

1. remove the window from writer admission and order prior stores;
2. send the lifecycle commit with a pending payload ticket;
3. publish V according to the selected profile;
4. enqueue the retained mapping for writer-host persistence;
5. return from the ordinary write/close visibility path without waiting for D.

The worker invokes the existing local provider persistence routine on exact
ranges, then sends `LifecyclePayloadPersistReceipt` through CXL and only then
releases the mapping. A persistence failure leaves the dependency unreceipted
and makes exact `fsync` fail; it never fabricates D.

### Step 4: Add client evidence

Export at minimum:

- jobs queued/completed/failed;
- bytes and ranges persisted locally;
- queue wait and local persistence time;
- receipt submit count/time/failures;
- foreground V wait time;
- exact `fsync` dependency wait time;
- retained mappings and maximum queue depth.

Label local persistence time as background/nested rather than adding it to
exclusive syscall buckets.

### Step 5: Pass focused client tests remotely

```bash
ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv/components/legofs && cargo test -p legofs-client lifecycle_writer_host_persist -- --nocapture'
```

Expected: PASS with foreground persistence waits equal to zero in the
no-writeback test.

## 5. Task 3 — Make authority durability receipt-closed and nonblocking

**Files:**

- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `components/legofs/legofs-server/src/direct_mutation.rs`
- Test: the corresponding `#[cfg(test)]` modules

### Step 1: Replace remote payload work with receipt dependencies

Change `DeferredPayloadDependency` so that the authority tracks the receipt
identity and completion state, not work for `persist_payload_dependencies()`.
For legacy immutable extents on `COHERENT_SEAL_NO_WRITEBACK`, the authority
must never call `RangePersistProvider::persist_ranges()` on payload ranges.

Keep authority-local metadata WAL, lifecycle state, allocator records, and
transaction records in its own persistence batches.

### Step 2: Close only a ready durable prefix

`persist_deferred_state()` selects the longest continuous visible prefix whose
payload receipts are valid, persists its authority-local dependency group,
and advances D. A missing receipt stops the prefix without busy waiting and
without skipping the hole. Receipt arrival wakes the existing durability
coordinator.

### Step 3: Remove per-record direct-mutation blocking

Replace `direct_mutation::drain_lane_durable()` calls that synchronously invoke
`wait_direct_mutation_durable(file_id)` per record with a nonblocking D query.
Mark a record durable when the background coordinator naturally advances its
exact dependency. Preserve publication/conflict ordering, but do not serialize
unrelated payload persistence behind a whole-file or whole-lane wait.

### Step 4: Add recovery and crash-cut tests

Test at least:

- crash after V but before local persistence: volatile suffix is discarded;
- crash after local persistence but before receipt: durable orphan is not
  referenced and may be reproved or reclaimed;
- crash after receipt but before authority state persistence: replay closes D
  only after receipt dependency validation;
- invalid/stale/conflicting receipt: D does not advance;
- one missing receipt in a sequence: D stops at the hole;
- receipt for file A does not release `fsync` for file B;
- recovery rebuilds runtime V=D.

### Step 5: Pass focused lifecycle/server tests remotely

```bash
ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv/components/legofs && cargo test -p legofs-common deferred_payload -- --nocapture && cargo test -p legofs-server lifecycle_durability -- --nocapture'
```

Expected: PASS. Tests must assert authority-side payload provider calls are
zero for the receipt profile.

## 6. Task 4 — Syscall-first IO500 vertical gates

**Files:**

- Modify: `scripts/legofs_io500.py`
- Modify: `scripts/legofs_observe.py`
- Modify: `tests/test_legofs_io500_runtime.py`
- Modify only if necessary: guest LegoFS payload scripts

### Step 1: Extend evidence validation

Require the result bundle to distinguish:

- writer-host local payload persistence;
- authority-local metadata/state persistence;
- forbidden authority-side remote payload persistence;
- receipt submission/validation;
- V and D per authority/file dependency;
- ordinary foreground D wait versus `fsync` D wait.

Add the hard invariants:

```text
authority_remote_payload_persist_calls == 0
authority_remote_payload_persist_bytes == 0
writer_host_receipts_validated > 0        # write-bearing phase
ordinary_foreground_d_wait_ns == 0        # no-writeback profile
foreground_checkpoint_stall_wait_ns == 0
tcp_serving_ops == 0
socket_serving_fallbacks == 0
```

### Step 2: Rebuild only LegoFS guest payload

Run on `vlm-server` with the explicitly provisioned toolchain and at most 64
jobs:

```bash
ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && ./scripts/rebuild_legofs_io500_payload.sh --jobs 64'
```

Do not rebuild the whole QEMU/Linux/CXLMemSim platform. Record the unchanged
platform hashes in every result.

### Step 3: Run one 2C1S tiny correctness gate

Run all tiny phases once with a 600-second outer timeout. Acceptance requires
all phases, valid filesystem evidence, verifier `[OK]`, nonzero changed-path
counters, and every forbidden-path counter at zero. If any requirement fails,
stop and diagnose that phase; do not run multiple repetitions.

### Step 4: Run one 2C1S affected easy-write/easy-read gate

Use the same 6 MiB aggregate diagnostic payload as the causal A/B. Compare
against both fresh references:

- no-writeback reference: write 0.000110 GiB/s, read 0.000085 GiB/s;
- D-before-V reference: write 0.000053 GiB/s, read 0.000163 GiB/s.

The candidate must first satisfy correctness/evidence. The initial performance
signal is accepted only if:

- read bandwidth is at least 0.000158 GiB/s (no more than 3% below the
  D-before-V read reference);
- write bandwidth improves by more than 20% over D-before-V and does not
  regress more than 3% from the no-writeback write reference;
- dirty-line snoop downgrades fall below 5% of GETM requests;
- CQ backend time no longer contains authority-side payload persistence.

If the signal is negative, use the new time buckets and coherence counters to
locate the remaining wait. Do not tune CQ polling or hardware. If positive,
run paired repetitions and apply the project rule:

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(5%, 2 * rMAD)
protected median regression <= 3%
```

Noise above the rule is inconclusive and is rerun; it is not called an
improvement.

### Step 5: Scale only after the vertical gate

After the 2C1S gate passes, run 4C1S, 6C1S, and finally 10C1S. A complete
10C1S official workload remains the product gate and must report every phase
in GiB/s or kIOPS. No scale run substitutes for the earlier changed-path and
recovery proof.

## 7. Completion criteria

- Receipt ABI is fixed-width, little-endian, CXL-only, idempotent, and rejects
  every stale or mismatched identity tested above.
- Ordinary no-writeback publication has no foreground persistence drain.
- Writer-host workers persist every receipted payload locally and retain
  mapping lifetime until completion.
- Authority-side remote payload persistence is structurally removed and
  measured as zero.
- D is continuous and dependency-closed; precise `fsync` and crash recovery
  tests pass.
- The 2C1S QEMU+BI tiny and affected-phase gates pass within 600 seconds with
  unchanged platform hashes and no TCP serving fallback.
- Only after a positive affected-phase signal are paired and 4/6/10-client
  measurements permitted.
- The worktree remains unstaged and uncommitted.
