# LegoFS Payload Persistence-Owner Design

Date: 2026-09-03

Status: owner abstraction implemented; authority-only and packed-cell
writer-only strategies rejected by current-provider gates; placement-routed
ownership is the measured functional-provider default

## Goal

Preserve LegoFS's V-before-D semantics while selecting exactly one host that
closes every immutable payload durability dependency. A strategy is allowed to
become the default only after its correctness contract and QEMU+CXL-BI timing
both pass. The implementation uses standard coherent CXL shared-memory access
and the existing provider persistence operation. It does not modify QEMU,
CXLMemSim, Linux, BI behavior, or the guest-visible hardware ABI.

## Measured reason for the change

The 2C1S run `writer-receipt-v6-zicbom-2c1s-easy-r1` passed correctness and
serving-transport gates, but did not pass the performance gate:

| metric | result |
|---|---:|
| IOR easy write | 0.000066 GiB/s, 118.5206 s |
| IOR easy read | 0.000173 GiB/s, 45.4554 s |
| writer-host local persistence, critical rank | 85.692412 s |
| direct payload stores, critical rank | 30.493168 s |
| PUTM | 131,304 for 8 MiB |
| request fences | 377 |

Writer-host persistence consumed approximately 72.3% of write-phase wall
time, initial payload stores 25.7%, and all other work approximately 2.0%.
Replacing `msync` with a runtime-probed standard Zicbom clean sequence reduced
the fence count but changed write bandwidth by only about 1.5%, below the 5%
candidate threshold. The remaining work is one synchronous PUTM for almost
every dirty 64-byte line.

The QEMU CXL adapter can correlate multiple outstanding protocol requests, but
serializes cache-block operations for one endpoint under `operation_lock`.
Adding LegoFS persistence workers therefore cannot make this line writeback
concurrent on the frozen platform.

The earlier authority-acquire run
`vd-payload-2c1s-easy-smoke-20260902-r2` appeared to demonstrate a useful
alternative: 0.000110 GiB/s easy write with only 231 PUTM. That result did not
measure the now-required exact dependency closure through D and therefore was
only a hypothesis, not acceptance evidence.

The completed exact implementation was measured in
`authority-bi-acquire-2c1s-easy-r1`:

| metric | result |
|---|---:|
| IOR easy write | 0.000031 GiB/s, 252.2238 s |
| IOR easy read | 0.000164 GiB/s, 47.8749 s |
| exact dependency close | 209.225559 s, 83.0% of write wall time |
| authority coherent acquire | 130.991695 s, 51.9% |
| authority provider persist | 78.230092 s, 31.0% |
| direct commit | 0.030645 s |
| PUTM / GETS / GETM | 231 / 262,863 / 131,742 |

Correctness, CXL-serving, timeout, and dependency gates passed, but the write
performance gate failed by 71.8%. The exact authority strategy makes the
frozen provider perform a full 64-byte coherent-load traversal and then a
second full persistence traversal. This is slower than writer receipt and is
not the automatic strategy for this provider.

The Linux interface audit explains why this cannot be optimized away inside
LegoFS. `Documentation/driver-api/cxl/allocation/dax.rst` requires appropriate
flushing unless a region supports Snoop Back-Invalidate, but the mapped devdax
`fsync` implementation still invokes `dax_flush` over the range followed by
`pmem_wmb`. The CXL GPF support present in `drivers/cxl` configures the
platform power-fail/dirty-shutdown flow; it does not expose a runtime,
range-scoped userspace persistence operation that drains dirty lines belonging
to other initiators. HDM-DB capability alone is therefore not authority-side
persistence proof.

## Provider strategies

LegoFS keeps one V/D dependency model and selects a persistence-owner strategy
only after platform capability validation:

| strategy | use | payload durability action |
|---|---|---|
| `PLACEMENT_ROUTED` | automatic strategy for the current provider | FileAuthority persists packed small cells; the writer persists legacy windows and sends exact CXL receipts |
| `WRITER_RECEIPT` | explicit diagnostic until formal cross-host endpoint handoff exists | writer-host persists exact ranges and sends the existing CXL receipt |
| `AUTHORITY_BI_ACQUIRE` | explicit diagnostic or future provider-specific candidate | authority acquires exact sealed ranges coherently, persists them locally, then closes D |
| `D_BEFORE_V` | conservative fallback | writer persists before publication |

`AUTHORITY_BI_ACQUIRE` is not a private hardware callback. It uses ordinary
loads through the existing CXL mapping to obtain the latest line under the
provider's validated multi-host coherence contract, followed by the existing
range persistence provider. The software capability name describes which host
performs the operation; it does not claim a new CXL opcode.

Because that sequence requires two complete range traversals on the current
provider, it is never selected by `auto`. It may become eligible only for a
future provider that advertises and proves a standard, runtime persistence
primitive with the required cross-initiator and range semantics. CXL BI or GPF
enumeration by itself is insufficient.

Non-cacheable, write-combining, non-temporal, and vendor-direct persistence
paths are outside this design because the current platform does not provide a
validated standard software interface for them.

## State and data flow

```text
writer stores exact payload ranges
  -> reject new writers and wait existing writers
  -> release-order stores
  -> SEALED + VISIBLE + VOLATILE
  -> enqueue exact dependency at FileAuthority
  -> selected owner closes the dependency:
       writer receipt: writer persists exact ranges and submits receipt via CXL
       authority diagnostic: authority coherently acquires and persists ranges
  -> persist authority-local metadata/dependency record
  -> advance the authority's continuous dependency-closed D prefix
```

An ordinary visibility operation may return after V. `fsync(file, version)`
waits until that exact version is within D; it cannot return merely because a
worker accepted the job. A later direct reader follows the existing
ServingGate/QSBR/root validation protocol. When an IO500 writer has received a
successful `fsync`, its following read phase must not overlap payload
acquisition for that version.

## Correctness invariants

1. Published extents remain immutable.
2. Authority acquisition consumes only a normalized physical range list bound
   to region identity/generation, extent identity/generation, `FileId`, file
   version or visible sequence, and `op_id`.
3. The authority closes D only after coherent acquisition, payload persistence,
   and authority-local durable dependency records all complete.
4. A failure during acquire or persist leaves the dependency open and causes
   exact `fsync` to fail or continue waiting according to the existing error
   contract. It never fabricates durability.
5. A continuous durable prefix cannot skip a missing or failed dependency.
6. Recovery accepts only the authority's continuous durable prefix; volatile
   suffixes are discarded and runtime V is rebuilt as D.
7. Timeout, mapping loss, or lifecycle state is not fencing or persistence
   proof.
8. All steady-state commands remain on CXL SQ/CQ. TCP and sockets remain
   bootstrap-only, with zero serving fallback.
9. The authority strategy is admitted only when the provider has validated
   cross-host coherent visibility and the applicable persistence-domain
   operation. Otherwise configuration fails closed or selects an explicitly
   configured fallback.
10. QEMU, CXLMemSim, Linux, BI protocol behavior, and hardware claims remain
    unchanged.

## Isolation and observability

Persistence-owner selection is isolated behind a single LegoFS provider
strategy. Namespace, inode, syscall interception, SQ/CQ, direct metadata, and
layout code do not branch on benchmark names or payload sizes.

The authority path must export:

- coherent-acquire jobs, ranges, bytes, and elapsed time;
- payload-persist jobs, ranges, bytes, and elapsed time;
- dependency-ready and dependency-failed counts;
- exact `fsync` dependency wait time;
- foreground checkpoint stall/wait time;
- writer-receipt counters, which must remain zero for authority-owned jobs;
- TCP/legacy/fallback counters, which must remain zero after CXL serving starts.

The result validator must distinguish authority-local coherent acquisition from
forbidden TCP payload movement. `coherent_acquire_bytes > 0` is expected for a
write-bearing authority-profile run and is not a fallback.

## Validation gates

1. Focused Rust tests prove range identity, continuous-prefix behavior,
   failure handling, recovery V=D, and exact `fsync` closure.
2. A local/native functional test proves strategy selection and counter
   classification without claiming physical hardware evidence.
3. Rebuild only the LegoFS guest payload on `vlm-server`.
4. Run one 2C1S QEMU+CXL-BI easy gate with a 600-second outer timeout.
5. Accept the first signal only when all correctness/evidence gates pass,
   write bandwidth is at least 0.000110 GiB/s, read bandwidth is at least
   0.000158 GiB/s, PUTM is below 5% of GETM, and no version's read overlaps its
   unresolved payload dependency.
6. The exact authority implementation failed step 5 on write throughput, so
   it remains explicit-only and no repeated or larger authority runs are
   permitted on this provider.
7. `auto` selects placement-routed ownership. Full writer ownership remains
   explicit because v95/v96 exposed a cross-host persistence-handoff failure
   for packed cells on the unchanged functional provider. The next candidate must reduce measured
   cacheline transactions or overlap them without increasing the direct-store
   critical path; timing evidence is required before another IO500 run.
8. Only after a 2C1S candidate passes, run 4C1S, 6C1S, and 10C1S, followed by
   the complete official IO500 workload.

## Rejected approaches

- More writer persistence threads: endpoint cache-block operations are
  serialized by the frozen adapter and the earlier overlap experiment caused
  severe contention.
- Authority load-then-persist as the current-provider default: measured at
  0.000031 GiB/s because it adds a 130.99-second coherent-load pass before the
  existing 78.23-second persistence pass.
- User-space Zicbom as an optimization: correct on the probed platform but
  measured neutral; it adds a platform-specific path without removing PUTM.
- Skipping payload durability: violates `fsync` and recovery semantics.
- Private fencing or persistence callbacks: confuses hardware requirements
  with adapters and prevents standards-based migration.
- TCP or socket payload transfer: violates the serving-transport requirement.
