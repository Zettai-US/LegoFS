# LegoFS CXL Shared-Region Serving Transport Implementation Plan

> **For agentic workers:** execute the checked tasks in order and stop at every
> correctness/IO500 gate.  Do not stage or commit files; repository history is
> controlled by the user.

**Goal:** after bootstrap, every LegoFS filesystem and authority-control
operation uses the application-layer CXL shared-region ABI, with no serving TCP
fallback.

**Architecture:** `CLIENT_FS` lanes carry syscall-facing requests to one
coordinator.  The coordinator, never the client, fans out cross-authority work
over `AUTHORITY_INTERNAL` lanes.  Durable participant receipts and directly
locatable CXL transaction markers establish dependency-closed commit;
`RECOVERY_CONTROL` lanes later carry the already-specified recovery and grace
protocols.

**Tech stack:** Rust, fixed-width little-endian CXL SQ/CQ ABI, device-DAX,
QEMU CXL Type-3/BI, CXLMemSim, LD_PRELOAD, MPI/IO500.

**Spec:** `components/legofs/docs/superpowers/specs/2026-08-29-legofs-cxl-shared-region-serving-transport-design.md`

Date: 2026-08-29

Status: implementation in progress; Tasks 1, 2, 3A, 3B, 4A--4C, 5 and
6A--6C have path evidence. The retained syscall/control surface has complete
2C1S and 2C2S syscall/CXL path gates and descriptor-bound lane roles. Task 4C
executes dependency-closed PREPARE/COMMIT over `AUTHORITY_INTERNAL` with
per-authority CXL-resident durable journals and direct peer-prefix validation.
All **currently enabled** product control opcodes are carried by CXL lanes:
filesystem/lifecycle commands by `CLIENT_FS`, authority transactions by
`AUTHORITY_INTERNAL`, and checkpoint, clean retirement and cooperative clean
restart by `RECOVERY_CONTROL`. Complete crash-atomic namespace semantics and
their exhaustive durable-transition crash matrix remain open in Task 4D;
general metadata-state migration into the CXL storage backend also remains
open. Transparent live OFD/session rebind and physical fenced takeover are
deliberately disabled future capabilities, not TCP fallbacks. Task 3C is
rejected on end-to-end performance and is not complete.

Priority override (2026-08-29): by explicit review direction, stop topology
scaling and data-path tuning until Task 4's complete syscall/control surface is
closed.  "Complete" means every LegoFS-owned syscall is classified as exactly
one of: authority work encoded as `FsOp` on CXL, host-local FD/OFD work with no
authority message, or an explicit stable POSIX capability rejection.  It does
not mean that an owned syscall may fall through to the guest kernel or legacy
tarpc.  Then connect genuine cross-authority namespace transactions through
`AUTHORITY_INTERNAL`; recovery/lifecycle control follows through
`RECOVERY_CONTROL`.  Bootstrap registration remains the only permitted LegoFS
TCP use.

Design: `docs/superpowers/specs/2026-08-29-legofs-cxl-shared-region-serving-transport-design.md`

## 0. Current implementation record

This section records observed gates; it does not weaken any later exit gate.
Passing a path or integrity check is not a performance completion claim.

### 0.0 Binding priority: in-place single-authority minimal candidate (2026-08-30)

This subsection overrides conflicting task ordering below.  The current working
tree remains the implementation base: do not reset, replace or wholesale stash
the LegoFS tree.  Keep the already-connected syscall interception, lifecycle
data path and `CLIENT_FS` CXL SQ/CQ transport.  Repair the candidate by removing
unrequested mechanisms from the **runtime-selected single-authority path**, not
by rebuilding another filesystem entry path.

For `LEGOFS_SERVER_COUNT=1`, the accepted candidate is deliberately minimal:

- TCP is a bounded bootstrap registrar only.  Every post-bootstrap filesystem
  request and response uses the application-visible CXL shared-region
  `CLIENT_FS` lane.  There is no tarpc/socket serving fallback.
- Namespace, inode, descriptor and lifecycle semantics are the pre-existing
  single-server LegoFS semantics.  The CXL dispatcher calls those same service
  methods; it must not substitute a second metadata implementation.
- Startup must not open or recover an authority mesh, participant journal,
  authority transaction store, transaction-marker segment, clean-restart
  store, recovery-control lane or takeover state.  It must not install
  `AuthorityControl` into `LegofsServer`.
- Consequently, ordinary lookup/stat/readdir/open/create/unlink/rename/link
  must not execute publication-index, `TxnRef`, `TxnMarker`, durable-prefix or
  ServingGate validation.  With one authority, rename/link are always routed
  to the existing local operation and remove uses the same local service
  implementation.
- The transport authority may retain an O(1) process-local admission bit needed
  to start/stop its SQ/CQ worker, but single-authority serving must not read or
  persist the distributed recovery Gate on each operation.  Authority-
  transaction V/D publication, dependency closure and fenced takeover are not
  part of this C0 transport repair; the syscall-first single-authority
  persistence work remains Task 7B below.
- Multi-authority/recovery modules may remain compiled for later work, but they
  require an explicit non-candidate profile and cannot be reached implicitly by
  a one-authority IO500 run.  No correctness or performance claim for that
  profile is made by this phase.

Implement this as an in-place vertical change:

1. Add an explicit startup profile decision in `legofs-server/src/lib.rs` and a
   unit test: one authority selects `SingleAuthorityMinimal`; multi-authority
   selects the existing advanced path.  Reject `clean_restart` in the minimal
   profile rather than silently constructing recovery state.
2. Add a transport-only constructor in `legofs-server/src/cxl_serving.rs`.  It
   initializes the shared lane owner and opens local admission without creating
   a durable ServingGate.  Keep the existing gate-bearing constructors for the
   excluded advanced profile.
3. Split `start_cxl_server` construction.  The minimal branch constructs
   `LegofsServer`, starts the `CLIENT_FS` progress worker and accepts only
   `CLIENT_FS` bootstrap roles.  It does not construct `CxlCleanRestartStore`,
   `CxlDurableJournal`, `AuthorityTransactionStore`, `AuthorityMesh`, internal
   lanes, recovery dispatchers or `BackgroundSnapshotTask`, and it never calls
   `install_authority_control`.
4. Add a server test proving that the minimal profile has no authority control
   installed and that representative metadata plus namespace operations reach
   the legacy service implementation through `CxlFsDispatcher`.
5. Keep runner validation profile-aware: the minimal candidate still requires
   exactly one bootstrap exchange per `CLIENT_FS` lane, zero post-ready socket
   filesystem messages, zero tarpc calls and zero fallback; it must neither
   create nor require recovery-control evidence.
6. Sync only the LegoFS payload to
   `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`, run the
   payload-only build, then gate in order: targeted Rust tests, 2C1S tiny all
   phases, 10C1S easy-write, and only then complete 10C1S standard IO500.
   Report bandwidth in GiB/s, metadata in kIOPS, elapsed time and percentage
   deltas against the 2026-08-18 baseline.  A timeout is a failed gate, never a
   zero score.

No QEMU/CXLMemSim protocol feature or hardware-semantic change is authorized
by this repair.  Platform artifacts used for comparison must be identified by
hash and conform to their recorded source revisions.  Do not stage or commit
any result; the user controls repository history.

The first clean-platform `2C1S tiny` attempt,
`single-minimal-2c1s-tiny-r106`, found one interaction that must be solved in
LegoFS.  The rejected PUTM address `0x2e32d40` is not payload or lifecycle
state: under the bound 64-lane/depth-64/2-MiB layout it is lane 4 response
cell 3 (`response_cells_offset=0x2e02000`).  Thus a foreground LegoFS
persistence fence was entered while another client was acquiring an older CXL
CQ response written by the same server endpoint.  QEMU and CXLMemSim stay
unchanged.

The first run-through repair deliberately admitted one request cycle at a time
and retained its permit until the client advanced `cq_consumer`.  It produced
the passing `single-minimal-quiescent-2c1s-tiny-r107`, but the measurement also
rejected that repair as an implementation candidate: aggregate rank wall was
`955.449338058 s`, client CQ wait was `582.640834 s` (60.98%), while measured
server dispatcher backend time was `27.760697 s` (2.91%) and persistence wait
was `5.394198 s` (0.56%).  It also forced all 214 direct-write commit requests
into 214 separate groups (`grouped_requests=0`).

The accepted C0 follow-up therefore restores the configured dispatch-worker
count and moves quiescence to the exact LegoFS range-persistence boundary.  A
server CXL range-persist entrant first prevents new CQ/evidence publication,
waits active publishers out, then waits every published CQE/response to be
consumed.  It retains that guard through the unchanged provider call and
reopens publication on guard drop.  Completion publication remains concurrent
outside those boundaries, and the existing lifecycle group-commit aggregator
can collect requests before its physical barrier.  The admission is installed
on the `CxlDaxBackend`, so allocator, payload, sanitize and release persistence
cannot bypass it through an unclassified syscall.  It has no timeout and does
not reclaim a request or lane.  This remains a D-before-V compatibility
boundary; Task 7B must still remove foreground D amplification and implement
dependency-closed persistence cohorts before any leaderboard claim.

### 0.1 Enabled control-transport closure audit (2026-08-30)

The word *complete* in this subsection applies only to transport closure for
enabled operations. It does not claim that every final product semantic
feature, crash boundary or performance gate is complete.

| Product role | Enabled vocabulary | Construction and dispatch proof | Runtime proof | Transport status |
|---|---|---|---|---|
| `CLIENT_FS` | fixed opcodes `1..=58` in `FsOp` | the CXL configuration constructs only `ServingClient::Cxl`; `FsOp` encoding and `CxlFsDispatcher` matching are exhaustive; the CXL server constructs no tarpc filesystem listener | r33 exercised the full retained syscall/capability matrix; r96 completed all standard phases with balanced client lanes | closed over CXL |
| `AUTHORITY_INTERNAL` | `PREPARE`, `COMMIT`, `ABORT`, `READ_NAMESPACE`, `READ_INODE` | directed authority lanes are mapped from peer CXL partitions before `SERVING`; `AuthorityMesh` has no socket or fallback member; the internal dispatcher match is exhaustive | r59 exercised both directed lanes with nonzero PREPARE/COMMIT/receipt/marker evidence and zero forbidden post-ready transport | closed over CXL |
| `RECOVERY_CONTROL` | `CHECKPOINT`, `RETIRE_CLEAN_CLIENT_LANES`, `PREPARE_CLEAN_STOP`, `AUTHORIZE_CLEAN_RESTART` | bootstrap provisions only the typed lane and closes its socket before the first SQE; recovery decoding and dispatch are exhaustive | r78, r80 and r87/r88/r90/r94 exercise all four opcodes with balanced CXL sequences and zero forbidden post-ready transport | closed over CXL |

The remaining historical layout, block, staged-Blob and Blob-lifecycle methods
are not an alternative product control plane. `LEGOFS_SERVING_TRANSPORT=cxl`
requires the lifecycle/direct data profile, so those legacy branches are
unreachable in a valid candidate. If one is reached accidentally,
`ServingClient::Cxl` returns `Unsupported` before publishing an SQE and owns no
tarpc client on which it could fall back; the client transport test asserts
this fail-closed behavior.

The TCP registrar remains open so a new process can bootstrap or later rebind,
but a bootstrap frame contains only a bounded session/lane descriptor and is
closed before CXL lane use. It cannot decode an `FsOp`, authority-internal op,
or recovery op. Therefore a nonzero bootstrap connection count is not serving
TCP.

The following are deliberately **not enabled yet** and therefore are not
counted as connected semantics: transparent survival of open OFDs/sessions,
physical fenced takeover, and general live metadata migration. When each is
implemented it must add a typed `RECOVERY_CONTROL` opcode and its own fault
gate; there is no permitted TCP implementation to use in the meantime.

### 0.2 Task 3C performance rejection

The former statement that the 2C1S Task 3C vertical gate was complete is
withdrawn. The latest fresh candidate
`task3c-premapped-read-2c1s-hard-r17` completed the diagnostic hard phase, but
its end-to-end result is unacceptable:

| phase | r17 result | elapsed |
|---|---:|---:|
| `ior-hard-write` | `0.000073 GiB/s` | `319.992 s` |
| `ior-hard-read` | `0.000094 GiB/s` | `251.262 s` |

The immediately preceding 2C1S r13 candidate achieved
`0.000123/0.000124 GiB/s` write/read, so r17 regressed read bandwidth by about
24% despite reducing read-grant calls and dynamic mappings. The historical
2026-08-18 10C1S standard result achieved `0.000544/0.001548 GiB/s` for the
same named phases. The 2C1S and 10C1S numbers are not a paired A/B and must
not be used to calculate a transport speedup, but their large aggregate gap
also prohibits presenting the 2C1S result as scale progress.

The r17 counters reject the assumption that merely replacing tarpc with a CXL
SQ/CQ makes the old data algorithm fast. Across both ranks there were only 89
serving calls, but they accumulated `104.149 s` of CQ wait and the authority
accumulated `85.381 s` of dispatcher/backend work. All client control
intervals totalled `101.604 s`, only about 8.6% of the `1185.951 s` aggregate
rank wall. Meanwhile the run moved only `50,392,576` useful write-plus-read
bytes and recorded 450,414 GETS, 399,991 GETM, 427,146 PUTM and 371,116 PUTS.
These intervals overlap and do not form an additive wall-time profile, but
they prove that optimizing only the 89 serving commands cannot recover the
missing orders of magnitude.

The fixed response cell also broke an accepted I21 fast-path property. Both
ranks attempted opcode 27 once but installed zero file snapshots; they fell
back to seven batched range-grant calls and 268 direct range mappings per
rank. A CXL-only replacement must preserve the semantic property "one bounded
immutable layout lifetime per open file" without copying an unbounded snapshot
through a fixed CQ cell. Speculative range-control prefetch is not an accepted
substitute.

No 4C1S, 6C1S, 10C1S or complete-standard performance claim may be made from
this branch until a same-host, same-binary legacy/CXL paired gate identifies
the transport delta and the old snapshot/data-path invariants are restored.

The first C3.0 experiment, `task3c0-restore16k-2c1s-hard-r20`, falsified the
assumption that restoring a fixed 16 KiB semantic range is compatible with the
current immutable publication algorithm. Hard write fell to `0.000037 GiB/s`
in `405.653 s`, 49.3% below r17, while hard read reached `0.000169 GiB/s` in
`89.260 s`. The write regression is localized: 47,008-byte transfers crossing
fixed 16 KiB boundaries created 343 materialized COW ranges, 5,619,712 bytes
of server payload persistence, `99.029 s` of direct-write preparation and
`34.705 s` of payload persistence. Server direct-write commit time rose from
r17's `0.460 s` to `134.472 s`, and client timed-control share rose from 8.57%
to 32.48% of aggregate rank wall. Therefore the accepted C3.0 invariant is
the already-supported separation between an exact medium semantic transfer
range and a padded power-of-two arena allocation envelope: the IO500 47,008 B
transfer uses a 47,008 B immutable semantic range in a 64 KiB arena slot.
This preserves direct seal/publication and avoids server materialization.

The corrected C3.0 payload passed
`task3c0-exact47k-2c1s-tiny-r21` and
`task3c0-exact47k-2c1s-hard-r22`. The hard result is
`0.000078 GiB/s` write in `336.015 s` and `0.000085 GiB/s` read in
`309.482 s`. Write improved 110.8% over r20 and 6.8% over r17; read regressed
9.6% from r17 because removing speculative stride prefetch restored 299 exact
range-acquire calls per rank instead of seven speculative batches. This is an
expected unresolved I21 lifetime cost, not permission to restore stride
prediction. C3.0 nevertheless meets its structural exit gate: all 598 full
47,008 B write candidates published with zero server-materialized ranges and
zero payload-persist bytes; server commit total was `0.508 s`. Both runs pass
integrity and report zero post-ready filesystem TCP, legacy tarpc and transport
fallback plus zero dynamic mmap calls. Performance remains unacceptable and
must proceed through C3.1 attribution before C3.2 snapshot work.

### 0.3 Retained product RPC surface gate

The single-authority product surface was advanced early by explicit user
direction; this does not claim Task 3C performance completion or any
cross-authority transaction/recovery completion. FsOp codec version 3 adds
fixed-width CXL SQ/CQ operations for:

- `readlink`, `chmod`, `chown`, `utimens`, `link`, `symlink`, `lock_acquire`
  and `lock_probe`;
- direct-arena slot commit and direct-read validation; and
- bounded lifecycle `reserve`, `prepare`, `direct_grant`, `store_direct`,
  `finish_direct_write`, `persist`, `commit` and `publish` controls.

The corresponding client methods, authority dispatcher and fixed-cell codec
round trips are connected. `LEGOFS_SERVING_TRANSPORT=cxl` now rejects any
configuration that is not the lifecycle path with required direct write/read
and an explicit CXL region/device. Therefore the remaining `legacy_only`
methods are not an implicit product fallback: they are the retired legacy
layout/block API, staged-I/O API and Blob payload alternatives. The product
CXL configuration makes those paths unreachable; direct mapping failure is
fail-closed.

Remote Rust gates passed with 228 `legofs-common` tests, 48 active
`legofs-client` tests, the `legofs-bench` tests and four CXL dispatcher/authority
tests. The exact payload then passed
`task-rpc-cover-2c1s-tiny-r28` on two client QEMU guests, one server QEMU guest,
a shared 64 GiB CXL Type-3 region and BI-enabled CXLMemSim. Two independent
guest syscall probes reported:

```text
LEGOFS_SYSCALL_MATRIX_CXL_PASS endpoint=3 calls=18 opcodes=36,37,38,39,40,41,42,43 forbidden=0
LEGOFS_SYSCALL_MATRIX_CXL_PASS endpoint=4 calls=18 opcodes=36,37,38,39,40,41,42,43 forbidden=0
```

The IO500 ranks completed 140 and 75 CXL SQEs with balanced SQ/CQ sequences.
Both report zero post-ready filesystem TCP, legacy tarpc, Blob TCP, unsupported
serving calls and transport fallbacks; both report
`direct_read_dynamic_mmap_calls=0` and zero lifecycle Blob read/write RPCs.
Post-run inspection reports zero legacy block, staged and Blob data operations.
The tiny result is the expected semantic smoke (`[INVALID]`) but passes its
integrity verifier contract and runner status is `passed`. Its score and phase
rates are diagnostic only, not performance acceptance.

The same payload family then passed current multi-authority routing at
`task-rpc-cover-2c2s-tiny-r30`. Each real IO500 rank established one CXL lane
to each of two authorities; the four lane/authority pairs completed
`100/96/54/40` SQEs respectively with balanced completions and every forbidden
post-ready counter at zero. Both authorities report zero legacy block, staged
or Blob data operations. The syscall probes each completed 21 CXL calls and
opcodes 36--43 with `forbidden=0`. Their hardlink name is deliberately chosen
on the source inode's authority, so this proves only the accepted locality fast
path. The failed predecessor r29 returned `EXDEV` when the probe accidentally
selected a different authority; it is retained as evidence that cross-authority
hardlink remains red until the real PREPARE/COMMIT planner and participant
receipt path are connected over `AUTHORITY_INTERNAL` CXL lanes.

The earlier syscall probe covered only the eight newly added namespace,
attribute and lock opcodes.  It is therefore an incremental gate, not evidence
that the whole intercepted syscall surface is connected.  The next Task 4
increment must exercise every supported syscall family through the real
intercept-compatible `LegofsClient::syscall` entry, exercise every explicit
rejection without a forbidden kernel forward, and require nonzero CXL opcode
evidence for every row that performs authority work.  Local `dup`/offset/OFD
bookkeeping is expected to have no CXL opcode; that is not a transport gap.

That expanded single-authority gate now passes at
`task4-full-syscall-2c1s-tiny-r33` with payload
`ce90d9b8662acadbf3299c081af481a9c363afac14590113b25cc5e17063fe99`.
Both QEMU client guests completed the pre-IO500 matrix with 49 CXL serving
calls, 49 handled LegoFS syscalls, 10 explicit capability rejections and zero
forbidden LegoFS kernel forwards.  The matrix covers ordinary and positioned
read/write, vectored I/O, seek, FD and path stat, `statx`, access, truncate,
fsync/fdatasync/syncfs/sync, statfs, dup/dup3 OFD sharing, locks, attributes,
same-authority rename/hardlink, symlink/readlink and directory enumeration.
Unsupported ioctl, fallocate, fadvise, readahead, sendfile, splice, tee,
copy-file-range, application mmap and mknodat paths return their declared
errno without a CXL call, TCP fallback or synthetic-fd kernel escape.  The
same payload then completed IO500 tiny (`mpiexec rc=0`, expected-invalid
verifier integrity pass), all rank lanes balanced, and every post-ready TCP,
tarpc, Blob, unsupported-serving-call and transport-fallback counter remained
zero.  During this gate the RISC-V `fstat` entry was found incorrectly hidden
behind an x86-only condition and was connected to the existing CXL metadata
path.

The expanded matrix was also exercised with two authorities in
`task4-full-syscall-2c2s-tiny-r34`: MPI and the integrity verifier completed,
the four client/authority lanes consumed `100/96/54/40` requests, and all
post-ready TCP/tarpc/Blob/fallback counters were zero.  The bundle itself is
retained as failed evidence because the runner read the live coherence JSONL
while CXLMemSim was between a record body and its newline.  The collector now
parses one immutable byte snapshot and discards only its incomplete final
record; malformed completed records remain fatal.  That fix passed its unit
test and the subsequent QEMU+CXL BI run
`task4-role-abi-2c1s-tiny-r35` completed with runner status `passed`.

The serving bootstrap ABI is now version 2 and every lane declares exactly one
fixed-width role: `CLIENT_FS`, `AUTHORITY_INTERNAL`, or `RECOVERY_CONTROL`.
The role is echoed by bootstrap, included in client evidence and, in serving
format generation 2, stored in the CXL lane descriptor itself.  Opening the
same lane with a different role fails generation validation.  The current
filesystem dispatcher accepts only `CLIENT_FS`; it must not accept an
authority or recovery role merely to make a role test green.  Dedicated
internal/control dispatchers are added only with their first real semantic
operation.  Therefore this closes role confusion for the enabled syscall
surface but does **not** claim that the still-absent cross-authority planner or
recovery controller has been implemented.

The descriptor-bound role increment passed its fresh hardware-path gate at
`task4-role-descriptor-2c1s-tiny-r36`.  Both pre-IO500 syscall probes again
reported `calls=49 handled=49 rejected=10 forbidden=0`; the two IO500 lanes
reported `lane_role=client_fs`, format generation 2, balanced SQ/CQ evidence,
and zero post-ready TCP/tarpc/Blob/fallback counters.  MPI returned zero, the
expected-invalid tiny integrity verifier passed, the runner status is
`passed`, and CXLMemSim reported no timeout or protocol/delivery failure.  Its
diagnostic aggregate is `0.000074 GiB/s`, `0.005618 kIOPS`; these tiny values
are a path gate, not a performance acceptance result.

The same payload
`83dd45d3f90a7bbd56b2fde089ac383e10ff8dc25230d46f5cf105605a0d6ca1`
then passed the current multi-authority gate at
`task4-role-descriptor-2c2s-tiny-r37`.  The four IO500 client/authority lanes
completed `103/100/57/42` SQEs and matching CQEs; every lane reports
`lane_role=client_fs`, format generation 2, and zero post-ready filesystem TCP,
tarpc, Blob, unsupported-call and fallback counters.  Both syscall probes
reported `handled=49 rejected=10 forbidden=0` and 64 aggregate CXL calls across
the two authorities.  MPI and the expected-invalid integrity verifier passed;
CXLMemSim reported zero timeouts and protocol/delivery failures.  Diagnostic
tiny aggregate: `0.000093 GiB/s`, `0.006331 kIOPS`; again this is not a
performance acceptance result and does not exercise a cross-authority
transaction.

### 0.4 First real cross-authority syscall wiring gate

Serving format/`FsOp` codec generation 5 connects the minimum real
cross-authority path.  The client sends one rename or link request to a
coordinator; the coordinator exchanges PREPARE/COMMIT and namespace operations
over directed `AUTHORITY_INTERNAL` CXL lanes.  Namespace aliases carry inode
home identity, and authority-local inode lookup excludes remote aliases whose
numeric inode happens to collide with a local inode.

The exact payload passed the unchanged-path gate
`task4-single-authority-wiring-2c1s-tiny-r45` and, after removing four orphaned
old QEMU test topologies, the clean multi-authority gate
`task4-cross-authority-wiring-2c2s-tiny-r47`.  In r47 both directions completed
create/write/close, cross-authority rename, cross-authority hardlink,
open/read-content validation and unlink:

```text
LEGOFS_CROSS_AUTHORITY_SYSCALL_PASS endpoint=3 source=0 destination=1
LEGOFS_CROSS_AUTHORITY_SYSCALL_PASS endpoint=4 source=1 destination=0
```

Post-run inspection is now a hard gate rather than an observational log.  r47
reports 14 submitted and 14 completed authority-internal CXL requests, eight
durable participant prepare receipts, eight committed transactions, 16 marker
publications, durable-prefix sum 16 and zero aborts.  Every client lane reports
zero post-ready filesystem TCP, tarpc, Blob and fallback traffic.  CXLMemSim
reports zero timeout, protocol, delivery and active-binding failures.

All 13 IO500 tiny phases completed with MPI rc=0:

| phase | result | elapsed |
|---|---:|---:|
| `ior-easy-write` | `0.000058 GiB/s` | `34.147 s` |
| `mdtest-easy-write` | `0.006952 kIOPS` | `3.392 s` |
| `ior-hard-write` | `0.000028 GiB/s` | `3.791 s` |
| `mdtest-hard-write` | `0.001209 kIOPS` | `3.845 s` |
| `find` | `0.005394 kIOPS` | `2.531 s` |
| `ior-easy-read` | `0.000164 GiB/s` | `12.352 s` |
| `mdtest-easy-stat` | `0.015636 kIOPS` | `1.951 s` |
| `ior-hard-read` | `0.000101 GiB/s` | `1.262 s` |
| `mdtest-hard-stat` | `0.014566 kIOPS` | `1.598 s` |
| `mdtest-easy-delete` | `0.005271 kIOPS` | `4.129 s` |
| `mdtest-hard-read` | `0.004239 kIOPS` | `1.850 s` |
| `mdtest-hard-delete` | `0.004542 kIOPS` | `2.923 s` |
| `ior-rnd4K-easy-read` | `0.000056 GiB/s` | `2.015 s` |

This is only a wiring/semantic-smoke gate.  Its one-second stonewall is
expected-invalid; therefore neither the verifier's expected-invalid integrity
pass nor the tiny aggregate is an official correctness or performance result.
Destination replacement, `RENAME_EXCHANGE`, all crash boundaries, concurrent
lookup and complete nlink/reclamation semantics remain red gates below.

The current exact-artifact clean rerun is
`task4-exact-clean-puts-2c2s-tiny-r59`.  It supersedes r47 and r58 as the Task
4D wiring gate
and closes two defects exposed by the staged test sequence:

1. namespace reconciliation had treated absence from one name shard as final
   inode deletion, so a cross-authority rename could retire the data-bearing
   inode home; data-bearing homes now survive local name absence until an
   explicit final-unlink transition; and
2. after a legal concurrent `E -> S` snoop downgrade, CXLMemSim could return a
   clean `PUTS` completion at request epoch plus two.  The response validator
   incorrectly required exactly plus one and killed an authority after IO500.
   The clean-`PUTS` rule now accepts a later authoritative epoch, while dirty
   `PUTM`, owner-only operations and late releases that lost ownership remain
   fail-closed.  Protocol and deterministic `E@1 -> S@2 -> I@3` server tests
   cover the distinction.

r59 ran two client and two server RISC-V QEMU guests against one shared 64 GiB
CXL Type-3 region with HDM-DB and BI enabled.  Both cross-authority directions,
both full syscall matrices and post-run inspection passed.  Its four
rank/authority lanes completed `685/630/650/563` SQEs with exactly matching
CQEs.  Every lane reports zero post-ready filesystem TCP, legacy tarpc, Blob
TCP bytes, unsupported serving calls and transport fallback; both ranks report
`direct_read_dynamic_mmap_calls=0`.  Each authority reports four durable
participant receipts, four commits, eight marker publications and seven
completed authority-internal requests.  CXLMemSim reports zero timeout,
protocol, delivery and server-copy failure, with no active binding left at
shutdown.  `find` is a nonzero real sample.  The runner verified the exact
CXLMemSim artifact recorded by the build manifest: size `1452016` and SHA-256
`8db9b423005140af84aacdc69fc37e82569d031c7e373e73f056febbd5aaf516`.
The preceding r58 execution used that same fixed binary and passed functionally,
but its copied build manifest still named the old hash; it is retained only as
diagnostic evidence and is not an accepted exact-artifact gate.

All 13 r59 IO500 tiny phases completed with MPI rc=0 and post-run inspect rc=0:

| phase | result | elapsed |
|---|---:|---:|
| `ior-easy-write` | `0.000074 GiB/s` | `26.243 s` |
| `mdtest-easy-write` | `0.004883 kIOPS` | `27.081 s` |
| `ior-hard-write` | `0.000045 GiB/s` | `4.534 s` |
| `mdtest-hard-write` | `0.002456 kIOPS` | `85.264 s` |
| `find` | `0.081130 kIOPS` | `2.712 s` |
| `ior-easy-read` | `0.000282 GiB/s` | `7.417 s` |
| `mdtest-easy-stat` | `0.015295 kIOPS` | `7.860 s` |
| `ior-hard-read` | `0.000121 GiB/s` | `1.813 s` |
| `mdtest-hard-stat` | `0.015092 kIOPS` | `15.043 s` |
| `mdtest-easy-delete` | `0.006891 kIOPS` | `4.031 s` |
| `mdtest-hard-read` | `0.004023 kIOPS` | `52.606 s` |
| `mdtest-hard-delete` | `0.004615 kIOPS` | `46.772 s` |
| `ior-rnd4K-easy-read` | `0.000039 GiB/s` | `2.620 s` |

The expected-invalid tiny aggregate is not an official score.  The timing
evidence also makes the next performance target explicit: client timed control
intervals are 32.16% (`222.500 s`) of `691.850 s` aggregate rank wall, while CQ
wait alone accumulated `352.394 s` across the two ranks.  Persistence wait
accumulated only `8.094 s`.  These are overlapping elapsed intervals, not
additive CPU-time shares, but they rule out persistence as the dominant current
bottleneck and require attribution of authority queue/backend and direct-read
lease traffic before another data-structure optimization.

### 0.5 Mandatory staged recovery order

Do not implement later-stage mechanisms while an earlier gate is red. The
recovery sequence is fixed:

1. **C3.0 — restore the accepted data algorithm.** Preserve exact medium
   transfer geometry as the semantic immutable range and round only the
   physical arena envelope to a valid power-of-two size; specifically,
   47,008 B maps to a 47,008 B semantic range in a 64 KiB arena slot. Remove
   the rejected request-stride control prefetch. Keep the CXL serving
   transport and its fixed-cell correctness splits unchanged. Run remote Rust
   tests, then a fresh 2C1S tiny and 2C1S hard-smoke. The exit evidence must
   show zero server-materialized payload ranges for full sequential transfer
   candidates. Stop at the first failure.
2. **C3.1 — paired transport attribution.** Only after C3.0 is correct, run
   same-host, same-source, same-payload 2C1S legacy/CXL hard-smoke pairs. Report
   phase GiB/s, elapsed time, per-client normalization, every timing bucket and
   percentages against aggregate rank wall. Do not optimize an interval that
   is not the largest measured controllable component.
3. **C3.2 — restore one file snapshot lifetime.** Only after C3.1 identifies
   the loss of the I21 snapshot as the next material controllable cost, add the
   smallest preassigned CXL bulk-window response needed to return the existing
   bounded immutable snapshot. No general allocator, continuation framework,
   TCP fallback or QEMU/CXLMemSim change is permitted in this stage. Repeat
   2C1S tiny and paired 2C1S hard-smoke.
4. **C3.3 — scale the proven candidate.** Only if C3.2 is correct and meets the
   paired performance rule, run 4C1S, 6C1S and 10C1S hard-smoke in order. A
   lower topology cannot complete this stage.
5. **C3.4 — continue the syscall/phase matrix.** Resume Task 3D rnd4k, then
   Task 3E SCC/full syscall coverage. Each row still requires its own fresh
   2C1S tiny before its relevant phase and scale gate.

No stage may be declared complete from a unit test, a balanced lane count, a
zero-TCP counter or a lower-topology result alone. Each stage requires the
listed IO500 result from the exact payload that contains its code.

- Task 1 is complete. `scripts/rebuild_legofs_io500_payload.sh` rebuilds only
  LegoFS guest payload artifacts and preserves platform hashes. Source sync now
  uses `scripts/sync_legofs_to_vlm_server.sh`, which excludes machine-local
  `out/`, `target/` and build directories so generated absolute-prefix
  cross-toolchain wrappers cannot be copied between hosts.
- Task 2 is complete at
  `target/results/legofs-io500/task2-cxl-serving-2c1s-tiny-r8`. Both real
  `LD_PRELOAD` ranks completed IO500. Rank 0 closed
  `SQ produced/consumed = CQ produced/consumed = 141`; rank 1 closed all four
  at 74. Per-opcode totals match, opcode 35 owner release is one per rank, and
  post-`CXL_READY` filesystem TCP, legacy tarpc, Blob TCP, unsupported serving
  call and transport fallback counters are zero. Final lifecycle pending,
  arena, mapped and quarantined counts are zero; provider timeout, protocol,
  delivery and server-copy failures are zero.
- Task 3A is complete for path/scale, using the same payload digest
  `52b268967774cfd32900d168c38be57af95df8f3f7b185c795510789ebadb7b7`:
  `task3a-relevant-2c1s-easy-r1` and `task3a-scale-4c1s-easy-r1` both pass the
  expected-invalid diagnostic verifier and strict CXL path gate.
- The easy-smoke configuration is stonewall-bounded, not fixed-work on this
  functional platform: observed first-use provisioning exceeded 30 seconds,
  so only 1 MiB per rank completed in the recorded 2C1S and 4C1S runs. These
  results prove the easy path and lane scale, not 64 MiB throughput.
- Task 3B is complete for path and scale with payload digest
  `52b268967774cfd32900d168c38be57af95df8f3f7b185c795510789ebadb7b7`.
  `task3b-relevant-2c1s-metadata-r1`,
  `task3b-scale-4c1s-metadata-r1` and
  `task3b-scale-6c1s-metadata-r1` pass the expected-invalid diagnostic
  verifier, balance every active CXL lane and report zero post-ready TCP,
  tarpc, Blob or fallback operations. Easy-create scales from 0.006630 to
  0.010742 to 0.013916 kIOPS; the sublinear 2/4/6-client curve is retained as
  evidence of an authority/backend bottleneck, not presented as success.
- Task 5 is complete with payload digest
  `2985d5b0293545b66ee858079b81d572e25b7f4ea0b49592ea9455e26f1b1d56`.
  `task5-evidence-2c1s-tiny-r1` and
  `task5-evidence-2c1s-metadata-r1` pass the strict v4 evidence verifier.
  The metadata run completed 1,035 CXL operations with balanced SQ/CQ totals
  and zero post-ready serving fallbacks. Across the two ranks it measured
  193.037 s of CQ wait, 71.827 s in authority dispatcher/backend work,
  7.658 s of authority queueing, 19.075 s of SQ publication and only 1.984 s
  in 334 actual metadata-WAL persistence barriers. Intervals can overlap and
  are not summed into a wall-time percentage. Two one-time 4 KiB write-arena
  refills consumed 62.554 s of client wait, while 200 metadata lookups consumed
  30.689 s. These are the next internal paths to split; metadata-WAL fsync is
  ruled out as the primary bottleneck for this run.
- The earlier 2C1S Task 3C path gate used payload digest
  `2fec9c1cd34a791395378a2c12e9525115c25793a252eec038a88ed9dfe8c8e5`:
  `task3c-windowed-read-2c1s-tiny-r1` and
  `task3c-windowed-read-2c1s-hard-r1` pass the strict path checks and the
  expected-invalid verifier. The hard stage reports 0.000033 GiB/s write in
  373.464 s and 0.000128 GiB/s read in 96.677 s over 13,256,256 useful bytes
  in each direction. Both ranks use CXL direct mappings, opcode 26 batched
  read grants and opcode 29 batched releases; Blob/TCP/tarpc/fallback counters
  are zero, all lanes balance, and active read leases, pending arena slots,
  pending operations and quarantine all finish at zero. This remains useful
  correctness/path evidence only; section 0.1 supersedes its former
  performance-completion status.
- Task 3C exposed and fixed three fixed-cell bugs without enlarging the ring:
  direct-write commits are split by their actual encoded request length; file
  snapshots are bounded to 64 entries and large files take the existing
  per-read CXL grant path; grant/release vectors and read mapping work are
  windowed to 64 entries. A failed intermediate result with exactly 4,096
  active read leases is retained as the evidence that release-vector capacity,
  rather than timeout or persistence health, caused the former close failure.
- Device-DAX mmap geometry and persistence granularity are now separate.
  `LEGOFS_CXL_MAP_ALIGNMENT=2 MiB` remains the mapping envelope required by the
  platform, while production `msync` requests use the system page size. In the
  paired tiny result this reduced lifecycle payload persistence from 6.220 s
  to 0.074 s and improved tiny hard-write from 0.000005 to 0.000024 GiB/s.
- The former next Task 3C optimization was measurement-driven. In that hard
  result, direct-write preparation is 98.880 s of 130.809 s commit time,
  payload persistence is 31.375 s, arena refill is 50.277 s, and metadata WAL
  persistence is only 0.063 s. The preparation path materialized 1,797,536
  COW bytes plus 1,048,576 merged-delta bytes for a 4,603,904-byte persistence
  set. Eliminate avoidable CXL-side COW/materialization for the observed stable
  write unit before scaling Task 3C to 4C1S, 6C1S and 10C1S; do not optimize
  metadata WAL or change QEMU/CXLMemSim semantics. Section 0.1 now blocks that
  local optimization sequence: the accepted 2026-08-18 syscall/data
  invariants and a valid paired transport delta must be restored first.

## 1. Fixed execution rules

- Start from LegoFS `0dd8149fc2c8fd9810eae41048d89489ac1f9945`, the
  source used by the known-correct 2026-08-18 run.
- Edit only the local workspace. It remains the source of truth and only backup.
- Sync changed files to the remote workspace without `--delete` or reverse sync.
- Build and test only in
  `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`.
- Do not build or run QEMU locally.
- Do not stage or commit; the user controls all commits.
- Keep the legacy TCP mode available only for historical paired A/B runs. The
  `cxl` candidate is explicit and fail-closed; there is no `auto` fallback.
- Every integration increment begins at the real `LD_PRELOAD` syscall entry.
- A microbenchmark may diagnose a gate, but it cannot satisfy an IO500 gate.

### Mandatory per-task IO500 rule

Every top-level implementation task in this plan ends with a fresh remote
`2C1S` `tiny` run. A task is not complete merely because it compiles, passes
unit tests, exchanges a synthetic frame or leaves IO500 working through an old
path. The task's tiny result must prove that the changed artifact and the
changed runtime path were both exercised.

Each result bundle records and the verifier checks:

1. source, payload and build-manifest identities for the exact candidate;
2. `LEGOFS_SERVING_TRANSPORT` and the negotiated ABI/layout generation;
3. a nonzero counter or an explicit state transition unique to the task;
4. balanced SQ/CQ counts for every active process and lane;
5. zero filesystem TCP, legacy tarpc, Blob TCP, transport fallback and host
   filesystem fallback after `CXL_READY`;
6. every requested tiny phase completed without a fatal syscall or timeout;
7. phase bandwidth in GiB/s, metadata rate in kIOPS and elapsed seconds.

The current one-second `tiny` configuration is a functional/path gate and may
be `[INVALID]` as an official score by construction. That expected score status
does not waive the runner/verifier, phase-completion or path-evidence checks.
Conversely, tiny is too noisy to prove a performance improvement. A change
whose purpose or path is not exercised by tiny must run both `2C1S tiny` and
the smallest relevant IO500 phase/topology. Performance claims require the
paired-run rule in Task 7.

Do not split a horizontal helper into a separately completable task when no
real IO500 syscall can reach it yet. Such helpers remain internal steps of the
nearest complete syscall-to-backend vertical slice.

## 2. Reuse and rejection audit

The saved pre-rollback work contains useful primitives but must not be restored
as a stack.

Adapt only these ideas:

- explicit little-endian encode/decode from
  `legofs-common/src/mutation_transport/abi.rs`;
- checked layout arithmetic and page-writer separation from
  `legofs-common/src/mutation_transport/lane_layout.rs`;
- the basic SPSC `submit`, `poll_request`, `complete` and `poll_completion`
  head/tail rules from `legofs-common/src/mutation_transport/lane.rs`.

Do not restore:

- `legofs-common/src/control_transport.rs`: it presents CXL as a tarpc byte
  stream, which is the rejected transport-emulation approach;
- response snapshot, snapshot admission, continuation, output-window and
  HostAgent activation machinery before a measured IO500 operation requires
  it;
- the in-memory v2 authority adapter as a candidate backend;
- any timeout-based lane recycling or private simulator fencing behavior.

The new implementation is smaller and is named `serving_transport`, because it
carries reads and control operations as well as mutations.

## 3. Task 0 — Preserve and classify the running rollback result

### Files

- No source changes.
- Result bundle:
  `target/results/legofs-io500/standard-10c1s-r10-rollback-vlm-20260829-v3`

### Work

1. Let the existing full 10C1S process terminate naturally unless it crashes or
   the host is at risk.
2. Preserve every completed phase, elapsed time, verifier result, path summary,
   QEMU/CXLMemSim counters and host-process sample.
3. Label it a rollback diagnostic on `vlm-server`, not a paired baseline against
   the historical `giga2` result.
4. Record the observed `msync -> dax_fsync -> arch_wb_cache_pmem` RCU stalls.
5. Do not optimize code from this run before the CXL serving vertical slice.

### Required remote IO500 gate

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport legacy \
  --result-label task0-rollback-legacy-2c1s-tiny-r1
```

### Exit gate

- The result bundle is complete or explicitly records the first fatal/timeout.
- No number from different physical hosts is presented as a controlled A/B
  transport comparison.
- Run the known-correct rollback payload as a fresh `2C1S tiny` legacy
  diagnostic on `vlm-server`; preserve its result bundle as the pre-change
  liveness reference and report all phase GiB/s, kIOPS and elapsed values.
- The manifest proves this diagnostic used the rollback payload, and legacy
  RPC counters are nonzero as expected for this baseline rather than being
  mislabeled as a CXL candidate.

## 4. Task 1 — Add a payload-only iteration loop

This is an engineering prerequisite. Transport work must not rebuild QEMU,
Linux, U-Boot, OpenSBI, LLVM, MPICH, IO500 or CXLMemSim after every Rust edit.

### Files

- Create `scripts/rebuild_legofs_io500_payload.sh`.
- Modify `run-legofs-io500.sh`.
- Modify `scripts/build_legofs_io500.sh` only to share artifact validation and
  manifest helpers; do not duplicate platform construction.
- Modify `tests/test_legofs_io500_runtime.py`.

### Tests first

Add tests that require the payload-only path to:

1. refuse to run if any prerequisite platform/toolchain artifact is absent;
2. never invoke `scripts/build_legofs_type3.sh`;
3. rebuild the RISC-V LegoFS server, bench utility and preload library;
4. reuse the pinned IO500, MPI, musl, libunwind and syscall-intercept artifacts;
5. create a new payload image through an explicit temporary directory/image and
   atomic rename;
6. update the payload and LegoFS entries in `build-manifest.json` without
   changing the hashes of QEMU, Linux, U-Boot, OpenSBI or CXLMemSim;
7. preserve the existing ISA, dynamic-dependency and syscall-intercept ABI
   checks.

### Implementation

`rebuild_legofs_io500_payload.sh` accepts `--jobs N`, validates the existing
toolchain and dependency roots, cross-builds only the workspace binaries, builds
a fresh payload tree under `mktemp -d`, creates a temporary ext2 image and then
renames it over `target/build/riscv-io500/images/io500-payload.ext2`.

Add `--payload-only` to `run-legofs-io500.sh`; it invokes the new script before
the requested run. `--run-only`, `--build-only` and `--payload-only` remain
mutually unambiguous.

### Remote verification

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
python3 -m unittest tests.test_legofs_io500_runtime
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport legacy \
  --result-label payload-only-2c1s-tiny-r1
```

Capture platform hashes before and after and require them to be identical.

### Exit gate

- A LegoFS-only edit reaches a new guest payload without a platform rebuild.
- The build manifest identifies the new payload and unchanged platform.
- The `2C1S tiny` result identifies that new payload digest as the payload
  actually booted by both clients and the server, completes all requested
  phases, and reports absolute GiB/s, kIOPS and elapsed values.
- This prerequisite run may still use the explicitly selected legacy serving
  transport, but its legacy counters must be nonzero and declared; it cannot be
  reused as evidence for any later CXL task.

## 5. Task 2 — Build the first complete CXL syscall vertical slice

This replaces the former horizontal ABI, bootstrap, dispatcher, endpoint and
preload tasks. Those pieces are internal implementation steps, not independent
milestones: none may be marked complete until a real two-client IO500 process
uses the whole path and the result proves it.

### Files

- Create `legofs-common/src/serving_transport/{mod,abi,layout,lane,bootstrap}.rs`.
- Create `legofs-common/src/fs_ops.rs`.
- Extend `legofs-common/src/fabric_mapping.rs` with checked aligned atomic
  access and modify `legofs-common/src/lib.rs`.
- Create `legofs-server/src/{bootstrap,dispatcher,cxl_serving}.rs`.
- Create `legofs-client/src/{bootstrap,cxl_serving,serving_endpoint}.rs`.
- Modify `legofs-server/src/{lib,main,rpc}.rs` and
  `legofs-client/src/lib.rs` only as needed for the connected slice.
- Modify `legofs-intercept/src/lib.rs` and the required Cargo manifests.
- Create `legofs-server/tests/cxl_dispatch_equivalence.rs`.
- Create `guest/legofs_cxl_serving_smoke.c`.
- Modify `guest/legofs_io500_{init,rank}.sh`,
  `scripts/legofs_io500.py`, `tests/test_legofs_io500_runtime.py` and the
  payload builder/manifest plumbing.

### Internal step A — Minimal ABI, lane and region layout

Implement fixed-width little-endian 64-byte SQE/CQE entries, depth-64 SPSC
SQ/CQ, 8 KiB request cells and 64 KiB response cells. Use
`slot = absolute_sequence & (depth - 1)` and place producer/consumer indices in
disjoint writer ranges. CQ credit is checked before SQ consumption; request
cells remain immutable until the matching CQ is consumed. Timeout never
recycles a slot or lane.

Use `bincode 1.3.3` only for operation bodies with fixed-integer,
little-endian and reject-trailing-bytes options. Bind the codec and operation
version into the layout digest. Add only naturally aligned, range-checked
`load_u64`, `store_u64` and compare-exchange helpers to
`FabricRegionMapping`; the transient ring has no persistence operation.

Reserve, in every authority partition, a serving prefix before the lifecycle
data pool:

```text
authority partition
  [ serving shared-region area ][ lifecycle data pool ]
```

Compute the prefix from negotiated geometry, maximum clients and effective DAX
mapping granularity. The 10-client default is expected to round to about
64 MiB, but 64 MiB is not a universal constant. Export exact serving offset,
size, maximum clients and region identity, advance the lifecycle pool offset
and reduce its size by the same amount. Legacy and CXL A/B modes use identical
geometry.

### Internal step B — Bootstrap and serving endpoint

Use one length-bounded TCP registration exchange that binds endpoint/process
identity, region identity, ABI/layout digest and requested authority. It cannot
encode an `FsOp`, path, FileId or Blob. After the response:

1. client and server map only their permitted ranges;
2. they exchange `CLIENT_READY` and `SERVER_READY` through CXL cells;
3. both validate session, lane, serving and layout generations;
4. the client closes the bootstrap socket;
5. only then does the endpoint become `CXL_READY`.

`ServingEndpoint` is explicit:

```text
Legacy(LegofsServiceClient)   # historical paired runs only
Cxl(CxlServingClient)        # candidate; contains no fallback object
```

In CXL mode the server constructs one `LegofsServer`, runs only the bootstrap
registrar on TCP, and polls active CXL lanes with a fixed small number of
progress workers. The first slice permits one accepted in-flight request per
lane. It stable-copies before dispatch, does not let one slow lane block others,
and publishes exactly one matching completion. Clean close drains; uncertain
death quarantines rather than reuses the lane.

The client uses one process-scoped `Arc<LegofsClient>`, one initial lane and one
progress worker. Recursion flags remain thread-local. Submission is serialized
to retain a logical SPSC producer. A fork child marks the inherited endpoint
stale and lazily rebinds on its first LegoFS syscall. Any CXL initialization or
generation failure follows the strict unknown/EIO path; it never disables
interception, forwards to the kernel or creates a legacy client.

### Internal step C — Dispatcher and the tiny operation set

Decode every request into an owned `FsOp` before dispatch and encode its owned
response into the assigned response cell. Unknown opcodes and malformed or
oversized bodies fail before execution. For the first slice,
`FsOpsDispatcher` may call the existing in-process `LegofsService` method
directly without a socket. This reuses semantics, not the tarpc transport.
Extract an inherent `LegofsServer` helper only when both adapters need it.

Begin with the real syscall smoke:

```text
mkdir -> open(O_CREAT|O_RDWR) -> write(3901) -> fsync -> pread -> fstat
      -> rename -> getdents64 -> close -> unlink -> rmdir
```

Then add only the exact metadata, lifecycle/direct-data, directory, statfs,
truncate, rename and unlink operations reached by `2C1S tiny`. Do not declare
the slice complete after the smoke or exchange a `PING` while IO500 continues
over TCP. Every filesystem operation reached by tiny must dispatch over the CXL
endpoint or fail closed.

### Tests first

Unit and integration tests cover:

- golden ABI encodings, malformed input, checked arithmetic and region bounds;
- queue empty/full/wraparound, CQ-before-execute and generation rejection;
- release/acquire publication through two mappings of the same file;
- serving-prefix/data-pool non-overlap and role-specific page protection;
- wrong region/layout/generation, duplicate identity and stale descriptor;
- bootstrap socket closure without changing CXL lane state;
- equal result, errno, namespace state, lifecycle audit and persistence failure
  for each added `FsOp` through the old direct handler and CXL dispatcher;
- two independent processes and ten disjoint endpoint lanes;
- slow-lane isolation, CQ-full behavior and timeout without recycling;
- one process client across threads, recursive syscall exclusion and fork lazy
  rebind;
- CXL initialization failure with zero kernel or TCP serving fallback.

These tests aid diagnosis but do not complete the task.

### Required remote IO500 gate

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv/components/legofs
cargo test -p legofs-common serving_transport -- --nocapture
cargo test -p legofs-server --test cxl_dispatch_equivalence -- --nocapture

cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
./run-legofs-io500.sh --run-only --stage cxl-serving-smoke \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task2-cxl-smoke-2c1s-r1
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task2-cxl-tiny-2c1s-r1
```

The runner option may be implemented under a different name, but the result
manifest must contain the explicit transport selection; environment-only
implicit selection is insufficient evidence.

### Exit gate

- Both clients boot the new payload and complete the real smoke correctly.
- The `2C1S tiny` run reaches every requested phase through real
  `LD_PRELOAD` syscalls and has nonzero CXL dispatch counters for its exercised
  opcodes.
- Each client has one distinct session/lane and balanced nonzero SQ/CQ totals.
- The bootstrap connection is closed before the first filesystem request;
  post-ready filesystem TCP, legacy tarpc, Blob TCP, fallback and forbidden
  syscall-forward counters are all zero.
- The result records disjoint serving/data-pool ranges and the negotiated
  ABI/layout generation.
- No tarpc byte-stream shim, timeout recycler, response snapshot or HostAgent
  activation machinery enters the candidate transport.

Do not begin another serving feature until this complete vertical gate passes.

## 6. Task 3 — Expand by IO500 vertical phase increments

Each row below is an independently gated implementation increment. Add only the
`FsOp` variants and endpoint wrappers first reached by that IO500 stage, run
their equivalence tests, rebuild one payload, and perform the gates in order.
No code or payload change is allowed between a row's tiny preflight and its
relevant-stage run.

| Increment | Mandatory preflight | Smallest relevant gate | Scale only after both pass |
|---|---|---|---|
| A | `2C1S tiny` | `2C1S easy-smoke` | `4C1S easy-smoke` |
| B | `2C1S tiny` | `2C1S metadata-smoke` | `4C1S`, then `6C1S metadata-smoke` |
| C | `2C1S tiny` | `2C1S hard-smoke` | `4C1S`, `6C1S`, then `10C1S hard-smoke` |
| D | `2C1S tiny` | `2C1S rnd4k` | `6C1S`, then `10C1S rnd4k` |
| E | `2C1S tiny` | `2C1S scc` | `10C1S scc`, verifier-clean |

A `1C1S` run may shorten diagnosis, but it cannot complete an increment. The
minimum acceptance topology is always two clients and one server.

### Required remote IO500 gate for every row

Using increment B as the template:

```bash
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task3b-preflight-2c1s-tiny-r1
./run-legofs-io500.sh --run-only --stage metadata-smoke \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task3b-relevant-2c1s-metadata-r1
```

The relevant-stage result must show a nonzero delta for every newly added
opcode/path counter. A successful tiny run cannot cover for a relevant stage
that still used an old route or never reached the changed operation.

### Exit gate for every row

- Both result bundles identify the same new payload and source digest.
- All active ranks use distinct CXL sessions/lanes and real `LD_PRELOAD`
  syscall entry.
- Newly added opcode counters are nonzero in the relevant stage.
- Submitted, consumed, published and completed totals balance per lane.
- Legacy RPC, filesystem TCP, Blob TCP, fallback and forbidden-forward counters
  are zero after `CXL_READY`.
- Both runs report every phase's GiB/s, kIOPS and elapsed time; smoke invalidity
  is classified as expected and never presented as an official score.
- No QEMU, CXLMemSim or kernel change is introduced to make a filesystem gate
  pass.

If a stage reaches an unsupported operation, add that exact operation and its
equivalence test, rebuild, rerun the mandatory `2C1S tiny`, and only then rerun
the relevant stage. Do not add a generic TCP escape hatch.

## 7. Task 4 — Complete the serving surface and two-authority transport

The retained single-authority product surface may be completed early when an
uncovered serving RPC would otherwise violate the CXL-only product invariant.
Compatibility-only data APIs must not delay the IO500 performance path.  By
explicit direction on 2026-08-29, however, genuine two-authority transaction
work is now the immediate priority: all syscalls must be semantically connected
before further data-path tuning.  Recovery/control follows after the
cross-authority syscall gate; MPI remains last.

### Files

- Extend `legofs-common/src/fs_ops.rs`.
- Extend `legofs-client/src/serving_endpoint.rs`.
- Extend `legofs-server/src/dispatcher.rs`.
- Add `legofs-common/src/serving_transport/internal.rs` only when the first real
  internal command is connected.
- Update the product syscall capability matrix if an operation is intentionally
  unsupported.

### Operation groups

Classify the remaining historical service methods in four bounded groups:

1. namespace/metadata/attributes and symlinks;
2. staged/fabric/data compatibility operations, which remain explicit product
   capability rejections rather than CXL payload-copy RPCs;
3. lifecycle management, audit and owner teardown;
4. advisory locks and remaining direct-read lifecycle operations.

For every method, require either an `FsOp` mapping or an explicit capability
matrix rejection enforced before CXL serving becomes ready. No method may be
labeled covered merely because legacy tarpc still implements it. Blob, block
and staged payload calls must not be ported merely to erase a `legacy_only`
label: the direct shared-region product path must make them unreachable and
fail closed if its capability is absent.

Each group is its own completion unit. After modifying a group, run a fresh
`2C1S tiny` and the smallest IO500 phase that produces a nonzero counter for
the changed operation. If current IO500 never invokes a historical method, do
not claim IO500 coverage for it: run its real `LD_PRELOAD` syscall semantic
probe in the same two-client guest result bundle, then run `2C1S tiny` as the
regression gate. An unneeded method may instead remain an explicit capability
matrix rejection.

Run the existing one- and two-server semantic tests with client-to-server calls
on CXL. The current historical implementation has no genuine server-to-server
participant planner. Implement that planner as an authority semantic component,
not inside the generic lane transport, and bind only its PREPARE, COMMIT, ABORT
and participant-receipt messages to `AUTHORITY_INTERNAL` lanes.

Recovery, retire/grace, persistence completion and migration similarly bind to
`RECOVERY_CONTROL` lanes when their existing semantic components are enabled.
This plan supplies no TCP implementation of those interfaces.

### Task 4A — Establish stable namespace and transaction identities

**Files:**

- Create `legofs-common/src/serving_transport/internal.rs` for the internal ABI.
- Modify `legofs-common/src/serving_transport/mod.rs` to export it.
- Modify `legofs-common/src/metadata/metadata.rs` and the metadata persistence
  codec only when adding the inode-home identity required by the first real
  cross-shard operation.

**Produces:**

```text
FileId { home_authority: u32, home_generation: u32, local_ino: u64 }
DentryKey { parent: FileId, name_digest: u64, name: bounded bytes }
TxId { coordinator_authority: u32, coordinator_generation: u32, sequence: u64 }
DurableStreamRef { authority: u32, format_generation: u32,
                   log_stream_generation: u64, durable_seq: u64 }
ParticipantPrepareReceipt { authority, durable_stream_ref,
                            origin_serving_incarnation, txid, digest }
TxnRef { authority, format_generation, segment_generation,
         marker_offset, txid, digest }
```

`ServingIncarnation` is audit/fencing context, not durable stream or `TxnRef`
identity. Every runtime `TxnRef` dereference enters authority-local read
admission before its first gate/ref load, validates the current `ServingGate`,
loads the marker, then revalidates the same gate before returning. Tag, segment
generation and QSBR reuse discipline must prevent ABA during every overlapping
reader lifetime.

- [x] Add codec round-trip and trailing-byte rejection tests for every fixed
      internal frame.
- [x] Add tests proving local inode numbers from two authorities produce
      distinct `FileId`s and a rename never changes `FileId.home_authority`.
- [x] Add tests proving `TxnRef` contains enough region-relative location data
      to resolve its marker without a socket, path lookup or authority RPC.
- [x] Run these tests remotely with `cargo test -p legofs-common
      serving_transport::internal -j64`.

### Task 4B — Provision role-separated authority lanes from CXL

**Files:**

- Modify `legofs-common/src/serving_transport/layout.rs` to reserve disjoint,
  bounded lane IDs for clients, authority pairs and recovery controllers.
- Modify `legofs-common/src/serving_transport/lane.rs` only for role-specific
  ownership validation; keep the SPSC algorithm shared.
- Modify `legofs-server/src/lib.rs` to map all authority partitions through the
  already-open CXL region and create deterministic directed authority lanes
  before entering `SERVING`.
- Modify `guest/legofs_io500_init.sh` to export `LEGOFS_SERVER_COUNT`, the shared
  device and partition catalog before launching a server.

For two authorities, lane `A -> B` has A as the sole SQ/request writer and B as
the sole CQ/response writer. It is never registered through the TCP bootstrap
listener. The role, source authority, destination authority, format generation,
session generation and lane generation are bound in its CXL descriptor. An
`AUTHORITY_INTERNAL` frame presented to a `CLIENT_FS` dispatcher, or vice
versa, fails with `EPROTO` before decoding an operation body.

- [x] Add a shared-file two-authority test that sends one internal request in
      each direction and observes balanced SQ/CQ sequences.
- [ ] Add negative tests for wrong role, reversed writer, stale generation and
      lane-ID collision.
- [ ] Prove the server starts with the bootstrap TCP port blocked after client
      registration while authority-lane traffic still completes.

### Task 4C — Make PREPARE/COMMIT durable and dependency-closed

**Files:**

- Create `legofs-server/src/authority_transaction.rs` for the semantic planner,
  participant state machine and durable receipt log.
- Create `legofs-server/src/internal_dispatcher.rs` for exhaustive internal
  opcode dispatch; it has no TCP client type or fallback interface.
- Modify `legofs-server/src/cxl_serving.rs` so each active lane owns exactly one
  role-specific dispatcher.
- Reserve a CXL marker table in `legofs-common/src/serving_transport/layout.rs`;
  marker offsets are stable within a segment generation.

The participant state machine is
`EMPTY -> PREPARED -> COMMITTED|ABORTED -> RETIRED`. PREPARE becomes successful
only after that authority's prepare record belongs to its own continuous
durable prefix. COMMIT is accepted only when all referenced participant
receipts are durable and dependency-closed; there is no global visible or
durable LSN. `TxnMarker`/`RootAnchor` are runtime visibility state. Recovery
authority remains each authority's durable log/receipt/allocator records and
rebuilds `V=D` before opening a new `ServingGate`.

The r59 audit found that the coordinator checked participant authority, format
and log-stream generation but did not compare each receipt's `durable_seq` with
a directly verifiable continuous participant prefix.  The Task 4C increment
closes that specific gap: each authority publishes authenticated durable-prefix
evidence in its own CXL journal; live COMMIT and recovery replay both validate
`receipt.durable_seq <= prefix` and the exact peer PREPARE record through the
already mapped peer partition.  It introduces neither a TCP query nor a global
durable LSN.

The same audit found `authority-transaction.wal` and the general metadata state
below `LEGOFS_DATA_DIR=/state/legofs-data`, where `/state` is a per-server virtio
block device in the QEMU harness.  Task 4C removes the transaction WAL path and
makes the CXL journal authoritative for transaction recovery.  The general
metadata state is **not** migrated by this increment and remains an explicit
red gate: it must move into the CXL region before the product may claim a
CXL-only storage backend.  Host-local DRAM remains valid for reconstructed
caches, queues and compute scratch; it is not durable authority.

#### Task 4C execution slice — CXL-resident authority durability

**Files and interfaces:**

- Extend `legofs-common/src/serving_transport/layout.rs` with disjoint,
  layout-digest-bound `txn_journal_offset/length`; it must remain before
  `data_pool_offset` and use fixed 4 KiB record/anchor slots.
- Add `legofs-common/src/serving_transport/durable_journal.rs` defining
  fixed-width little-endian `DurablePrefixEvidence`, a single-authority
  append/recovery writer and a read-only direct prefix validator.  It consumes
  `FabricRegionMapping`; it has no socket, path lookup or timeout authority.
- Modify `legofs-server/src/authority_transaction.rs` so durable records append
  to this journal and COMMIT/replay validate every receipt against directly
  read per-authority prefix evidence.
- Modify `legofs-server/src/authority_mesh.rs` and `legofs-server/src/lib.rs` to
  make the already mapped peer partitions available as read-only logical
  prefix readers before transaction replay; no extra per-transaction mmap is
  permitted.
- Modify `guest/legofs_io500_init.sh` and result inspection so the CXL candidate
  reports nonzero CXL transaction-log persists and zero
  `authority_transaction.wal` opens/writes below `/state`.

- [x] Write layout tests proving journal/marker/lane/data ranges are
      disjoint, aligned and included in the ABI digest.
- [x] Implement the bounded journal layout and rerun the serving-transport
      tests remotely.
- [x] Write journal tests for append/reopen, torn record, stale stream,
      prefix hole and direct peer prefix validation.
- [x] Implement record-before-anchor persistence and recovery; a valid anchor
      whose promised record is invalid fails closed rather than rolling back.
- [x] Write transaction tests for a receipt past the participant
      prefix, wrong stream/generation and crash/replay with a missing peer
      dependency.
- [x] Bind live COMMIT and replay to direct prefix evidence and rerun all
      authority transaction/progress tests remotely.
- [x] Remove the candidate transaction-WAL path below `/state`, add strict
      result counters, and rebuild only the LegoFS payload.
- [x] Run a targeted two-authority crash/reopen gate, then fresh exact-payload
      `2C1S tiny` and `2C2S tiny`; require all IO500 phases, balanced lanes,
      nonzero transaction-journal persistence, zero candidate WAL use and zero
      post-ready TCP/tarpc/Blob/fallback.

- [x] Test duplicate PREPARE/COMMIT/ABORT idempotence and mismatched digest
      rejection.
- [x] Test that a hole in one participant's durable sequence stops only that
      authority's accepted prefix.
- [x] Test that a coordinator cannot publish commit while any dependency is
      absent, volatile, from the wrong stream generation or past a prefix hole.
- [x] Crash after each durable transition, discard runtime markers, reopen the
      stores and verify PREPARED/ABORTED remain invisible while only a
      dependency-closed COMMIT becomes visible.  The focused remote
      `authority_transaction` run passes all seven tests, including the new
      prepare/rejected-commit/commit and abort restart boundaries.

Fresh evidence is `task4c-cxl-journal-2c1s-tiny-r60` and
`task4c-cxl-journal-2c2s-tiny-r61`.  Both completed all 13 IO500 phases on the
QEMU/CXLMemSim BI functional platform with the exact payload artifact; tiny is
an expected-invalid semantic smoke, not an official score.  In r61, both
authority directions passed the cross-authority syscall preflight.  Aggregate
fabric evidence records 8 committed transactions, 8 prepare receipts, durable
prefix 16, 16 journal-record persists and 18 anchor persists.  Each authority
contributed prefix 8, 8 records and 9 anchors.  All four client/authority lane
summaries report zero post-ready filesystem TCP, legacy tarpc, fallback and
unsupported serving calls.  Remote targeted reruns passed 4 journal tests, 5
transaction tests and 2 authority-progress tests.  The functional model remains
`physical_hardware_evidence=false` and does not establish production hardware
fencing or persistence evidence.

### Task 4D — Connect real cross-authority rename and hardlink syscalls

**Files:**

- Modify `legofs-common/src/fs_ops.rs` so the client sends one coordinator
  request containing both full paths and their resolved authority identities.
- Modify `legofs-client/src/lib.rs` to delete the cross-authority `EXDEV` guard;
  it must never fan out participant calls itself.
- Modify `legofs-server/src/dispatcher.rs` to enter the authority transaction
  planner for cross-authority rename/link while preserving the existing
  single-participant fast path.
- Modify metadata records and `LifecycleMetadataView` so a name shard returns
  the stable inode `FileId`/home authority. Reads, writes, locks and open OFDs
  continue to target inode home after rename or hardlink.
- Extend `legofs-bench/src/main.rs` with deterministic same-authority and
  cross-authority rename/hardlink probes.

The coordinator is the source-name authority chosen by the durable routing
generation. Destination-name and inode-home authorities are participants only
when distinct. A successful return requires a dependency-closed COMMIT and
published namespace result; it never waits on an unrelated global prefix.
Create/unlink may use one participant only when current name locality and inode
home prove that fast path. Directory replication in the historical client is
not accepted as the final semantic model.

- [ ] Test rename across authorities, lookup by the new name, open-FD identity,
      read/write through inode home and old-name absence.
- [ ] Test hardlink across authorities, shared contents/size, stable `FileId`,
      `nlink`, and last-unlink reclamation prerequisites.
- [ ] Test destination replacement, `RENAME_NOREPLACE`, `RENAME_EXCHANGE`,
      crash at every prepare/commit boundary and concurrent lookup fail-closed.
- [x] Run a fresh remote `2C1S tiny` unchanged-path regression
      (`task4-single-authority-wiring-2c1s-tiny-r45`).
- [x] Run `2C2S` syscall probes with nonzero PREPARE/COMMIT/receipt/marker and
      `AUTHORITY_INTERNAL` counters, balanced lanes and zero post-ready TCP,
      tarpc, Blob, fallback and host-filesystem-forward counters
      (`task4-exact-clean-puts-2c2s-tiny-r59`).
- [x] Run fresh remote `2C2S tiny`; report every phase in GiB/s or kIOPS plus
      elapsed time (`r59`). The tiny expected-invalid classification is not an
      official score; `find` must remain nonzero.

### Required remote IO500 gates

For each operation group:

```bash
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task4-groupN-2c1s-tiny-r1
```

Add the smallest relevant `2C1S` IO500 stage or two-client syscall probe result
as described above. For current two-server routing, additionally require
`2C2S tiny`. When genuine cross-authority transaction semantics are connected,
require `2C1S tiny` as the unchanged-path regression plus a `2C2S` targeted
PREPARE/COMMIT workload whose participant counters and receipts are nonzero.

### Exit gate

- Candidate startup does not construct a tarpc filesystem listener.
- The product capability matrix and `FsOp` surface agree.
- Every completed operation group has its own fresh `2C1S tiny` result and
  task-relevant nonzero opcode/path evidence.
- Current `2C2S tiny` operations complete with zero filesystem TCP.
- A future participant planner cannot compile against a TCP fallback interface.
- Cross-authority completion is not claimed until a real PREPARE/COMMIT test has
  exercised `AUTHORITY_INTERNAL` lanes in a `2C2S` result bundle.

## 8. Task 5 — Harden complete path and timing evidence

Task 2 already implements the minimum counters needed to prove that its CXL
path is real. This task makes the evidence schema exhaustive, adds timing
buckets and host correlation, and makes malformed or incomplete evidence a
runner error. It must not retroactively excuse earlier gates that lacked their
minimum path counters.

### Files

- Modify `legofs-client/src/lib.rs` path summaries.
- Modify `legofs-server/src/rpc.rs` or `dispatcher.rs` inspection output.
- Modify `scripts/legofs_io500.py`.
- Modify `tests/test_legofs_io500_runtime.py`.
- Modify `guest/legofs_io500_init.sh` summary collection only as needed.

### Required counters

Client and server summaries must identify source role, process/session/lane and
generation. Require:

```text
bootstrap_tcp_connections
bootstrap_tcp_bytes
cxl_sqe_submitted
cxl_sqe_consumed
cxl_cqe_published
cxl_cqe_consumed
fsop_dispatches_by_opcode
filesystem_tcp_requests
legacy_tarpc_calls
blob_tcp_bytes
transport_fallbacks
host_filesystem_fallbacks
forbidden_syscall_forwards
generation_or_identity_acceptance_errors
```

Missing counters fail the run. Bootstrap counters may be nonzero only before
`CXL_READY`; all serving-TCP/fallback counters must be zero.

Record accumulated time for:

```text
syscall_prepare_ns
sq_credit_wait_ns
sq_publish_ns
cq_wait_ns
authority_queue_wait_ns
dispatcher_backend_ns
persistence_wait_ns
```

Do not sum overlapping intervals into a fake wall-time percentage. Report each
role's intervals and denominators explicitly. Extend existing host-process cost
sampling and add opt-in host `perf stat/record` attachment to QEMU and CXLMemSim
for a selected phase.

### Required remote IO500 gate

First, runner tests must reject synthetic bundles with one missing counter, one
queue mismatch, one post-ready TCP request, one fallback or a payload identity
mismatch. Then run:

```bash
./scripts/rebuild_legofs_io500_payload.sh --jobs 64
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task5-evidence-2c1s-tiny-r1
```

The evidence implementation itself is considered exercised only if this result
contains all required counters and time buckets for both clients and the
server, attributes them to the correct session/lane generations, and the
runner's final verdict consumed those fields rather than merely copying them.

### Exit gate

- Runner tests reject absent counters, mismatched queue totals, any serving TCP
  call and any host fallback.
- A result can distinguish queueing, backend/persistence and host emulation
  cost.
- The fresh `2C1S tiny` bundle passes the strict evidence verifier and reports
  GiB/s, kIOPS and elapsed time for every requested phase.

## 9. Task 6 — Connect restart and enabled control flows without TCP

This task connects only control semantics that already exist and have their own
correctness specification. It does not invent takeover authority inside the
transport. Clean restart consumes clean authorization; fenced takeover consumes
only a valid `PhysicalIsolationCertificate`. Timeout, mapping loss and an
ordinary stopped lifecycle state never authorize reuse or takeover.

Bind clean restart, lane retirement/grace, persistence completion, checkpoint
and migration state to `RECOVERY_CONTROL` CXL lanes as each semantic component
is enabled. Bind real cross-authority transaction control only to
`AUTHORITY_INTERNAL`. A functional-model certificate remains labeled
`FunctionalModelOnly` and `physical_hardware_evidence=false`.

### Task 6A — Explicit checkpoint over RECOVERY_CONTROL

The first enabled vertical control slice is an explicit authority checkpoint.
Its fixed little-endian request binds the exact authority and current serving
incarnation.  Its response names the authoritative data domain and returns the
metadata plus that domain's continuous durable cursor; a lifecycle authority
does not manufacture a legacy-data LSN.  The bootstrap socket only provisions
the role-separated lane and is closed before the checkpoint SQE is published.
Timeout or mapping loss does not retire the lane, authorize restart, or change
the checkpoint result.

- [x] Add the bounded `RECOVERY_CONTROL` checkpoint codec, role-specific
      dispatcher and stale-incarnation/opcode/trailing-frame rejection tests.
- [x] Route a real client request through the reserved recovery lane and report
      bootstrap, opcode, balanced shared SQ/CQ and timing evidence.
- [x] Make result validation reject missing authorities, wrong lane/role,
      inconsistent durable cursors and every post-ready TCP/tarpc/Blob/fallback
      counter.
- [x] Run remote Rust and runner tests, then a fresh QEMU/CXLMemSim BI `2C2S
      tiny` gate on the exact rebuilt payload.

Fresh evidence is `task6-recovery-control-2c2s-tiny-r78`.  Both authorities
completed checkpoint opcode 1 on recovery lanes 60 and 61 with one balanced
SQE/CQE each and zero post-ready filesystem TCP, tarpc, Blob or fallback.  The
accepted lifecycle/metadata cursors were `392/392` and `343/343`.  MPI returned
zero, all thirteen IO500 phases completed, and the verifier accepted integrity
with the expected tiny INVALID classification.  The functional QEMU/CXLMemSim
model continues to report `physical_hardware_evidence=false`.

### Task 6B — Retire clean client lanes without timeout reuse

`RELEASE_OWNER` is the semantic clean-stop proof: it flushes acknowledged
write windows, releases read leases, OFDs and locks, advances lifecycle release,
and consumes the connection registration.  A separate recovery-control opcode
may remove that client lane from the active polling set only after the release
completed successfully and the client consumed its CQE.  The server validates
the exact session/lane generation and requires
`sq_produced == sq_consumed == cq_produced == cq_consumed`.  The descriptor then
moves forward through `RETIRING` to `RETIRED` and is never reusable in the same
serving generation.  Timeout, mapping loss and process disappearance do not
authorize this transition.

- [x] Add fixed little-endian `RetireCleanClientLanes` request/response opcode 2
      on the role-separated `RECOVERY_CONTROL` lane.
- [x] Bind eligibility to successful `RELEASE_OWNER`, balanced SQ/CQ sequences,
      and exact session/lane generation; reject premature retirement and same-
      generation lane reopening.
- [x] Remove only proven-clean `CLIENT_FS` lanes from the authority polling set
      and report both the retired count and remaining active-client count.
- [x] Make the IO500 runner require matching retirement/checkpoint identities,
      opcode counts `{1:1, 2:1}`, two balanced recovery SQEs/CQEs, at least one
      retired lane per authority, zero active client lanes, and zero post-ready
      TCP/tarpc/Blob/fallback counters.
- [x] Run remote Rust/runner tests and a fresh QEMU/CXLMemSim BI `2C2S tiny`
      gate on the rebuilt payload.

Fresh evidence is `task6-retire-grace-2c2s-tiny-r80`.  Each authority retired
five clean client lanes and reported zero active client lanes.  Recovery lanes
60 and 61 each dispatched opcode 1 and opcode 2 exactly once with all four
shared sequence counters equal to two; all post-ready forbidden transport
counters were zero.  MPI returned zero, all thirteen IO500 phases completed,
and the verifier accepted integrity with the expected tiny INVALID
classification.  This proves clean lane retirement in the functional model;
it is not a physical-isolation or uncertain-death fencing claim and continues
to report `physical_hardware_evidence=false`.

For the two management calls, client-observed CQ wait represented 97.25% and
96.83% of measured call time.  At the authorities, dispatcher/backend work was
77.44% and 76.66%, queue wait was 17.69% and 17.45%, and CQ publication was
4.87% and 5.89%.  This measurement is diagnostic functional-model evidence,
not a production hardware performance result.

### Task 6C — CXL ServingGate and cooperative clean restart

This task extracts the clean-only core of the reviewed provider-v2 design into
the current `serving_transport`; it does not restore the old stack wholesale.
The first vertical result is cohort-bound restart. Live transparent restart and
physical takeover remain later, separately proven increments.

**Files:**

- Create `legofs-common/src/serving_transport/gate.rs` for runtime Gate ABI and
  state validation.
- Create `legofs-common/src/serving_transport/clean_restart.rs` for the durable
  clean certificate/authorization ABI and one-use transition verifier.
- Modify `legofs-common/src/serving_transport/{mod.rs,layout.rs,lane.rs,recovery.rs}`
  to reserve protection-granularity ranges, expose Gate/clean refs and add
  role-separated control opcodes.
- Modify `legofs-server/src/{cxl_serving.rs,recovery_dispatcher.rs,lib.rs}` to
  enforce admission, quiesce the old authority and open a clean successor.
- Modify `legofs-bench/src/main.rs`, `scripts/legofs_io500.py`, guest launch
  scripts and `tests/test_legofs_io500_runtime.py` for restart evidence and
  fault orchestration.

**Interfaces:**

```text
ServingGateSnapshot {
    authority_id,
    format_generation,
    layout_digest,
    publication_generation,
    state,
    serving_incarnation,
}

CleanStopCertificate {
    old_gate,
    durable_checkpoint,
    retired_client_lanes,
    active_client_lanes,
    transaction_durable_seq,
    certificate_generation,
    digest,
}

CleanRestartAuthorization {
    certificate_digest,
    old_serving_incarnation,
    target_serving_incarnation,
    target_gate_generation,
    one_use_nonce,
    consumed_generation,
    digest,
}
```

The wire representation is fixed-width little-endian and has distinct magic,
version and digest domains for Gate, certificate and authorization. Rust types
remain distinct from every physical-isolation type.

- [x] **Step 1: Add failing ABI and state-machine tests.**

  Tests require exact round trips, reserved-zero and trailing-byte rejection,
  non-wrapping generation, legal forward transitions only, wrong authority or
  layout rejection, clean/physical domain non-interchangeability, and failure
  of timeout/PID/mapping-loss substitutes.

- [x] **Step 2: Reserve disjoint Gate and clean-durable ranges.**

  `ServingRegionLayout` reserves whole `protection_granularity` ranges before
  lane/catalog storage, includes them in `layout_digest`, and bumps
  `SERVING_FORMAT_GENERATION`. The change must leave the lifecycle data pool
  nonempty and preserve exact authority partitions.

- [x] **Step 3: Implement Genesis Gate publication and O(1) dispatch
      admission.**

  The owner first publishes `ADMISSION_CLOSED`, completes journal/metadata/
  lifecycle recovery, and only then publishes `SERVING`. `CLIENT_FS` and
  `AUTHORITY_INTERNAL` dispatch require the authority-local cached Gate to be
  `SERVING`; `RECOVERY_CONTROL` remains available for typed transitions. The
  local check is O(1) DRAM work and adds no CXL load to each syscall.

- [x] **Step 4: Implement clean-stop preparation over CXL.**

  A distinct recovery opcode closes admission, waits for zero busy dispatches,
  requires every client lane to be clean-retired and balanced, stops background
  snapshot mutation, obtains the real lifecycle/metadata/transaction durable
  cut, seals `CleanStopCertificate`, and returns its exact digest. Failure at
  any substep remains `ADMISSION_CLOSED` and does not issue authorization.

- [x] **Step 5: Implement one-use clean authorization and old-authority stop.**

  A second recovery opcode binds one target incarnation and nonce, validates
  the sealed certificate from CXL, durable-consumes the authorization, publishes
  `CLEAN_STOPPED`, and disables every non-recovery writer. Retrying byte-
  identical input is idempotent; a different target/nonce fails closed.

- [x] **Step 6: Open and recover the clean successor.**

  `LEGOFS_START_MODE=clean_restart` opens rather than initializes the prefix,
  requires the exact consumed authorization, advances the incarnation and Gate
  generation once, enters `RECOVERING`, reconstructs `V=D` from continuous
  authority durable prefixes and dependency-closed commits, initializes fresh
  lane descriptors without reusing old-generation lanes, then publishes
  `SERVING`. Listener/bootstrap creation occurs only afterward.

- [x] **Step 7: Add process and runner negative gates.**

  Cover missing release CQ consumption, active/busy lane, missing checkpoint,
  timeout/PID/mapping-loss evidence, stale certificate, wrong successor,
  repeated different consumption, old-prefix initialization and listener
  before `SERVING`. Every case must prove zero TCP/tarpc/Blob/fallback serving
  traffic.

- [x] **Step 8: Run the cohort-bound QEMU+CXL BI restart gate.**

  On `vlm-server`, run two client guests and one server guest: cohort A performs
  create/write/fsync/read and clean release; control opcodes close/authorize;
  the server process actually exits and restarts with generation `+1`; cohort B
  verifies stat/read/delete from recovered state. Then run a fresh ordinary
  `2C1S tiny` on the same rebuilt payload. Record old/new Gate and serving
  generations, certificate/authorization digests, one-use consumption,
  recovery durable cuts and all transport counters.

- [x] **Step 9: Report restart complexity and phase percentages.**

  Report admission close, lane/busy drain, checkpoint, certificate persistence,
  authorization persistence, process restart, durable-prefix rebuild and
  `SERVING` publication separately. Clean-stop scan must be O(active lanes),
  steady syscall admission O(1) DRAM, and recovery O(accepted durable prefix).

**Task 6C positive-gate evidence (2026-08-30).** The remote QEMU+CXL Type 3
BI functional-model run
`task6c-clean-restart-2c1s-tiny-r87` passed the cohort-bound fault gate. Two
old-incarnation client lanes completed create/write/fsync/read and retired;
recovery opcodes `2`, `3`, and `4` each dispatched exactly once through lane
60 with balanced `SQ=CQ=3`; the old server process exited; and the successor
recovered the same namespace before the cohorts read and deleted the files.
The Gate advanced from publication generation 2/incarnation `4294967297` to
closed generation 3, `CLEAN_STOPPED` generation 4, and successor `SERVING`
generation 6/incarnation `8589934593`. The certificate and authorization were
generation 1 with distinct digests. All four post-ready counters were zero:
filesystem TCP requests, legacy tarpc calls, Blob TCP bytes, and transport
fallbacks. The result remains correctly labelled
`functional_model_only=true` and `physical_hardware_evidence=false`.

The clean-control command took 4.931 s and the actual process restart command
took 49.120 s. Within the 4.270 s server clean-stop path, certificate
persistence was 98.06%, checkpoint 1.08%, transaction-prefix capture 0.28%,
snapshot stop 0.13%, admission close 0.12%, and quiescence 0.02%. Within the
123.544 ms authorization path, authorization persistence was 83.90%, Gate
publication 2.42%, and validation/other work 13.68%. The successor reached
`SERVING` in 48.588 s: namespace recovery was 99.96%, authority open 0.02%,
and transaction/mesh initialization below 0.01%. Thus the implementation has
O(1) process-local DRAM syscall admission, O(active lanes) clean drain, and
O(accepted durable prefix) recovery; observed restart time is dominated by
the current functional-model persistence/recovery path, not Gate admission.

The same payload then passed the independent ordinary regression
`task6c-post-restart-regression-2c1s-tiny-r88`: MPI returned zero, all thirteen
IO500 phases completed, the verifier reported `[OK]` with the expected tiny
INVALID classification, five client lanes retired with zero active lanes,
cleanup left zero owned processes, and the four post-ready TCP/fallback
counters again remained zero. Its 2,873 measured serving calls spent 87.92%
in CQ wait, 11.99% publishing SQ entries, 0.05% in Gate wait, 0.03% in syscall
preparation, and 0% waiting for SQ credit. Authority time was 48.47% backend,
32.84% queue wait, and 18.69% CQ publication. Timed client transport accounted
for 31.61% of aggregate rank wall time and direct server commit for 2.16%.
These tiny results are correctness/regression evidence, not a statistically
valid performance A/B and not an official IO500 score.

The first unauthorized-successor negative run
`task6c-reject-unauthorized-2c1s-tiny-r89` correctly rejected the generation-2
process before listener creation (`AdmissionClosed`, rc 101), but then exposed
a real lane-retirement race after IO500: four of five client lanes retired and
one remained active. The retained lane's durable CXL image showed descriptor
state `READY`, `SQ produced/consumed=3/3`, and `CQ produced/consumed=3/3`.
Therefore no request or release CQ was missing; the single retirement scan had
raced the process-local interval between publishing the consumed
`RELEASE_OWNER` CQ and clearing the dispatch task's `busy` flag. The fix yields
and rereads only while a remaining lane is locally busy, and retires it only
after the original release flag plus balanced SQ/CQ proof is actually present.
A retry count or timeout never serves as safety evidence.

The corrected run `task6c-reject-unauthorized-2c1s-tiny-r90` passed. The
unauthorized successor was rejected in 411.841 ms with `listener_open=0`; the
old authority then completed all thirteen IO500 phases, MPI returned zero, the
verifier reported `[OK]` with the expected tiny INVALID classification, all
five client lanes retired with zero active lanes, and cleanup left zero owned
processes. Filesystem TCP, legacy tarpc, Blob TCP, and transport fallback were
again all zero after CXL readiness. Its measured phase results were:

| phase | result | elapsed |
|---|---:|---:|
| `ior-easy-write` | 0.000086 GiB/s | 23.2527 s |
| `mdtest-easy-write` | 0.004026 kIOPS | 4.0797 s |
| `ior-hard-write` | 0.000123 GiB/s | 7.0326 s |
| `mdtest-hard-write` | 0.002396 kIOPS | 86.7366 s |
| `find` | 0.058697 kIOPS | 3.6924 s |
| `ior-easy-read` | 0.000734 GiB/s | 2.9637 s |
| `mdtest-easy-stat` | 0.014980 kIOPS | 2.5549 s |
| `ior-hard-read` | 0.000522 GiB/s | 1.2581 s |
| `mdtest-hard-stat` | 0.015699 kIOPS | 14.1187 s |
| `mdtest-easy-delete` | 0.008999 kIOPS | 2.5853 s |
| `mdtest-hard-read` | 0.002753 kIOPS | 76.0791 s |
| `mdtest-hard-delete` | 0.006030 kIOPS | 35.8786 s |
| `ior-rnd4K-easy-read` | 0.000090 GiB/s | 1.6228 s |

For r90's 2,887 serving calls, client time was 87.67% CQ wait, 12.27% SQ
publication, 0.03% Gate wait, 0.02% syscall preparation, and 0% SQ-credit
wait. Authority time was 50.09% backend, 36.04% queue wait, and 13.88% CQ
publication. Client transport accounted for 32.29% of aggregate rank wall
time and server direct commit for 1.42%. These figures identify the next
performance target but remain functional-model tiny diagnostics, not an A/B
claim.

The live-lane process gate required one management session because a recovery
lane, like every other lane, cannot be reclaimed from timeout or process exit.
Two rejected orchestration attempts confirmed that invariant: r91 tried to
reuse an already retired inspector lane and was rejected with
`Transport(Protocol)`; r93 tried to create a second authority-0 recovery lane
session and was rejected with `DuplicateLane`. Neither failure justified
relaxing non-reuse. The final runner instead executes IO500 first and then uses
one management session with disjoint client lanes: IO500 `0/1`, final inspector
`41`, held live lane `42`, preflight `3/4`, and recovery control `60`.

`task6c-reject-active-lane-2c1s-tiny-r94` passed this gate. After all thirteen
IO500 phases and MPI completed, lane 42 remained live while the one recovery
controller reported exactly `retired_lanes=5` and `active_client_lanes=1`;
therefore the active lane was observed but not retired. The holder then
completed its cooperative release. Recovery opcode counts were exactly
checkpoint `1` and retirement `1`, SQ/CQ sequences were balanced at `2/2`, all
five post-ready forbidden counters were zero, cleanup left zero owned
processes, and the verifier reported `[OK]` with the expected tiny INVALID
classification. The result remains functional-model-only with
`physical_hardware_evidence=false`.

r94 measured 0.000086 GiB/s easy write, 0.000023 GiB/s hard write,
0.000138 GiB/s easy read, 0.000040 GiB/s hard read, and 0.000017 GiB/s random
4 KiB read. Metadata results were 0.002967 kIOPS easy write, 0.002003 kIOPS
hard write, 0.055776 kIOPS find, 0.012211 kIOPS easy stat, 0.013162 kIOPS hard
stat, 0.005424 kIOPS easy delete, 0.002341 kIOPS hard read, and 0.006603 kIOPS
hard delete. For its 2,873 serving calls, client time was 87.76% CQ wait,
12.18% SQ publication, 0.03% Gate wait, 0.02% syscall preparation, and 0% SQ
credit wait. Authority time was 46.41% backend, 32.20% queue wait, and 21.39%
CQ publication; client transport was 28.87% of aggregate rank wall and server
direct commit was 2.05%.

Together with fixed-width ABI/store tests, these process gates cover missing
release-CQ consumption, active/busy lanes, absent durable clean records, stale
certificate identity, wrong successor generation, conflicting one-use
consumption, old-prefix initialization and listener-before-`SERVING`.
Timeout, PID disappearance and mapping loss cannot be encoded as clean
authorization inputs and never enter the accepted state machine. Task 6C is
complete; none of this evidence is a physical-isolation or fenced-takeover
claim.

Task 6C is not complete until both cohort recovery and the ordinary syscall/
IO500 regression pass. It does not claim transparent survival of open OFDs;
that requires the following lazy-rebind increment and its own in-run fault gate.

### Required remote IO500 gates

Every connected control-flow increment first runs an ordinary `2C1S tiny` on
the new payload. It then runs the smallest two-client fault/restart variant
that forces the new transition while IO500 tiny is active. The runner must
record the injected event, old and new serving/session generations, quarantine
or clean-restart decision and the unique control opcode counters.

```bash
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task6-control-preflight-2c1s-tiny-r1
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --fault-profile clean-server-restart \
  --result-label task6-clean-restart-2c1s-tiny-r1
```

`--fault-profile` is a required runner capability added with the first control
increment; an equivalent explicit option is acceptable. Uncertain-death tests
must prove quarantine/no reuse even if IO500 terminates with the predeclared
unknown/EIO result. A negative safety test is not required to finish IO500
successfully, but it must still prove zero TCP fallback and then be followed by
a fresh ordinary `2C1S tiny` recovery-regression run. Cross-authority control
also requires the corresponding `2C2S` targeted gate.

### Exit gate

- Every enabled control increment has a fresh ordinary `2C1S tiny` result and a
  task-relevant two-client fault/restart result.
- Clean restart resumes only after its clean authorization and generation
  transition; uncertain loss remains quarantined.
- Control opcode counters are nonzero and all filesystem/control TCP fallback
  counters remain zero after `CXL_READY`.
- No functional-model result is presented as physical CXL fencing evidence.

## 10. Task 7 — Controlled performance comparison and full standard run

### Task 7A — Export a completed result through a disjoint post-run CXL lane

The first complete `2C1S standard` attempt
`task4c-cxl-journal-2c1s-standard-r62` executed all 13 timed phases and wrote
the IO500 result directory, but the runner correctly rejected the bundle.  The
rank-0 `io500` process had completed and its `CLIENT_FS` lane remained
conservatively registered; the subsequently execed result exporter inherited
endpoint 0, so bootstrap rejected the duplicate lane with `EBUSY`.  Reusing or
clearing that lane would incorrectly implement part of Task 6 without its
drain/grace proof.  The exporter also inherited `/tmp/posix`, which would mix a
second rank-0 process record into the timed-rank evidence set.

The bounded repair uses a fresh `CLIENT_FS` lane only after all timed phases.
For `N` clients the fixed assignment is:

```text
IO500 ranks       [0, N)
post-run inspector N
syscall preflight [N + 1, 2N + 1)
result exporter   2N + 1
```

The runner accepts at most ten clients, so the largest exporter endpoint is
21.  Serving format v5 with 64 total lanes exposes client lanes `[0, 44)` and
reserves `[44, 64)` for `AUTHORITY_INTERNAL` and `RECOVERY_CONTROL`; therefore
the assignment is role-disjoint for every supported 1--10-client topology.

**Files:**

- Modify `guest/legofs_io500_rank.sh` to derive the exporter endpoint from the
  boot-time client count, clear inherited MPI rank identity, and direct only
  exporter path evidence to `/tmp/posix-export`.
- Modify `scripts/legofs_io500.py` to parse exactly one exporter record for
  `scc`/`standard`, validate its expected endpoint and complete CXL SQ/CQ/path
  evidence, and keep it separate from timed MPI rank summaries.
- Modify `tests/test_legofs_io500_runtime.py` for endpoint partition, parser,
  missing/duplicate record, stale endpoint and forbidden-path tests.

**Interfaces:**

- Produce `validate_post_run_exporter_summary(record: dict,
  client_count: int) -> None`; it consumes the same path-summary v4 and CXL
  evidence schema as a rank record but requires `mpi_rank is None` and
  `endpoint == 2 * client_count + 1`.
- Produce `parse_post_run_exporter_summary(output: str,
  client_count: int) -> dict`; it accepts exactly one
  `LEGOFS_IO500_EXPORT_POSIX_SUMMARY` record and calls the validator.
- Preserve `validate_posix_summaries(records, client_count)` as the timed-rank
  gate; exporter evidence never enters its `active_ranks` set.

- [x] Add failing tests for 2/4/6/10-client endpoint identities, a valid
      exporter record, and missing, duplicate, ranked, stale-endpoint and
      nonzero-fallback records.
- [x] Run `python3 -m unittest tests.test_legofs_io500_runtime -v` and confirm
      the new tests fail because the exporter parser/validator are absent.
- [x] Factor the existing per-record CXL evidence checks so timed ranks and the
      exporter share exactly the bootstrap, generation, SQ/CQ, opcode,
      timing and zero-forbidden-path validation.
- [x] Modify the rank script so CXL `scc`/`standard` rank 0 invokes the exporter
      with endpoint `2 * client_count + 1`, blank MPI rank variables and its
      own trace directory, then emits the single durable JSON summary after
      the exporter exits successfully.
- [x] Run the complete local runtime test module and shell syntax check; leave
      every modification unstaged and uncommitted.
- [x] Synchronize the exact local sources to `vlm-server`, run the 64-job
      payload-only rebuild, and verify QEMU, Linux and CXLMemSim artifact hashes
      did not change.
- [x] Run a fresh QEMU+CXL-BI `2C1S` result-export gate and then complete
      `2C1S standard`; require all 13 phases, `invalid=false`, verifier `rc=0`
      with `[OK]`, one exporter summary on its dedicated lane, balanced SQ/CQ,
      and zero post-ready TCP/tarpc/Blob/fallback counters.

The first fresh result-export attempt,
`task7a-result-export-2c1s-scc-r95`, proves the exporter plumbing but does not
close this checkbox.  Its disjoint endpoint 5 lane completed 153 SQEs and 153
CQEs, MPI exited zero, final recovery retired all four timed/export client
lanes, and every post-ready TCP/tarpc/Blob/fallback counter was zero.  The run
was nevertheless correctly rejected (`verifier rc=1`, `[OK] But this is an
invalid run!`) because `find` found no matching file.

This is a measured performance threshold, not a timestamp, readdir or exporter
escape.  The official SCC command searches for `*01*`; mdtest names are not
zero-padded, so the first per-rank hard-file match is `file.101`.  In r95 the
30-second continuation stonewall reached only 33--35 hard files per rank
(`2.163 ops/s` aggregate), whereas the valid tiny gates deliberately created
102 per rank and found exactly one match per rank.  The pfind evidence agrees:
r95 checked 180 dirents/171 files with zero errors and zero matches; r90
checked 222 dirents/213 files with two matches.  Do not weaken the official
name predicate or verifier.  A standard run has a 300-second window and is the
next correctness gate; separately, the metadata create path remains a failed
performance objective until persistence batching/publication removes the
per-create long tail.

The exact-payload standard gate
`task7a-result-export-2c1s-standard-r96` then passed all 13 timed phases,
reported no invalid phase, preserved all 30 result artifacts, and passed the
RISC-V verifier with `rc=0` and `[OK]`.  The post-run exporter used its
disjoint endpoint/lane 5 and balanced 153 SQEs/CQEs; timed rank lanes 0 and 1
balanced 8607/8607 and 8280/8280 respectively; final recovery control balanced
2/2, retired four clean client lanes and observed zero active client lanes.
Every timed/export/recovery post-ready TCP, tarpc, Blob, fallback and
unsupported-serving counter was zero.  This is functional QEMU+CXL-BI model
evidence (`physical_hardware_evidence=false`), not physical-platform proof.

```text
phase                    result             elapsed
ior-easy-write           0.000071 GiB/s     667.958 s
mdtest-easy-write        0.003356 kIOPS     305.988 s
ior-hard-write           0.000087 GiB/s     328.278 s
mdtest-hard-write        0.002204 kIOPS     305.198 s
find                     0.325849 kIOPS       6.333 s
ior-easy-read            0.000143 GiB/s     330.821 s
mdtest-easy-stat         0.013911 kIOPS      76.910 s
ior-hard-read            0.000083 GiB/s     345.253 s
mdtest-hard-stat         0.014215 kIOPS      50.914 s
mdtest-easy-delete       0.006964 kIOPS     150.461 s
mdtest-hard-read         0.002451 kIOPS     274.760 s
mdtest-hard-delete       0.006679 kIOPS     104.161 s
ior-rnd4K-easy-read      0.000097 GiB/s     306.362 s
aggregate bandwidth      0.000092 GiB/s
aggregate IOPS           0.009266 kIOPS
TOTAL                    0.000925
```

This closes only the full-syscall/result-export correctness gate.  It is not a
performance success.  Across the two rank records, 16,887 CXL serving calls
spent 88.04% of measured client-transport time waiting for CQ, 11.91% in SQ
publication, 0.03% at the Gate and 0.02% in syscall preparation.  Authority
transport time split 43.45% queue wait, 35.29% backend dispatch and 21.27% CQ
publication.  These intervals may nest and are not additive wall-time shares.
The server still performed 2,426 metadata-WAL persistence barriers for 3,421
metadata LSNs and 1,017 lifecycle-state barriers; only 318 of 1,727 namespace
creates were grouped beside another request.  The next optimization increment
must therefore profile the CQ-visible authority queue/backend/publication and
the per-operation durability groups before changing code; scaling this result
does not substitute for that diagnosis.

Before every expensive scale or full-standard candidate, run `2C1S tiny` with
the exact same source and payload. A preflight result from an older binary or a
different payload digest cannot be reused.

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
./run-legofs-io500.sh --run-only --stage tiny \
  --server-count 1 --client-count 2 --serving-transport cxl \
  --result-label task7-standard-preflight-2c1s-tiny-r1
```

First run one complete CXL candidate without waiting for statistical repeats:

```bash
cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv
./run-legofs-io500.sh --run-only --stage standard \
  --server-count 1 --client-count 10 --serving-transport cxl \
  --result-label cxl-standard-10c1s-first
```

Require all phases, `invalid=false`, verifier `rc=0` and `[OK]`. Report every
phase in GiB/s or kIOPS, elapsed time, and MD/BW/total score.

Then compare legacy TCP and CXL serving on the same `vlm-server` artifacts,
region geometry, client count, cache settings and run order. Interleave five
short paired runs before five full pairs are attempted. Use:

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(5%, 2 * rMAD)
protected median regression <= 3%
```

If host RCU/TCG stalls make noise exceed the predeclared bound, classify the
pair as inconclusive and fix host resource allocation or rerun; do not change
LegoFS semantics or QEMU/CXL protocol to hide the noise.

For any regression, use the mandatory time buckets and remote host `perf` before
editing code. Optimize only the largest measured serving-path component. The
first permitted transport optimizations are, in order:

1. reduce idle polling and lane scan work;
2. add a second lazy lane only if one lane is saturated;
3. batch queue publication only if SQ/CQ overhead dominates;
4. enlarge or reclassify fixed cells only if measured oversize/chunk traffic
   dominates.

Each optimization is a new gated increment. After changing code, rebuild the
payload, run a fresh `2C1S tiny`, and then run the smallest `2C1S` IO500 stage
whose measured bucket the optimization targets. Its changed-path counter must
be nonzero. Only after both pass may the optimization be measured at
4/6/10 clients or included in a full paired run. This prevents an apparently
better score from being attributed to code that the workload never executed.

Direct metadata, zero-command open, GC reuse and other prior advanced features
remain outside this implementation plan until the simple bridge has a complete,
verifier-clean IO500 score and a measured bottleneck.

### Task 7B — Fix the LegoFS persistence protocol; freeze the platform

The first post-Task-7A profile, `task7-perf-2c1s-tiny-r99`, completed and
passed integrity but issued 13,935 persistence FENCE requests: 11,242 inside
`ior-easy-write` and 1,909 inside `ior-hard-write`.  Host `perf` attributed
19.07% of samples directly to `cxl_memsim_v2_fence`; CQ wait still dominated
the client accounting.  Later diagnostic runs r100--r102 changed QEMU's
pending-fence bookkeeping and reduced the request count, but did not establish
a repeatable IO500 improvement.  The attempted r103 QEMU-side persistence
pipeline failed before IO500 and exposed wire-order coupling.  These runs are
diagnostic evidence only, not accepted candidates.

The resulting decision is a hard implementation boundary: **do not change
CXLMemSim, QEMU, the guest-visible CXL ABI, cache-line completion, BI behavior,
or any hardware-adapter scheduling to make LegoFS faster.**  The experimental
per-hart and pipeline changes are reverted.  Every Task-7B result must record
the unchanged platform binary hashes; a different QEMU or CXLMemSim hash makes
the result ineligible.

The amplification is instead treated as a LegoFS protocol defect.  Ordinary
POSIX mutation currently couples visibility to a foreground durable barrier
too often.  Task 7B implements the already approved V/D model inside LegoFS:

1. A writer prepares immutable payload and metadata, closes admission for new
   writers, waits existing writers out, and obtains the provider's required
   coherence/order proof.  It may then publish V without waiting for D when
   the selected provider profile permits it.  It must not manufacture that
   proof from release/acquire alone.
2. Provider profiles remain explicit:
   `COHERENT_SEAL_NO_WRITEBACK`, `COHERENT_SEAL_NEEDS_WRITEBACK`, and
   `D_BEFORE_V`.  The V path never adds an unconditional persistence
   flush/drain.  A profile-specific coherence writeback is permitted; a
   persistence drain is waited only by D-requiring operations.
3. Data extents are immutable after publication.  Non-overlapping payload
   prepare/persist work is not serialized by a whole-file lock; only conflict
   resolution and final `FileVersionRecord` publication are ordered per file.
4. A per-FileAuthority persistence worker advances a continuous durable prefix
   in batches independent of semantic sharding.  A host persistence domain may
   aggregate SEALED receipts from same-host writers.  Metadata WAL records,
   lifecycle state records, allocator records and payload dependencies share
   one dependency-closed durable group instead of issuing independent
   per-operation barriers.
5. `fsync`, `fdatasync`, `O_SYNC`/`O_DSYNC`, clean restart and explicit sync
   wait for the target operation's complete durable dependency closure.
   Ordinary write, create, rename, link and unlink may return after V; unlink D
   remains a reclaim prerequisite.  Recovery discards the volatile suffix,
   accepts each authority's own continuous durable prefix and accepts a
   cross-authority transaction only when its commit is dependency-closed, then
   rebuilds runtime state with V=D.
6. Checkpoint and compaction are background work.  Foreground checkpoint
   stall/wait must be zero.  Timeout is never durability, fencing, safe reuse,
   or request/lane reclamation evidence.

The first code increment must instrument the existing protocol before changing
semantics.  Export, per IO500 phase and authority: logical mutations, published
V, durable D, V-to-D lag, foreground D waits and time, persistence batches,
operations and bytes per batch, WAL/state/allocator/payload records per batch,
provider barriers, checkpoint waits, and dependency-closure waits.  The sum of
exclusive client buckets must reconcile to phase wall time; nested intervals
must be labelled non-additive.

The first syscall-first instrumentation increment is exercised by
`task7b-vd-instrumentation-2c1s-tiny-r110`. All 13 tiny phases completed,
`mpiexec` returned zero, integrity verification reported `[OK]`, and the run
had zero coherence timeout or protocol error. The unchanged D-before-V path
reported 668 logical mutations, `V=D=668`, zero V-to-D lag, 551 semantic
batches, and 29.783830 seconds of aggregate foreground dependency-closure
wait (44.6 ms per successful mutation). Recovery persistence remained badly
fragmented: the metadata WAL used 358 barriers for 472 records and the
lifecycle log used 366 barriers for 366 state frames. The exact LegoFS
RangePersistProvider boundary observed only 15 calls, but they consumed
45.992825 seconds; 9 were allocator/provisioning calls and 6 were payload
calls. Foreground checkpoint wait was exactly zero. These counters establish
the next implementation target: authority-local dependency batching and
provisioning amortization inside LegoFS, not a QEMU or CXLMemSim change.

Implementation is vertical and syscall-first:

1. wire the V/D receipt and counters through the existing write/create/unlink
   syscall path without changing behavior; pass unit/recovery tests and fresh
   `2C1S tiny` with nonzero counters;
2. batch metadata-WAL and lifecycle-state persistence while retaining
   D-before-V, proving fewer barriers with identical recovery behavior;
3. enable V-before-D only for a capability profile whose coherence proof is
   implemented and tested, and keep the conservative `D_BEFORE_V` fallback;
4. make `fsync`/`fdatasync` wait on the precise file-version dependency rather
   than draining unrelated authorities or the whole region;
5. run the smallest affected `2C1S` IO500 phase after every increment, then
   paired tiny runs under the declared rMAD rule, before 4/6/10-client scale.

Acceptance requires all 13 tiny phases, `invalid=false`, verifier `[OK]`,
nonzero changed-path evidence, zero TCP/socket serving fallback, zero
foreground checkpoint wait, correct crash recovery at every injected V/D cut,
and unchanged platform hashes.  A lower fence count without improved syscall
wall time and a dependency-closed recovery proof is not an optimization.

### Exit gate

- The exact payload first passes a fresh `2C1S tiny` CXL preflight with all
  changed-path counters nonzero and all forbidden-path counters zero.
- The complete `10C1S standard` result is valid, verifier-clean and reports
  every phase in GiB/s or kIOPS with elapsed time and aggregate scores.
- Every optimization included after that result has its own fresh `2C1S tiny`
  and smallest relevant `2C1S` phase result before any scale-out measurement.
- Paired comparisons obey the predeclared rMAD/improvement/regression rules;
  inconclusive noise is reported as inconclusive rather than improvement.

## 11. Final completion checklist

- [x] Payload-only rebuild is the normal iteration path.
- [ ] Every top-level task and every phase/operation increment has a unique,
      fresh `2C1S tiny` result bundle from its exact payload.
- [ ] Every task's changed path has nonzero task-specific evidence; a passing
      old path or unused helper never satisfies a gate.
- [x] Retained single-authority syscall smoke passes after bootstrap TCP is
      closed (`task-rpc-cover-2c1s-tiny-r28`).
- [ ] 1/2/4/6/10-client CXL phase gates pass.
- [ ] 10C1S SCC is verifier-clean.
- [ ] Complete 10C1S standard is valid and verifier-clean.
- [x] Every currently exercised serving operation uses the CXL shared-region
      ABI (`task4-role-descriptor-2c2s-tiny-r37`).
- [x] CXL candidate constructs no tarpc filesystem listener.
- [x] Current syscall/IO500 TCP, legacy, Blob, fallback and LegoFS host-forward
      counters are present and zero in r59.
- [ ] Queue identity/count invariants hold per process and lane.
- [x] Two-server current locality operations use descriptor-role-validated CXL
      lanes (`task4-role-descriptor-2c2s-tiny-r37`).
- [x] Genuine cross-authority participant path completion is claimed only after
      the authority planner's PREPARE/COMMIT test passes
      (`task4-exact-clean-puts-2c2s-tiny-r59`); complete crash-atomic
      transaction semantics remain unchecked in Task 4D.
- [x] Every currently enabled recovery/control opcode exposes no TCP fallback:
      checkpoint and clean retirement (`r78`, `r80`) plus cooperative clean
      stop/restart authorization (`r87`, `r88`, `r90`, `r94`) use typed
      `RECOVERY_CONTROL` lanes. Disabled live-rebind, migration and physical
      takeover capabilities are not counted as implemented.
- [ ] Each future live-rebind, migration or physical-takeover increment adds a
      typed `RECOVERY_CONTROL` ABI and fault gate before it is enabled; it must
      not add a TCP serving implementation.
- [ ] Absolute GiB/s, kIOPS, elapsed times and scores are reported.
- [ ] Functional-model results remain labeled
      `physical_hardware_evidence=false`.
- [ ] No files are staged or committed without explicit user instruction.
