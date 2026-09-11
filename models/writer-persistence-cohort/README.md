# Writer persistence cohort model

`ThreadExitStack.tla` checks a worker's final software teardown: musl's exact
RISC-V `munmap(self stack) -> exit` sequence must not enter an interceptor C
epilogue or a second stack-using trampoline. Both ECALLs are left unchanged by
fixed-manifest and dynamic discovery after bounded full-byte recognition.
Ordinary munmap/exit calls retain their hooks. The paired native process probe
observes actual thread retirement through `/proc/self/task`, not merely a flag
written before the worker returns; a supervisor captures fatal wait status.
`run-thread-exit-stack.py --output-root <path>` checks three positives and three
deletions (unmap epilogue, exit entry, blanket bypass). Model hash:
`43c40d298a57ea74c78fd152f84648616c33257143b180bc821b117a434a4fe6`.
This is a bounded stack-lifetime model, not a proof of arbitrary syscall
interception, hardware protocols or persistence after process failure.

`MetadataWalTail.tla` checks a WAL-backed truncate's final metadata after-image.
Its candidate quarantine, tail-zeroing and layout retirement remain durable;
only final attributes and replay cursor defer together to a real lifecycle cut.
Joining unrelated idle peers' future receipts at this tail forms a reply/receipt
cycle. Before-frame crash replays retained WAL, after-frame crash uses the paired
attributes/cursor, and checkpoint must seal the lifecycle metadata tail before
namespace snapshot/WAL compaction. Runtime V-before-D uses the named deferred
API; D-before-V and startup replay retain the original synchronous API.
`run-metadata-wal-tail.py --output-root <path>` checks four positive scenarios
and six deletion witnesses (tail independence, WAL, layout durability, paired
after-image, unrelated D and checkpoint frame). Hash:
`f4308834b1675ce652ee9d9f60f557a11aeeeb2293743a797255749f905ff8ac`.
This does not relax real truncate data persistence or prove all destructive
operations nonblocking; the observed empty-result truncate tail is isolated.

`ReceiptDisposition.tla` checks the reply-to-receipt boundary: a fresh deferred
generation requires its exact receipt, whereas a server-materialized/persisted
COW or post-D replay does not create another dependency. The v23 LegoFS reply
wrapper carries this status without changing durable operation records; older
operation-only legacy replies cannot authorize skipping persistence. The model
checks completion and both deletion failures (orphan receipt, false persistence).
`run-receipt-disposition.py --output-root <path>` records the verdicts and hash.

`CowRetirement.tla` separates new COW visibility from the replaced physical
generation's retirement. Waiting for the old receipt inside COW forms a cycle
with the application's later flush. COW instead retains the old payload and
receipt identity and records the retirement at the new layout epoch. Only
completion of that exact D prefix and read grace authorize physical retirement;
an older captured cut and a state append before packed runtime completion do
not. Reaping has a fixed work quantum (64 in production). The queue is ordered
under the authority state lock, with a generation set for O(log R) release
checks; the cut completion only publishes a watermark and never locks state.
`run-cow-retirement.py --output-root <path>` passes the positive model and six
single-condition deletion witnesses, including the original wait cycle.
Hash: `1a66bc0a23997384e617a0e45be2b4a585351777e7701362e094f3b89b0be77a`.
This is a software ordering/work proof, not a wall-time or hardware guarantee.

`PayloadCredit.tla` refines the software work/admission boundary. Reserved-
through-receipted work is byte-bounded independently of job slots. A partial
budget denial joins the existing exclusive application-admission drain: wait
for an already admitted peer to enqueue before capturing the cut and issuing
Flush. Completion, not a flush request or clock, restores credit. Production
caps reservations at 4 MiB / 64 jobs; the current unreserved write window is
separately bounded to 4 MiB. Concurrent exclusive attempts preserve the existing
fail-closed behavior; this finite success model assumes a live admitted peer
and weak-fair workers, not arbitrary successful concurrent exclusives.
`run-payload-credit.py --output-root <path>` checks the positive model plus five
deletions (byte bound, pressure flush, peer quiescence, receipt credit boundary,
and clean). Hash: `df6b7e232853ebe41322cab4d39832f1900c357997a309c2326419794fe8c91a`.
It proves work/accounting bounds, not a wall-time or physical hardware guarantee.

`OrderingAgentPending.tla` separately checks an inherited private provider
assumption: detaching its global pending queue is not completion. With two
active harts, a second hart can capture the first's work and the first can
return early while that flush remains in flight. A single active hart excludes
this interleaving; dropping a provider or ignoring failure still fails safety.
`run-ordering-agent.py --output-root <path>` checks both positive cases
(hypothetical per-agent/two and actual global/one) and three expected negative
cases. The IO500 guest execution contract uses `nr_cpus=1` and verifies possible
and online CPU sets before running. This finite model does not certify physical
durability, the entire provider, official CXL, or a generic architectural FENCE
as persistent; it establishes only the bounded completion-bookkeeping property.

This bounded model isolates the writer-host persistence contract used by the
LegoFS V-before-D data path. A software cohort may contain distinct DAX
mappings in one provider persistence domain. The required sequence is:

1. revoke every writer and write-capable alias, then seal the payload immutable;
2. validate every sealed job and range;
3. clean immutable payload ranges in one CPU-bound ordering agent while
   application admission remains open;
4. capture the fsync cut and close process-local application admission;
5. wait until each affected CXL lane has balanced SQ/CQ cursors, then acquire
   its generation-bound handoff;
6. execute one host-local provider drain on the same ordering agent for all
   retained cleans;
7. release mappings, then release the lane handoffs;
8. submit per-job receipts and advance only the continuous authority-local D
   prefix;
9. let fsync return only after its captured cut reaches D;
10. permit physical reuse only after D.

A failed validation, clean, handoff, drain, or release produces no receipt for
any cohort member. A clean does not itself claim durability, and an unrelated
earlier provider fence may only make immutable bytes durable sooner. The final
drain must still run on the same RISC-V ordering agent as the retained CBOs;
the implementation therefore binds the dedicated worker to one CPU and fails
closed if that binding cannot be established. The suite checks success and
failure safety, success liveness, and one negative configuration per required
feature.

`WriterMappingAccess.tla` refines clean into individual block operations and
models a peer cell's segment-wide page-table protection update as an interval.
Holding the packed segment's admission/protection mutex for one cell's clean
excludes the transient inaccessible mapping; deleting the exclusion produces
`CleanAccessNeverFaults`. This guards the protection race identified while
investigating the smoke's CBO page fault. The guard ends before handoff/drain/receipt
waits, while CPU affinity persists through the final drain. The subsequent
end-to-end smoke failed on a separate platform race, so mapping exclusion
does not constitute a passing end-to-end persistence result.

`DrainSnoopRace.tla` captures the observed QEMU late-PUTM/dirty-downgrade race,
including a subsequent invalidation. The old predicate rejects a valid newer
S holder; the corrected release sends at most one PUTS retry and never drops
a directory-tracked S holder. It checks data preservation, holder agreement,
at most two release requests, and eventual completion. Wire-level QEMU tests
separately require unexplained InvalidState and I/O errors to fail closed.

`ExclusiveReleaseResponse.tla` models a clean E PUTS overtaken by an E-to-S
downgrade, including a further peer epoch advance. The unchanged E-response
contract requires an exact successor epoch. Rejection must happen before
holder removal; a pinned rejection can be replayed and followed by current-S
PUTS. `run-exclusive-release.py --output-root <path>` checks the corrected
model and an expected counterexample with precommit validation removed.
This is a bounded functional release model, not hardware certification.

`FenceWorklist.tla` checks the QEMU implementation's exact index of valid M
holders. Index membership follows grants, upgrades, release and snoop state
changes under the same cache lock; local additions are excluded during drain.
The positive case proves completion, no lost dirty data and visits bounded by
the captured M-holder count. Four single-condition deletions expose missing
grant/snoop indexing, missing operation exclusion and missing release writeback.
This is an internal data-structure refinement, not a new CXL wire operation,
architectural fence rule or hardware-persistence certification.

```sh
python3 models/writer-persistence-cohort/run-fence-worklist.py \
  --output-root target/model-checks/fence-worklist
```

```sh
python3 models/writer-persistence-cohort/run-drain-snoop-race.py \
  --output-root target/model-checks/drain-snoop-race
```

```sh
python3 models/writer-persistence-cohort/run-mapping-access.py \
  --output-root target/model-checks/writer-mapping-access
```

Run it with:

```sh
python3 models/writer-persistence-cohort/run-suite.py \
  --output-root target/model-checks/writer-persistence-cohort
```
