# Nonblocking direct-mutation rollover model

This bounded TLA+ model separates two transitions that must not be conflated:

1. after applying the exhausted lane, catalog close and a captured authority-
   local QSBR grace make that lane unreachable and immutable;
2. only its dependency-closed durable prefix makes the physical lane reusable.

While the old physical lane remains `SEALED_PENDING_D`, a bounded free-pool
lane may receive a fresh generation and restore foreground progress. If the
pool is exhausted and persistence does not progress, the client receives
state-driven backpressure: timeout and retry counts never authorize reuse or
success.

The suite checks progress with deliberately unavailable persistence, eventual
safe physical reuse, bounded-pool exhaustion, and one-feature deletion
counterexamples. It is an abstract state-machine proof; Rust tests and QEMU+BI
IO500 remain the implementation and performance evidence.

Apply is now an explicit work counter, advanced by worker quanta capped at
`BatchLimit`. Foreground rollover has a separate `ForegroundLimit`; removing
that gate reproduces the old whole-lane synchronous work. The worker has
explicit weak fairness: deleting it admits an execution that retries forever
without advancing A. These are work bounds, not a proof of wall-clock latency
for a cache access or storage transaction. Production uses 32 records per
authority cohort and zero foreground rollover apply records.

`ProducerApplyCredit.tla` adds the missing producer lead bound: zero synchronous
foreground work alone does not prevent waiting for an entire physical lane.
Every append needs credit from A, with production `V - A <= 64` and authority
batches of at most 32. A denied producer drops admission and all mutation guards
before waiting. A progresses independently of payload D; only D plus grace can
authorize physical reuse. The model uses weak fairness, not a wall-time bound.
`run-producer-credit.py --output-root /path/to/results` checks the positive case
and five individual deletions: unbounded lead, retained admission, A waiting for
D, unbounded worker batches, and reuse before D. The model hash for these six
passing checks is `5c52dfc00ab08409716c6c7ae22fb9063ad21f91ab211175e91c107f6f53cfd1`.

`ApplySnapshotRetry.tla` separately checks that an authority reader defers a
changing root instead of latching a false failure, without applying evidence
before validation. `run-snapshot-retry.py --output-root /path/to/results`
checks the positive model and both expected deletion counterexamples.

`OwnerReapRace.tla` checks the graceful teardown/reaper lifetime boundary:
take the lane pin, recapture the exact requester, retain the pin through
inspection/drain/retirement, and never reuse without D plus grace. Its
`run-owner-reap.py --output-root /path/to/results` checks the positive model
and three single-condition counterexamples. The Rust regression suspends
teardown at apply admission while an earlier pin holder retires the lane.

`BakeryWaitCheckpoint.tla` refines the waiter's admission boundary for a slow
live ticket holder. Observation count is scheduling work, not invalid-state
evidence. Checkpoints preserve the ticket and check the gate; only peer
release permits entry, and real cancellation clears only the waiter's ticket.
`run-bakery-wait.py --output-root /path/to/results` checks the positive case
and six missing-condition counterexamples. The Rust test forces 1,000,000
observations while a legitimate holder is paused, then checks progress after
release and separate gate cancellation. This is not a complete bakery proof
or a wall-time bound: progress assumes a live peer and scheduler fairness.

`ReaderGraceAdmission.tla` covers another resource cycle found at 9/13 in
10c standard easy-delete: ordinary dispatch owners wait for reader grace,
while a protected readdir's base SQ/CQ request needs ordinary admission.
One bounded read-progress slot breaks that cycle without dropping the reader
epoch. It is separate from the receipt slot: a reader's CQ can wait for a
persistence cut that still needs receipts. Read admission lasts through CQ;
receipt admission ends at ledger acceptance, as before. Production rotates
the scan after the last reserved reader, with O(registered lanes) sweeps.

`run-reader-grace-admission.py --output-root /path/to/new-results` passes the
positive case and six expected counterexamples (missing reader/receipt reserve,
shared reserve, missing reader protection, unbounded read slots, missing reader
fairness). Model hash:
`a865ab554e59d558b38e8af0be5b5bf3157f33659eb4bdd39d9b21fa6fb14a17`.
The model is a finite saturated dispatch wave with two readers and two receipts,
not a whole-filesystem or wall-clock latency proof. Native CXL tests reproduce
the old starvation with a real reader marker and exhausted general/receipt
pools; test ordinary-SQE deferral, one read slot through CQ, and independent
receipt progress. The old case times out; all five corrected admission tests pass.

`AsyncDispatchBudget.tla` replaces opcode-specific dispatch reserves with a
budget for runnable future polls. A wait for D may depend on a client's commit
CQ before that client can enter its physical persistence handoff and send a
receipt. A receipt-only reserve does not admit that commit. Likewise, waiting
for reader grace or for CQ publication must not retain execution credit. The
production `with_execution_budget` reacquires the same bounded semaphore before
every continuation and drops it on Pending/Ready. `ActiveLane::busy` still owns
the single request through CQ publication. The configured dispatch worker count
now bounds simultaneous dispatcher polls; pending asynchronous operations can
exceed the former end-to-end permit count and are bounded by registered lanes.
Queue storage, allocator limits and background apply credit remain unchanged.
No reader admission, payload ownership or persistence condition is released
with an execution credit. Backend I/O retains its own resource limits; this
model does not treat a spawned I/O job as CPU execution inside a future poll.
Progress assumes fair scheduling and eventual completion of real external
dependencies; it is not a promise to complete a missing receipt by a deadline.

`run-dispatch-budget.py --output-root /path/to/new-results` checks this design,
held-credit counterexamples (including the former reader/receipt reserves),
and missing receipt/grace checks. The real CXL regression delays CQ publication,
keeps a protected reader admitted, queues a second request on that same lane,
and proves an independent ordinary request prepares using the unchanged one
execution credit. Continuation and cancellation tests check the budget's
reacquisition and release boundaries. The earlier `ReaderGraceAdmission` model
remains a historical explanation of the reserve design, not the current policy.

`CatalogGrantProgress.tla` covers exact cancellation after a prepublication
catalog collision, release of the captured reader before waiting for membership,
and the unchanged peer lane. `run-catalog-grant-progress.py` checks positive and
missing-condition cases. It maps to `finish_directory_grant`,
`cancel_directory_grant`, `wait_direct_metadata_membership`, and the regression
`rejected_catalog_publication_cancels_only_its_pending_grant`.

`run-native-metadata-progress.py` checks three complementary finite models:
`TerminalRecordCredit` reserves a future terminal record for every created OFD,
so unrelated unlinks cannot strand its close; `RootVisibilityCut` permits reads
of an unchanged key while another key's future records are prepared, while
requiring the future-version and final-cut checks; `RetirementCollision` rolls
back an unacquired local retirement reservation and reports a colliding live
catalog owner as pending. The latter is the pre-claim boundary in
`begin_lane_retirement`, not a replacement for the existing D/grace retirement
models. Its regression proves the claim can be acquired after the peer finishes.
Neither publishing a new cut nor elapsed time permits premature physical reuse.

`run-rollover-completion-wait.py` refines capacity progress after native giga
measurements found 1,509--4,424 resubmissions and 52.5--146.8 aggregate seconds
of backoff in individual 1C/2C cases. `RolloverCompletionWait.tla` keeps one
request parked on its exact generation, releases poll-scoped dispatch credit,
and wakes only after an A/catalog/grace/fresh-generation progress epoch. The
positive case and seven deletion cases pass: duplicate client submission,
parked credit, missing grace, time-authorized grant, reuse before D, waiting for
D before a free-generation handoff, and missing wakeup are each rejected. This
model reuses the existing rollover safety order and focuses on completion
delivery; it does not prove physical cache coherence or bound transition time.

`CrossLaneReadyCohort.tla` models three continuously ready SPSC lanes entering
a rotating authority cohort of at most two lanes. It requires each lane's
records to remain in prefix order, every reply to follow apply, the global
cohort bound to hold, and every ready lane eventually to progress. The runner
checks the positive model plus deleted bound, lane-order, reply-order and
rotation cases. This model covers scheduler admission; the existing lifecycle
and rollover models retain the V/D, grace and physical-reuse obligations.

```sh
python3 run-suite.py --workers 8 --output-root /path/to/results
```

## Fixed directory responses and first-version receipt ownership

`run-directory-pages.py` checks `DirectoryPageProgress.tla`: the base changes
between chunks, a walk can be abandoned/replaced, and stale identities or
offsets cannot consume the current snapshot. Removing immutable capture or
exact continuation validation yields counterexamples. The implementation maps
to `DirectoryReadCursor::page` and `CxlServingClient::read_directory_base`.
Dispatcher integration mutates names between pages; client integration runs
two overlapping walks through real SQ/CQ. Each lane retains one captured
directory, replaces it on a new start and frees it at the tail or lane
retirement. The original read admission spans all chunks and the overlay
merge. This is the existing base snapshot scope, not a multi-directory
transaction.

`run-first-version-receipt.py` checks `FirstVersionReceipt.tla`: a direct-created
OFD may publish its first small FileVersion only until ordinary write submission
begins. After fsync and a partial overwrite, close uses the authority's exact
COW disposition. Removing this transition produces an orphan receipt.
`ServingClient::begin_authoritative_write` and
`CxlServingClient::direct_first_version_eligible` implement the irreversible
transition; the OFD pin and terminal reservation remain until normal close
handoff. The real client regression writes4096 bytes, fsyncs, overwrites1489
bytes, closes, checks balanced receipt/dependency counts and verifies both the
changed prefix and untouched suffix. This model addresses eligibility; separate
receipt range, BI, provider and durable-prefix proofs remain required.

The first-version regression also covers an empty file extended through both
`truncate(path)` and `ftruncate(fd)` before its first write. EOF publication and
data-layout assignment are separate states. Truncate irrevocably demotes the
matching inode's local direct OFDs before authority submission, including path
aliases; a write with no assigned layout chooses the existing adaptive first-write
geometry. `FirstVersionReceipt` now checks fsync and both truncate entry points,
with five negative controls for stale first-version privilege and inferring a
layout from nonzero EOF. It abstracts authority COW persistence and does not prove
all sparse-file operations or concurrent rename semantics.

`AuthorityIdleWaitMode` changes only scheduling after an empty/blocked scan.
Both timer and cooperative modes are stuttering steps in the existing progress
models: no wait authorizes completion, credit, grace or reuse. The actual blocked-CQ
ownership regression runs both modes. Default timer scheduling bounds the QEMU
adapter's empty-load traffic; native selection is explicit and separately records
cumulative idle wait count/time every five seconds. Those snapshots omit the final
partial interval and overlap overall runtime, so they are not exclusive phase CPU
costs. Native Tokio calibration measures the actual timer granularity; a nominal
microsecond sleep is not an asserted microsecond detection bound.

`ReadyCommitGroups.tla` models the existing group queue's atomic empty/leader
transition, bounded captured cohort, and commit-before-reply. Requests already
queued make progress without needing another arrival. Its four cases include
lost-wakeup, unbounded-cohort and premature-reply counterexamples. The production
change removes each leader's unconditional1ms timer in the create/write/remove
enqueue functions; one cooperative scheduler turn admits already-runnable peers,
then the existing bounded drain runs. New arrivals during commit join the next
ready cohort. No queue, slot, WAL, D, or acknowledgement bound is relaxed.
The paused-Tokio-clock regression uses two real producer lanes and the actual
read barrier/group coordinator: the old path necessarily advances virtual time
by1ms; the ready path advances it by0 and still uses one create group containing
both requests and one WAL barrier. This is timer dependence evidence, not a
claim that physical storage work takes zero wall time. Global store serialization
and real pending receipt/grace waits remain separate limitations.

`WriteSetAcknowledgement.tla` covers deferred-cut write-set retirement. A dirty
entry carries a process-unique mutation token; cloning preserves tokens, and
mutating either branch allocates a new token. Only a successful state-log append
and any required checkpoint queues acknowledgements for that cut's tokens.
The next `LifecycleStore::lock_state` drains them and removes a dirty key only
on exact token equality. Completion does not reacquire `state` under
`durability_cut`, so the existing lock order stays intact. Acknowledgements merge
in commit order, not token-number order: a resumed older snapshot may legally
follow a dependency-independent arena-grant projection. These are transient
bookkeeping tokens, not serving generations or persistent identities; map/set
serialization and the state-log codec are unchanged. They never advance D or
retire a payload/reader lease.

The previous deferred path cleared dirty keys on its captured copy but kept
historical keys dirty in runtime. Native audit measured107.1s of delta computation
and35.96s of snapshot cloning versus8.85ms of state-log fsync in one1C case.
The real regression reproduces retained historical keys, then verifies late
same-key/different-key writes survive acknowledgement and recovery. A second
regression mutates a cloned cut and runtime independently and verifies the cut
cannot acknowledge the other branch. The model checks overwrite, cloned-branch
and ABA schedules plus generation deletion, early acknowledgement, branch-token
collision and value-only-retirement counterexamples. The pinned runner is
`run-write-set-acknowledgement.py`; raw r1 preserves an early-ack model assignment
error, corrected in r2. This closes write-set acknowledgement safety; full snapshot
cloning remains a separate measured cost, not something this change eliminates.
