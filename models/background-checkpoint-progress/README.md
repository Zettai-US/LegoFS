# Background checkpoint progress model

This bounded TLA+ model isolates the standard-IO500 progress cycle found with
large legacy write windows under `placement-routed` persistence. A client
publishes V, but batches its writer-host persistence receipts until a cohort
is full. If a periodic checkpoint occupies the only storage executor while it
waits for that open V/D cut, the later commits needed to fill the cohort cannot
run and D cannot advance.

The production rule is deliberately small: a background compactor may consume
an already closed `V=D` cut, or skip and retry later. It may not force or wait
for external durability evidence while owning serving progress. Explicit
`fsync`, `sync`, recovery, and clean-stop boundaries retain their exact D wait.

`run-suite.py` checks the nonblocking rule for safety and liveness, then removes
the rule and requires TLC to find the blocking design's deadlock/liveness
counterexample. This is a bounded protocol proof, not provider or physical CXL
evidence.
