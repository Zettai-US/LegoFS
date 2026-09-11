# Arena grant progress model

This finite-state model captures the 10-client IO500 progress cycle found in
the direct-write arena path. One client has already published a file version
whose writer receipt is intentionally retained until the workload boundary;
another client then needs a durable private arena grant before it can finish
the remaining write. If grant persistence joins the open payload durability
cut while holding the storage executor, neither side can make progress.

The required rule is `DEPENDENCY_INDEPENDENT_GRANT_CUT`: persist only the
recovery state needed to quarantine the returned private grant. It must not
absorb unrelated visible file versions or advance their durable prefix. The
model checks both liveness and the safety invariants that a returned grant is
recoverable and every durable file prefix is receipt-closed.

Run with the repository-locked TLC artifact:

```sh
python3 run-suite.py --output-root /tmp/arena-grant-progress
```
