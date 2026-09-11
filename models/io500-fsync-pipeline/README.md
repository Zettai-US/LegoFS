# IO500 fsync persistence pipeline model

This bounded TLA+ model asks one narrow question: which mechanisms are needed
to preserve exact payload durability and `fsync()` semantics while a writer
overlaps work on extent `i+1` with persistence of sealed extent `i`?

The positive pipeline deliberately excludes the current endpoint-wide
persistence handoff: process-wide admission closure, endpoint call-gate
ownership, all-lane drain, request/grant, and authority polling suspension.
It instead requires immutable extents, non-aliasing payload ranges, a disjoint
control range, queue happens-before, persistence-fence-backed receipts,
continuous D publication, exact fsync cut capture/wait, and recovery from D.

`scripts/run-suite.py` runs positive safety and liveness checks, checks the
current superset, and removes every pipeline feature once.  Every deletion must
produce its expected invariant counterexample.  This establishes bounded,
inclusion-minimality in the modeled mechanism universe; it is not an unbounded
proof or evidence that a provider implements the assumed CXL coherence and
persistence contract.

Run heavy checks on the designated build server:

```bash
python3 scripts/run-suite.py \
  --workers 16 \
  --output-root /path/to/target/results/legofs-io500-fsync-formal/run-name
```

The pinned TLA+ Tools jar is downloaded into `.tools/` and verified by size and
SHA-256.  The cost section makes a separate result explicit: pipelining alone
has a two-stage speedup ceiling of 2x.  Larger gains require reducing P itself
(dirty bytes, cache-block operations, persistence fences, receipts, or
metadata work), not merely overlapping the same work.
