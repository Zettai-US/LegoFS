# Direct-Final Lifecycle Model

This is the Phase C bounded model for the proposed LegoFS direct-final path.
It uses P `2.3.2`, matching the version locked by the local 3FS
`specs/DataStorage` model, but contains no 3FS source and does not modify the
3FS checkout.

The model has one authoritative server, two owners, one stable file identity,
two logical ranges, three physical extents, and two operation IDs. It models
reserve, prepare, store, persist, commit, publish, read, retry/status, abort,
client death, server crash/restart, persist failure, rename, truncate, unlink,
fence, quarantine, reclaim/reuse, and stale stores. P scheduling provides the
bounded message delay/interleaving dimension. `LifecycleSafety` owns the
invariant verdicts; scenario machines do not stand in for the checker.

This is an abstract safety proof within a recorded finite bound. It performs no
file I/O, mmap, QEMU, CXLMemSim, CXL, or distributed consistency check.

## Run

Install an official .NET 8 SDK, then run:

```sh
DOTNET_BIN=/path/to/dotnet \
PHASE_C_OUTPUT_ROOT=/path/to/result-bundle \
./run-phase-c.sh
```

The runner restores the locked local P tool, compiles the model, explores 100
POS schedules for each positive testcase, requires the
`publish_before_persist` mutant to fail, replays the P schedule, and emits a
causally reduced `minimal-counterexample.jsonl` plus hashes.

The reducer only removes trace noise and reconstructs the violating extent's
contiguous state chain. P's monitor and replay schedule remain the correctness
and reproducibility authorities.
