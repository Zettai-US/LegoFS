# Direct-mutation rollover model

This bounded TLA+ model captures the IO500 failure in which a client exhausts
an authority-issued direct-mutation lease, the authority replays that same
lease, and a finite retry counter converts an internal no-progress cycle into
`EIO`.

The positive model requires an explicit capacity signal, prefix application,
durability before physical reuse, catalog unpublication, a captured QSBR grace
period, a fresh lease generation, and state-driven backpressure. The runner
removes each mechanism once; every deletion must produce its named safety or
liveness counterexample. Timeout and retry-count-based ownership transitions
are intentionally absent.

Run the bounded suite with the repository's pinned TLA+ Tools jar:

```sh
python3 run-suite.py --workers 8 --output-root /path/to/results
```

This proves only the abstract finite state machine. Native tests and the QEMU
10c1s IO500 run remain the implementation and performance evidence.
