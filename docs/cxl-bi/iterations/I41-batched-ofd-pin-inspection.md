# I41: batched direct-OFD pin inspection

Status: `IMPLEMENTED; DIRECTIONAL PERFORMANCE ACCEPTED; QUALIFICATION BLOCKED`

Date: 2026-09-04

## Root cause

Final unlink and deferred reclaim called
`DirectOfdPinInspector::has_active_local_pin(file_id)` once for every candidate
inode. The CXL implementation responded to each scalar query by scanning every
active `CLIENT_FS` lane and every direct-OFD slot while the namespace lock was
held. At 10 clients this formed an inode x lane x slot serialized CXL-read
loop, not an RPC or hardware failure.

In the pre-change run `placement-route-restore-v118-10c1s-tiny-r2`, the
212.582-second `mdtest-easy-delete` phase issued 152,654 GETS and 152,432 PUTS
in the pin-table ranges. That is 305,086 of 331,164 phase CXL requests
(92.125%). The count includes the still-active preflight `CLIENT_FS` lane 11 as
well as rank lanes 0 through 9. The run hit its 600-second global bound during
`mdtest-hard-delete`.

## Change

The inspector now returns one process-DRAM set of active local inode IDs:

```text
publish every namespace tombstone in the remove group
  -> scan each active CLIENT_FS pin table once
  -> classify all retained final inodes by HashSet membership
  -> reclaim only unpinned inodes
```

The deferred reaper uses the same one-snapshot-per-invocation rule. A torn,
odd-sequence, stale-generation, or otherwise unreadable lane rejects the whole
snapshot; the caller treats every candidate in that batch as pinned. No
snapshot survives a remove group or reaper invocation. This preserves the
provisional-pin/open-unlink proof and changes neither CXL hardware semantics,
the serving ABI, nor durable formats.

## Verification

Remote checks on `vlm-server` passed:

- the new three-inode grouped-unlink test observes exactly one inspector call;
- injected snapshot failure keeps all three inodes pending, and one later
  successful reaper snapshot reclaims them;
- the existing live-pin unlink/release test passes;
- `cargo fmt --all -- --check` passes;
- all 73 `badfs-server` unit tests and its integration/doc tests pass.

A 2C1S QEMU/CXL tiny gate completed all 13 phases with MPI `rc=0` and clean
lifecycle residue. The full 10C1S run
`batched-ofd-pin-v119-10c1s-tiny-r1` then completed all phases:

| phase | result | elapsed |
|---|---:|---:|
| `ior-easy-write` | 0.000172 GiB/s | 57.362 s |
| `mdtest-easy-write` | 0.043887 kIOPS | 5.150 s |
| `ior-hard-write` | 0.000026 GiB/s | 23.621 s |
| `mdtest-hard-write` | 0.019374 kIOPS | 54.904 s |
| `find` | 0.012253 kIOPS | 93.981 s |
| `ior-easy-read` | 0.000464 GiB/s | 21.396 s |
| `mdtest-easy-stat` | 0.984197 kIOPS | 1.696 s |
| `ior-hard-read` | 0.000233 GiB/s | 2.296 s |
| `mdtest-hard-stat` | 0.121478 kIOPS | 10.020 s |
| `mdtest-easy-delete` | 0.008019 kIOPS | 21.912 s |
| `mdtest-hard-read` | 0.039443 kIOPS | 27.505 s |
| `mdtest-hard-delete` | 0.038840 kIOPS | 109.028 s |
| `ior-rnd4K-easy-read` | 0.000111 GiB/s | 2.704 s |

The tiny score is `BW=0.000148 GiB/s`, `IOPS=0.044473 kIOPS`, and
`TOTAL=0.002564 [INVALID]`. Tiny is a short semantic smoke profile, not a
leaderboard result.

## Causal performance result

For the targeted easy-delete phase:

| metric | v118 scalar scan | v119 batch snapshot | change |
|---|---:|---:|---:|
| elapsed | 212.582 s | 21.912 s | 9.702x faster |
| reported rate | 0.003002 kIOPS | 0.008019 kIOPS | 2.671x |
| pin GETS | 152,654 | 7,965 | -94.783% |
| pin PUTS | 152,432 | 7,733 | -94.927% |
| total pin requests | 305,086 | 15,698 | -94.855% |
| pin share of phase CXL requests | 92.125% | 64.670% | -27.455 pp |

Twenty-seven trace-observable whole-snapshot intervals account for at least
18.433 seconds (84.1%) of the new easy-delete wall time. The batching change
therefore removes the diagnosed multiplicative bug, while the same scan remains
the next primary delete bottleneck. Earlier phases are not used as protected
performance conclusions from this one directional sample; rigorous acceptance
still requires paired runs and the specified median/rMAD rule.

## Qualification boundary

All ranks reported `blob_tcp_bytes_after_cxl_ready=0`; TCP was used only for
bootstrap. Final inspection reported V=D and zero pending operations, pending
payload dependencies, pending arena slots, active read leases, and quarantined
extents. QEMU, CXLMemSim, Linux, OpenSBI, and U-Boot artifacts were unchanged
between v118 and v119.

The runner nevertheless marks both changed-path bundles failed at a post-run
evidence check: the `PLACEMENT_ROUTED` authority formula subtracts completed
writer-receipt items and then still requires authority-owned ranges for the
remainder. The exception is raised before `io500-verify` is invoked. Therefore
this record establishes complete syscall/MPI workload execution and causal
traffic reduction, but not verifier qualification, physical CXL evidence, or
an official IO500 score.
