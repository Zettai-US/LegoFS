# I10：删除重复的 direct-read 映射位持久化

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P06、P07

## 假设

`direct_mapped` 是单调、durable 的 reuse guard。第一次把它从 false 改为 true 时必须在 mapping grant
返回前持久化；已经为 true 时，再为每个 read lease 持久化同一个状态没有新增 crash safety。

direct-write extent 在 writer grant/publish 路径已经持久化该位，因此后续 direct read 应只登记易失
read lease。server restart 会丢失 lease registry，但 durable guard 仍禁止物理复用；release ACK 也不会
清除该位。

## 修改

`acquire_read` 现在只在 `direct_mapped == false` 时更新 durable state 并执行 barrier。已标记 extent
仍执行完整 generation/state/bounds 校验、登记 lease、发出 grant/release trace，并保持 reclaim
fail-closed。

新增两条局部证明：

- Blob-published extent 的第一次 direct read 增加且只增加一个 barrier，后续读不增加；
- direct-write published extent 的第一次 direct read 也不增加 barrier，因为 publish 前已经持久化 guard。

## IO500 三次复测

```text
.cxl-bi-runs/I10-direct-read-noop-persist-bundle/result.json
.cxl-bi-runs/I10-direct-read-noop-persist-r2-bundle/result.json
.cxl-bi-runs/I10-direct-read-noop-persist-r3-bundle/result.json
```

| phase | I09 中位数 | I10 中位数 | 变化 |
|---|---:|---:|---:|
| IOR easy read | 0.061184 GiB/s | 0.091623 GiB/s | +49.75% |
| IOR hard read | 0.002643 GiB/s | 0.003853 GiB/s | +45.78% |
| IOR rnd4K easy read | 0.000238 GiB/s | 0.000352 GiB/s | +47.90% |
| MDTest hard read | 0.054936 kIOPS | 0.081475 kIOPS | +48.31% |
| IOR easy write | 0.011240 GiB/s | 0.011584 GiB/s | +3.06% |
| IOR hard write | 0.000446 GiB/s | 0.000434 GiB/s | -2.69% |
| MDTest easy write | 0.037247 kIOPS | 0.038443 kIOPS | +3.21% |
| MDTest hard write | 0.006804 kIOPS | 0.006988 kIOPS | +2.70% |

三个 I10 样本全部 accepted。首个样本完成 130 次 direct read；若保留旧逻辑会多 130 次 barrier，实测
正好省去这 130 次。三次结果均满足：

```text
pending_operations = 0
payload_checksum_scans = 0
forbidden_legofs_forward = 0
checksum/epoch/lease failures = 0
Blob/staging/legacy payload = 0
owned process residue = 0
```

完整回归同时通过：Python runner/checker 125/125；Cargo 中 `legofs-common` 163、`legofs-client` 26
（另 2 项按设计 ignored）、`legofs-intercept` 9、`legofs-server` 37，以及 8 项 multiclient/crash/reuse
集成测试。运行结束没有残留 server、IOR、MDTest 或 IO500 进程。

诊断 aggregate（仍为 INVALID）三次中位数由 0.031111 增至 0.035326，+13.55%。该值不作为正式
IO500 score；接受依据是四个读 phase 的一致提升、精确 barrier 消除和全部正确性门禁。

## 仍未解决

每次 read 仍有 acquire/release RPC 和 mmap/munmap。下一步不是继续删检查，而是把 immutable
publication descriptor 放入 coherent control plane，按 open/batch 缓存 mapping，并用 host epoch
承担 reclaim；generation 变化时再进入慢路径。
