# I31：由 writer 建立新范围的持久零基底

状态：`ACCEPTED`
日期：2026-08-16

## 问题

owner 已在私有 DAX candidate 中写入数据，并在 close/fsync 时对整段物理 run 完成 persistence fence；但对
尚未使用的逻辑范围，server 仍再次清零未写区间并再次 persist 整个 extent。相同 payload 因而发生两次
materialization/persistence。

## 修改

- client 仅在本地已知 `range.start >= visible_size` 时，把新取得的 owner-private candidate 整段清零，再写入
  application dirty bytes；清零不分配临时 `Vec`；
- 原有 close/fsync fence 同时持久化零基底和 dirty bytes，并随 commit 携带 `zero_initialized`；
- server 在锁内以当前已发布状态为准：只有 `previous == None && writer_persisted && zero_initialized` 才直接
  publish；如果已有 generation，提示失效并执行原有 COW；
- 未带 writer persistence fence 的清零提示被忽略，server 仍执行 acquire/zero/persist；
- allocation、ownership、visibility、BI reclaim 和 persist-before-publish 顺序均未增加新状态或 RPC。

这不是 IO500 特判：规则只依赖“未使用逻辑范围”和已有 lifecycle 状态。

## 固定 hard-smoke

10 client QEMU + 1 server QEMU、MPI 10 ranks、每 rank 16×47008 B。三次结果：

| 指标 | I30 中位数 | I31 三次 | I31 中位数 | 变化 |
|---|---:|---:|---:|---:|
| IOR-hard write | 1.3567 s | 1.2564/1.1815/1.1713 s | 1.1815 s | -12.91% |
| write GiB/s | .005779 | .006265/.006525/.006742 | .006525 | +12.91% |
| server prepare | .428653 s | .361210/.361287/.336742 s | .361210 s | -15.73% |
| server commit total | .802301 s | .636740/.639998/.605011 s | .636740 s | -20.64% |
| payload persist | — | .224629/.227751/.222591 s | .224629 s | — |

619 个 commit items 的 server payload persist 稳定为 159 次；I30 三次为 271/271/287 次。剩余 persist
只对应需要旧 generation 的 COW range，而新范围直接发布 writer 已持久化的 candidate。

## 全 phase tiny

一次 10c1s tiny 执行全部 13 个 phase并通过完整性检查。相对 I30 tiny：

- direct-write prepare：6.054776 → 5.451751 s（-9.96%）；
- payload persist：1.504733 → .705847 s（-53.09%）；
- lifecycle commit 总计：12.554534 → 11.568831 s（-7.85%）；
- IOR-hard write：12.8708 → 12.2759 s（-4.62%）；
- MDTest-hard write：2.7015 → 2.5465 s（-5.74%）。

tiny 使用 1 秒 stonewall，各 phase 工作量会变化，因此这里只用于全接口正确性和趋势检查，不作为固定性能
结论。

## 正确性

- `legofs-common` 213/213，`legofs-client` 43/43（另 2 个显式忽略）；
- 新用例证明 partial new range 可直接 publish/recover；stale client hint 遇到已有 generation 必须保留旧
  COW base；无 writer fence 的 hint 必须被忽略；
- 三轮 hard-smoke 和一轮 tiny 均 `status=passed`，IO500 integrity verifier 通过；缩时 smoke 按设计为
  semantic invalid，不能作为官方分数；
- Blob/staged/legacy/checksum payload path 为 0；timeout、protocol/delivery/server-copy error、pending、
  quarantine、active binding 和残留进程均为 0。

当前结果：

```text
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/hard-smoke/result.json
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/tiny/result.json
```

下一步应建立固定工作量的 IOR-easy、MDTest-easy/hard、find 分阶段测量，避免继续依赖 tiny stonewall 的
非固定样本。
