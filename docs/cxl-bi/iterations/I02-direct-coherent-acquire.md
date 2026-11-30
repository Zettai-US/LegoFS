# I02：删除 direct payload checksum，显式取得 dirty cache line

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P16、P04

## 1. 结论

本轮已接受为下一轮基线。production lifecycle-direct 路径不再把 payload FNV 当成 coherence
条件；客户端、server seal、commit 和 publish 对 candidate 的完整扫描均已删除。server 在 persist 前
改为只对 dirty interval 相交的每条 64 B cache line 做一次显式 ownership acquire，使 BI 返回 client
持有的 dirty data。

64 KiB 1C1S write 的三次中位数从 13.230473 s 降到 3.848400 s，减少 70.91%，约 3.44 倍。
production payload checksum 为 0 B/0 次；dirty ownership acquire 为 65,536 B/1 次。严格的
`unmap < snoop < ACK < dirty completion < store success` 证明和精确 1,024 条 dirty line 关联保持通过。

## 2. 问题与主假设

I01 基线对每个 1 MiB candidate 至少执行四次完整 FNV：client、seal、commit 和 publish。hash
既不授予 ownership，也不能证明 stale mapping 已撤销、BI 已完成、extent 未提前复用或数据已持久。
证明 profile 又依赖 server checksum read 偶然触发 read-exclusive BI，因此不能直接删掉读取动作。

主假设：

> 删除 production payload hash，并在 seal 时只 acquire dirty interval 覆盖的 cache line，可以保持
> dirty handoff 与 publish 顺序，同时把 checksum 扫描量从 4 MiB/range 降到 0。

Primary metric 是 64 KiB write wall time 和 `payload_checksum_bytes`。read time、dirty BI 关联、
persist/commit/publish 顺序、fallback 与错误计数是 protected metrics。

## 3. 设计与正确性

- `LIFECYCLE_NO_PAYLOAD_CHECKSUM=0` 明确表示 production direct I/O 没有 payload observation tag。
- `BlockBackend::acquire_coherent_range` 是 coherence 动作，不返回或 hash payload。
- CXL/DAX backend 对 dirty interval 相交的每条 64 B line 执行一次 volatile load，再执行 acquire fence；
  其余 backend 保守地读取指定 interval。
- `store_direct` 在 writer 已 unmap 后执行 acquire，随后才允许 persist、commit、publish。
- Blob 路径仍计算一次 checksum，因为它同时承担显式数据搬运和兼容性完整性；本轮没有把 Blob 行为
  混入 direct profile。
- 可选非零 tag 仍可用于独立 integrity profile，但 production client 发送 0，server 不再重读 candidate。

本轮没有改变 linearization point、durability point、generation、op-id、read lease 或 extent reclaim：

```text
client unmap
  -> server acquire dirty lines
  -> BI dirty ACK/completion
  -> persist
  -> commit
  -> publish
  -> write success
```

## 4. 实现与计数器

修改：

- `legofs-common/src/backend.rs`：新增 backend coherence acquire，并实现 64 B CXL/DAX acquire。
- `legofs-common/src/lifecycle.rs`：移除 direct candidate 的重复 hash/quarantine 条件，增加
  `payload_checksum_{bytes,scans}` 和 `coherent_acquire_{bytes,ops}`。
- `legofs-client/src/lib.rs`：direct write 发送无-checksum 标记；direct read 只校验显式非零 tag。

新增状态机测试直接验证：一次 4 B dirty write 产生一次、覆盖 4 B 的 coherent acquire；从 seal 到
publish 的 payload checksum counter 不增加，最终数据仍精确。

实现中曾暴露 Blob fallback 的 checksum 计数归属问题，见
[`../issues/I02-blob-checksum-accounting.md`](../issues/I02-blob-checksum-accounting.md)。

## 5. 验证结果

host gate：

| 检查 | 结果 |
|---|---:|
| common/client/server library tests | 156 / 26 / 37 通过，2 ignored |
| `lifecycle_multiclient_history` | 3/3 通过 |
| lifecycle runner Python tests | 49/49 通过 |

1C1S 使用同一 candidate binary 连续运行：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T200715.970330Z-670515/result.json
  20260814T200809.841559Z-680112/result.json
  20260814T200854.481789Z-680347/result.json
```

| 指标 | I01 中位数 | I02 三次 | I02 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 13.230473 s | 3.860847 / 3.848400 / 3.700016 s | 3.848400 s | -70.91% |
| 64 KiB read | 4.963665 s | 5.113473 / 5.285970 / 4.618542 s | 5.113473 s | +3.02% |
| payload checksum | 未分项 | 每次 0 B / 0 scan | 0 | 目标达成 |
| coherent acquire | 隐含在 full read | 每次 65,536 B / 1 op | 65,536 B | 精确 dirty interval |

三次都通过 exact-byte oracle、1,024 条 dirty `SNP_DATA_INV`/64 B ACK/completion 精确关联、严格事件
顺序、无 fallback、无 BI error、无 pending state 和无残留进程。read 的 3.02% 变化未达到接受或回归
阈值，且不属于本轮目标。

## 6. 接受决定与下一问题

接受理由是：删除了没有语义责任的四次扫描，以显式且更窄的 BI ownership acquire 接管唯一必要的
coherence 动作；正确性证据没有放宽，write 获得大幅且重复可见的改善。

新的主瓶颈是 direct read 仍为 64 KiB 请求读取完整 1 MiB generation；I03 单独处理该变量。write
仍保留 1 MiB prepare/COW、多次 lifecycle RPC、逐状态同步持久化与 per-I/O mapping，P02、P04、
P05、P07、P08 继续开放。
