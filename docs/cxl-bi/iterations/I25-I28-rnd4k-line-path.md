# I25--I28：random 4 KiB 的 line path 与 cleanup

状态：`PARTIAL_ACCEPT`（cleanup 保留，其余候选拒绝）
日期：2026-08-16

## 问题与基线

10 client + 2 server 的 `ior-rnd4K-easy-read` 已没有 per-read LegoFS RPC，payload 也全部走 DAX；但
QEMU 仍把 guest 的 CXL window 当 8 B MMIO 访问，并在 cache miss 时逐 64 B line 向 CXLMemSim 发
GETS。I25 基线得分为 `0.016301 GiB/s`，30.428 s 内完成 129,580 次 4 KiB read。

shutdown 另有独立问题：32 个预留 write slots 全被当成曾经映射，未使用 slot 也逐 line revoke，产生
约 8.85 M 次无用 GETM，并把清理拖到约 300 s。

## 修改与验证

保留的修改只给真正交付过 mapping 的 slot 标记 `possibly_mapped`。从未映射的 lease 在 shutdown 时
按 server 一次释放；发生 client crash、交付状态不确定或确实映射过时仍走原 revoke/quarantine 路径。
它不改变 write/read 热路径，也不放松 reuse 证明。

| 10C2S rnd4K 指标 | I25 | cleanup run1/run2 |
|---|---:|---:|
| GETM | 10,568,248 | 1,720,888 / 1,720,888 |
| PUTM | 9,519,572 | 1,720,788 / 1,720,788 |
| read score GiB/s | .016301 | .015531 / .015756 |
| protocol/delivery error | 0 | 0 / 0 |

cleanup 删除了约 8.85 M 次无效 ownership 操作，并把整轮 wall time 从约 427 s 降到约 123 s；read
score 没有提升，因此只把它记为生命周期工作量修复，不记为 rnd4K data-path 加速。

随后三个候选均被否决并已撤销：

| 候选 | 结果 | 裁决 |
|---|---:|---|
| QEMU 同 line hit 特判 | 三次 `.015850/.015157/.014695` GiB/s | 中位数低于 cleanup 基线，无稳定收益 |
| TCP `NODELAY` | `.014997` GiB/s | 没有减少每 line 请求和 server 竞争 |
| 4 KiB sequential prefetch（4 workers） | `.000969` GiB/s | 比 `.015756` 低 93.85%，撤销 |

prefetch 仍通过 IO500 integrity、MPI、protocol 和 BI 门禁，但只完成 8,010 次 read；cleanup run2 完成
125,770 次。它把每次 4 KiB read 的 GETS 从约 12.9 放大到约 54.9：10 MiB/rank working set 原本可被
32 MiB QEMU cache 容纳，随机 page prefetch 却为一个 demand miss 拉取近 64 条 line，并让更多请求同时
争用 server holder/reconcile locks。`perf` 同时显示 server 占 43.07% cycles、QEMU 占 22.16%，热点
集中在 per-line holder/reconcile、mutex/futex 和唤醒。

结果位于：

```text
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/
  rnd4k-i25-baseline-10c2s/
  rnd4k-i26-cleanup-only-run1-10c2s/
  rnd4k-i26-cleanup-only-run2-10c2s/
  rnd4k-i26-hitfast-run1..3-10c2s/
  rnd4k-i27-nodelay-run1-10c2s/
  rnd4k-i28-sequential-page-prefetch-run1-10c2s/
```

## 结论

继续优化 TCP socket 或在 64 B GETS 上做 page prefetch 都不会改变瓶颈；把一页拆成 64 次协议请求本身
就是错误的 steady-state boundary。下一步采用一条 data path：多 QEMU 映射同一 device-DRAM/DAX
backing，首次访问按 page/range 取得 residency 和读/写授权，授权期内直接 load/store；CBO flush 或
`fsync` 再按 dirty range 请求持久化。BI 只在 writer handoff、mapping revoke 和 physical reuse 前执行。

正确性顺序保持为：

```text
grant -> install direct mapping -> load/store
revoke mapping/TLB -> BI ACK/completion -> owner handoff or reuse
dirty range persistent -> metadata commit persistent -> publish -> fsync/close success
```

这不是按 rnd4K 特判的 block/TCP fast path，而是统一 DAX data plane 的粒度修正；sequential、small-file
和 random I/O 共用同一状态机，只在 range 大小和预取策略上由设备测量决定。
