# I39：QEMU TCG invalidation rendezvous

状态：`SUPERSEDED BY I40`（问题判断保留，私有 wait-mutex 实现已替换）
日期：2026-08-17

## 问题

CXL progress thread 直接执行目标 vCPU 的 `tlb_flush()`，与 MTTCG translated load/store 并发，10-client
压力下造成 QEMU host process fault。LegoFS/MPI 之后看到的 host fencing 是下游故障。

## 修改

将 TLB flush 同步投递到目标 vCPU；只有 flush 完成后才允许 BI ACK。`active` 状态改用 atomic
exchange/store。另增加一个 phase-boundary 聚合 notification 耗时，不记录逐事件 log。

## 验证

QEMU focused tests 29/29；hard 五拓扑 15/15；easy 5/5；所有 QEMU rc=0，协议错误为 0，修复后无新
host fault。10C2S easy 的 1,538 次 invalidation 每 client 只累计 1.51--1.97 ms notification wait，
不足 phase 的 0.1%，因此没有实现复杂的批量 vCPU rendezvous。

完整证据见
[`../../perf/qemu-direct-invalidation-stability.md`](../../perf/qemu-direct-invalidation-stability.md)。

## 决定

接受正确性修复和聚合计数；拒绝当前无收益依据的 batching。ACK-before-flush 或 direct cross-thread
flush 都不得作为性能捷径恢复。

## I40 修订

I39 的短 easy/hard 压力没有覆盖“notifier active、目标 vCPU 已 halt”的窗口。4 KiB residency 长流在
phase transition 稳定触发该窗口：私有 mutex 版 `do_run_on_cpu()` 的 wakeup 不与目标
`qemu_cond_wait(BQL)` 互斥，可能丢失通知并产生 RCU stall。

I40 保留同步 revoke-before-ACK 语义，但恢复 atomic active claim，并从非 BQL thread 先进入 BQL，
再调用 QEMU 标准 `run_on_cpu()`；详情和 1C1S/2C1S/2C2S/10C2S 后测见
[`../../perf/ior-rnd4k-4k-residency.md`](../../perf/ior-rnd4k-4k-residency.md)。
