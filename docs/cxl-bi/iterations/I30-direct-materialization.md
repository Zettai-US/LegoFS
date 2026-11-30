# I30：direct-write materialization 去除重复锁与临时拷贝

状态：`ACCEPTED`
日期：2026-08-16

## 问题

`10 client + 1 server` hard-smoke 每轮固定提交 619 个 direct-write items。原始三次中位数为：

- IOR-hard write：1.442536 s，0.005389 GiB/s；
- server prepare：0.485964 s；
- server direct-write commit 总计：0.859370 s。

prepare 同时存在两类重复工作：每个 item 重锁 grant/backend allocator 并重算已固定的 mapping；COW gap
及同 range 合并先读入临时 `Vec`，再二次写入目标 extent。

## 修改

- arena grant 继续作为 server-private capability；live lease 期间 extent 不可迁移或释放，因此一次锁定 grant
  表取得整批 mapping，仍逐项校验 lease、长度、对齐与设备边界；commit 后一次锁定删除整批 grant；
- `BlockBackend` 增加非持久化的 `copy_range`/`zero_range`；CXL backend 在一个 allocator 锁内直接操作已
  reserve 的映射，避免临时 payload、重复 backend 锁和双重 memcpy；
- payload 全部 materialize 后才执行原有 destination persist，随后持久化 lifecycle commit 并 publish；
  crash ordering、COW 可见性和 BI 边界不变。

没有增加 RPC、状态机、benchmark 文件名/47008 B 特判或 TCP payload。

## 被拒绝的候选

把每 item 的 candidate overlap 扫描改成 batch-local set 后，三次 server prepare 中位数反而从
0.485964 s 增至 0.505366 s（+3.99%），commit 总计从 0.859370 s 增至 0.876618 s（+2.01%）。
IOR 表面上的 2.23% 改善与合并调度变化相关，不能归因，故已撤销该实现。

## 性能

相同 hard-smoke：10 个独立 client QEMU、1 个 server QEMU、MPI 10 ranks、共享 64 GiB CXL region、
IOR-hard 每 rank 16×47008 B、trace off。表中均为三次中位数。

| 指标 | 原始基线 | grant 批处理 | direct materialization | 相对原始 |
|---|---:|---:|---:|---:|
| write time | 1.442536 s | 1.3949 s | 1.3567 s | -5.95% |
| write GiB/s | .005389 | .005590 | .005779 | +7.24% |
| server prepare | .485964 s | .484627 s | .428653 s | -11.79% |
| server commit total | .859370 s | .855029 s | .802301 s | -6.64% |

direct materialization 三次 prepare 为 0.428653/0.401740/0.428848 s；相对 grant 批处理继续下降
11.55%，与约 0.9–1.0 MiB COW materialization 直接对应，因此接受。

## 正确性

- `legofs-common`：210/210；覆盖 direct copy/zero、越界拒绝、同 range 多 writer 合并、COW recovery；
- 最终三轮均 `status=passed`，IO500 integrity verifier 通过；缩短的 hard-smoke 按设计标记 invalid，不能
  作为正式 IO500 分数；
- 最后一轮 shared-write grants=3753、persistence fences=209；protocol error、timeout、delivery
  failure、quarantine、pending operation、残留进程均为 0；
- direct write=7,521,280 B/10 requests，Blob/staged/legacy/checksum scan 均为 0。

接受后另跑 10c1s tiny 全阶段：13 个 phase 全部执行，IOR-hard write 从上一 tiny 的 12.9608 s 降至
12.8708 s，lifecycle commit 总计从 12.625469 s 降至 12.554534 s；27,848 次 shared-write grant、
580 次 persistence fence，protocol error/timeout/delivery failure、Blob/staged/checksum scan、pending、
quarantine 和残留进程均为 0。tiny 因缩短时长仍按设计为 invalid semantic smoke。

当前结果：

```text
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/hard-smoke/result.json
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/tiny/result.json
```

下一轮应处理真正剩余的 COW/zero materialization 和 payload persistence，不能再优化已证明非热点的
candidate lookup。
