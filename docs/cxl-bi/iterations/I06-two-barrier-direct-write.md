# I06：direct write 收敛为两个 durable barrier

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P02、P07

## 结论

production direct write 保留原有逻辑状态转换，但只在两个真实故障边界同步 lifecycle log：

```text
reserve -> prepare -> grant          -> durable barrier 1
client store/unmap -> BI acquire
-> data persist -> commit -> publish -> durable barrier 2 -> success
```

带 failpoint 的 crash oracle 继续使用逐阶段 durable API。正常路径 preparation 写 3 个 frame、1 个
barrier；完整写共 7 个 frame、2 个 barrier。lost finish reply 仍按稳定 op-id 查询终态。

## 正确性

- barrier 1 前失败不可能向 client 发出 writable grant。
- barrier 1 后、barrier 2 前重启，只能恢复出 unpublished/quarantined candidate。
- data persist 和 commit/publish frame 都在 barrier 2 之前；barrier 2 成功后才返回 store success。
- issued mapping 失败不能伪造 fence；无法证明 revoke 的 extent 保持 fail-closed。
- 新增 recovery/idempotency 单测精确断言 3/1 与 7/2 frame/barrier 计数。

本轮同时删除了 prepare 对新 extent 的第二次全量清零：backend `reserve_block` 负责提供零初始化字节，
prepare 只在存在旧 published generation 时复制 base。这个清理不改变 fresh/reuse 的零语义。

## 1C1S

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T211045.360068Z-743184/result.json
  20260814T211140.884665Z-743332/result.json
  20260814T211308.415299Z-743588/result.json
```

| 指标 | I03 | I06 三次 | I06 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 3.734454 s | 3.424492 / 3.342930 / 3.528843 s | 3.424492 s | -8.30% |
| 64 KiB read | 0.442218 s | 0.447577 / 0.468102 / 0.480775 s | 0.468102 s | +5.85% |

每次均为 13 个 state-log frame、8 个总 barrier（含启动、namespace 和 read lease 等边界），payload
checksum 为 0，dirty acquire 为 65,536 B/1 op，1,024 条 dirty BI 链闭合。

## 2C1S

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T211517.116863Z-743870/result.json
```

| case | 时间 |
|---|---:|
| client-crash | 12.762775 s |
| disjoint-write | 10.538260 s |
| same-range | 8.162766 s |
| shared-read | 6.116140 s |
| writer-reader-handoff | 5.982808 s |
| 合计 | 43.562749 s |

合计较 I03 减少 5.82%。九个 client-case、exact bytes、owner teardown、recovery、negative control、
BI error=0 和 residue=0 全部通过，故接受。

一次运行 `20260814T210826.524125Z-734123` 与尚未退出的构建任务重叠，已从样本排除；根因和防复发
规则见 [`../issues/I06-build-benchmark-overlap.md`](../issues/I06-build-benchmark-overlap.md)。
