# I08：删除 acquire 后的冗余 read validation

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P06

## 结论

短生命周期 direct read 原先执行：

```text
acquire -> validate -> mmap/read/unmap -> release
```

`acquire` 已在线性化点锁定一个 immutable published generation、登记 lease，并在返回 grant 前持久化
`direct_mapped` reuse guard。紧随其后的 `validate` 不能封住任何新竞态：server 仍可能在 validation
返回后重启；而 replacement/restart 下 physical safety 已由 immutable extent 和 durable reuse guard 保证。

production immediate-read 因此改为：

```text
acquire -> mmap/read/unmap -> release
```

显式 validation RPC 和测试仍保留，供长期缓存 mapping、诊断及 stale/released 状态查询使用。

## 正确性

- grant identity、region、range、generation、mapping bounds 和 data length 仍在 client 校验。
- acquire 是读到哪一代的 linearization point；并发 publish 只能 retire 旧 extent，不能修改其 bytes。
- active lease 阻止正常 reclaim；server crash 丢失内存 lease 时，durable `direct_mapped` 继续阻止复用。
- mapping 失败仍 release 为 incomplete；成功读取必须先 unmap 再 release。
- 该删除不改变 persistence domain、payload checksum 策略或 BI opcode。

## 1C1S 五次实测

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T213221.335439Z-765239/result.json
  20260814T213340.671166Z-765579/result.json
  20260814T213413.084273Z-765719/result.json
  20260814T213804.687232Z-767880/result.json
  20260814T213837.969975Z-768026/result.json
```

| 指标 | I07 | I08 五次 | I08 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 0.753438 s | 0.698817 / 0.750077 / 0.702302 / 0.677721 / 0.743601 s | 0.702302 s | -6.79% |
| 64 KiB read | 0.492466 s | 0.481170 / 0.408815 / 0.392581 / 0.437026 / 0.448160 s | 0.437026 s | -11.26% |

五次均为 `GETM=2,176`、`GETS=1,024`、`SNP_DATA_INV=1,024`，payload checksum=0，错误和 residue=0。
相对最终拆分前的 I03，组合结果为：write 3.734454 -> 0.702302 s（-81.19%，5.32x）；read
0.442218 -> 0.437026 s（-1.17%）。这满足“优化写且不交换读性能”的 protected-metric 要求。

## 2C1S

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T213457.344494Z-765910/result.json
```

| case | I07 | I08 | 变化 |
|---|---:|---:|---:|
| shared-read | 1.363889 s | 1.309084 s | -4.02% |
| writer-reader-handoff | 1.555162 s | 1.394078 s | -10.36% |
| 两个读相关 case | 2.919051 s | 2.703163 s | -7.40% |
| 五场景合计 | 33.571996 s | 33.856038 s | +0.85% |

全场景的 0.85% 波动不构成 protected regression。九个 exact-byte case、client crash、same-range
全序、disjoint write、BI negative control、`protocol_errors/timeouts/delivery_failures=0` 和
`owned_processes_remaining=0` 全部通过。

## 门禁

- common 163/163；client 26/26（2 ignored）；server 37/37；
- lifecycle multiclient history 3/3；
- BI runner Python 60/60，父仓库 runner/checker Python 125/125；
- RISC-V full build 完成并在 manifest 输出后才开始测量。
