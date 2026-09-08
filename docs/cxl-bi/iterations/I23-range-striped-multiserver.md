# I23：namespace home 与 data-range owner 分离

状态：`ACCEPTED`（shared-file 双 server 数据路径）
日期：2026-08-16

## 问题

I22 已能安全启动两台共享同一 64 GiB CXL region 的 server，但 pathname 只选择一个 home，
IOR-hard 的同一 shared file 的 619 个 range 全落在 server 1。第二台 server 只增加资源开销，不能形成
data-plane scaling。

## 修改

- pathname/inode 仍只有一个 namespace home，不复制 regular-file metadata authority；
- data placement 按稳定的 1 MiB backing stripe 在 servers 间轮转，4 KiB/16 KiB/1 MiB semantic range
  仍是冲突、generation 与 publication 单位；
- non-home server 使用带 home/inode 标记的 durable shard identity，与本地 inode 空间隔离；startup
  namespace reconcile 保留它，只有 home 的显式最终 unlink 才回收；
- client 按 data owner 建立 owner-private DAX windows；`fsync/close` 并行提交实际参与的 servers，全部
  durable 后才在 home 发布 size high-watermark；
- read 按 owner 分组并行取得 immutable file snapshots，然后直接映射各 server 的 CXL partition；
- TCP 只承载控制消息，未加入 Blob、staging 或按 benchmark 文件名/47,008 B 特判。

server membership/order 是 mount-level layout invariant；改变拓扑必须显式迁移，不能静默重映射已有数据。

## 正确性

本地定向测试写入并读回一个 `2 MiB + 64 KiB` 文件，三个 1 MiB semantic ranges 精确分布为
`server0/server1/server0`；两端各一次 batch commit，DAX read/write 完成，Blob 为 0。另一个 restart
测试证明 remote shard 不会被本地 namespace reconcile 误删，并在显式 unlink 后回收。I23 源码的
`cargo test --workspace` 共 307 个非忽略测试通过，RISC-V 全量 build 通过。

10c2s tiny 结果：

```text
${SOURCE_ROOT}/platform/CXLMemSim-riscv/target/results/legofs-io500/
  tiny-i23-striped-10c2s/result.json
```

- IO500 verifier 通过；12 台 QEMU、10 个 MPI rank、intercept lifecycle 路径均完整；
- 37/37 个采样 operation 满足 `DAX persist/fence < server store begin < publication success`；
- server 0/1 分别完成 197/229 个 write items，trusted write bytes 为 9,503,501/5,800,089；
- Blob/staging/legacy/checksum scan、timeout、protocol/delivery/server-copy error 均为 0；
- 结束时 pending operation、published range、active lease/mapping 和 owned process 均为 0。

## 同条件性能

与 I22 相同：10 clients、2 servers、IOR-hard shared file、每 rank 16 个 47,008 B record、64 GiB
共享 region、counters-only trace。三次均由同一文件产生 server0/server1=`274/345` commit items，
trusted write bytes=`3,326,976/4,194,304`，不是 pathname 分流或空 server。

| 指标 | I22 三次（中位数） | I23 三次（中位数） | 变化 |
|---|---:|---:|---:|
| write time | 9.9059 / 9.0794 / 9.0364 s（9.0794） | 8.1549 / 8.5522 / 8.4734 s（8.4734） | -6.68% |
| write GiB/s | .000717 / .000784 / .000787（.000784） | .000875 / .000833 / .000839（.000839） | +7.02% |
| read time | 2.5016 / 2.5096 / 2.5600 s（2.5096） | 2.4917 / 2.4410 / 2.6006 s（2.4917） | -0.71% |
| read GiB/s | .003009 / .002997 / .002926（.002997） | .003029 / .003075 / .002891（.003029） | +1.07% |

接受 I23：它首次让同一 shared file 使用两台 server，并获得可重复的写性能提升。read 改善很小，
不能宣称 read scaling。

## 新瓶颈与边界

- 每个 client 在并行 data commit 后仍各做一次 home size durability RPC；I23 run1 的 10 次调用累计
  6.176 s、平均 617.6 ms。下一轮应把 concurrent high-watermarks 归约成一个 lifecycle cut，不能
  取消 durability；
- 已有 striped file 的 truncate 暂在任何 mutation 前返回 `EOPNOTSUPP`；正确实现需要 home data
  epoch 与 peer retirement/GC transaction；
- home unlink 后、peer cleanup 前 crash 只会遗留不可达 shard，不会重新发布数据，但仍需 durable
  tombstone/orphan sweep 回收容量；
- cross-home rename 仍为 `EXDEV`，后续需要 namespace transaction；
- topology migration、replication/failure-domain semantics 尚未实现。
