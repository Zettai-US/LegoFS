# I22：共享 CXL region 的多 server 基础设施

状态：`ACCEPTED`（基础设施；未达到 shared-file 扩展）
日期：2026-08-16

## 问题

此前 10-client IO500 只有一个 LegoFS server。直接启动第二个 server 不能共享同一个 64 GiB
`/dev/dax0.0` allocator：两个独立 allocator 会分配重叠 DPA，破坏 generation、回收和持久化证明。
同时，完整 coherence JSON trace 在性能运行中会为每条 cacheline 事件做格式化、加锁和写出，使观测
本身成为主要瓶颈。

本轮只建立正确、可测的多 server 基础，不把“两个进程都启动”误报成同一 shared file 已经扩展。

## 设计与修改

一个 64 GiB CXL region 仍是唯一 data plane；server 只拥有其中互不重叠的 allocator partition：

```text
server 0: [0,       32 GiB)
server 1: [32 GiB,  64 GiB)
```

- backend 显式接收 region size、pool offset 和 pool length；所有 allocation、publication descriptor
  与回收地址均受 partition 边界约束；
- fabric handshake 返回 server owner、region identity 与 partition；client 在建立任何 direct mapping
  前验证同 region 的 partitions 有界、对齐且两两不重叠，重叠或身份不一致时 fail closed；
- 两个 session 可以指向 guest 中同名的 `/dev/dax0.0`，安全性来自 server attestation，而不是路径字符串；
- 10-client runner 支持 `--server-count 1|2`，server host ID 为 0/1，client host ID 从 server 数之后
  连续分配；10c2s 共启动 12 台独立 RISC-V QEMU；
- 当前 namespace/data placement 仍以 pathname 选择一个 home server。directory 在 server 间复制以便
  各 home shard 校验父目录；regular file 的全部 data ranges 仍留在其 home server；
- CXL trace 分为 `counters-only`、`ordering-proof`、`full`。性能阶段只更新原子 counter，不构造 JSON；
  tiny correctness 阶段只保留 registration、dirty handoff、ACK/completion 和 error；
- lifecycle trace 分为 `off`、`ordering`、`full`。性能阶段关闭；proof 阶段只保留 persist/publish 顺序
  和错误。

这没有新增 TCP/Blob payload，也没有按 IO500 文件名或 47,008 B record 定制 placement。

## 正确性

唯一源码、构建和运行树是 `giga2:/root/legofs`，平台是
`/root/legofs/platform/CXLMemSim-riscv`。旧 `/root/io500-legofs-cxlmemsim` 没有参与源码、构建或运行。

10c2s tiny 结果保存在：

```text
/root/legofs/platform/CXLMemSim-riscv/target/results/legofs-io500/
  tiny-i22-10c2s-accepted/result.json
```

结果：

- `status=passed`，12 个 endpoint 注册，10 个 MPI rank 均由 intercept lifecycle 路径完成；
- IO500 verifier 完成精确数据校验；tiny 因未达到正式 stonewall 按预期标为 semantic-smoke INVALID；
- 203/203 个 direct-write operation 满足
  `client DAX persist/fence < server store begin < durable publication success`；
- owner 已先完成 PUTM/fence，因此该路径不需要再制造 dirty ownership handoff：
  `putm=4,487,988`、`request_fence=254`、`SNP_DATA_INV=0`；legacy dirty-handoff proof 仍单独要求
  `unmap < SNP_DATA_INV < dirty ACK < completion < success`；
- server 0/1 的 trusted direct write 分别为 31/29 ops、7,433,656/7,438,864 B；trusted direct read
  分别为 38/370 ops、14,778,368/12,058,624 B，证明两台 server 都实际处理了数据；
- Blob、staging、legacy payload、payload checksum scan、forbidden BadFS forward、timeout、protocol error、
  delivery failure 和 server-copy failure 均为 0；
- 结束后 active binding/lease/mapping、pending operation/arena、quarantine 和 owned process 均为 0。

本地最终检查为 `cargo test --workspace` 全部通过；platform Python 83/83，通过 CXL trace/server
目标测试和 `git diff --check`。remote 当前源码的完整 RISC-V guest/platform build 通过。

## 同条件性能对照

配置为 10 client、IOR-hard shared file、每 rank 固定 16 个 47,008 B record；两组使用相同 binary、
64 GiB region、QEMU 参数和 counters-only trace，唯一变量是 server/partition 数。

| 指标 | 10c1s 三次 | 中位数 | 10c2s 三次 | 中位数 | 变化 |
|---|---:|---:|---:|---:|---:|
| write time | 9.3417 / 9.7313 / 9.2988 s | 9.3417 s | 9.9059 / 9.0794 / 9.0364 s | 9.0794 s | -2.81% |
| write GiB/s | 0.000759 / 0.000729 / 0.000763 | 0.000759 | 0.000717 / 0.000784 / 0.000787 | 0.000784 | +3.29% |
| read time | 2.3764 / 2.4295 / 2.4327 s | 2.4295 s | 2.5016 / 2.5096 / 2.5600 s | 2.5096 s | +3.30% |
| read GiB/s | 0.003014 / 0.003087 / 0.003085 | 0.003085 | 0.003009 / 0.002997 / 0.002926 | 0.002997 | -2.85% |

每轮均为 619 个 canonical commit item。10c1s 由唯一 server 处理；10c2s 三轮的 server write ops/items
恒为 `0/10` 与 `0/619`：shared file 全在 server 1。上述小幅变化只能视为运行噪声和第二台 QEMU 的
资源影响，不能解释成 multi-server scaling。

## 决定与下一问题

接受本轮作为后续多 server 修改的正确基础：共享 region 不重叠、handshake 可证明、runner 可复现，
并且性能测量不再被逐 cacheline trace 污染。

不接受 pathname-only placement 作为最终设计。下一轮必须保持 namespace inode 的单一 home authority，
同时按稳定的 `(file identity, logical range shard)` 把 data ranges 放到多个 server；一个 fd 的
`fsync/close` 并行提交实际参与的 servers，全部 durable 后再由 home shard 发布唯一 size/generation。
验收条件是同一 IOR-hard file 在两台 server 都有非零且可解释的 bytes/items，并在相同工作量下产生
稳定的时间改善。跨 home rename、truncate、unlink/reclaim 也必须有明确的事务与恢复顺序，不能靠
benchmark 不调用来回避。
