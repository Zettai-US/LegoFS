# I21：有界 immutable file read snapshot

状态：`ACCEPTED`
日期：2026-08-16

## 问题

I20 把 IOR-hard 的 canonical range 数从 1,995 降到 619，但每次 47,008 B POSIX `read()` 仍发送一次
batched grant RPC。10 个 client 合计 160 次 acquire RPC，三次累计等待中位数为 14.720 s；payload 已经
从 DAX 读取，剩余主要开销是 TCP 控制往返，而不是数据传输。

目标不是缓存 benchmark stride，也不是把 payload 放回 TCP，而是让一个打开的 reader 对 bounded
immutable file layout 只取得一次 authoritative lifetime，随后按需本地映射和读取。

## 设计与修改

新增一个通用的 file read snapshot：

```text
server acquire(file)
  -> capture current immutable layout entries
  -> pin every captured (extent, generation) under one snapshot lease
  -> return mapping + 64 B coherent publication descriptor metadata

client read(range)
  -> find entry locally
  -> demand mmap only this range
  -> validate descriptor
  -> copy requested bytes from DAX

close/invalidation
  -> unmap all demand mappings
  -> release one snapshot with the exact mapped-range subset
```

语义边界：

- snapshot 最多包含 4,096 个 range；更大文件返回 `NotSupported`，继续使用已有 batched range-grant
  慢路径，避免无界消息和 generation pinning；
- snapshot 只携带 immutable layout/control metadata，不传 payload，也不预先 mmap 全文件；
- publish、truncate 或 unlink 先更新 coherent descriptor；client 在实际读取前发现 generation/epoch
  不匹配，就先 unmap 并释放旧 snapshot，再重新取得当前布局；
- snapshot lease 的 generation refcount 阻止 captured physical generation 在 client 仍可能映射时复用；
  incomplete release、owner death 和 restart 无法证明 unmap 时继续 fail closed；
- completed release 只有在 client 已完成全部本地 unmap 后成立。server 校验 client 报告的 exact
  mapped-range subset 属于该 snapshot，首次成功 release 后才计入 trusted-direct I/O；仅收到但未映射的
  layout entry 不计为数据操作；
- normal publish、persist-before-publish、COW generation、BI ordering、DAX payload 和 publication
  descriptor 格式不变。production 代码不识别 IOR 文件名、47,008 B stride、rank 或 phase。

正常读控制状态从“每 POSIX read 一个远程 lease”收敛为“每 open file 一个远程 snapshot lifetime”。
没有新增第二条 payload path，也没有用超时推断 reader 已退出。

## 首次 E2E 暴露并修复的问题

第一次运行保留在 `hard-smoke-file-read-snapshot-gate-failure`。写/读为 10.149/2.457 s，MPI 和数据读取
成功，但 runner 以 `lifecycle inspection lacks direct write/read operations` 拒绝结果：旧 server
统计只在 per-range lease release 时增加 `trusted_direct_read_*`，snapshot release 未报告实际建立的
mapping。

没有放宽 checker，也没有把全部 4,600 个 snapshot entries 虚报为 I/O。修复为：client 在 snapshot
内记录实际 demand-mapped canonical ranges；release 携带这个有界、去重子集；server 对原 snapshot
逐项验证并只在 completed first-release 后记账。最终每轮 619 个 client data map 与 server 的 619 个
trusted direct read 完全一致。

## 验证

唯一源码、构建和运行工作树是 `giga2:/root/legofs`；平台位于
`/root/legofs/platform/CXLMemSim-riscv`。旧 `/root/io500-legofs-cxlmemsim` 未参与源码、构建或运行。

- 本地 `badfs-common` 203/203、`badfs-client` 41/41（另 2 个显式 ignored）、`badfs-server` 38/38；
  multiclient history 3/3、process-crash 2/2 和 retired-lifecycle 2/2 均通过；
- snapshot 单测覆盖一个 lifetime、并发 replacement 后旧 generation 稳定、mapped subset、幂等 replay
  和不同 replay 参数 fail closed；
- remote 完整 RISC-V guest/platform build 成功；
- 三次 10-client QEMU + MPI + CXLMemSim SSD-stream + BI E2E 均 `status=passed`，verifier 数据完整性通过；
- fixed-record smoke 因未达到官方 stonewall 按预期标为 `INVALID`，只用于同配置相对诊断；
- forbidden BadFS forward、Blob/staging/legacy payload、production checksum scan、timeout、protocol error、
  delivery failure 和 server-copy failure 均为 0；
- 每轮结束后 active read/fabric lease、direct mapping、pending operation/arena、quarantine、binding 和残留
  进程均为 0。

## 前后性能

基线：`hard-smoke-medium-range16k-exact-delta-run1..run3`。candidate：
`hard-smoke-file-read-snapshot-run1..run3`。

| 指标 | I20 三次 | I20 中位数 | I21 三次 | I21 中位数 | 变化 |
|---|---:|---:|---:|---:|---:|
| IOR-hard write time | 9.784 / 10.384 / 9.960 s | 9.960 s | 9.968 / 9.384 / 9.181 s | 9.384 s | -5.78% |
| IOR-hard write | 0.000726 / 0.000683 / 0.000713 GiB/s | 0.000713 | 0.000712 / 0.000756 / 0.000775 | 0.000756 | +6.03% |
| IOR-hard read time | 3.483 / 3.446 / 3.564 s | 3.483 s | 2.444 / 2.317 / 2.426 s | 2.426 s | -30.35% |
| IOR-hard read | 0.002110 / 0.002142 / 0.002053 GiB/s | 0.002110 | 0.003076 / 0.003089 / 0.002980 | 0.003076 | +45.78% |

## 工作量解释

| 10-rank 累计指标 | I20 中位数 | I21 中位数 | 变化 |
|---|---:|---:|---:|
| read acquire RPC | 160 | 10 | -93.75% |
| read acquire wait | 14.720 s | 0.439 s | -97.02% |
| read release RPC | 10 | 10 | 0% |
| remotely released lifetime | 619 range leases | 10 snapshots | -98.38% |
| read release wait | 0.248 s | 0.111 s | -55.19% |
| demand data mappings | 619 | 619 | 0% |
| snapshot layout entries | 0 | 4,600 | bounded metadata cost |
| server trusted-direct read | 619 / 10,141,696 B | 619 / 10,141,696 B | unchanged |
| local descriptor loads | 619 | 1,238 | +619 local 64 B validations |

三轮 I21 的 snapshot acquire/release 都精确为 10/10，entries 固定为 4,600；payload maps 没有随
snapshot entries 扩大。`GETS` 固定为 118,219，与 I20 相同；`SNP_DATA_DOWNGRADE` 和 dirty completion
从 I20 的 542/569/553 降为 I21 的 460/460/460，model ACK 从 704/758/726 降为 540/540/540。额外
descriptor validation 是本地 coherent 64 B load，没有增加 TCP RPC 或 demand `GETS`。

## 决定与下一问题

接受 bounded immutable file read snapshot 为新基线。它删除了 per-POSIX-read TCP RTT，同时保留一个
清晰的 server-authoritative lifetime、按需 DAX data path 和保守回收边界；相比继续扩大 read batch，
正常路径状态更少。

下一主问题转为 range-aware multi-server placement：当前 10-client shared file 的 619 个 range 仍全由
一个 LegoFS server 管理，不能证明第二个 server 对同一文件数据提供吞吐扩展。应保持 namespace home
shard，只把 logical data ranges 稳定映射到多个 server，并让 `fsync/close` 并行提交参与者、由 home shard
汇总唯一 durable result。随后再依据 arena refill、descriptor 和尾部浪费数据决定 backing segment
suballocation；不能按 benchmark record 定制布局。
