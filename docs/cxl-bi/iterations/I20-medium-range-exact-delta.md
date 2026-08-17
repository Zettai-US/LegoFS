# I20：16 KiB medium range 与精确 delta merge

状态：`ACCEPTED`
日期：2026-08-16

## 问题

I19 已把一次 POSIX `read()` 的授权 RPC 从逐 range 合并为一次，但 47,008 B I/O 仍继承 4 KiB
canonical range。10-client IOR-hard 因而产生 1,995 个 write item、1,995 个 read mapping/lease 和 70 次
write-arena refill RPC。控制面、mapping、state log 和未用 arena slot 的成本明显大于有效 payload。

直接扩大 range 也不正确。旧 group-commit 会先读完整旧 generation，再覆盖完整 primary candidate；range 越大，
未修改数据的 COW、BI ownership 和 persistence 放大越严重。本轮同时要求：减少 range 数量，但只移动保持新
generation 完整性所必需的数据。

## 修改

文件第一次数据 I/O 选择通用的、2 的幂 size class，之后从 authoritative file info 复用：

| 首次 I/O 长度 | canonical range |
|---|---:|
| `<= 4 KiB` | 4 KiB |
| `> 4 KiB && <= 64 KiB` | 16 KiB |
| `> 64 KiB` | 1 MiB |

production 代码不识别 3,901 B、47,008 B、IOR stride、rank 或文件名。

同一 `(file, range)` 的 group commit 改为精确 delta materialization：

1. 第一个 owner-private arena candidate 保留 writer 已写入并完成 CBO writeback/device fence 的 dirty bytes；
2. 计算本 group 全部 dirty spans 的 union；
3. 只从旧 immutable extent 复制 union 的补集；fresh range 的补集只补零；
4. 后续 candidate 只复制自己的 exact dirty spans，按请求顺序覆盖，因而重叠写仍有确定顺序；
5. 完成 candidate persistence 后，仍以一个 generation、一个 durable state delta 发布并退休旧 extent。

完整覆盖且只有一个 writer-persisted candidate 时继续走既有零复制 publish。修改没有增加协议状态、TCP
payload、Blob/staging path 或 checksum；persist-before-publish、immutable COW、lease/reclaim 和 BI dirty
completion 顺序不变。

## 被否决方案

先用相同 10-client hard smoke 对单变量候选做测量：

| 候选 | write time | read time | 结论 |
|---|---:|---:|---|
| I19，4 KiB | 12.231 s | 4.451 s | 基线 |
| 64 KiB，旧 full materialize | 16.414 s | 3.254 s | write `+34.20%`，否决 |
| 32 KiB，旧 full materialize | 13.213 s | 3.196 s | write `+8.03%`，否决 |
| 32 KiB，exact delta | 12.140 s | 3.440 s | 正确性修复有效，但 arena 尾部浪费较多 |

64 KiB full materialize 的 commit prepare/payload-persist 分别为 7.078/3.709 s，说明慢点是整段旧数据复制和
写回，不是 range 数量本身。32 KiB exact-delta 已消除该回归，但每 rank 约 39 个 range 会领取两个 32-slot
arena batch，合计留下 251 个 32 KiB slot。16 KiB 把同一通用 size class 的粒度继续下调后，每 rank 约 62
个 range，两个 batch 接近填满；它不是 workload record-sized allocation。

## 验证

唯一源码、构建和运行工作树是 `giga2:/root/legofs`；平台位于
`/root/legofs/platform/CXLMemSim-riscv`。旧 `/root/io500-legofs-cxlmemsim` 未参与源码、构建或运行。

- `cargo test --workspace` 全部通过：`badfs-common` 202/202、`badfs-client` 41/41（另 2 个显式 ignored）、
  `badfs-server` 38/38，以及 multiclient history、process-crash、retired-lifecycle 等集成测试；
- exact-delta 测试覆盖同 backing range 的不重叠并发写、旧数据补集和单次 generation publish；
- range-selection 测试只检查通用边界 `1/4096/4097/65536/65537`；multi-server 测试从 size class 推导
  range 数量，不硬编码候选粒度；
- remote 完整 RISC-V guest/platform build 成功；
- 三次 10-client QEMU + MPI + CXLMemSim SSD-stream + BI E2E 均 `status=passed`，verifier 数据完整性通过；
- fixed-record smoke 因未达到官方 stonewall 按预期标为 `INVALID`，不作为正式 IO500 score；
- forbidden BadFS forward、Blob/staging/legacy payload、checksum、timeout、protocol/delivery/server-copy error
  均为 0；结束后 active lease、pending、quarantine、binding 和残留进程均为 0。

## 前后性能

基线：`hard-smoke-batched-read-grants-run1..run3`。candidate：
`hard-smoke-medium-range16k-exact-delta-run1..run3`。

| 指标 | I19 三次 | I19 中位数 | candidate 三次 | candidate 中位数 | 变化 |
|---|---:|---:|---:|---:|---:|
| IOR-hard write time | 12.184 / 12.231 / 12.507 s | 12.231 s | 9.784 / 10.384 / 9.960 s | 9.960 s | -18.57% |
| IOR-hard write | 0.000582 / 0.000579 / 0.000566 GiB/s | 0.000579 | 0.000726 / 0.000683 / 0.000713 | 0.000713 | +23.14% |
| IOR-hard read time | 4.451 / 4.276 / 4.586 s | 4.451 s | 3.483 / 3.446 / 3.564 s | 3.483 s | -21.75% |
| IOR-hard read | 0.001643 / 0.001704 / 0.001582 GiB/s | 0.001643 | 0.002110 / 0.002142 / 0.002053 | 0.002110 | +28.42% |

32 KiB exact-delta 三次 write/read 中位数为 12.140/3.440 s。16 KiB 的 write 再快 17.96%，read 只慢
1.25%，落在 3% 噪声门限内，因此选 16 KiB，而不是为减少 descriptor 数继续扩大 range。

## 工作量解释

| 10-rank 累计指标 | I19 中位数 | I20 中位数 | 变化 |
|---|---:|---:|---:|
| commit items | 1,995 | 619 | -68.97% |
| group commits | 10 | 4 | -60.00% |
| write-arena acquire RPC | 70 | 20 | -71.43% |
| write-arena acquire wait | 46.654 s | 10.032 s | -78.50% |
| unused-slot release wait | 2.406 s | 1.137 s | -52.74% |
| unused-slot coherent acquire bytes | 1,003,520 | 344,064 | -65.71% |
| read mappings/range leases | 1,995 | 619 | -68.97% |
| read-grant RPC | 160 | 160 | 0% |
| read-grant wait | 31.276 s | 14.720 s | -52.94% |
| lifecycle state-log bytes | 1,337,651 | 387,232 | -71.05% |
| lifecycle trace events | 32,902 | 9,486 | -71.17% |

有效 direct-write bytes 仍为 7,521,280。授权覆盖的 direct-read mapping bytes 从 8,171,520 增到
10,141,696，但实际 demand `GETS` 从 119,595 降到 118,219；CPU 没有读取 padding。I20 三次 `GETM`
为 264,584/259,136/259,088，`PUTM` 为 258,748/253,300/253,252。它们比 I19 增加约 9%/15%，但远低于
64/32 KiB full-materialize 候选；wall time 的净收益来自大幅减少控制 RTT、mapping、slot 浪费和 durable
state 工作量。

## 决定与下一问题

接受 16 KiB medium class 和 exact-delta merge 为新基线。这里保留 owner 对其 private unpublished
candidate 的原地更新；published/他人可见 generation 仍不原地改。未覆盖区域只从旧 immutable state
补齐，不产生与内容无关的整段复制。

下一主要瓶颈是 160 次 read-grant RPC 仍累计等待约 14--16 s。后续应以 immutable file generation 的
snapshot/read epoch 取代逐 POSIX-read RTT，让 client 本地解析共享只读 extent table；publish、truncate、
unlink 和 reclaim 必须先 revoke/drain generation reader。不能用 IOR stride 预取，也不能把 payload 放回
TCP。write 侧仍有 20 次 arena refill RPC，随后应评估按 server 的长期 owner-private segment/suballocation，
而不是继续为某个 benchmark record 调固定 slot 大小。
