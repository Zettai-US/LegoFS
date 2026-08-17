# I36：IOR-easy 五拓扑实测与分层归因

状态：`MEASURED_BASELINE`
日期：2026-08-16

## 目的与配置

本轮只建立固定工作量的 IOR-easy 基线，不修改数据路径。运行工作树为
`giga2:/root/io500-legofs-cxlmemsim`，平台位于其
`platform/CXLMemSim-riscv`。每种拓扑独立运行三次：

- 1C1S、2C1S、2C2S、10C1S、10C2S；每 client guest 放置一个 MPI rank；
- 每个 guest 为 `qemu-system-riscv64 -M sifive_u`、5 vCPU、2 GiB DRAM、一个共享
  64 GiB CXL Type 3 endpoint；
- 全部 endpoint 连接同一个原生 CXLMemSim 进程，使用 TCP coherence-v2、4 KiB shared-range grant、
  32 MiB endpoint grant cache、512 MiB SSD device-DRAM cache 和 `ssd-stream` backing；
- IO500 POSIX 接口全部由 `libbadfs_intercept.so` 接管；每 rank 独立文件，顺序写/读 64 MiB，
  transfer size 1 MiB，`filePerProc=TRUE`；写路径包含 IOR `-e` durability boundary；
- 2C/10C 的 IOR `-C -Q 1` 让读取者与写入者错位；1C 无法形成跨 client 读取；
- 这是 fixed-work diagnostic。工作在 30 s stonewall 前完成，因此 IO500 按规则标为 `INVALID`，
  不能当作榜单 score；其固定字节数、阶段时间和 application integrity verifier 可用于前后比较。

配置源码见 `platform/CXLMemSim-riscv/configs/io500-easy-smoke.ini`。每轮完整结果位于：

```text
/root/io500-legofs-cxlmemsim/platform/CXLMemSim-riscv/
  target/results/legofs-io500/easy-base-c{1,2,10}s{1,2}-r{1,2,3}/
```

## 性能结果

吞吐按固定有效字节 `clients * 64 MiB / phase time` 计算；表中时间保留三次原始值并取中位数。

| 拓扑 | write 三次 / s | write 中位数 | write MiB/s | read 三次 / s | read 中位数 | read MiB/s |
|---|---:|---:|---:|---:|---:|---:|
| 1C1S | 6.8554 / 7.6380 / 7.2057 | 7.2057 | 8.882 | 6.3138 / 6.2251 / 6.5134 | 6.3138 | 10.137 |
| 2C1S | 7.8154 / 8.0277 / 7.8436 | 7.8436 | 16.319 | 7.9995 / 7.3491 / 7.3082 | 7.3491 | 17.417 |
| 2C2S | 8.1918 / 7.8795 / 8.2756 | 8.1918 | 15.625 | 7.4763 / 7.5830 / 7.0111 | 7.4763 | 17.121 |
| 10C1S | 10.8716 / 11.3940 / 11.1079 | 11.1079 | 57.617 | 9.2849 / 9.7790 / 9.5767 | 9.5767 | 66.829 |
| 10C2S | 11.1186 / 10.9588 / 10.9615 | 10.9615 | 58.386 | 9.4650 / 9.7816 / 9.5261 | 9.5261 | 67.184 |

扩展性结论：

- 2C1S 相对 1C1S 的聚合扩展为 write `1.837x`、read `1.718x`；
- 10C1S 相对 1C1S 只有 write `6.487x`、read `6.593x`；10C 的每 client 吞吐分别下降
  `35.13%` 和 `34.07%`；
- 2C2S 相对 2C1S 为 write `-4.25%`、read `-1.70%`；10C2S 相对 10C1S 为
  write `+1.33%`、read `+0.53%`。这些差异均未越过循环的 5% 最低性能门槛，第二台 LegoFS server
  没有形成可接受的 easy-path 收益。

## 分层证据

### LegoFS 文件系统层不是主瓶颈

所有 rank 都精确记录 64 次 1 MiB write、64 次 1 MiB read 和一次 fsync。15 轮中 Blob、staged、
legacy payload 和 payload checksum scan 恒为 0，payload 全部使用 DAX direct path。

以首轮为例，把 metadata、op-id、arena acquire/commit 等 client 计时全部保守地算到 write 控制等待：

| 拓扑 | 单 rank 最大 write 控制等待 | write wall time 占比 | 单 rank 最大 read 控制等待 | read wall time 占比 | server direct-write 总计 |
|---|---:|---:|---:|---:|---:|
| 1C1S | 198.210 ms | 2.89% | 23.440 ms | 0.37% | 18.563 ms |
| 10C1S | 616.713 ms | 5.67% | 42.483 ms | 0.46% | 124.394 ms |
| 10C2S | 474.441 ms | 4.27% | 88.173 ms | 0.93% | 164.564 ms |

2C2S 首轮两台 server 各处理 64 MiB write 和 64 MiB read；10C2S 首轮各处理 320 MiB write 和
320 MiB read，数据分配恰好 50/50。第二台 server 确实工作，并非拓扑未生效。它不能改善性能，是因为
两台 LegoFS server 之后仍共用同一个 QEMU CXL window、shared backing 和原生 CXLMemSim data plane。

### QEMU CXL window 是首要瓶颈

当前 CFMWS 是 `MemoryRegionOps`，`max_access_size=8`。所以每个 rank 对 64 MiB payload 的一个方向
至少触发 `64 MiB / 8 B = 8,388,608` 次 QEMU MMIO callback。每次 hit 仍进入
`cxl_memsim_v2_shared_access`，执行 operation gate、mapping/hash lookup、cache/state locks、DPA
translation 和嵌套 `address_space_read/write`。4 KiB grant 只减少 TCP miss 数，没有把 steady-state
load/store 变成 host direct mapping。

1C1S 首轮的 provider 计数为：

```text
GETM=17,153  GETS=16,386  PUTM=16,384  PUTS=8,194
```

64 MiB 正好是 16,384 个 4 KiB page。计数说明数据路径已从旧的逐 64 B TCP grant 改为近似逐 page
grant，但一次大顺序 I/O 仍要经过数百万次 8 B callback，并为每页支付 ownership/cache 生命周期成本。

额外的 `easy-profile-c1s1-r1` 使用相同配置，write/read 为 7.319/6.484 s，落在基线离散范围内。
从 MPI 启动起做 15 s system-wide `perf record`，按线程所属进程归并的采样 cycles 约为：

| 组件 | cycles 占比 |
|---|---:|
| client QEMU/TCG | 82.0% |
| LegoFS server QEMU/TCG | 7.5% |
| 原生 CXLMemSim | 5.1% |
| idle/其他 | 5.4% |

QEMU flat profile 同时出现 `riscv_get_tb_cpu_state`、`helper_lookup_tb_ptr`、
`cxl_memsim_v2_shared_access`、mutex、GLib hash lookup、cache ensure、CXL target/DPA lookup 和 MMIO
dispatch。证据保存在：

```text
target/results/legofs-io500/easy-profile-c1s1-r1/
  host-perf.data
  host-perf-report.txt
```

这证明当前测到的约 9--10 MiB/s 单 client 主要是 QEMU/TCG 加 8 B CXL callback 的软件上限，不是
NAND、LegoFS commit 或 application syscall 未拦截造成的上限。

### CXLMemSim 是共享扩展瓶颈，但不是单 client 的 CPU 主体

阶段内 `pidstat` 显示：1C1S 的 client QEMU 在 write/read 平均占一个 host core 的
79.9%/90.9%，CXLMemSim 为 8.9%/14.1%；10C1S 时每个 client QEMU 降至约 68--72%，CXLMemSim
升至 161%/222%。宿主有 48 个 CPU，并未整体跑满。

因此 10C 的退化不是 host 总算力耗尽，而是 client QEMU 在共同的 page-grant/TCP/directory 路径上增加
等待。第二台 LegoFS server 不会复制这个原生 simulator，也不会删除 8 B callback，所以无法提高 easy
数据面吞吐。

15 轮的 dirty data invalidation 为 0；少量 clean invalidation/upgrade 来自控制和生命周期交接，没有
data BI storm。IOR-easy 每 rank 独立写文件，当前损失主要是无冲突时仍存在的访问机制成本，不应通过修改
owner 冲突策略来治疗。

## 正确性结果

15/15 轮均满足：

- runner `status=passed`，MPI rc=0；IO500 application integrity verifier 通过，且按 fixed-work 配置
  正确识别为 expected `INVALID`；
- application write/read bytes 分别精确为 `clients * 64 MiB`，所有 BadFS pathname syscall 都由
  intercept 处理或 fail closed，`forbidden_badfs_forward=0`；
- protocol error、timeout、delivery failure、server-copy failure、active binding 均为 0；
- pending operation、active read lease、quarantine、Blob/checksum fallback 和残留进程均为 0。

## 决定与下一轮

本轮接受为 IOR-easy 五拓扑基线，不接受“增加 LegoFS server”作为性能方案，也不继续微调当前
per-access locks、TCP socket 或 arena 参数。下一轮唯一主候选是把授权后的 CXL range 变成真正的 QEMU
direct RAM mapping：

1. owner-private 或尚未 publish 的 range 取得 write grant 后直接映射；immutable generation 取得 read
   grant 后直接映射；
2. steady-state CPU load/store 不再进入 8 B `MemoryRegionOps` callback；
3. conflicting grant 必须先撤销 guest mapping/TLB，再发 BI ACK/completion；physical reuse 必须等 mapping
   epoch 退出；
4. dirty range 在 fsync/close fence 进入 SSD persistence domain，随后 metadata commit persistent，再 publish；
5. 首个 A/B 保持现有 4 KiB permission granule和文件系统语义，只删除 per-access callback；后续是否合并
   cold grant 由测量决定，不新增另一条 TCP payload fast path。

该候选必须重跑本文件的 15 轮矩阵。主要指标至少改善 5%，write/read 任一不得退化超过 3%，并保持全部
正确性门禁；否则拒绝。
