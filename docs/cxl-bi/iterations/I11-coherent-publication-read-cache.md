# I11：coherent publication descriptor 与 direct-read mapping cache

状态：`ACCEPTED`（本地 file-backed gate；BI guest re-proof 待执行）
日期：2026-08-15
对应问题：P05、P06、P11

## 1. 问题与假设

I10 后，每个已发布 range 的每次 `read/pread` 仍执行：

```text
acquire RPC -> exact read-only mmap -> copy -> munmap -> release RPC
```

durable `direct_mapped` 只能证明“这个 physical extent 不得在缺少 revoke 证明时复用”，不能证明本地
mapping 仍是当前 `(file, range, generation)`。因此，直接删掉 acquire/release 会让长期打开的 fd 在另一
client 发布新 generation 后继续读旧数据。

本轮假设是：用一个 64 B coherent publication descriptor 表示当前 immutable generation，并按
`(server, file_id, canonical_range)` 缓存 exact read-only data mapping，可把稳态读的远程协议和映射
系统调用降为零；generation 变化和 server restart 只触发慢路径。主指标是
`direct_read_acquire_rpcs / read_ops`，protected metrics 是其余 IO500 phase 的中位数。

## 2. 最小协议设计

### 2.1 v5 control layout

v5 pool 在原 extent descriptor table 与 data arena 之间，为每个 backend physical descriptor slot 固定
保留一个 cache-line record：

```text
superblock | extent descriptors | 64 B publication records | aligned data slots
```

record 包含：

```text
sequence
server_epoch
file_id
range_start + range_length + published
extent_id + extent_generation
layout_epoch
```

`sequence` 使用 odd/even seqlock。server 在 odd 状态写七个原子 word，最后 release-store 新的 even
sequence；client 只有在前后 sequence 相同且为 even 时接受快照。这里没有 payload checksum，也没有
descriptor checksum：record 是可由 durable lifecycle state 重建的易失 coherence hint，不是第二份
crash log。

descriptor 绑定 backend slot，而不是单调增长的 extent ID；control mapping 只读且只覆盖 header，data
mapping 仍只读且只覆盖获权的 exact extent。没有把整个 pool 以可写方式交给 client。

### 2.2 authority 与 ordering

durable lifecycle state 始终是唯一 authority，descriptor 只加速本地验证：

```text
首次 direct read:
  validate durable published generation
  -> durable direct_mapped false -> true
  -> arm descriptor
  -> register lease
  -> return exact mappings

replace/truncate/unlink:
  persist authoritative lifecycle transition
  -> invalidate old descriptor
  -> return success

server restart:
  advance server_epoch
  -> reset every record（包括 crash 留下的 odd sequence）
  -> first new read lazily re-arm
```

新 generation 不在 write/publish 路径 eager-arm。此时没有 client 获得过它的 cached mapping，提前写
descriptor 只会污染 write/delete 热路径。只有旧 extent 的 `direct_mapped=true` 才可能有 reader，因而
必须在 destructive operation 返回前失效。

### 2.3 client fast/slow path

```text
cache hit:
  stable atomic descriptor load
  -> exact identity match
  -> copy requested bytes from cached RO mapping
  -> no RPC, no mmap/munmap

first reference（cold bypass）:
  acquire -> exact RO mmap -> copy -> munmap -> release
  -> remember key only; do not retain mapping

second reference:
  acquire one generation
  -> exact RO mmap + shared RO control mmap
  -> validate descriptor
  -> copy and admit mapping

mismatch:
  release stale entry
  -> acquire one generation
  -> exact RO mmap + shared RO control mmap
  -> validate descriptor
  -> copy and immediately re-admit
```

mapping cache 和 cold-key ghost table 都有固定 512-entry 上限；mapping 使用 FIFO eviction。two-hit
admission 的目的不是猜测 IO500，而是避免任何 one-shot sequential range 为“不可能命中”的 mapping 付出
control mapping 和长期 lease 成本。已发生 descriptor mismatch 的 key 不再额外 cold-bypass，因为它已经
证明有复用。

只有 coherent-cache profile 下成功读过的 fd，`close()` 才扫描并释放该 file 的 entry；write-only 和未读
fd 不触碰 cache mutex。process shutdown 仍 drain 全部 entry，server connection guard 则是异常退出的
最终 fail-closed cleanup。

## 3. 正确性结论

新增或扩展的证明覆盖：

- 1C1S repeated read：第一次 cold bypass，第二次 acquire/map 并 admission，第三次命中 descriptor
  fast path；三次读取只保留一份长期 mapping；
- 2C1S replacement：reader 在同一 open lifetime 先读旧 generation，另一 client publish 后旧 descriptor
  失效，下一次读取获得新 generation 和新数据；
- restart：旧 server epoch 和所有残留/odd record 失效，新 grant 才重建 descriptor；
- truncate、unlink、retire 和 replace 均在 durable state transition 之后、success reply 之前失效旧记录；
- capability、region identity、control/data bounds、range、extent、generation、layout epoch 任一不匹配均
  fail closed；
- data/control mapping 均为 read-only，production payload checksum 仍为零。

本轮没有伪造 hardware revoke。`direct_mapped` 仍是 durable、单调的 reuse guard，因此曾 direct-map 的
retired extent 在没有硬件 revoke/host epoch 证明时不会回到 free pool。这保证正确性，但会造成长期容量
损失，仍属于 P06 的后续问题。

## 4. 迭代中发现并解决的问题

1. 首个 candidate 依赖 connection teardown 清 lease，缺少显式 release 证据；改为 cached fd close 和
   process shutdown 显式 drain，acquire/map/release 重新严格配平。
2. eager-arm 每个 published extent 让 write phase 出现超过 3% 的 protected regression；改为 first-read
   lazy arm，未被读过的 extent 不写 publication line。
3. write-only close 仍无条件锁住并扫描 cache；增加 per-fd cached-read bit，只让真正走过 fast path 的 fd
   进入 close-time release。
4. always-admit candidate 让 IOR easy sequential read 回退 4.68%；根因是 one-shot 1 MiB range 仍建立
   control mapping 和长期 data mapping。改为通用 two-hit admission 后，最终 easy-read score 提高 2.10%，
   phase wall time 减少 2.07%，而 hard/rnd4K 的高复用收益保留。
5. 初始消融的 off client 没有声明 publication capability，导致控制组与候选组协商语义不同。最终 runner
   将“支持 v5 descriptor”和“实际使用 mapping cache”拆成两个开关；off/on 均协商 publication，唯一变量
   是 client 是否 admission/cache。
6. 两个并行 IO500 运行互相争用 CPU/backing storage，结果整体下降；这些污染样本不进入统计，正式样本
   全部串行。

这些修正都减少正常路径工作量，没有增加 fallback protocol。

## 5. IO500 前后实测

最终比较采用同一 release binary、同一 v5 server 和相同 publication capability，只切换 client mapping
cache off/on；串行交错运行并在临界结果处补样到各七次。off 仍走 direct read，并要求每次
acquire/map/release 配平；on 额外要求 `descriptor_loads + cold_bypasses` 覆盖全部 cache lookup。原始结果：

```text
.cxl-bi-runs/I11-pub-ab-off-r1-bundle/result.json ... off-r7
.cxl-bi-runs/I11-pub-ab-on-r1-bundle/result.json  ... on-r7
```

固定条件为 IO500 ISC26 v2、POSIX、2 MPI rank + 1 server、x86-64 file-backed、1 秒 stonewall。按官方
规则结果仍为预期 `INVALID`；`correctness_proof=false`、`fair_comparison=false`，只用于同机短时诊断和
候选筛选，不是正式 IO500 score，也不是硬件 CXL/NAND 性能。

下表是 IO500 phase score（IOR 为带宽、MDTest/find 为操作率，越高越好），并报告中位数与 MAD：

| phase | cache off median ± MAD | cache on median ± MAD | 变化 |
|---|---:|---:|---:|
| IOR easy write | 0.011057 ± 0.000189 | 0.011014 ± 0.000080 | -0.39% |
| MDTest easy write | 0.036725 ± 0.000180 | 0.036680 ± 0.000793 | -0.12% |
| IOR hard write | 0.000444 ± 0.000005 | 0.000431 ± 0.000016 | -2.93% |
| MDTest hard write | 0.006364 ± 0.000157 | 0.006802 ± 0.000010 | +6.88% |
| find | 2.983238 ± 0.031827 | 3.114301 ± 0.097873 | +4.39% |
| IOR easy read | 0.094918 ± 0.003022 | 0.096915 ± 0.002322 | +2.10% |
| MDTest easy stat | 4.548286 ± 0.292323 | 4.428342 ± 0.212596 | -2.64% |
| IOR hard read | 0.003645 ± 0.000296 | 0.008637 ± 0.001080 | **+136.95%** |
| MDTest hard stat | 3.735742 ± 0.087252 | 3.937205 ± 0.116676 | +5.39% |
| MDTest easy delete | 0.044632 ± 0.000206 | 0.045230 ± 0.000599 | +1.34% |
| MDTest hard read | 0.081376 ± 0.003165 | 0.082066 ± 0.003443 | +0.85% |
| MDTest hard delete | 0.036613 ± 0.000726 | 0.036047 ± 0.000553 | -1.55% |
| IOR rnd4K easy read | 0.000362 ± 0.000007 | 0.028567 ± 0.000918 | **+7791.44%** |

所有负变化的中位数均未超过 3% protected threshold。work counters 给出比一秒 score 更直接的因果
证据：

| 指标 | cache off 中位数 | cache on 中位数 |
|---|---:|---:|
| intercepted read ops | 130 | 8,066 |
| intercepted read bytes | 13,579,234 | 46,085,090 |
| acquire RPC | 130 | 40 |
| data mmap | 130 | 40 |
| release RPC | 130 | 40 |
| cold bypass | 0 | 26 |
| descriptor load | 0 | 8,042 |
| acquire RPC / read | 1.000000 | 0.004836 |
| cache hit ratio | 0% | 99.5164% |

off 因每次随机读都等待 RPC，只能在 stonewall 内完成约 130 次；on 在同一时间窗口内完成约 8,066
次。acquire、map、release 始终配平；最终 IO500 样本没有并发 replace，所以 invalidation counter 为 0，
其正确性证据来自独立 2C1S replacement test。

用户可见的 phase `t_delta` 也单独报告如下；负值表示更快：

| phase | cache off 中位数（s） | cache on 中位数（s） | 变化 |
|---|---:|---:|---:|
| IOR easy write | 1.0665 | 1.0694 | +0.27% |
| MDTest easy write | 2.6403 | 2.6464 | +0.23% |
| IOR hard write | 1.1848 | 1.2193 | +2.91% |
| MDTest hard write | 2.6539 | 2.8051 | +5.70% |
| find | 0.0513 | 0.0531 | +3.51% |
| IOR easy read | 0.1257 | 0.1231 | **-2.07%** |
| MDTest easy stat | 1.0156 | 1.0163 | +0.07% |
| IOR hard read | 0.1467 | 0.0610 | **-58.42%** |
| MDTest hard stat | 1.0054 | 1.0057 | +0.03% |
| MDTest easy delete | 2.3350 | 2.3299 | -0.22% |
| MDTest hard read | 1.1325 | 1.1425 | +0.88% |
| MDTest hard delete | 1.3293 | 1.3547 | +1.91% |
| IOR rnd4K easy read | 1.0167 | 1.0827 | +6.49% |

`t_delta` 不是所有 stonewall phase 的单操作延迟：cache-on 在同一 1 秒窗口内完成更多 I/O，随后还要
结束这些已启动工作，因此 rnd4K 总时长略增但操作率提高 78.9 倍；MDTest hard write 同理完成了更多
文件。IOR hard read 的 phase 时间从 146.7 ms 降到 61.0 ms，easy read 从 125.7 ms 降到 123.1 ms，
则直接证明固定工作量读取的墙钟改善。

I10 的历史 rnd4K/hard-read 中位数分别为 0.000352/0.003853，与本轮 contemporaneous off 的
0.000362/0.003645 同量级，说明控制组保持旧 per-read 路径；跨时段 MDTest 漂移不用于归因。

## 6. 回归结果

- `cargo test --workspace --all-targets`：全部通过；其中 client 28 passed + 2 ignored、common 167、
  intercept 9、server 37，并通过 multiclient 和 process-crash 集成测试；
- `uv run --with pytest pytest -q scripts/tests`：127 passed，另 48 subtests passed；
- 七次 off 与七次 on runner 均为 accepted，`forbidden_legofs_forward=0`，没有 timeout、protocol error、
  delivery failure、未配平 mapping/lease 或残留 workload process。

## 7. 决策与下一步

`ACCEPTED` 进入本地 file-backed/cache-enabled 基线。主工作量指标改善 99.5164%，两个高复用 IO500
read phase 显著提升，全部 correctness gate 通过，所有 phase score 的负变化中位数都在 3% 保护线内。
运行态增加的是一个可重建 descriptor、一个有界 cold table 和一个有界 mapping cache；稳态每次 read
删除两次 RPC 和一对 mmap/munmap，one-shot range 则保留原 exact-map 路径，复杂度交换成立。

这个接受结论不外推到硬件：必须在 `platform/CXLMemSim-riscv` 的 1C1S/2C1S BI 运行中验证 descriptor
line 的真实 snoop/ACK/completion，以及更长的有效 IO500 workload 后，才可形成 CXL-NAND 性能结论。

下一轮不继续微调 descriptor。优先进入 P08/P17 的 visible/durable sequence 与 group commit，消除
逐 write durability；随后把 semantic page/delta 与 1 MiB backing extent 分开。P06 的最终关闭需要
BI/hardware range revoke、live-host epoch 和安全 physical-slot reuse，不能用软件超时猜测 reader 已退出。
