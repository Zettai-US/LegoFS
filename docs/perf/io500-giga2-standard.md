# giga2 IO500 标准流程：基线、归因与 A/B

日期：2026-08-17
状态：delete 的两类历史相关扫描已移除；10C1S 官方 standard 已完整执行，IO500 verifier
返回 `rc=0`/`[OK]`，正式 delete 通过；下一异常是 host runner 对串口 `\r\r\n` 的结果误判

## 固定评测条件

- 主机：`giga2`，单物理主机；45 个逻辑 CPU。
- 拓扑：10 个 client guest、1 个 LegoFS server guest、10 个 MPI rank。
- guest：`qemu-system-riscv64 -M sifive_u`，每个 guest 5 vCPU、2 GiB DRAM。
- CXL：11 个 Type 3 endpoint 访问同一 64 GiB region，HDM-DB/BI、256B flit、64B Zicbom；
  IO500 不开启 proof-only read-exclusive。
- 介质模型：CXLMemSim `ssd-stream`，512 MiB device-DRAM cache，64 GiB sparse
  file-backed backing；它是功能模型，不是物理 CXL-NAND 或 PLP 证明。
- IO500：官方 `a69cf60`、IOR `5fcf0ba`，POSIX API；standard 配置只覆盖路径、结果目录、
  cache-drop 选择和官方要求的 300 s stonewall，不修改 workload 参数。
- LegoFS：所有 LegoFS 路径 syscall 由 preload 拦截；LegoFS-owned syscall 禁止回退宿主 FS；
  lifecycle direct write/read 均为 required，Blob/staging 均关闭。

## 已完成数据

| 运行 | 变更层次 | IOR easy write | MDTest easy write | IOR hard write | MDTest hard write | 结果 |
|---|---|---:|---:|---:|---:|---|
| `exact-dirty-standard-10c1s-r1` | LegoFS exact dirty range；旧 SSD flush | 0.000365 GiB/s，909.011 s | 0.731461 kIOPS，306.306 s | 未完成 | 未运行 | backend status 11，失败 |
| `ssd-fence-live-standard-10c1s-r1` | 仅 SSD-stream dirty-set flush 修复 | 0.000834 GiB/s，398.508 s | 0.730620 kIOPS，310.420 s | 0.000534 GiB/s，358.275 s | 0.005865 kIOPS，304.237 s | hard-read 134 errors；delete 超过 22 min 后停止 |

第一项 IOR 提升为 2.28 倍；它来自 CXLMemSim 作者 backend 的通用活性/复杂度修复，
不能计为 LegoFS 提速。修复后 IOR-hard 已越过原失败位置并完成，证明活性问题消失。
MDTest 吞吐仅变化 -0.1%，说明其主要瓶颈仍在 LegoFS metadata control path，而不是该
SSD flush 扫描。

同一修复后 run 的 `find` 为 62.148417 kIOPS、4.145 s。它与 MDTest-hard 的约 5.9 ops/s
形成约四个数量级的对照：已有 namespace/index 的扫描不是主因，瓶颈在 create、小块 direct
write 和 durable lifecycle commit。

`ior-easy-read` 为 0.002895 GiB/s、116.419 s，是同 run easy write 的 3.47 倍。读路径不做
写入 publish/Fence，因此该比值揭示写生命周期成本；约 2.96 MiB/s 的绝对读速仍包含 QEMU
逐 64B 同步 MESI/TCP 功能适配开销，不能外推真实 CXL 链路。

`mdtest-easy-stat` 为 3.403745 kIOPS、68.096 s。`ior-hard-read` 表面吞吐为
0.001474 GiB/s、129.483 s，但 IOR 报告 134 个数据错误并标记 `[INVALID]`；该数只用于定位，
不可进入 IO500 score 或性能比较。随后 `mdtest-hard-stat` 为 3.153056 kIOPS、3.218 s。
本轮在 `ior-hard-read` 结束前，server guest 还报告过一次旧格式的
`CXLMemSim v2 server status 11`（协议枚举为 `IoError`）；与此同时 IOR 校验出 134 个 record
错误。该轮没有记录 opcode/DPA，因此不能把两者直接等同。随后只增加 error-only 请求上下文，
在 96 条/rank 的 10C1S hard-only run 中得到可重复的更早写阶段故障：两次
`InvalidState(7) PUTS(0x0006)`，DPA 为 `0x102c02780`、`0x102c02900`；模拟器终态恰好也是
`Invalid Ownership: 2`，紧接着 server guest fault 和多个 partial write。代码审查确认这是 QEMU
clean eviction 与更高 epoch back-invalidation 的正常竞争被误判为致命错误，而不是 LegoFS
range merge 错误。修复只接受有本地更高 epoch snoop 证据的迟到释放，其他 ownership 错误仍
fail closed；细节见平台审计 A-10。

纯 LegoFS memory-backend 回归以 10 个 client 各交错写 96 条 47008B record，覆盖 64-slot arena
refill、256-range 中途 publication window rollover、并发 close 和完整 readback，结果 1/1 通过
（64.87 s）。它排除了这一规模下与介质无关的基本 range merge/window rollover 错误，但没有
覆盖 devdax 2 MiB mapping、QEMU endpoint cache、BI 或 SSD-stream，因此不能替代 giga2 门禁。

## IOR-hard 定向闭环

以下均在 `giga2`、10 client guest + 1 server guest、同一 64 GiB SSD-stream/标准 BI 路径上运行。
它们只启用 IOR-hard，因此因其余 phase 为 0 而整体显示 `[INVALID]`；这里仅把 IOR verifier、
协议错误和 hard phase 吞吐作为诊断门禁，不把总分写入 README。

| 运行 | hard 参数 | QEMU 竞争修复 | hard write | hard read | 正确性 |
|---|---|---|---:|---:|---|
| `hard-diag-opctx-10c1s-r1` | 16 records/rank，30 s | 否 | 0.000526 GiB/s，13.446 s | 0.002622 GiB/s，2.847 s | readback 通过；规模未触发 cache eviction |
| `hard-scale96-opctx-10c1s-r1` | 96 records/rank，30 s | 否 | 未完成 | 未运行 | 46 s 出现 2 次 `InvalidState PUTS`，server fault，MPI rc=6 |
| `hard-scale96-snoop-race-fix-10c1s-r1` | 96 records/rank，30 s | 是 | 0.000766 GiB/s，55.011 s | 0.002421 GiB/s，17.522 s | 完整 readback；四类协议异常均为 0 |
| `hard-scale384-snoop-race-fix-10c1s-r1` | 上限 384 records/rank，30 s | 是 | 0.000757 GiB/s，67.850 s | 0.002397 GiB/s，21.566 s | stonewall 先触发；readback 通过，四类协议异常均为 0 |
| `hard-official300-release-order-10c1s-r8` | 官方上限，300 s | 是 | 0.000849 GiB/s，342.040 s | 0.001636 GiB/s，177.662 s | 完整 readback；协议异常均为 0 |
| `hard-official300-release-order-10c1s-r9` | 官方上限，300 s | 是 | 0.000849 GiB/s，341.315 s | 0.001629 GiB/s，178.164 s | 独立复测完整 readback；协议异常均为 0 |
| `hard-write-set-10c1s-gate-r1` | 官方上限，300 s | 是；LegoFS write-set | 0.000867 GiB/s，335.048 s | 0.001660 GiB/s，174.960 s | partial write/数据错误均为 0；协议异常均为 0 |

96 条固定工作量跨过了失败阈值并证明修复有效；384 上限 run 因 30 s stonewall 只写约 55 MiB，
不能冒充完整 384 条/rank。随后两次官方 `segmentCount`、300 s stonewall 的 hard-only 门禁均
通过；write-set 候选再次通过，写/读时间相对两次旧门禁分别改善约 1.8--2.0% 和 1.5--1.8%。
hard-only 不能复现“先创建大量 metadata 再写共享文件”的完整环境，因此最终判断仍以正在运行的
standard 为准。

## LegoFS lifecycle write-set A/B

旧实现虽已使用 WAL delta，却在每次 append 时遍历完整的 files、extents、layouts、operations
和 reusable 集合来重新发现变化；每 256 条记录还在请求线程同步写完整 recovery base。对象数随
MDTest 增长后，这两项把独立操作退化为随历史状态增长的工作。候选实现由容器 mutation 自动记录
dirty key，只把本次事务 write-set 与上一个 durable cut 比较；序列化格式不变。checkpoint 改为
65,536 records 或 256 MiB WAL 的通用恢复上限，任一先到即触发，不包含 phase、文件大小或 client
数量特判。

同一 10C1S `metadata-smoke` 前后数据如下。该 stage 因主动禁用 IOR 数据量而按设计是 INVALID，
只作为相同 workload/config 的诊断 A/B，不进入 IO500 分数。

| 指标 | 去除 release 全量 validation 后 | write-set 候选 | 变化 |
|---|---:|---:|---:|
| aggregate rank wall | 513.146 s | 486.193 s | -5.3% |
| server direct-write commit | 2.368 s | 1.605 s | -32.2% |
| 其中 state persist | 1.979 s | 1.159 s | -41.4% |
| lifecycle checkpoints | 3 | 0 | -3 |
| QEMU-inclusive host writes | 46,911,488 B | 25,313,280 B | -46.0% |
| MDTest-hard create | 0.125527 kIOPS，11.434 s | 0.132933 kIOPS，10.862 s | +5.9% throughput |
| MDTest-hard delete | 0.548058 kIOPS，3.574 s | 0.694378 kIOPS，3.072 s | +26.7% throughput |

两轮的 CXL GET/PUT 数基本相同，timeout、protocol error、delivery failure、server copy failure
均为 0；因此这里测到的是 LegoFS recovery-state 路径变化，不是减少 workload 或放宽底层协议。
本地 `legofs-common` 213/213、`legofs-server` 38/38、`legofs-client` 47/47（另 2 项人工用例 ignored）
通过；新增 10-client 47008B interleaved rollover readback 和 full-delta/write-set 等价性门禁。

在 write-set 前，仅移除 release/request 的生产全量 validation 后曾运行
`standard-no-request-full-validation-10c1s-r2`。它不是可报告结果：hard-write 有一次 6784/47008 B
partial write，hard-read 恰好 134 条错误；随后 easy-delete 超过 61 min 无结果而被人工终止。
终止前总 wall 为 5311.328 s，11 个 QEMU 累计 10,748.02 CPU-s，CXLMemSim 为
1,305.42 CPU-s；server QEMU host write 达 38,703,124,480 B，模拟器 backing write 为
2,178,428,928 B。delete 中一个 55 s 窗口内模拟器 CPU 不再增长，server QEMU 仍新增约
47.5 MB actual write、15,152 次 write syscall。该分层证据把 delete 卡点定位到 LegoFS server
guest 的 metadata/lifecycle 持久路径，而不是 NAND 功能模型；这也是改为显式 write-set、降低
foreground checkpoint 频率的直接依据。人工终止 run 没有 score，所有进程均由 runner 清理。

旧 state image 的只读检查进一步排除了一个错误归因：结束时 lifecycle recovery base 为
25,415,183 B，WAL 为 372,070 B；WAL 有 194 个完整 frame，最大仅 11,818 B、没有 torn tail。
因此该次 6784 B partial write 不是触发 64 MiB frame 上限，仍需由完整顺序复测或 error-only
失败原因计数定位，不能把它与 metadata 写放大直接画等号。

write-set 完整复测 r2 的 phase 边界又暴露了更上层的 LegoFS checkpoint 问题。IOR-easy 结束、
MDTest-easy 开始时 server QEMU 的 host `write_bytes` 为 32,268,288 B；MDTest-easy 结束时为
36,858,605,568 B，零字节 create 阶段累计重写约 34.3 GiB。同期 CXLMemSim 只从
1,962,004,480 B 增至 2,003,312,640 B。server state image 当时实际占用约 91 MiB，其中
`metadata.snap` 约 36.0 MB、`metadata.wal` 约 4.6 MB；QEMU `wchar` 增量约 799 MiB。
因此这不是 NAND payload 流量，而是 LegoFS 默认每 10,000 个 commit group 加默认每 60 s
周期，两套触发器反复同步写完整 namespace recovery image，经 guest ext2 放大的结果。
按本 phase 约 241,629 个已完成 create 计算，server host write 约 152 KiB/op，而模拟器 write
仅约 171 B/op；这是明确的组件归因，不是把两组包含关系不明的累计量相加。

该 phase 的应用结果仍从旧基线 0.730620 提升到 0.787962 kIOPS（+7.85%，306.650 s），但
34.3 GiB 重写说明 write-set 只解决 lifecycle delta 的一个层次。下一 LegoFS 候选必须让 WAL
继续作为前台权威，只按通用 recovery-log 大小预算在后台做 checkpoint；不能按 IO500 phase
关闭 durability，也不能用 QEMU/SSD 特判掩盖这项写放大。

该无效 run 在 `mdtest-hard-stat` 后进入 `mdtest-easy-delete`，运行超过 22 分钟仍未给出结果。
write 阶段按报告吞吐和时间约创建 22.68 万个对象；官方 delete 要清理 write 阶段实际创建的
全部对象，不是新的 300 s stonewall。远端 baseline 对每个 deferred empty-file remove group 仍做
随完整 lifecycle 历史增长的全状态 validation，因此继续等待只会消耗数小时且仍无法产生有效
score。于总 wall time 3072.934 s 时发送 `SIGINT`，runner 确认所有 owned process 均已清理；
这里把 delete 记录为右删失的 `>22 min`，不伪造吞吐。

## Namespace-only delete：根因、结构性修复与门禁

### 根因

该异常属于 LegoFS server 的 lifecycle 层，不属于 QEMU、CXLMemSim、Linux DAX 或 BI：

1. `commit_lifecycle_remove_group` 对每个待删 inode 调用 `lifecycle.file_info`；
2. 旧 `file_info` 为判断 range granularity，遍历全局 extent 表；
3. 随后的 namespace-only unlink 又为同一文件扫描一次 extent 表；
4. 每个 namespace removal 完成后又用 `read_by_inode` 重新扫描、排序完整 namespace 来判断
   是否删掉 hardlink 的最后一个名字，形成另一条独立的 `O(files * namespace)` 路径。

旧 standard 现场约有 24--26 万个零字节文件，恢复检查至少观察到 14,974 个 published/direct
extents，状态空间上限为 32,760。仅按下界估算，delete 就会执行约
`2 * 240,000 * 14,974 = 7.19e9` 次 extent 访问；因此它是随历史数据量增长的
`O(files * extents)` 算法，而不是 NAND latency、TCP 往返或 BI invalidation 慢。

修复没有增加第二份运行期索引。文件的固定逻辑 range granularity 现在是 `FileRecord` 的持久语义
字段；零表示该文件尚未接纳任何数据 range。第一次真实 range admission（包括 owner-private arena
rebind）建立它，之后所有写入必须匹配。物理 arena 预留仍保持无类型，allocator size class 不会
冒充文件 consistency granularity。于是：

- `file_info` 为单次 file-record lookup；
- namespace-only batch classification 为 `O(files)`；
- write/truncate/admission 共用同一语义来源；
- 只有 recovery 为迁移旧 snapshot/WAL，执行一次 `O(extents + layouts)` 推导和交叉验证。

最终 remove group 在提交 metadata WAL 前按 inode 聚合待删 alias，使用所有 alias 共享的删除前
`nlink` 一次判定 final unlink；不再在每个 remove 后反查完整 namespace。发布 layout 由现有
`BTreeMap<(file_id, range)>` 直接做 file range 选择，复杂度为 `O(F log L + matches)`；普通
close-before-delete 路径通过由 extent 状态派生的 `file_candidate_count` 在 O(1) 证明不存在
file-bound candidate，仅 legacy/blob candidate 存在时保留保守扫描。metadata WAL 仍是 namespace
恢复权威，没有新增 benchmark 名称、phase、文件长度或 client 数分支。

snapshot/WAL 分别升级到 v5/v4，并保留 v4 snapshot、v3 WAL 的显式恢复迁移。该变化不包含
IO500 文件名、phase、client 数或数据长度特判，也没有修改 QEMU、CXLMemSim、Linux、BI 或
syscall intercept 规则。

本地门禁结果：`legofs-client` 48/48、`legofs-common` 216/216（串行）、`legofs-server` 38/38，
另含所有 integration/crash/doc tests；format、check 和 diff whitespace 检查通过。迁移门禁覆盖
v4 snapshot、v3 WAL 和 namespace-only 判定的重启保持，arena 门禁同时覆盖 batch 与 single-slot
rebind。

`giga2` 定向运行 `metadata-delete-range-v5-20260818-r1` 使用 10C1S、128 files/rank：

| phase | result | elapsed |
|---|---:|---:|
| `mdtest-easy-delete` | 0.737634 kIOPS | 2.974 s |
| `mdtest-hard-read` | 0.096286 kIOPS | 14.580 s |
| `mdtest-hard-delete` | 0.693325 kIOPS | 3.070 s |

两类 delete 均完整返回，终态 `published_ranges=0`、`reusable_extents=1280`，runner
`status=passed`。该诊断配置主动把 IOR 数据量设为零，因此其中 IOR phase 的 `[INVALID]` 是预期
现象，不能作为 IO500 score；128 files/rank 也只能证明路径和无小规模回归，不能代替官方规模的
渐进复杂度验证。相同小规模旧候选的 hard-delete 是 0.694378 kIOPS、3.072 s，二者基本持平。

### 从头 standard 复测遇到的下一个异常

随后运行 `standard-10c1s-range-v5-20260818-r1`：10 client QEMU、1 server QEMU、10 MPI
ranks、共享 64 GiB Type 3 region、官方 300 s stonewall。停止前的有效结果为：

| phase | result | elapsed | 相对上一接受前缀 |
|---|---:|---:|---:|
| `ior-easy-write` | 0.000869 GiB/s | 382.461 s | bandwidth +3.8% |
| `mdtest-easy-write` | 0.753003 kIOPS | 307.425 s | throughput -7.0% |

easy-write 相对更早旧基线 0.000876 GiB/s 基本持平；MDTest 相对旧完整基线 0.730620 kIOPS
仍高 3.1%，而总时间比上一前缀短。因此目前不能把 MDTest 的单轮波动归因给新增 file-record
字段。

在下一阶段 `ior-hard-write`，client 0 报告：

```text
direct write-window commit failed server=0 file=229981 items=256: Invalid
```

按“首个 correctness/performance anomaly 即停止”的门禁终止并由 runner 清理；没有
hard-write 结果、没有总分，也尚未到官方规模 delete，所以不能声称完整 delete 修复已经通过
standard。CXLMemSim 终态同时记录 `Invalid Ownership: 2`，但 JSON 中 timeout、protocol error、
delivery failure、server-copy failure 均为 0；当前日志没有把这两次 ownership event 与上述 RPC
的 opcode/DPA 关联。因此 client-visible `Invalid` 首先记为 LegoFS write-window 异常，simulator
计数记为可能相关的平台证据，二者不能在补充 error-only 上下文或独立复现前画等号，更不能据此
臆造硬件语义。

停止边界 wall 为 872.781 s。11 个 QEMU（包含 guest IO500、LegoFS、Linux、TCG）累计
5116.780 CPU-s、29,527,535,616 host-write bytes；CXLMemSim 为 643.620 CPU-s、
2,890,072,064 host-write bytes，采样 CPU 占比分别为 88.8%/11.2%。这些数有包含关系，只用于
判断 QEMU-inclusive 路径和 server state-disk 写放大，不能相加成排他占比。server state image
实占约 127 MiB。runner 终态 `owned_processes_remaining=[]`。

下一轮必须先对 256-item hard window 做定向复现和精确不变量分类；若证据落到硬件适配层，只能
按公开 CXL/BI/eviction ordering 修复并保留 fail-closed 门禁。该异常修完后仍应先 hard 单测，再
从 standard 开头顺序执行，直到下一异常或完整结束。

## 最终 10C1S 官方规模验证

定向 hard-only 门禁修复了两个与 delete 无关、但位于它之前的旧问题：owner arena 复用现在按
逻辑 slot granularity 而不是 2 MiB DAX mapping envelope 分类；QEMU adapter 则在 cache access
期间持有与异步 snoop 相同的 cache lock，若 snoop 先线性化便重新执行现有 GETS/GETM。后者不增
加 opcode、wire rule 或 normal-path RPC，14 个 cache race/unit 子测试连续执行 100 次通过，随后
官方 300 s hard-only 写读完整通过。

第一次从头运行 `standard-10c1s-delete-final-validation-20260818-r9` 错误地显式传入
`--timeout 1200`，而该参数约束整个 MPI standard，不是单 phase；runner 在
`mdtest-hard-write` 主动 SIGTERM。它是运行控制错误，终态无残留进程，不能作为产品或 delete
结果。最终运行 `standard-10c1s-delete-final-validation-20260818-r10` 恢复脚本默认的 7200 s
总门禁，其他二进制、拓扑、介质参数和 workload 均不变。

### 完整 phase 与分数

| phase | result | elapsed |
|---|---:|---:|
| `ior-easy-write` | 0.000904 GiB/s | 367.418 s |
| `mdtest-easy-write` | 0.795022 kIOPS | 308.767 s |
| `ior-hard-write` | 0.000544 GiB/s | 362.030 s |
| `mdtest-hard-write` | 0.004680 kIOPS | 306.234 s |
| `find` | 63.402385 kIOPS | 4.333 s |
| `ior-easy-read` | 0.002932 GiB/s | 114.815 s |
| `mdtest-easy-stat` | 3.597166 kIOPS | 70.294 s |
| `ior-hard-read` | 0.001548 GiB/s | 127.843 s |
| `mdtest-hard-stat` | 3.480162 kIOPS | 6.216 s |
| `mdtest-easy-delete` | 0.850850 kIOPS | 289.567 s |
| `mdtest-hard-read` | 0.098273 kIOPS | 15.847 s |
| `mdtest-hard-delete` | 0.813487 kIOPS | 3.055 s |
| `ior-rnd4K-easy-read` | 0.004021 GiB/s | 301.855 s |

保存的 `result.txt` 给出 `MD=0.818220 kIOPS`、`BW=0.001222 GiB/s`、
`TOTAL=0.031622`、`score-hash=DAFFC608`，`invalid=false`。guest 中官方
`io500-verify` 返回 `rc=0` 和 `[OK]`；MPI 也返回 0。该结果仅是当前 RISC-V/QEMU/CXLMemSim
功能平台上的同平台比较，不是物理 CXL/NAND 性能或可提交的打榜声明。

### delete 判定

`find` 报告 245,171 个对象；server 共接收 245,193 个 remove 请求并合并为 59,392 个 durable
commit groups。正式 easy-delete 在 289.567 s 完成，相对旧实现“超过 22 min 仍无结果”的下界
至少快 4.56 倍。随后 hard-read 完整读回，hard-delete 在 3.055 s 完成。终态证据为：

- `pending_operations=0`、`pending_arena_slots=0`；
- `quarantined_extents=0`、`active_read_leases=0`；
- `reusable_extents=16194`，仅 30 个仍属于 IOR easy 文件的 range 保持 published；
- `payload_checksum_scans=0`、`payload_checksum_bytes=0`；
- coherence timeout、protocol error、delivery failure、server-copy failure 均为 0。

因此 namespace-only 和 data-backed 两条 delete 路径都已通过官方规模、从头顺序正确性与复杂度
门禁，不能再记为“仅小测通过”。

### 组件层次与下一瓶颈

完整 measured wall 为 2299.172 s。11 个 QEMU（含 guest 应用、LegoFS、Linux、TCG 和 adapter）
累计 9195.950 CPU-s，占两组采样 CPU 的 78.79%；CXLMemSim 累计 2476.070 CPU-s，占
21.21%。这两组仍是包含关系明确但非排他的瓶颈信号，不能解释成真实硬件时间占比。

client 十 rank 的可归因 control wait 合计 6565.191 s，占 aggregate rank wall 的 28.55%；其中
write control 5309.264 s、metadata control 639.724 s、read control 616.204 s。server direct-write
commit 合计 187.885 s，其中 payload persist 81.259 s、prepare 77.231 s、lifecycle state persist
29.098 s。整个 run 的 server QEMU host write 为 78,594,007,040 B，CXLMemSim backing write 为
2,573,389,824 B。easy-delete 中一个 67 s 样本里 CXLMemSim CPU/backing write 完全不变，而
server QEMU host write 增加 11,226,447,872 B；所以 delete 剩余主要成本属于 LegoFS metadata
snapshot/recovery state 经 guest ext2 的写放大，不属于 CXL payload、BI 或 SSD-stream。

### delete 后发现并停止的新异常

host runner 最终把 bundle 标为 `status=failed`，但原因只是 verifier 文本分类器：串口捕获为
`[OK]\r\r\n`，当前正则 `^\[OK\]\r?$` 只接受零或一个 carriage return。保存的 IO500
result、`invalid=false`、verifier `rc=0` 和 `[OK]` 均不受影响，所有 owned process 也已清理。
这是 delete 之后发现的下一个 runner 集成异常，按本轮停止规则记录后不继续修复；下一轮应先
统一串口换行并给 `\r\r\n` 增加分类器回归测试，再由同一已保存输出验证分类结果。

## 已确认归因

| 层次 | 实测证据 | 结论 |
|---|---|---|
| CXLMemSim SSD backend | 旧 run 在 IOR-hard 对 5.1--6.0 GiB offset 连续 read failure；7 个 client 收到 status 11。旧 `flush()` pin/扫描完整 512 MiB cache；dirty-set 修复后 easy write 提升 2.28 倍 | 作者已有并发活性缺陷被标准 Fence 修复暴露并修复；这是平台正确性/复杂度变化，不计 LegoFS 提速 |
| QEMU coherence adapter | 96 条/rank 未修复 run 的两次 `InvalidState PUTS` 与模拟器 `Invalid Ownership: 2` 一一对应；更高 epoch snoop 证实 eviction race；修复后 unit race 连续 100 次、官方 hard-only 和完整 standard 均为 0 异常并正确读回 | 私有适配器把合法 BI/eviction 竞争误判为致命错误；按同地址 access/snoop 线性化修复，没有新增硬件规则或 normal-path RPC |
| LegoFS data/persist | IOR-easy 共写 320 MiB；1 MiB dirty extent 各自进入 range `msync`/Fence | 仍存在每 extent 同步持久化和生命周期控制成本；不得用非标准 QEMU direct-map 掩盖 |
| LegoFS metadata/delete | 正式 easy-delete 为 0.850850 kIOPS；67 s 样本中 CXLMemSim 无 CPU/写入增量，server QEMU host write 增加约 10.46 GiB | 历史相关扫描已修复；剩余 delete 成本和写放大位于 LegoFS metadata checkpoint/recovery state 与 guest ext2 |
| LegoFS/state disk | `find` 结束后 server QEMU 累计 host `write_bytes` 为 28,896,354,304 B，而 sparse state image 实占约 128 MiB | metadata/lifecycle WAL、fsync、checkpoint 和 guest ext2 journal 存在明显写放大；该累计值还需用下一轮 commit/validation 计时细分 |
| QEMU/TCG + adapter | guest 多次报告卡在 `arch_wb_cache_pmem` 的 RCU stall；完整 3072.934 s 采样中 11 个 QEMU 共用 2.725 CPU equivalents、CXLMemSim 用 0.435，远低于 45 个 host CPU | 不是整机 CPU 饱和；同步 TCG/CXL/TCP/Fence 与 guest 串行热路径放大 wall time，因此只能做同平台 A/B |
| CXLMemSim backing | 同一边界 CXLMemSim 累计 host `write_bytes` 为 2,769,575,936 B | 这是 payload backing 的独立累计写量；不能与 server QEMU 的 guest/state I/O 相加后冒充排他占比 |
| 分层计数边界 | 该 run 的 QEMU-inclusive/CXLMemSim CPU 分别为 8374.600/1337.610 CPU-s，host write 分别为 30,059,380,736/2,770,919,424 B；QEMU 进程包含 guest IO500、LegoFS、Linux 和 TCG | 两组计数有包含关系且不是 LegoFS 独占，CPU 与字节只能用于瓶颈判断，不得相加或伪造排他百分比 |

## 不能掩盖的 recovery-authority 边界

当前 runner 把 CXL payload 放在共享 Type 3 region，却把每个 server 的 lifecycle recovery state
放在该 server guest 的 `/state/legofs-data`；`/state` 是独立的 4 GiB ext2 virtio image。也就是说，
当前 WAL/recovery base 的 `fsync` 完成点是 server-local state disk，不是共享 CXL persistence domain。
这可以验证单次运行内的 syscall、coherence、崩溃重放代码路径，但不能证明 server 故障后由另一
server 接管，也不能把 multi-server metadata authority 说成共享持久化。

来源必须分开：为每个 guest 配置本地 state image 是我们在平台 workflow `234fc5d` 引入的集成
选择；当前 lifecycle WAL/delta 体系是本仓库后续实现（起点 `3fd00e8`），不是上游作者已经提供的
CXL 共享 recovery authority。write-set 候选只减少这条路径的 CPU/写放大，没有修复这个边界。
在声称 multi-server failover 或真实介质 durability 之前，必须把每个 server 的权威 log 放进其
共享持久区域并以标准 Fence/commit ordering 恢复，或提供等价的持久副本；不能用 QEMU 私有规则
或 benchmark 特判绕过。

## 下一 A/B

10C1S 修复后基线完整结束后，保持同一平台、拓扑、IO500 配置和 300 s stonewall，只替换
LegoFS：metadata WAL 已 durable 的 deferred lifecycle projection 不再在 release 热路径全量扫描
全部历史 files/extents/layouts/operations；debug、recovery 和真实 durable boundary 仍保留完整
validation。新增计数报告 deferred update 数以及 durable validation 次数/耗时。

判定顺序固定为：单元/恢复测试 → 同配置 10C1S A/B → 10C2S → 官方全分数 → extended
phase。若候选没有可重复提升或破坏 syscall/coherence/persistency 门禁，则回退候选，不调整
硬件模型或 benchmark 参数迁就结果。
